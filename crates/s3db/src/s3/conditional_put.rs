//! Whether this endpoint honours the conditions of a `PutObject`, which every guarantee
//! of this crate rests on. One that ignores them answers `200` and overwrites whatever is
//! there, so nothing but trying it out tells it apart from one that found them met.

use super::{
    CONNECT_TIMEOUT, DELETE_PROBE_PREFIX, S3Backend, WRONG_ETAG, is_not_found, is_precondition_failed, raw_status,
    status_is_permanent, tag_if,
};
use crate::backend::{is_permanent, permanent};
use anyhow::{Context, Result};
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::primitives::ByteStream;
use std::sync::OnceLock;
use std::time::Duration;

const BODY: &[u8] = b"s3db conditional write probe";

/// How often one question is sent while the endpoint puts off the answer.
const MAX_ASKS: u32 = 3;

/// R2 takes one write per second to the same key, and the probe needs several to its own.
/// Left to a retry from above, which starts over with a new key, it would never get past
/// the second one.
const PAUSE: Duration = Duration::from_millis(1100);

/// For the whole removal of a probe object, so that an endpoint that stopped answering
/// doesn't hold the write that is about to fail for much longer.
const REMOVAL_TIMEOUT: Duration = Duration::from_secs(10);

/// What an endpoint does with the conditions, once a probe has told.
#[derive(Debug, Clone, Copy)]
enum Verdict {
    Honours,
    Ignores(Condition),
}

#[derive(Debug, Clone, Copy)]
enum Condition {
    Absent,
    WrongEtag,
}

impl std::fmt::Display for Condition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Condition::Absent => "If-None-Match",
            Condition::WrongEtag => "If-Match",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Answer {
    Stored,
    TurnedDown,
}

#[derive(Debug, Default)]
pub(super) struct ConditionalPut {
    verdict: OnceLock<Verdict>,
    probing: tokio::sync::Mutex<()>,
}

impl S3Backend {
    /// Call it before every conditional write.
    ///
    /// # Errors
    ///
    /// A permanent one if the endpoint ignores a condition. Also when that can't be told,
    /// which isn't remembered: the next write asks again.
    pub(super) async fn ensure_conditional_put(&self) -> Result<()> {
        let state = &self.conditional_put;
        if state.verdict.get().is_none() {
            // Whoever comes during a probe waits for that one only. If it fails they ask
            // side by side: one after another, their timeouts would add up while the
            // endpoint is down.
            let _first = match state.probing.try_lock() {
                Ok(first) => Some(first),
                Err(_) => {
                    drop(state.probing.lock().await);
                    None
                }
            };
            if state.verdict.get().is_none() {
                let verdict = self.probe_conditional_put().await.context(
                    "couldn't check that this S3 endpoint honours conditional writes, so nothing was written \
                     (the credentials need write and delete access to .conf/s3-delete-probe/)",
                )?;
                if state.verdict.set(verdict).is_ok()
                    && let Verdict::Ignores(condition) = verdict
                {
                    tracing::error!(
                        target: "s3db::s3",
                        header = %condition,
                        "this S3 endpoint ignores the conditions of a PUT, so every conditional write is refused"
                    );
                }
            }
        }
        match state.verdict.get() {
            // Not marked as a write the store can never hold: what is queued in a spool is
            // still owed once the server is upgraded or replaced.
            Some(Verdict::Ignores(condition)) => Err(permanent(anyhow::anyhow!(
                "this S3 endpoint doesn't honour conditional writes: it ignores {condition} on PUT, so a write could \
                 silently replace somebody else's. Nothing was written. s3db needs a server that supports \
                 If-None-Match and If-Match on PutObject"
            ))),
            Some(Verdict::Honours) => Ok(()),
            None => Err(anyhow::anyhow!("the check for conditional writes left no answer")),
        }
    }

    async fn probe_conditional_put(&self) -> Result<Verdict> {
        let mut id = [0u8; 16];
        getrandom::fill(&mut id).context("generating a probe id")?;
        let key = format!("{DELETE_PROBE_PREFIX}/put-{:032x}", u128::from_be_bytes(id));
        // Conditional as well: a bucket policy can deny every other write. Turned down, it
        // met itself, sent again by a proxy, and the object is there all the same.
        let created = self.ask(&key, Condition::Absent).await;
        if let Err(error) = &created
            && is_permanent(error)
        {
            return created.map(|_| Verdict::Honours);
        }
        let verdict = match created {
            Ok(_) => self.verdict_on(&key).await,
            Err(error) => Err(error),
        };
        // Also after an error, which may come from a write that did land.
        self.remove_probe(&key).await;
        verdict
    }

    /// With an object at `key`, which nobody else writes.
    async fn verdict_on(&self, key: &str) -> Result<Verdict> {
        // Twice, as the answer is kept: were the object removed by whoever cleans the
        // prefix up, the first of these would rightly be stored.
        if self.ask(key, Condition::Absent).await? == Answer::Stored
            && self.ask(key, Condition::Absent).await? == Answer::Stored
        {
            return Ok(Verdict::Ignores(Condition::Absent));
        }
        Ok(match self.ask(key, Condition::WrongEtag).await? {
            Answer::Stored => Verdict::Ignores(Condition::WrongEtag),
            Answer::TurnedDown => Verdict::Honours,
        })
    }

    async fn ask(&self, key: &str, condition: Condition) -> Result<Answer> {
        let mut asks = 1;
        loop {
            let put = self.client.put_object().bucket(&self.bucket).key(key);
            let put = match condition {
                Condition::Absent => put.if_none_match("*"),
                Condition::WrongEtag => put.if_match(WRONG_ETAG),
            };
            let put = put
                .body(ByteStream::from_static(BODY))
                .customize()
                .config_override(Self::conditional_call(BODY.len() as u64));
            let err = match put.send().await {
                Ok(_) => return Ok(Answer::Stored),
                Err(err) => err,
            };
            let status = raw_status(&err);
            if status == Some(412) {
                return Ok(Answer::TurnedDown);
            }
            // AWS answers a 409 while another request for the key is under way, and some
            // endpoints whenever the condition fails. Nobody else uses this key, so one that
            // stays is of the second kind.
            let is_conflict = is_precondition_failed(&err);
            if (is_conflict || status == Some(429)) && asks < MAX_ASKS {
                asks += 1;
                tokio::time::sleep(PAUSE).await;
                continue;
            }
            if is_conflict {
                return Ok(Answer::TurnedDown);
            }
            if matches!(condition, Condition::WrongEtag) && is_not_found(&err) {
                crate::error::fail!(Unconfirmed, "{key} was gone right after it was written to S3");
            }
            let is_final = status_is_permanent(&err);
            return tag_if(
                is_final,
                Err(err).with_context(|| format!("couldn't write {key} to S3")),
            );
        }
    }

    /// Best-effort: one left behind is harmless, and safe to delete.
    async fn remove_probe(&self, key: &str) {
        let limits = TimeoutConfig::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .operation_attempt_timeout(REMOVAL_TIMEOUT)
            .operation_timeout(REMOVAL_TIMEOUT)
            .build();
        let delete = self.client.delete_object().bucket(&self.bucket).key(key).customize();
        let limited = delete.config_override(aws_sdk_s3::Config::builder().timeout_config(limits));
        if let Err(err) = limited.send().await
            && !is_not_found(&err)
        {
            tracing::warn!(target: "s3db::s3", key = %crate::redact::key(key), cause = %crate::redact::cause(&err), "couldn't delete a probe object, which is safe to delete by hand");
        }
    }
}
