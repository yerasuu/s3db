//! Whether this endpoint honours the conditions of a `PutObject`, which every guarantee
//! of this crate rests on. One that ignores them answers `200` and overwrites whatever is
//! there, so nothing but trying it out tells it apart from one that found them met.
//!
//! One write after another isn't enough to tell. A real server (MEGA S4, measured in
//! `docs/measurements-s3.md`) turns down a condition that an earlier write broke, but takes
//! every write that is under way at the same time, all but one of which are lost. So the
//! probe also has several writers meet at one key, for each of the two headers.

use super::content_md5::Etags;
use super::probing::Probing;
use super::{
    CONNECT_TIMEOUT, DELETE_PROBE_PREFIX, S3Backend, WRONG_ETAG, is_damaged_on_its_way, is_not_found,
    is_precondition_failed, is_signed_wrong, raw_status, status_is_permanent, tag_if, twice_if, was_refused_as_damaged,
};
use crate::backend::{is_permanent, permanent};
use crate::pulse::Pulse;
use anyhow::{Context, Result};
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::primitives::ByteStream;
use bytes::Bytes;
use futures::future::join_all;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

const BODY: &[u8] = b"s3db conditional write probe";

/// What a writer of a race stores.
pub(super) fn race_body(writer: usize, round: u32) -> String {
    format!("s3db conditional write probe, writer {writer} of round {round}")
}

/// Whether `body` is what an object of this check holds. As with
/// [`crate::nesting::PROBE_BODY`], those of earlier releases have to stay among them.
pub(crate) fn is_probe_body(body: &[u8]) -> bool {
    let mut races = (0..MAX_ASKS).flat_map(|round| (0..WRITERS).map(move |writer| race_body(writer, round)));
    body == BODY || races.any(|raced| raced.as_bytes() == body)
}

/// Writers that meet at one key. Two are enough where it was measured, 40 rounds out of 40
/// for each header, but only if they do overlap. With four, one that is held up on its way
/// still leaves three pairs, and as they go at once they take no longer than two.
pub(super) const WRITERS: usize = 4;

/// How often one question is sent while the endpoint puts off the answer, and how many
/// races are held at most to settle one header.
const MAX_ASKS: u32 = 3;

/// R2 takes one write per second to the same key, and the probe needs several to its own.
/// Left to a retry from above, which starts over with a new key, it would never get past
/// the second one.
pub(super) const PAUSE: Duration = Duration::from_millis(1100);

/// For the whole removal of a probe object, so that an endpoint that stopped answering
/// doesn't hold the write that is about to fail for much longer.
pub(super) const REMOVAL_TIMEOUT: Duration = Duration::from_secs(10);

/// What an endpoint does with the conditions, once a probe has told.
#[derive(Debug, Clone, Copy)]
enum Verdict {
    Honours,
    /// Also for a write that comes after everything else is over.
    Ignores(Header),
    /// Only one write after another: of those under way at once, it takes several.
    Overlaps(Header),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Header {
    IfNoneMatch,
    IfMatch,
}

impl std::fmt::Display for Header {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Header::IfNoneMatch => "If-None-Match",
            Header::IfMatch => "If-Match",
        })
    }
}

enum Answer {
    /// With the etag it was given.
    Stored(Option<String>),
    TurnedDown,
}

/// What came back for one write. None of these leaves open whether it was stored.
enum Reply {
    /// With the etag it was given.
    Stored(Option<String>),
    TurnedDown,
    /// A `409`: the condition failed, or another request for the key is under way.
    Conflict,
    /// A `429`, which says nothing about the condition.
    PutOff(anyhow::Error),
    /// A write of a race that was refused as damaged on its way, or for its signature: nothing was done, and the
    /// condition may not even have been looked at.
    Damaged(anyhow::Error),
}

/// What else is under way for the key of a write.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Company {
    /// Nothing until it is answered, so a refused one can go again.
    Alone,
    /// The other writers of a race. Sent again it would come after them, and what it got then would pass for what a
    /// server does with writes that overlap.
    Racing,
}

/// How a race for one key went.
enum Race {
    /// More than one writer was told that its write is the one stored.
    Overlapped,
    /// One was, and another was turned down for it.
    Settled,
    /// The rest were only put off or damaged, or nobody won.
    Unclear {
        /// The winner's etag, if any did.
        winner: Option<Option<String>>,
        damaged: Option<anyhow::Error>,
    },
}

#[derive(Debug, Default)]
pub(super) struct ConditionalPut {
    verdict: OnceLock<Verdict>,
    probing: Probing,
    /// Seen in the answers to the writes of the probe.
    pub(super) etags: Etags,
}

impl ConditionalPut {
    /// Without finding it out.
    pub(super) fn is_known_to_honour(&self) -> bool {
        matches!(self.verdict.get(), Some(Verdict::Honours))
    }
}

impl S3Backend {
    /// Call it before every conditional write.
    ///
    /// # Errors
    ///
    /// A permanent one if the endpoint ignores a condition, or takes several simultaneous
    /// writes under the same one. Also when that can't be told, which isn't remembered: the
    /// next write asks again.
    pub(super) async fn ensure_conditional_put(&self) -> Result<()> {
        let state = &self.conditional_put;
        if state.verdict.get().is_none() {
            let pulse = Pulse::new();
            pulse.follow(self.find_out_conditional_put(&pulse)).await?;
        }
        match state.verdict.get() {
            // Not marked as a write the store can never hold: what is queued in a spool is
            // still owed once the server is upgraded or replaced.
            Some(Verdict::Ignores(header)) => Err(permanent(anyhow::anyhow!(
                "this S3 endpoint doesn't honour conditional writes: it ignores {header} on PUT, so a write could \
                 silently replace somebody else's. Nothing was written. s3db needs a server that supports \
                 If-None-Match and If-Match on PutObject"
            ))),
            Some(Verdict::Overlaps(header)) => Err(permanent(anyhow::anyhow!(
                "this S3 endpoint doesn't honour conditional writes made at the same time: it accepts several PUTs \
                 with the same {header} for one key and keeps one, so the others would be silently lost. Nothing was \
                 written. s3db needs a server that checks If-None-Match and If-Match on PutObject atomically"
            ))),
            Some(Verdict::Honours) => Ok(()),
            None => Err(anyhow::anyhow!("the check for conditional writes left no answer")),
        }
    }

    /// Leaves the verdict where it is remembered. For the call that `pulse` follows.
    async fn find_out_conditional_put(&self, pulse: &Arc<Pulse>) -> Result<()> {
        let state = &self.conditional_put;
        let _first = state.probing.turn(pulse).await;
        if state.verdict.get().is_some() {
            return Ok(());
        }
        self.ensure_plain_bucket().await?;
        let verdict = self.probe_conditional_put().await.context(
            "couldn't check that this S3 endpoint honours conditional writes, so nothing was written \
             (the credentials need write and delete access to .conf/s3-delete-probe/)",
        )?;
        if state.verdict.set(verdict).is_ok() {
            match verdict {
                Verdict::Honours => {}
                Verdict::Ignores(header) => tracing::error!(
                    target: "s3db::s3",
                    %header,
                    "this S3 endpoint ignores the conditions of a PUT, so every conditional write is refused"
                ),
                Verdict::Overlaps(header) => tracing::error!(
                    target: "s3db::s3",
                    %header,
                    "this S3 endpoint accepts several simultaneous PUTs under one condition, so every \
                     conditional write is refused"
                ),
            }
        }
        Ok(())
    }

    async fn probe_conditional_put(&self) -> Result<Verdict> {
        let key = probe_key()?;
        // Conditional as well: a bucket policy can deny every other write. Turned down, it
        // met itself, sent again by a proxy, and the object is there all the same.
        let created = self.ask(&key, None).await;
        if let Err(error) = &created
            && is_permanent(error)
        {
            return created.map(|_| Verdict::Honours);
        }
        let mut keys = vec![key.clone()];
        let verdict = match created {
            Ok(Answer::Stored(etag)) => self.verdict_on(&key, etag, &mut keys).await,
            Ok(Answer::TurnedDown) => self.verdict_on(&key, None, &mut keys).await,
            Err(error) => Err(error),
        };
        // Also after an error, which may come from a write that did land.
        join_all(keys.iter().map(|key| self.remove_probe(key))).await;
        verdict
    }

    /// With an object at `key`, stored with `etag`, which nobody else writes. The keys of
    /// any other it writes are added to `keys`.
    async fn verdict_on(&self, key: &str, etag: Option<String>, keys: &mut Vec<String>) -> Result<Verdict> {
        // Twice, as the answer is kept: were the object removed by whoever cleans the
        // prefix up, the first of these would rightly be stored.
        let etag = match self.ask(key, None).await? {
            Answer::TurnedDown => etag,
            Answer::Stored(etag) => match self.ask(key, None).await? {
                Answer::TurnedDown => etag,
                Answer::Stored(_) => return Ok(Verdict::Ignores(Header::IfNoneMatch)),
            },
        };
        if let Answer::Stored(_) = self.ask(key, Some(WRONG_ETAG)).await? {
            return Ok(Verdict::Ignores(Header::IfMatch));
        }
        // What a read gives comes first, as that is what the rest of the crate goes by.
        let etag = self.connect_writers(key).await.or(etag);
        if self.creates_overlap(keys).await? {
            return Ok(Verdict::Overlaps(Header::IfNoneMatch));
        }
        if self.replacements_overlap(key, etag).await? {
            return Ok(Verdict::Overlaps(Header::IfMatch));
        }
        Ok(Verdict::Honours)
    }

    /// Leaves a connection open for each writer. The writers of a race would otherwise share
    /// out the one there is and those still to be opened, and the first could be done before
    /// the others are even sent, which any server passes.
    ///
    /// Returns the etag of `key`, if the credentials can read it. They may not: only write
    /// and delete access to these keys is asked for.
    pub(super) async fn connect_writers(&self, key: &str) -> Option<String> {
        let looks = (0..WRITERS).map(|_| {
            let head = self.client().head_object().bucket(&self.bucket).key(key).customize();
            head.config_override(Self::conditional_call(0)).send()
        });
        let found = join_all(looks).await;
        found.into_iter().flatten().find_map(|object| object.e_tag)
    }

    async fn creates_overlap(&self, keys: &mut Vec<String>) -> Result<bool> {
        let (mut has_overlapped, mut has_winner, mut last_damaged) = (false, false, None);
        for round in 0..MAX_ASKS {
            // Its own, as only an absent one can be raced for.
            let key = probe_key()?;
            keys.push(key.clone());
            match self.race(&key, None, round).await? {
                // Whoever cleans the prefix up could have removed the first one stored
                // before the second came, but not twice.
                Race::Overlapped if has_overlapped => return Ok(true),
                Race::Overlapped => has_overlapped = true,
                Race::Settled if !has_overlapped => return Ok(false),
                Race::Settled => {}
                Race::Unclear { winner, damaged } => {
                    has_winner |= winner.is_some();
                    last_damaged = damaged.or(last_damaged);
                    pause_before(round + 1).await;
                }
            }
        }
        if has_overlapped {
            crate::error::fail!(
                Unconfirmed,
                "S3 accepted several simultaneous creations of one key, but not every time"
            );
        }
        no_overlap_seen(has_winner, last_damaged)
    }

    async fn replacements_overlap(&self, key: &str, etag: Option<String>) -> Result<bool> {
        let (mut etag, mut has_winner, mut last_damaged) = (etag, false, None);
        for round in 0..MAX_ASKS {
            let Some(current) = &etag else {
                crate::error::fail!(Unconfirmed, "S3 didn't tell the etag of {key}");
            };
            match self.race(key, Some(current), round).await? {
                Race::Overlapped => return Ok(true),
                Race::Settled => return Ok(false),
                Race::Unclear { winner, damaged } => {
                    last_damaged = damaged.or(last_damaged);
                    if let Some(stored) = winner {
                        has_winner = true;
                        etag = stored;
                    }
                    pause_before(round + 1).await;
                }
            }
        }
        no_overlap_seen(has_winner, last_damaged)
    }

    /// Several writes to `key` at once, under a condition that only the first one meets.
    ///
    /// # Errors
    ///
    /// If a write got no answer: it may have been stored too. Not if two others were, which
    /// is enough to tell.
    async fn race(&self, key: &str, expected: Option<&str>, round: u32) -> Result<Race> {
        let writes = (0..WRITERS).map(|writer| {
            // Never what is there already: an etag can be the digest of the body, and a write
            // that leaves it as it was doesn't break the condition of the others.
            self.send(key, race_body(writer, round).into_bytes(), expected, Company::Racing)
        });
        let (mut winners, mut turned_down, mut damaged, mut failure) = (Vec::new(), 0, None, None);
        for reply in join_all(writes).await {
            match reply {
                Ok(Reply::Stored(etag)) => winners.push(etag),
                Ok(Reply::TurnedDown | Reply::Conflict) => turned_down += 1,
                Ok(Reply::PutOff(_)) => {}
                Ok(Reply::Damaged(error)) => damaged = Some(error),
                Err(error) => failure = failure.or(Some(error)),
            }
        }
        if winners.len() > 1 {
            return Ok(Race::Overlapped);
        }
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(match winners.pop() {
            Some(_) if turned_down > 0 => Race::Settled,
            winner => Race::Unclear { winner, damaged },
        })
    }

    /// Sends one write that nothing else overlaps until it is answered.
    async fn ask(&self, key: &str, expected: Option<&str>) -> Result<Answer> {
        for _ in 1..MAX_ASKS {
            match self.send(key, BODY.to_vec(), expected, Company::Alone).await? {
                Reply::Stored(etag) => return Ok(Answer::Stored(etag)),
                Reply::TurnedDown => return Ok(Answer::TurnedDown),
                Reply::Conflict | Reply::PutOff(_) => tokio::time::sleep(PAUSE).await,
                Reply::Damaged(error) => return Err(error),
            }
        }
        match self.send(key, BODY.to_vec(), expected, Company::Alone).await? {
            Reply::Stored(etag) => Ok(Answer::Stored(etag)),
            // AWS answers a 409 while another request for the key is under way, and some
            // endpoints whenever the condition fails. Nobody else uses this key, so one that
            // stays is of the second kind.
            Reply::TurnedDown | Reply::Conflict => Ok(Answer::TurnedDown),
            Reply::PutOff(error) | Reply::Damaged(error) => Err(error),
        }
    }

    /// Writes `key` if its etag is `expected`, or if it is absent. Refused as damaged it is sent once more if it is
    /// [alone](Company::Alone).
    async fn send(&self, key: &str, body: Vec<u8>, expected: Option<&str>, company: Company) -> Result<Reply> {
        let body = Bytes::from(body);
        let send = || {
            let put = self.client().put_object().bucket(&self.bucket).key(key);
            let put = match expected {
                None => put.if_none_match("*"),
                Some(etag) => put.if_match(etag),
            };
            let config = Self::conditional_call(body.len() as u64);
            let put = put.body(ByteStream::from(body.clone()));
            put.customize().config_override(config).send()
        };
        let answer = match company {
            Company::Alone => twice_if(was_refused_as_damaged, send).await,
            Company::Racing => send().await,
        };
        let err = match answer {
            Ok(stored) => {
                self.conditional_put.etags.note(&stored, &body);
                return Ok(Reply::Stored(stored.e_tag));
            }
            Err(err) => err,
        };
        let status = raw_status(&err);
        if is_precondition_failed(&err) {
            return Ok(match status {
                Some(412) => Reply::TurnedDown,
                _ => Reply::Conflict,
            });
        }
        if expected.is_some() && is_not_found(&err) {
            crate::error::fail!(Unconfirmed, "{key} was gone right after it was written to S3");
        }
        // Not final for a racing one: whether it is the credential, a write that is alone tells.
        let is_refused = company == Company::Racing && (is_damaged_on_its_way(&err) || is_signed_wrong(&err));
        let is_final = !is_refused && status_is_permanent(&err);
        let error = anyhow::Error::new(err).context(format!("couldn't write {key} to S3"));
        if is_refused {
            return Ok(Reply::Damaged(error));
        }
        if status == Some(429) {
            return Ok(Reply::PutOff(error));
        }
        tag_if(is_final, Err(error))
    }

    /// Best-effort: one left behind is harmless, and safe to delete.
    pub(super) async fn remove_probe(&self, key: &str) {
        let limits = TimeoutConfig::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .operation_attempt_timeout(REMOVAL_TIMEOUT)
            .operation_timeout(REMOVAL_TIMEOUT)
            .build();
        let delete = self.client().delete_object().bucket(&self.bucket).key(key).customize();
        let limited = delete.config_override(aws_sdk_s3::Config::builder().timeout_config(limits));
        if let Err(err) = limited.send().await
            && !is_not_found(&err)
        {
            tracing::warn!(target: "s3db::s3", key = %crate::redact::key(key), cause = %crate::redact::cause(&err), "couldn't delete a probe object, which is safe to delete by hand");
        }
    }
}

fn probe_key() -> Result<String> {
    let mut id = [0u8; 16];
    getrandom::fill(&mut id).context("generating a probe id")?;
    Ok(format!("{DELETE_PROBE_PREFIX}/put-{:032x}", u128::from_be_bytes(id)))
}

async fn pause_before(round: u32) {
    if round < MAX_ASKS {
        tokio::time::sleep(PAUSE).await;
    }
}

/// What races that were never settled say. R2 may answer every loser with a `429`, as it
/// takes one write per second to a key: none of them is stored, so that is no overlap.
/// Without a winner nothing has been tried out, and neither has it if writes were damaged: those never competed.
fn no_overlap_seen(has_winner: bool, damaged: Option<anyhow::Error>) -> Result<bool> {
    if let Some(error) = damaged {
        return Err(error);
    }
    if !has_winner {
        crate::error::fail!(
            Unconfirmed,
            "S3 accepted none of several simultaneous writes to one key"
        );
    }
    Ok(false)
}
