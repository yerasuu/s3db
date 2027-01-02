//! Whether this endpoint honours `If-Match` on a `DELETE`, also while the object is being
//! replaced.
//!
//! One that compares the etag when the request arrives, and not again when it removes the
//! object, turns down every stale delete that comes after the write that made it so. One that
//! overlaps that write takes the new version with it, after its writer was told that it is
//! stored. So deletes and writes are also held against each other under the same etag: whichever
//! comes first makes the condition of the other fail, and a server that takes one of each is
//! wrong whatever the order. It is then used as one without conditional deletes.

use super::conditional_put::{PAUSE, WRITERS};
use super::probing::Probing;
use super::{
    DELETE_PROBE_PREFIX, S3Backend, WRONG_ETAG, is_damaged_on_its_way, is_not_found, is_signed_wrong, raw_status,
    status_is_permanent, tag_if, twice_if, was_refused_as_damaged,
};
use crate::backend::is_permanent;
use crate::pulse::Pulse;
use anyhow::{Context, Result};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use futures::future::join_all;
use std::sync::{Arc, OnceLock};

const BODY: &[u8] = b"s3db conditional delete probe";

/// What a writer of a race stores. Never what is there already: where an etag is the digest of
/// the body, the version would stay the same and both a write and a delete of it would be right.
fn race_body(racer: usize, round: usize) -> String {
    format!("s3db conditional delete probe, writer {racer} of round {round}")
}

/// Whether `body` is what an object of this check holds. As with
/// [`crate::nesting::PROBE_BODY`], those of earlier releases have to stay among them.
pub(crate) fn is_probe_body(body: &[u8]) -> bool {
    let mut races = (0..MAX_RACES).flat_map(|round| (0..WRITERS).map(move |racer| race_body(racer, round)));
    body == BODY || races.any(|raced| raced.as_bytes() == body)
}

/// Races that have to go well. A delete and a write don't take a server the same time, so which
/// one is sent first can decide whether they overlap: each kind is, once.
const RACES: usize = 2;

/// How many are held at most, as some may show nothing.
const MAX_RACES: usize = 4;

/// What an endpoint does with the condition, once a probe has told.
#[derive(Debug, Clone, Copy)]
pub(super) enum Verdict {
    Honours,
    /// Also when nothing else is under way, or it has no such delete.
    Ignores,
    /// Only when nothing else is under way.
    Overlaps,
}

/// What came back for one request of a race. None of these leaves open whether it was
/// carried out.
enum Reply {
    Done,
    TurnedDown,
    /// A `429`, which says nothing about the condition.
    PutOff,
    /// A `403`. S3 gives it for a `404` to credentials that can't list the key, so the loser of
    /// a race can get one. Or the answer to a write that was damaged on its way: nothing was done, and the condition may
    /// not even have been looked at.
    Denied(anyhow::Error),
}

#[derive(Default)]
struct Tally {
    done: usize,
    turned_down: usize,
}

/// How a race for one key went.
enum Race {
    /// A delete and a write of the same version were both carried out.
    Overlapped,
    /// One kind was, and the other was turned down for it.
    Settled,
    Unclear {
        has_winner: bool,
        denied: Option<anyhow::Error>,
    },
}

#[derive(Debug, Default)]
pub(super) struct ConditionalDelete {
    verdict: OnceLock<Verdict>,
    probing: Probing,
}

impl ConditionalDelete {
    /// The verdict, if there is one by now.
    pub(super) fn known(&self) -> Option<Verdict> {
        self.verdict.get().copied()
    }
}

impl S3Backend {
    /// What [`crate::Backend::delete_cas`] can count on here.
    ///
    /// # Errors
    ///
    /// If that can't be told, which isn't remembered: the next delete asks again.
    pub(super) async fn conditional_delete(&self) -> Result<Verdict> {
        let state = &self.conditional_delete;
        if let Some(&known) = state.verdict.get() {
            return Ok(known);
        }
        let pulse = Pulse::new();
        pulse.follow(self.find_out_conditional_delete(&pulse)).await
    }

    /// For the call that `pulse` follows. The verdict is remembered.
    async fn find_out_conditional_delete(&self, pulse: &Arc<Pulse>) -> Result<Verdict> {
        let state = &self.conditional_delete;
        let _first = state.probing.turn(pulse).await;
        if let Some(&known) = state.verdict.get() {
            return Ok(known);
        }
        self.ensure_plain_bucket().await?;
        let verdict = self.probe_conditional_delete().await?;
        if state.verdict.set(verdict).is_ok() {
            match verdict {
                Verdict::Honours => {}
                Verdict::Ignores => tracing::info!(
                    target: "s3db::s3",
                    "this S3 endpoint has no conditional delete, so what is deleted leaves a marker of 20 bytes"
                ),
                Verdict::Overlaps => tracing::warn!(
                    target: "s3db::s3",
                    "this S3 endpoint accepts a DELETE and a PUT of the same version at the same time, so its \
                     conditional delete isn't used and what is deleted leaves a marker of 20 bytes"
                ),
            }
        }
        Ok(verdict)
    }

    async fn probe_conditional_delete(&self) -> Result<Verdict> {
        let mut keys = Vec::new();
        let verdict = self.delete_verdict(&mut keys).await;
        // Also after an error, which may come from a write that did land.
        join_all(keys.iter().map(|key| self.remove_probe(key))).await;
        verdict
    }

    /// The keys of the objects it writes are added to `keys`.
    async fn delete_verdict(&self, keys: &mut Vec<String>) -> Result<Verdict> {
        let (mut key, mut stored) = self.create_delete_probe(keys).await?;
        if !self.refuses_wrong_etag(&key).await? {
            return Ok(Verdict::Ignores);
        }
        let (mut settled, mut has_seen_winner, mut last_denied) = (0, false, None);
        for round in 0..MAX_RACES {
            if round > 0 {
                // Its own, as a delete may have won the one before.
                (key, stored) = self.create_delete_probe(keys).await?;
            }
            // What a read gives comes first, as that is what the rest of the crate goes by.
            let Some(etag) = self.connect_writers(&key).await.or(stored.take()) else {
                crate::error::fail!(Unconfirmed, "S3 didn't tell the etag of {key}");
            };
            match self.race_delete(&key, &etag, round).await? {
                Race::Overlapped => return Ok(Verdict::Overlaps),
                Race::Settled => {
                    settled += 1;
                    if settled == RACES {
                        return Ok(Verdict::Honours);
                    }
                }
                Race::Unclear { has_winner, denied } => {
                    has_seen_winner |= has_winner;
                    last_denied = denied.or(last_denied);
                    if round + 1 < MAX_RACES {
                        tokio::time::sleep(PAUSE).await;
                    }
                }
            }
        }
        if settled > 0 {
            return Ok(Verdict::Honours);
        }
        if let Some(error) = last_denied {
            return Err(error);
        }
        // An endpoint may answer every loser with a `429`. None of them was carried out, so
        // that is no overlap, but without a winner nothing has been tried out.
        if !has_seen_winner {
            crate::error::fail!(
                Unconfirmed,
                "S3 accepted none of several simultaneous deletes and writes of one key"
            );
        }
        Ok(Verdict::Honours)
    }

    /// Returns its key, which nobody else uses, and the etag it was given.
    async fn create_delete_probe(&self, keys: &mut Vec<String>) -> Result<(String, Option<String>)> {
        let mut id = [0u8; 16];
        getrandom::fill(&mut id).context("generating a probe id")?;
        let key = format!("{DELETE_PROBE_PREFIX}/{:032x}", u128::from_be_bytes(id));
        let send = || {
            let put = self.client().put_object().bucket(&self.bucket).key(&key);
            put.body(ByteStream::from_static(BODY)).send()
        };
        let created = twice_if(was_refused_as_damaged, send).await;
        let created = created.or_else(|err| {
            let permanent = status_is_permanent(&err);
            tag_if(
                permanent,
                Err(err).with_context(|| format!("couldn't write {key} to S3")),
            )
        });
        if !created.as_ref().is_err_and(is_permanent) {
            keys.push(key.clone());
        }
        Ok((key, created?.e_tag))
    }

    /// Asks for `key` to be deleted under an etag it doesn't have. Unlike in the conditional
    /// calls proper, the SDK may retry this: only a lost race against itself makes that unsafe,
    /// and here no attempt is meant to delete anything.
    async fn refuses_wrong_etag(&self, key: &str) -> Result<bool> {
        let delete = self.client().delete_object().bucket(&self.bucket).key(key);
        match delete.if_match(WRONG_ETAG).send().await {
            Ok(_) => Ok(false),
            // Only the status that means the etag was compared counts as a yes.
            Err(err) if raw_status(&err) == Some(412) => Ok(true),
            Err(err) if raw_status(&err) == Some(501) => Ok(false),
            Err(err) => Err(probe_error(key, err)),
        }
    }

    /// Deletes and writes of `key` at once, all of them only if its etag is still `etag`.
    ///
    /// None is sent again if it is refused for its signature or as damaged, as it would come after the others: what it got
    /// then would pass for what a server does with those that overlap. There are more races for that.
    ///
    /// # Errors
    ///
    /// If one got no answer: it may have been carried out too. Not if one of each kind was
    /// anyway, which is enough to tell.
    async fn race_delete(&self, key: &str, etag: &str, round: usize) -> Result<Race> {
        let is_delete = |racer: usize| (racer + round).is_multiple_of(2);
        let requests = (0..WRITERS).map(|racer| async move {
            if is_delete(racer) {
                let delete = self.client().delete_object().bucket(&self.bucket).key(key);
                let delete = delete.if_match(etag).customize();
                let sent = delete.config_override(Self::conditional_call(0)).send().await;
                return reply(key, sent);
            }
            let body = race_body(racer, round).into_bytes();
            let limits = Self::conditional_call(body.len() as u64);
            let put = self.client().put_object().bucket(&self.bucket).key(key);
            let put = put.if_match(etag).body(ByteStream::from(body)).customize();
            write_reply(key, put.config_override(limits).send().await)
        });
        let (mut deletes, mut writes) = (Tally::default(), Tally::default());
        let (mut denied, mut failure) = (None, None);
        for (racer, reply) in join_all(requests).await.into_iter().enumerate() {
            let tally = if is_delete(racer) { &mut deletes } else { &mut writes };
            match reply {
                Ok(Reply::Done) => tally.done += 1,
                Ok(Reply::TurnedDown) => tally.turned_down += 1,
                Ok(Reply::PutOff) => {}
                Ok(Reply::Denied(error)) => denied = Some(error),
                Err(error) => failure = failure.or(Some(error)),
            }
        }
        if deletes.done > 0 && writes.done > 0 {
            return Ok(Race::Overlapped);
        }
        if let Some(error) = failure {
            return Err(error);
        }
        if (deletes.done > 0 && writes.turned_down > 0) || (writes.done > 0 && deletes.turned_down > 0) {
            return Ok(Race::Settled);
        }
        Ok(Race::Unclear {
            has_winner: deletes.done + writes.done > 0,
            denied,
        })
    }
}

/// [`reply`] to a write of a race. Refused for its signature, which some stores say of a body damaged on its way, it
/// isn't final: whether it is the credential, the write that creates an object, which is alone, tells.
fn write_reply<T, E>(key: &str, sent: Result<T, SdkError<E, HttpResponse>>) -> Result<Reply>
where
    E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    match sent {
        Err(err) if is_signed_wrong(&err) => Ok(Reply::Denied(anyhow::Error::new(err).context(probe_context(key)))),
        sent => reply(key, sent),
    }
}

fn reply<T, E>(key: &str, sent: Result<T, SdkError<E, HttpResponse>>) -> Result<Reply>
where
    E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    let err = match sent {
        Ok(_) => return Ok(Reply::Done),
        Err(err) => err,
    };
    match raw_status(&err) {
        _ if is_damaged_on_its_way(&err) => Ok(Reply::Denied(probe_error(key, err))),
        // Any `409`: its other codes are also about a request for the key being under way, and
        // no server carries out what it answers with one.
        Some(409 | 412) => Ok(Reply::TurnedDown),
        // A delete got there first.
        _ if is_not_found(&err) => Ok(Reply::TurnedDown),
        Some(429) => Ok(Reply::PutOff),
        Some(403) => Ok(Reply::Denied(probe_error(key, err))),
        _ => Err(probe_error(key, err)),
    }
}

fn probe_context(key: &str) -> String {
    format!("couldn't check for conditional deletes with {key}")
}

fn probe_error<E>(key: &str, err: SdkError<E, HttpResponse>) -> anyhow::Error
where
    E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    let is_final = status_is_permanent(&err);
    let error = anyhow::Error::new(err).context(probe_context(key));
    if is_final {
        crate::backend::permanent(error)
    } else {
        error
    }
}
