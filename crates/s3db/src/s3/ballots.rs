//! Writing to a server that takes all the conditional writes of the same moment, as MEGA S4 does, with
//! `experimental_arbitration = "ballots"`.
//!
//! No condition is sent. Each key is a few objects under `.s3db-ballots/` whose names are never used twice, and which one
//! counts is told by a listing of them: whoever wants to write first leaves a claim under a *ballot* of its own, higher
//! than all there are, and only goes on if nobody has taken a higher one by then. It is Paxos over a shared disk. The
//! protocol, why it is safe and where it isn't are in `docs/s3db-slot-arbitration.md`.
//!
//! **Everything rests on a listing showing what was stored before it was asked for.** MEGA was measured to, and doesn't
//! say so in its documentation. If one listing doesn't, a confirmed write is lost without a sign.
//!
//! Requests without others about, after the first write of a backend, which takes about 40 more:
//!
//! | | |
//! |---|---|
//! | read | 1 listing and 1 `GET`, or only the listing if the key is absent |
//! | create | 3 listings and 2 `PUT` |
//! | replace | the same and 1 batch delete |
//! | delete | 3 listings, 2 `PUT` and 2 batch deletes |
//! | a conflict that is there already | 1 listing |
//! | delete many | for each key 3 listings and 2 `PUT`, and for every 100 of them 2 batch deletes |
//! | list | 1 listing for every 499 keys |
//! | upload a file | what a create or a replace takes, with a copy as one of the `PUT`, and 1 `PUT`, 1 `HEAD` and 1 batch delete |
//! | download to a file or a writer | as a read |
//! | sweep | 1 listing for every 1000 objects, and what a delete takes for each key that somebody left halfway |
//! | before forgetting a data key | the same, also for the keys that somebody is about to write |

mod batch;
mod deciding;
mod listing;
mod mode;
mod names;
mod objects;
mod probe;
mod requests;
#[cfg(feature = "streaming")]
mod streams;
mod sweep;

use super::probing::Probing;
use super::{MAX_SINGLE_PUT_BYTES, S3Backend, ensure_listable, expected_etag};
use crate::backend::{
    Cas, DeleteOutcome, contended, is_contended, is_permanent, is_undecided, report_contended_delete,
    report_transient_delete, unsent_after,
};
use crate::error::{fail, is_corrupt};
use anyhow::Result;
use bytes::Bytes;
use deciding::{Answer, Expected, Goal, New};
use names::Key;
use objects::Content;
use probe::Verdict;
use requests::Range;
use std::sync::OnceLock;

/// How often a read begins again because what it had found was replaced, and removed, before it got there.
const MAX_LOOKS: usize = 8;

/// What a backend remembers of its bucket and its endpoint.
#[derive(Debug, Default)]
pub(super) struct Ballots {
    /// Once the bucket is known to be written like this.
    is_marked: OnceLock<()>,
    verdict: OnceLock<Verdict>,
    /// Once both are as they have to be.
    is_ready: OnceLock<()>,
    probing: Probing,
}

/// Whether nothing was done, and doing it again would end the same.
fn is_turned_down(error: &anyhow::Error) -> bool {
    is_permanent(error) || is_corrupt(error)
}

/// For the error of a conditional change that isn't [`is_undecided`], after which nothing of it was written nor will be:
/// whoever sends it again needn't look for what came of this one, nor take for it what somebody else did.
fn marked_unsent(error: anyhow::Error) -> anyhow::Error {
    match is_turned_down(&error) {
        true => error,
        false => unsent_after(&error),
    }
}

/// That another attempt at the delete of `name` may work.
fn report_delete(name: &str, is_contended: bool) {
    match is_contended {
        true => report_contended_delete(name),
        false => report_transient_delete(name),
    }
}

/// For a read that found another value each time, and never got to it.
fn always_replaced(key: &Key) -> anyhow::Error {
    contended(format!("{key} was replaced each time it was about to be read"))
}

/// Of a delete that only its outcome tells of.
fn note_failed_delete(name: &str, key: &Key, error: &anyhow::Error) {
    // To delete again what may be deleted already could take what somebody has written since.
    if !is_turned_down(error) && !is_undecided(error) {
        report_delete(name, is_contended(error));
    }
    tracing::warn!(target: "s3db::s3", %key, cause = %crate::redact::cause(error.as_ref()), "couldn't delete object from S3");
}

impl S3Backend {
    /// The last value of `key`, made firm if it wasn't.
    async fn find(&self, key: &Key) -> Result<Option<Content>> {
        match self.decide(key, &Goal::Read).await? {
            Answer::Found(found) => Ok(found),
            Answer::Written | Answer::Conflict => fail!(Other, "{key}: a read ended as a write"),
        }
    }

    pub(super) async fn get_by_ballots(&self, state: &Ballots, name: &str) -> Result<(Vec<u8>, Option<String>)> {
        let key = Key::new(name)?;
        self.ensure_bucket_of_ballots(state).await?;
        if crate::backend::is_before_forgetting() {
            self.close_all().await?;
        }
        let limit = crate::backend::get_limit(self.max_get_bytes);
        for _ in 0..MAX_LOOKS {
            match self.find(&key).await? {
                Some(content) => {
                    if let Some((body, etag)) = self.fetch(&key, &content, limit).await? {
                        self.notice_late(&key).await?;
                        return Ok((body, Some(etag)));
                    }
                }
                None if self.stays_absent(&key).await? => {
                    if crate::backend::is_before_creating() {
                        ensure_listable(name)?;
                    }
                    self.notice_late(&key).await?;
                    return Ok((Vec::new(), None));
                }
                None => {}
            }
        }
        Err(always_replaced(&key))
    }

    pub(super) async fn get_range_by_ballots(
        &self,
        state: &Ballots,
        name: &str,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>> {
        let key = Key::new(name)?;
        self.ensure_bucket_of_ballots(state).await?;
        let range = Range { offset, len };
        for _ in 0..MAX_LOOKS {
            let Some(content) = self.find(&key).await? else {
                return Err(requests::absent(&key));
            };
            if let Some(bytes) = self.fetch_range(&key, &content, &range).await? {
                return Ok(bytes);
            }
        }
        Err(always_replaced(&key))
    }

    /// Whether a read that found nothing at `key` can say so to a removal, which takes that for its end: what somebody is
    /// about to write would bring the key back. So if anybody may be, a deletion goes over it.
    async fn stays_absent(&self, key: &Key) -> Result<bool> {
        if !crate::backend::is_before_removing() {
            return Ok(true);
        }
        let objects = self.list_ballots(key, super::Retries::LeftAbove).await?;
        if objects.view().content().is_some() {
            return Ok(false);
        }
        if !objects.has_open_claim() {
            return Ok(true);
        }
        self.prepare_to_write().await?;
        let goal = Goal::Write {
            expected: Expected::Absent,
            new: New::Nothing,
        };
        Ok(matches!(self.decide(key, &goal).await?, Answer::Written))
    }

    /// Tells a caller that asks for it whether a value may still come over the last one.
    async fn notice_late(&self, key: &Key) -> Result<()> {
        if crate::backend::is_noticing_late() {
            let objects = self.list_ballots(key, super::Retries::LeftAbove).await?;
            if objects.highest_claim() > objects.view().ballot() {
                crate::backend::notice_late();
            }
        }
        Ok(())
    }

    /// # Errors
    ///
    /// An [`undecided`](crate::backend::undecided) one if it may have been written, and after any other it wasn't.
    pub(super) async fn put_by_ballots(&self, name: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let key = Key::new(name)?;
        let expected = match expected_etag {
            Some(etag) => {
                expected_etag::ensure_one_version(name, etag)?;
                Expected::Version(etag)
            }
            None => {
                ensure_listable(name)?;
                Expected::Absent
            }
        };
        // Names have no room for a size that no request can store.
        if body.len() as u64 > MAX_SINGLE_PUT_BYTES {
            return Err(crate::backend::refused(anyhow::anyhow!(
                "{key}: its value is {} bytes, and one upload to S3 takes at most 5 GiB",
                body.len()
            )));
        }
        let body = Bytes::from(body);
        let goal = Goal::Write {
            expected,
            new: New::Body(body.clone()),
        };
        let written = self.change(&key, &goal).await;
        written.map_err(|error| {
            if is_undecided(&error) {
                crate::doubt::notice_doubt(body.to_vec());
                return error;
            }
            marked_unsent(error)
        })
    }

    /// # Errors
    ///
    /// As [`Self::put_by_ballots`].
    pub(super) async fn delete_cas_by_ballots(&self, name: &str, expected_etag: &str) -> Result<Cas> {
        let key = Key::new(name)?;
        expected_etag::ensure_one_version(name, expected_etag)?;
        let goal = Goal::Write {
            expected: Expected::Version(expected_etag),
            new: New::Nothing,
        };
        let deleted = self.change(&key, &goal).await;
        deleted.map_err(|error| match is_undecided(&error) {
            true => error,
            false => marked_unsent(error),
        })
    }

    pub(super) async fn delete_by_ballots(&self, name: &str) -> Result<DeleteOutcome> {
        let key = Key::new(name)?;
        self.prepare_to_write().await?;
        let Err(error) = self.decide(&key, &Goal::deletion()).await else {
            return Ok(DeleteOutcome::new(1, 1));
        };
        if is_turned_down(&error) {
            return Err(error);
        }
        note_failed_delete(name, &key, &error);
        Ok(DeleteOutcome::new(1, 0))
    }

    async fn change(&self, key: &Key, goal: &Goal<'_>) -> Result<Cas> {
        self.prepare_to_write().await?;
        match self.decide(key, goal).await? {
            Answer::Written => Ok(Cas::Ok),
            Answer::Conflict => Ok(Cas::Conflict),
            Answer::Found(_) => fail!(Other, "{key}: a write ended as a read"),
        }
    }
}
