//! Destroying a database, section 9.1 of `docs/s3db-commit-log.md`. The order is what makes it safe:
//!
//! 1. A fence takes the position after the last record. No handle can commit past it, so nothing
//!    that is confirmed from then on can be lost.
//! 2. `FORMAT` says that the database is destroyed. Nobody opens it from here on, and only now is
//!    anything deleted.
//! 3. The checkpoints and the objects with rows go, and then the records: each leaves a remnant, or
//!    nothing at all, and then `FORMAT` goes too, last.
//!
//! Each step finds what an earlier call did, so whoever dies halfway is followed by another call.

use super::bin::Id;
use super::blocks::Blocks;
use super::checkpoint::PAGE_KEYS;
use super::format::{Destroyed, FIRST_LSN, Stored};
use super::forms::root_of_data;
use super::keys::Root;
use super::log::Log;
use super::patience::{MAX_TURNS, answered, gave_up, insist, is_definitive, pause};
use super::record::{Fence, Opened, is_remnant};
use super::state::Shared;
use super::trim::Past;
use crate::backend::{Backend, Cas, never_deleted};
use crate::cipher::Cipher;
use crate::error::{ErrorKind, check, fail};
use crate::nesting::{is_witness, list_whole};
use crate::payload::delete_unchanged;
use anyhow::{Context, Result};
use std::fmt;
use std::ops::RangeInclusive;
use std::str::FromStr;
use std::sync::Arc;

/// How many times a directory is listed before the store is taken for one that hides what is there.
const MAX_LOOKS: u32 = 4;

/// Which database one is, whatever its root: a random number that it got when it was created.
/// [`Database::id`](super::Database::id) and [`Database::id_at`](super::Database::id_at) tell it.
///
/// It is shown as 32 hexadecimal digits, and read back from them:
///
/// ```
/// use s3db::db::DatabaseId;
///
/// let id: DatabaseId = "00112233445566778899aabbccddeeff".parse()?;
/// assert_eq!(id.to_string(), "00112233445566778899aabbccddeeff");
/// assert!("app/main".parse::<DatabaseId>().is_err());
/// # Ok::<(), anyhow::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DatabaseId(pub(super) Id);

impl fmt::Display for DatabaseId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.0)
    }
}

impl FromStr for DatabaseId {
    type Err = anyhow::Error;

    /// # Errors
    ///
    /// [`ErrorKind::InvalidInput`] if it isn't 32 hexadecimal digits.
    fn from_str(text: &str) -> Result<Self> {
        // `from_str_radix` would take a sign as well.
        let is_id = text.len() == 32 && text.bytes().all(|byte| byte.is_ascii_hexdigit());
        match u128::from_str_radix(text, 16) {
            Ok(id) if is_id => Ok(DatabaseId(id.to_be_bytes().into())),
            _ => fail!(InvalidInput, "the id of a database is 32 hexadecimal digits"),
        }
    }
}

/// What [`Database::destroy`](super::Database::destroy) leaves where the database was. No rows either
/// way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Remains {
    /// An object of some 200 bytes for each commit there was, and `FORMAT`, for good. They keep every
    /// position of the log taken, so **no handle anywhere can ever commit to it again**, however long
    /// it was stopped. No other database can be created at that root.
    Fence,
    /// Nothing, and the root can be used again. **Only for when no process has the database open any
    /// more, nor will create another one there until this has ended.** A handle that was left open
    /// can take a position that is free by then: its commit ends as `Ok` and is lost, and a
    /// new database at the same root would be damaged by it.
    ///
    /// Where the store has no conditional deletes, as R2 and MinIO, a marker of 20 bytes stays at
    /// `FORMAT`, which this crate takes for no object.
    Nothing,
}

/// What took a position that a fence was meant for.
enum Taken {
    Fence,
    Record,
}

/// A database to be destroyed, or halfway there.
pub(super) struct Demolition(Log);

impl Demolition {
    pub(super) fn new(
        backend: Arc<dyn Backend>,
        cipher: Arc<Cipher>,
        root: Root,
        DatabaseId(database): DatabaseId,
    ) -> Self {
        Demolition(Log {
            backend,
            cipher,
            root,
            database,
            // Nothing is applied to it: a database that is too damaged to be read can go as well.
            state: Arc::new(Shared::new(1, 1)),
            past: Past::default(),
            blocks: Blocks::default(),
        })
    }

    pub(super) async fn run(&self, remains: Remains) -> Result<()> {
        let end = match self.0.place().stored().await? {
            None => return Err(self.0.place().absence().await?),
            Some((stored, _)) => {
                check!(
                    InvalidInput,
                    stored.database() == self.0.database,
                    "the database at {:?} isn't the one with the id given: nothing was changed",
                    self.0.root.as_str()
                );
                match stored {
                    Stored::Destroyed(Destroyed { end, .. }) => end,
                    Stored::Live(_) => {
                        self.refuse_hidden().await?;
                        let fences = self.fence().await?;
                        match self.mark(*fences.end()).await? {
                            Some(end) => end,
                            None => return self.take_back(fences).await,
                        }
                    }
                }
            }
        };
        let [log, others @ ..] = self.0.root.directories();
        for directory in &others {
            if !self.empty(directory).await? {
                return Ok(());
            }
        }
        match remains {
            Remains::Fence => self.trim_all(end).await,
            Remains::Nothing => {
                if !self.delete_records(end).await? {
                    return Ok(());
                }
                // What handles that were on their way left since, or behind the fence of another call.
                for directory in std::iter::once(&log).chain(&others) {
                    if !self.empty(directory).await? || !self.delete_witnesses(directory).await? {
                        return Ok(());
                    }
                }
                self.delete_format().await
            }
        }
    }

    /// Before anything is changed: what the store doesn't list would be left behind for good.
    async fn refuse_hidden(&self) -> Result<()> {
        for directory in self.0.root.directories() {
            // Past every key of a database, as only whether the listing gets to its end matters.
            let after = format!("{directory}~");
            self.list(&directory, Some(&after)).await?;
        }
        Ok(())
    }

    async fn list(&self, directory: &str, after: Option<&str>) -> Result<Vec<String>> {
        let backend = self.0.backend.as_ref();
        for turn in 0..MAX_LOOKS {
            if let Some(keys) = insist(directory, || list_whole(backend, directory, after)).await? {
                return Ok(keys);
            }
            // Another call may have deleted what this one had put there to tell: see `delete_witnesses`.
            pause(turn).await;
        }
        fail!(
            Refused,
            "the store doesn't list what is under {directory}: there is an object at {:?}, or the marker of a deleted \
             one. Delete it by its own key first, and call this again",
            directory.trim_end_matches('/')
        )
    }

    /// Takes the end of the log, so that nobody writes to it any more. Returns the positions that may have a
    /// fence, all together.
    ///
    /// One that is lost to a writer isn't followed by the next one: whoever writes all the time would
    /// always get there first. It goes some positions ahead instead, and then back over those that are
    /// still free. Until then the log has a gap, so a call that dies here leaves a database that
    /// can't be opened, or one that goes on as if nothing had happened.
    async fn fence(&self) -> Result<RangeInclusive<u64>> {
        let mut end = self.first_free().await?;
        let mut step = 1;
        while let Taken::Record = self.take(end).await? {
            end = self.after(end, step)?;
            step *= 2;
        }
        for lsn in (FIRST_LSN..end).rev() {
            if let Taken::Record = self.take(lsn).await? {
                return Ok(lsn + 1..=end);
            }
        }
        Ok(FIRST_LSN..=end)
    }

    fn after(&self, lsn: u64, step: u64) -> Result<u64> {
        let next = lsn.checked_add(step).filter(|next| *next < u64::MAX);
        next.with_context(|| format!("{} has records past the end of any log", self.0.root.as_str()))
            .map_err(|error| ErrorKind::Corrupt.tag(error))
    }

    /// The position after the last record. Somebody may be writing there.
    async fn first_free(&self) -> Result<u64> {
        // By name and not from a listing, which may leave some out.
        let (mut taken, mut free) = (0, FIRST_LSN);
        while self.is_taken(free).await? {
            (taken, free) = (free, self.after(free, free)?);
        }
        while free - taken > 1 {
            let middle = taken + (free - taken) / 2;
            match self.is_taken(middle).await? {
                true => taken = middle,
                false => free = middle,
            }
        }
        // There are some behind it if one was lost. The handles go on from the last one.
        let records = self.0.root.records();
        let mut last = None;
        let mut from = Some(self.0.root.log(free));
        while let Some(after) = from {
            let page = insist(&records, || self.0.backend.list_page(&records, Some(&after), PAGE_KEYS)).await?;
            let listed = page.entries.iter().filter_map(|(key, _)| self.0.root.record_of(key));
            last = listed.chain(last).max();
            from = page.next_after;
        }
        last.map_or(Ok(free), |last| self.after(last.max(free), 1))
    }

    async fn is_taken(&self, lsn: u64) -> Result<bool> {
        let key = self.0.root.log(lsn);
        let (_, etag) = insist(&key, || self.0.backend.get_uncached(&key)).await?;
        Ok(etag.is_some())
    }

    /// Puts a fence at the position `lsn`, unless there is something.
    async fn take(&self, lsn: u64) -> Result<Taken> {
        let Log {
            backend,
            cipher,
            database,
            ..
        } = &self.0;
        let key = self.0.root.log(lsn);
        let sealed = Fence::new(*database, lsn)?.seal(&key, cipher)?;
        let mut turn = 0;
        loop {
            // As for a commit: a record leaves a remnant behind, never a deleted object.
            let create = never_deleted(backend.put_cas(&key, sealed.clone(), None));
            let error = match answered(create, sealed.len()).await {
                Ok(Cas::Ok) => return Ok(Taken::Fence),
                Ok(Cas::Conflict) => anyhow::anyhow!("the store says that {key} exists, and then doesn't have it"),
                Err(error) if is_definitive(&error) => return Err(error),
                Err(error) => error,
            };
            let (stored, etag) = insist(&key, || backend.get_uncached(&key)).await?;
            if etag.is_some() {
                // One that can't be opened takes the position just the same.
                let is_fence = !is_remnant(&stored)
                    && Opened::new(&key, &stored, cipher).is_ok_and(|opened| opened.is_fence_of(*database, lsn));
                return Ok(if is_fence { Taken::Fence } else { Taken::Record });
            }
            turn += 1;
            if turn == MAX_TURNS {
                return Err(gave_up(error, &key));
            }
            pause(turn - 1).await;
        }
    }

    /// Has `FORMAT` say that the database is destroyed, with a fence at `end`. Returns the position that
    /// it says, which is that of whoever got there first, or `None` if another call has ended by now.
    async fn mark(&self, end: u64) -> Result<Option<u64>> {
        let key = self.0.root.format();
        let sealed = Destroyed::new(self.0.database, end).seal(&key, &self.0.cipher)?;
        let mut turn = 0;
        loop {
            let etag = match self.0.place().stored().await? {
                Some((stored, _)) if stored.database() != self.0.database => return Ok(None),
                None => return Ok(None),
                Some((Stored::Destroyed(Destroyed { end, .. }), _)) => return Ok(Some(end)),
                Some((Stored::Live(_), etag)) => etag,
            };
            let replace = self.0.backend.put_cas(&key, sealed.clone(), Some(&etag));
            let error = match answered(replace, sealed.len()).await {
                Ok(Cas::Ok) => return Ok(Some(end)),
                Ok(Cas::Conflict) => anyhow::anyhow!("the store says that {key} changed, and it is the same"),
                Err(error) if is_definitive(&error) => return Err(error),
                Err(error) => error,
            };
            turn += 1;
            if turn == MAX_TURNS {
                return Err(gave_up(error, &key));
            }
            pause(turn - 1).await;
        }
    }

    /// Deletes the fences at `positions`, some of them put when another call had deleted the whole database
    /// already: they would be what is left of one that nobody can open or destroy.
    async fn take_back(&self, positions: RangeInclusive<u64>) -> Result<()> {
        let Log {
            backend,
            cipher,
            database,
            root,
            ..
        } = &self.0;
        for lsn in positions {
            let key = root.log(lsn);
            let (stored, etag) = insist(&key, || backend.get_uncached(&key)).await?;
            let is_fence = etag.is_some()
                && Opened::new(&key, &stored, cipher).is_ok_and(|opened| opened.is_fence_of(*database, lsn));
            if is_fence {
                insist(&key, || async { backend.delete(&key).await?.ensure_complete() }).await?;
            }
        }
        Ok(())
    }

    /// Deletes the objects of the database under `directory`, and nothing else that may be there: the
    /// SSTables of an `s3db::lsm` table can be. `false` as for [`Self::delete`].
    async fn empty(&self, directory: &str) -> Result<bool> {
        let root = self.0.root.as_str();
        let mut keys = self.list(directory, None).await?;
        keys.retain(|key| root_of_data(key) == Some(root));
        for some in keys.chunks(PAGE_KEYS) {
            if !self.delete(some).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Deletes what [`list_whole`] leaves under `directory` if it dies, or if its delete fails: in `log/` or
    /// `ckpt/` no new database could be created next to it. `false` as for [`Self::delete`].
    async fn delete_witnesses(&self, directory: &str) -> Result<bool> {
        let listed = insist(directory, || self.0.backend.list_prefix(directory)).await?;
        let witnesses: Vec<String> = listed
            .into_iter()
            .map(|(key, _)| key)
            .filter(|key| is_witness(key))
            .collect();
        Ok(witnesses.is_empty() || self.delete(&witnesses).await?)
    }

    /// Deletes `keys`. `false`, and nothing is deleted, if another call has destroyed the database whole
    /// by now: there may be a new one, with objects of the same names.
    async fn delete(&self, keys: &[String]) -> Result<bool> {
        if self.marked().await?.is_none() {
            return Ok(false);
        }
        insist(self.0.root.as_str(), || async {
            self.0.backend.delete_many(keys).await?.ensure_complete()
        })
        .await?;
        Ok(true)
    }

    /// The version of `FORMAT`, if it still says that this database is destroyed.
    async fn marked(&self) -> Result<Option<String>> {
        let stored = self.0.place().stored().await?;
        Ok(stored.and_then(|(stored, etag)| match stored {
            Stored::Destroyed(gone) if gone.database == self.0.database => Some(etag),
            Stored::Destroyed(_) | Stored::Live(_) => None,
        }))
    }

    /// Leaves a remnant of each record before the fence at `end`.
    async fn trim_all(&self, end: u64) -> Result<()> {
        const WAY_OUT: &str = "not every position of the log can be kept taken: only `Remains::Nothing` can end this";
        // The first one to go in `delete_records`. The others may be gone wherever a look at some of
        // them, as trimming does, doesn't tell.
        check!(
            Corrupt,
            self.is_taken(FIRST_LSN).await?,
            "{} is missing: {WAY_OUT}",
            self.0.root.log(FIRST_LSN)
        );
        self.0.trim_to(end).await.context(WAY_OUT).map(drop)
    }

    /// Deletes the log up to the fence at `end`, which goes last: until then it turns down the handles
    /// that know all of the log. By name, so what a listing leaves out goes too. `false` as for
    /// [`Self::delete`].
    async fn delete_records(&self, end: u64) -> Result<bool> {
        // Alone, so that without it others may be missing, and with it none is. See `trim_all`.
        if !self.delete(&[self.0.root.log(FIRST_LSN)]).await? {
            return Ok(false);
        }
        let mut next = FIRST_LSN + 1;
        while next <= end {
            let last = end.min(next.saturating_add(PAGE_KEYS as u64 - 1));
            let keys: Vec<String> = (next..=last).map(|lsn| self.0.root.log(lsn)).collect();
            if !self.delete(&keys).await? {
                return Ok(false);
            }
            next = last + 1;
        }
        Ok(true)
    }

    /// Only the version that says that the database is destroyed: a new one may be there by the time
    /// that a late request arrives.
    async fn delete_format(&self) -> Result<()> {
        let key = self.0.root.format();
        let mut turn = 0;
        while let Some(etag) = self.marked().await? {
            let error = match delete_unchanged(self.0.backend.as_ref(), &key, &etag).await {
                Ok(Cas::Ok) => return Ok(()),
                Ok(Cas::Conflict) => anyhow::anyhow!("the store says that {key} changed, and it is the same"),
                Err(error) if is_definitive(&error) => return Err(error),
                Err(error) => error,
            };
            turn += 1;
            if turn == MAX_TURNS {
                return Err(gave_up(error, &key));
            }
            pause(turn - 1).await;
        }
        Ok(())
    }
}
