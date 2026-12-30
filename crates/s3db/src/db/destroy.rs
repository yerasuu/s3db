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
use crate::error::{ErrorKind, check, fail, find, is_corrupt};
use crate::nesting::{is_witness, list_whole};
use crate::payload::delete_unchanged;
use anyhow::{Context, Result};
use futures::future::try_join_all;
use std::collections::BTreeSet;
use std::fmt;
use std::ops::Range;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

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

/// How far behind the log, or behind another one, an object that can't be opened still counts as one of its
/// records: damaged, and with those before it lost. Each position up to it gets a fence.
const MAX_LOST: u64 = 1000;

/// How many fences are put at once.
const MAX_FENCES: usize = 16;

/// What is at a position of the log.
enum Taken {
    Fence,
    /// Or what trimming one leaves.
    Record,
    /// It can't be opened as anything of the database at that position. It may have been a record.
    Unknown,
}

/// Where the log ends, before anybody closes it.
struct End {
    /// The position of the last record, or 0. Somebody may be writing the next one.
    last: u64,
    /// The positions far behind it with an object that nobody knows how it got there.
    strays: Vec<u64>,
}

/// Another call has destroyed the database whole by now, which ends this one as well: there may be a new one in
/// its place, with objects of the same names.
#[derive(Debug)]
struct Gone;

impl fmt::Display for Gone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("another call has destroyed the database whole")
    }
}

impl std::error::Error for Gone {}

fn gone() -> anyhow::Error {
    ErrorKind::NotFound.tag(anyhow::Error::new(Gone))
}

/// A database to be destroyed, or halfway there.
pub(super) struct Demolition {
    log: Log,
    /// The positions that this call has asked to put a fence at, whatever came of it.
    fences: Mutex<BTreeSet<u64>>,
    /// `FORMAT` was missing from the start, and this call hasn't put any yet. So that it isn't there doesn't
    /// say that the database is [`Gone`].
    lacks_format: AtomicBool,
}

impl Demolition {
    pub(super) fn new(
        backend: Arc<dyn Backend>,
        cipher: Arc<Cipher>,
        root: Root,
        DatabaseId(database): DatabaseId,
    ) -> Self {
        let log = Log {
            backend,
            cipher,
            root,
            database,
            // Nothing is applied to it: a database that is too damaged to be read can go as well.
            state: Arc::new(Shared::new(1, 1)),
            past: Past::default(),
            blocks: Blocks::default(),
        };
        Demolition {
            log,
            fences: Mutex::default(),
            lacks_format: AtomicBool::new(false),
        }
    }

    pub(super) async fn run(&self, remains: Remains) -> Result<()> {
        let Err(error) = self.destroy(remains).await else {
            return Ok(());
        };
        let has_ended = find::<Gone>(&error).is_some();
        if !has_ended && (self.fences().is_empty() || !self.is_gone().await) {
            return Err(error);
        }
        // Whatever kept this call from going on, nobody else knows of its fences any more: they would be what is
        // left of a database that can't be opened.
        let is_clean = self.take_back().await;
        if has_ended { is_clean } else { Err(error) }
    }

    /// Whether `FORMAT` is known not to be of the database any more.
    async fn is_gone(&self) -> bool {
        self.stored().await.is_err_and(|error| find::<Gone>(&error).is_some())
    }

    async fn destroy(&self, remains: Remains) -> Result<()> {
        let place = self.log.place();
        let found = place.stored().await?.map(|(stored, _)| stored);
        let database = match &found {
            Some(stored) => stored.database(),
            None => place.database_by_log().await?,
        };
        check!(
            InvalidInput,
            database == self.log.database,
            "the database at {:?} isn't the one with the id given: nothing was changed",
            self.log.root.as_str()
        );
        let end = match found {
            Some(Stored::Destroyed(Destroyed { end, .. })) => end,
            Some(Stored::Live(_)) | None => {
                self.lacks_format.store(found.is_none(), Ordering::Relaxed);
                self.refuse_hidden().await?;
                let end = self.fence().await?;
                self.mark(end).await?
            }
        };
        let [log, others @ ..] = self.log.root.directories();
        for directory in &others {
            self.empty(directory).await?;
        }
        match remains {
            Remains::Fence => {
                let trimmed = self.trim_all(end).await;
                // What another call deletes meanwhile looks like damage, and nobody keeps its position then.
                if trimmed.as_ref().err().is_none_or(is_corrupt) {
                    self.marked().await?;
                }
                trimmed
            }
            Remains::Nothing => {
                self.delete_records(end).await?;
                // What handles that were on their way left since, or behind the fence of another call.
                for directory in std::iter::once(&log).chain(&others) {
                    self.empty(directory).await?;
                    self.delete_witnesses(directory).await?;
                }
                self.delete_format().await
            }
        }
    }

    /// Before anything is changed: what the store doesn't list would be left behind for good.
    async fn refuse_hidden(&self) -> Result<()> {
        for directory in self.log.root.directories() {
            // Past every key of a database, as only whether the listing gets to its end matters.
            let after = format!("{directory}~");
            self.list(&directory, Some(&after)).await?;
        }
        Ok(())
    }

    async fn list(&self, directory: &str, after: Option<&str>) -> Result<Vec<String>> {
        let backend = self.log.backend.as_ref();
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

    /// Takes the end of the log, so that nobody writes to it any more. Returns the position of the last fence.
    ///
    /// One that is lost to a writer isn't followed by the next one: whoever writes all the time would
    /// always get there first. It goes some positions ahead instead, and then back over those that are
    /// still free. Until then the log has a gap, so a call that dies here leaves a database that
    /// can't be opened, or one that goes on as if nothing had happened.
    ///
    /// What can't be opened doesn't show that the records before it are there, so the way back goes over it.
    async fn fence(&self) -> Result<u64> {
        let End { last, strays } = self.end().await?;
        for stray in strays {
            // It is no reason to fill all that is before it, but if it was a record after all, whoever has read
            // it goes on from there.
            self.close(stray).await?;
        }
        let end = self.close(last).await?;
        for lsn in (FIRST_LSN..end).rev() {
            if let Taken::Record = self.take(lsn).await? {
                break;
            }
        }
        Ok(end)
    }

    /// Puts a fence at the first position after `lsn` that it gets. Returns which one.
    async fn close(&self, lsn: u64) -> Result<u64> {
        let mut end = self.after(lsn, 1)?;
        let mut step = 1;
        while !matches!(self.take(end).await?, Taken::Fence) {
            end = self.after(end, step)?;
            step *= 2;
        }
        Ok(end)
    }

    fn after(&self, lsn: u64, step: u64) -> Result<u64> {
        let next = lsn.checked_add(step).filter(|next| *next < u64::MAX);
        next.with_context(|| format!("{} has records past the end of any log", self.log.root.as_str()))
            .map_err(|error| ErrorKind::Corrupt.tag(error))
    }

    /// It goes by what can be opened: an object with the name of a record can be anywhere, and trusting it
    /// would mean to put a fence at each position up to there.
    async fn end(&self) -> Result<End> {
        // By name and not from a listing, which may leave some out.
        let (mut last, mut free) = (0, FIRST_LSN);
        while self.has_record(free).await? {
            (last, free) = (free, self.after(free, free)?);
        }
        while free - last > 1 {
            let middle = last + (free - last) / 2;
            match self.has_record(middle).await? {
                true => last = middle,
                false => free = middle,
            }
        }
        // There are some behind it if one was lost or damaged. The handles go on from the last one.
        let root = &self.log.root;
        let mut listed = self
            .positions(&root.records(), root.log(last), |key| root.record_of(key))
            .await?;
        let mut unknown = Vec::new();
        while let Some(lsn) = listed.pop() {
            match self.at(lsn).await? {
                Some(Taken::Record) => {
                    last = lsn;
                    break;
                }
                Some(Taken::Unknown) => unknown.push(lsn),
                // One that died has put it there: see `Self::fence`.
                Some(Taken::Fence) | None => {}
            }
        }
        // There was a record where a checkpoint is of, and it can be the last thing that tells.
        let (prefix, after) = (root.checkpoints(), root.checkpoint(last));
        let checkpoints = self.positions(&prefix, after, |key| root.checkpoint_of(key)).await?;
        unknown.extend(checkpoints);
        unknown.sort_unstable();
        let mut strays = Vec::new();
        for lsn in unknown {
            match lsn.saturating_sub(last) <= MAX_LOST {
                true => last = last.max(lsn),
                // Nobody can go on from the last position that there is.
                false if lsn < u64::MAX - 1 => strays.push(lsn),
                false => {}
            }
        }
        Ok(End { last, strays })
    }

    /// The positions that the keys under `prefix` after `after` are of, in order.
    async fn positions(
        &self,
        prefix: &str,
        after: String,
        position_of: impl Fn(&str) -> Option<u64>,
    ) -> Result<Vec<u64>> {
        let mut found = Vec::new();
        let mut from = Some(after);
        while let Some(after) = from {
            let page = insist(prefix, || self.log.backend.list_page(prefix, Some(&after), PAGE_KEYS)).await?;
            found.extend(page.entries.iter().filter_map(|(key, _)| position_of(key)));
            from = page.next_after;
        }
        Ok(found)
    }

    async fn has_record(&self, lsn: u64) -> Result<bool> {
        Ok(matches!(self.at(lsn).await?, Some(Taken::Record)))
    }

    /// What is at the position `lsn`, if there is anything.
    async fn at(&self, lsn: u64) -> Result<Option<Taken>> {
        let key = self.log.root.log(lsn);
        let (stored, etag) = insist(&key, || self.log.backend.get_uncached(&key)).await?;
        Ok(etag.map(|_| self.what_is(&key, &stored, lsn)))
    }

    fn what_is(&self, key: &str, stored: &[u8], lsn: u64) -> Taken {
        let Log { cipher, database, .. } = &self.log;
        let is_record = if is_remnant(stored) {
            self.log.id_in_remnant(key, stored, lsn).is_ok()
        } else {
            match Opened::new(key, stored, cipher) {
                Ok(opened) if opened.is_fence_of(*database, lsn) => return Taken::Fence,
                Ok(opened) => opened.id_at(*database, lsn).is_ok(),
                Err(_) => false,
            }
        };
        if is_record { Taken::Record } else { Taken::Unknown }
    }

    /// Puts a fence at the position `lsn`, unless there is something, or the database is [`Gone`].
    async fn take(&self, lsn: u64) -> Result<Taken> {
        let Log {
            backend,
            cipher,
            database,
            ..
        } = &self.log;
        let key = self.log.root.log(lsn);
        let sealed = Fence::new(*database, lsn)?.seal(&key, cipher)?;
        self.fences().insert(lsn);
        let mut turn = 0;
        loop {
            // Each time: it would be in the log of a new one.
            self.stored().await?;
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
                return Ok(self.what_is(&key, &stored, lsn));
            }
            turn += 1;
            if turn == MAX_TURNS {
                return Err(gave_up(error, &key));
            }
            pause(turn - 1).await;
        }
    }

    fn fences(&self) -> MutexGuard<'_, BTreeSet<u64>> {
        // Each change of it is a single insertion.
        self.fences.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Has `FORMAT` say that the database is destroyed, with a fence at `end`, also where there was none: from
    /// here on nobody can take what is left for something else. Returns the position that it says, which is
    /// that of whoever got there first.
    async fn mark(&self, end: u64) -> Result<u64> {
        let key = self.log.root.format();
        let sealed = Destroyed::new(self.log.database, end).seal(&key, &self.log.cipher)?;
        let mut turn = 0;
        loop {
            let etag = match self.stored().await? {
                Some((Stored::Destroyed(Destroyed { end, .. }), _)) => {
                    self.lacks_format.store(false, Ordering::Relaxed);
                    return Ok(end);
                }
                Some((Stored::Live(_), etag)) => Some(etag),
                None => None,
            };
            let replace = self.log.backend.put_cas(&key, sealed.clone(), etag.as_deref());
            let error = match answered(replace, sealed.len()).await {
                Ok(Cas::Ok) => {
                    self.lacks_format.store(false, Ordering::Relaxed);
                    return Ok(end);
                }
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

    /// Deletes the fences of this call, once another one has deleted the whole database.
    async fn take_back(&self) -> Result<()> {
        let Log { backend, root, .. } = &self.log;
        let positions = std::mem::take(&mut *self.fences());
        for lsn in positions {
            let key = root.log(lsn);
            if let Some(Taken::Fence) = self.at(lsn).await? {
                insist(&key, || async { backend.delete(&key).await?.ensure_complete() }).await?;
            }
        }
        Ok(())
    }

    /// Deletes the objects of the database under `directory`, and nothing else that may be there: the
    /// SSTables of an `s3db::lsm` table can be.
    async fn empty(&self, directory: &str) -> Result<()> {
        let root = self.log.root.as_str();
        let mut keys = self.list(directory, None).await?;
        keys.retain(|key| root_of_data(key) == Some(root));
        for some in keys.chunks(PAGE_KEYS) {
            self.delete(some).await?;
        }
        Ok(())
    }

    /// Deletes what [`list_whole`] leaves under `directory` if it dies, or if its delete fails.
    async fn delete_witnesses(&self, directory: &str) -> Result<()> {
        let listed = insist(directory, || self.log.backend.list_prefix(directory)).await?;
        let witnesses: Vec<String> = listed
            .into_iter()
            .map(|(key, _)| key)
            .filter(|key| is_witness(key))
            .collect();
        if witnesses.is_empty() {
            return Ok(());
        }
        self.delete(&witnesses).await
    }

    /// Deletes `keys`, unless the database is [`Gone`].
    async fn delete(&self, keys: &[String]) -> Result<()> {
        insist(self.log.root.as_str(), || async {
            // Each time: these can be the names of what a new one has.
            self.look_marked().await?;
            self.log.backend.delete_many(keys).await?.ensure_complete()
        })
        .await
    }

    /// `FORMAT` and its version, unless the database is [`Gone`]. `None` only if [`Self::lacks_format`].
    async fn stored(&self) -> Result<Option<(Stored, String)>> {
        insist(self.log.root.as_str(), || self.look()).await
    }

    async fn look(&self) -> Result<Option<(Stored, String)>> {
        match self.log.place().look().await? {
            Some((stored, etag)) if stored.database() == self.log.database => Ok(Some((stored, etag))),
            None if self.lacks_format.load(Ordering::Relaxed) => Ok(None),
            _ => Err(gone()),
        }
    }

    /// The version of `FORMAT`, which still says that this database is destroyed unless it is [`Gone`].
    async fn marked(&self) -> Result<String> {
        insist(self.log.root.as_str(), || self.look_marked()).await
    }

    /// [`Self::marked`], once.
    async fn look_marked(&self) -> Result<String> {
        match self.look().await? {
            Some((Stored::Destroyed(_), etag)) => Ok(etag),
            _ => Err(gone()),
        }
    }

    /// Leaves a remnant of each record before the fence at `end`, and a fence where there is none.
    async fn trim_all(&self, end: u64) -> Result<()> {
        // It can be gone too, and then somebody may have gone past it.
        let end = match self.at(end).await? {
            Some(Taken::Fence) => end,
            _ => self.fence().await?,
        };
        // Trimming stops at a position that is free.
        self.fill(end).await?;
        self.log.trim_to(end).await.map_err(|error| match is_corrupt(&error) {
            true => error
                .context("a record can't be read, to keep what identifies it: only `Remains::Nothing` can end this"),
            false => error,
        })?;
        // It goes by a look at some of the positions if they were trimmed before, and others may be free by now.
        self.fill(end).await
    }

    /// Sees that every position up to `end` is taken, and puts a fence at those that aren't.
    async fn fill(&self, end: u64) -> Result<()> {
        let records = self.log.root.records();
        let mut next = FIRST_LSN;
        let mut from = Some(records.clone());
        while let Some(after) = from.filter(|_| next <= end) {
            let page = insist(&records, || {
                self.log.backend.list_page(&records, Some(&after), PAGE_KEYS)
            })
            .await?;
            let listed = page.entries.iter().filter_map(|(key, _)| self.log.root.record_of(key));
            for lsn in listed.filter(|lsn| (FIRST_LSN..=end).contains(lsn)) {
                self.take_all(next..lsn).await?;
                next = lsn + 1;
            }
            from = page.next_after;
        }
        // Also what a listing leaves out is only asked for by name.
        self.take_all(next..end + 1).await
    }

    /// Puts a fence at each of `positions`, unless there is something.
    async fn take_all(&self, mut positions: Range<u64>) -> Result<()> {
        loop {
            let some: Vec<u64> = positions.by_ref().take(MAX_FENCES).collect();
            if some.is_empty() {
                return Ok(());
            }
            try_join_all(some.into_iter().map(|lsn| self.take_or_trim(lsn))).await?;
        }
    }

    /// [`Self::take`], but what a handle that was behind wrote there meanwhile goes too.
    async fn take_or_trim(&self, lsn: u64) -> Result<()> {
        if let Taken::Record = self.take(lsn).await? {
            self.log.trim_record(lsn).await?;
        }
        Ok(())
    }

    /// Deletes the log up to the fence at `end`, which goes last: until then it turns down the handles
    /// that know all of the log. By name, so what a listing leaves out goes too.
    async fn delete_records(&self, end: u64) -> Result<()> {
        let mut next = FIRST_LSN;
        while next <= end {
            let last = end.min(next.saturating_add(PAGE_KEYS as u64 - 1));
            let keys: Vec<String> = (next..=last).map(|lsn| self.log.root.log(lsn)).collect();
            self.delete(&keys).await?;
            next = last + 1;
        }
        Ok(())
    }

    /// Only the version that says that the database is destroyed: a new one may be there by the time
    /// that a late request arrives.
    async fn delete_format(&self) -> Result<()> {
        let key = self.log.root.format();
        let mut turn = 0;
        loop {
            let etag = self.marked().await?;
            let error = match delete_unchanged(self.log.backend.as_ref(), &key, &etag).await {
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
    }
}
