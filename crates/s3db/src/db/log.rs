//! Reading the log, sections 7.1 and 7.2 of `docs/s3db-commit-log.md`.

use super::ahead::{Ahead, Read, spare};
use super::bin::{Digest, Id};
use super::blocks::Blocks;
use super::format::{FIRST_LSN, Place, has_ssts};
use super::keys::Root;
use super::patience::insist;
use super::record::{Opened, is_remnant};
use super::state::Shared;
use super::trim::Past;
use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::error::{ErrorKind, check, fail, is_corrupt};
use anyhow::Result;
use std::sync::Arc;
use tokio::sync::Semaphore;

/// How many records are read before asking where the log ends. Whoever is that little behind gets to the first
/// empty position sooner.
const STEPS_WITHOUT_END: u32 = 16;
/// How far ahead that is asked first, and how close to the end the answer gets.
const PROBE: u64 = 64;
/// How many keys are listed to see whether the log goes on after a gap. All of them are read, so with a whole page
/// there would be many times what was asked for while others write.
const LISTED_KEYS: usize = 16;

/// The log of a database, and what this handle has read of it.
pub(super) struct Log {
    pub(super) backend: Arc<dyn Backend>,
    pub(super) cipher: Arc<Cipher>,
    pub(super) root: Root,
    pub(super) database: Id,
    pub(super) state: Arc<Shared>,
    pub(super) past: Past,
    /// See [`super::ahead::spare`].
    pub(super) spare: Semaphore,
    pub(super) blocks: Blocks,
}

/// What was at the next position.
#[derive(PartialEq, Eq)]
enum Next {
    /// At this one, when it was looked at. The committer of this handle may have gone past it since.
    Nothing {
        lsn: u64,
        /// See [`Read::damaged`].
        damaged: u64,
    },
    Record,
    /// What is left of a record that was trimmed. The state is of a later position by now.
    Remnant,
    /// It is past the last one asked for.
    NotAsked,
}

impl Log {
    /// That of the `database` at `root`, without anything read yet. `kept` is for how many bytes of blocks.
    pub(super) fn new(
        (backend, cipher): (Arc<dyn Backend>, Arc<Cipher>),
        root: Root,
        database: Id,
        state: Shared,
        kept: usize,
    ) -> Self {
        Log {
            backend,
            cipher,
            root,
            database,
            state: Arc::new(state),
            past: Past::default(),
            spare: spare(),
            blocks: Blocks::new(kept),
        }
    }

    /// Where its `FORMAT` is.
    pub(super) fn place(&self) -> Place<'_> {
        Place {
            backend: self.backend.as_ref(),
            cipher: &self.cipher,
            root: &self.root,
        }
    }

    /// Reads what there is of it, for a handle that is about to be given out.
    pub(super) async fn read_whole(&self) -> Result<()> {
        let read = self.read_all().await;
        if read.as_ref().is_err_and(|error| !is_corrupt(error)) {
            return read;
        }
        // Of a database that is destroyed since `FORMAT` was read, what is gone looks like the end of the log,
        // or like damage. `FORMAT` says so before anything of it is deleted, and is deleted last.
        let is_there = self.place().still_has(self.database).await;
        match (read, is_there) {
            (_, Ok(false)) => fail!(
                Refused,
                "the database at {:?} was destroyed while it was being opened",
                self.root.as_str()
            ),
            (Ok(()), Err(error)) => Err(error),
            // That the store fails now, or that `FORMAT` is damaged as well, says less than the first error.
            (Err(_), Err(gone)) if ErrorKind::of(&gone) == ErrorKind::Refused => Err(gone),
            (read, _) => read,
        }
    }

    /// [`Self::read_whole`], whatever `FORMAT` says.
    pub(super) async fn read_all(&self) -> Result<()> {
        self.start().await?;
        if self.state.applied() > 0 {
            return Ok(());
        }
        let ssts = self.root.ssts();
        if !insist(&ssts, || has_ssts(self.backend.as_ref(), &self.root)).await? {
            return Ok(());
        }
        // Somebody may have written to the database since that look, and then the log has it by now.
        self.start().await?;
        check!(
            Corrupt,
            self.state.applied() > 0,
            "{} is missing, and there are objects under {ssts} that were stored after it: the log was lost, restore \
             it from a backup",
            self.root.log(FIRST_LSN)
        );
        Ok(())
    }

    /// Goes on to the newest checkpoint, and from there to the end of the log.
    async fn start(&self) -> Result<()> {
        self.load_checkpoint(self.state.applied(), 0).await?;
        self.follow_from(true).await
    }

    /// [`Self::follow`]. `is_new` is whether the state is of a position whose next ones nobody has
    /// looked at.
    async fn follow_from(&self, mut is_new: bool) -> Result<()> {
        // Where to stop, once it is known, and how many steps it took so far.
        let (mut end, mut steps) = (None, 0);
        // The last record that a listing showed.
        let mut listed = 0;
        let mut ahead = Ahead::new(self);
        loop {
            // There was a record where it is of, so what is before it is read in any case.
            let last = end.map_or(u64::MAX, |end: u64| end.max(self.past.damaged()));
            // What the log was found to end at, and the damaged checkpoint known by then.
            let mut found = None;
            if self.state.applied() < last {
                match self.advance(&mut ahead, last).await? {
                    Next::Nothing { lsn, damaged } => found = Some((lsn - 1, damaged)),
                    Next::NotAsked => continue,
                    next => {
                        // What was trimmed has to be looked at again, unless a listing was already: whoever trims
                        // faster than this reads would keep it here.
                        is_new |= next == Next::Remnant && listed == 0;
                        steps += 1;
                        if steps == STEPS_WITHOUT_END && end.is_none() {
                            end = Some(self.end_by_now().await?);
                        }
                        continue;
                    }
                }
            }
            if let Some((at, _)) = found {
                check!(
                    Corrupt,
                    at >= listed,
                    "{} is missing, and there are records after it: restore it from a backup",
                    self.root.log(at + 1)
                );
            }
            // The log ends there, unless a record was lost: then there are others behind it. They may also
            // have been written since, and that one before them, so all are read to find out.
            if std::mem::take(&mut is_new)
                && let Some(last) = self.record_after(self.state.applied()).await?
            {
                (listed, end) = (last, Some(last));
                // What was found empty before the listing may not be any more.
                ahead.start_again();
                continue;
            }
            if let Some((at, damaged)) = found {
                // One that can be read is checked as it is loaded.
                check!(
                    Corrupt,
                    at >= damaged,
                    "{} is damaged, and the log ends at {at}, before it: restore what is missing from a backup",
                    self.root.checkpoint(damaged)
                );
            }
            return Ok(());
        }
    }

    /// A position that no record was past at some moment since this was called, so that whoever stops there has
    /// every commit confirmed until then, however fast others go on writing. It is [`PROBE`] positions after the
    /// last one at most.
    ///
    /// They are asked for by name. A listing would tell in one request, but some stores leave keys out of
    /// theirs, and nobody would find out that a confirmed commit wasn't shown.
    async fn end_by_now(&self) -> Result<u64> {
        let mut taken = self.state.applied();
        let mut ahead = PROBE;
        let mut empty = loop {
            let lsn = taken.saturating_add(ahead);
            if !self.is_taken(lsn).await? || lsn == u64::MAX {
                break lsn;
            }
            taken = lsn;
            ahead = ahead.saturating_mul(2);
        };
        while empty - taken > PROBE {
            let middle = taken + (empty - taken) / 2;
            match self.is_taken(middle).await? {
                true => taken = middle,
                false => empty = middle,
            }
        }
        Ok(empty - 1)
    }

    async fn is_taken(&self, lsn: u64) -> Result<bool> {
        let key = self.root.log(lsn);
        let (_, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
        Ok(etag.is_some())
    }

    /// One of the first records that the listing shows after the position `lsn`. Something else can be there:
    /// whoever is about to destroy the database puts an object in `log/` to check its listing with, and may die
    /// right then.
    async fn record_after(&self, lsn: u64) -> Result<Option<u64>> {
        let records = self.root.records();
        let mut from = Some(self.root.log(lsn));
        while let Some(after) = from {
            let page = insist(&records, || self.backend.list_page(&records, Some(&after), LISTED_KEYS)).await?;
            let listed = page.entries.iter().filter_map(|(key, _)| self.root.record_of(key));
            let last = listed.max().filter(|last| *last > lsn);
            if last.is_some() {
                return Ok(last);
            }
            from = page.next_after;
        }
        Ok(None)
    }

    /// Applies what others have written. On return the state has every commit that was confirmed before the
    /// call. It ends also if they never stop writing: then it goes no further than it has to, or little more.
    pub(super) async fn follow(&self) -> Result<()> {
        self.follow_from(false).await
    }

    /// [`Self::follow`], but no further than the position `lsn`.
    pub(super) async fn follow_to(&self, lsn: u64) -> Result<()> {
        let mut ahead = Ahead::new(self);
        while self.state.applied() < lsn && !matches!(self.advance(&mut ahead, lsn).await?, Next::Nothing { .. }) {}
        Ok(())
    }

    /// The identifier and the digest of the record at the position `lsn`, also if it was trimmed. `None` if
    /// there never was one.
    pub(super) async fn name_at(&self, lsn: u64) -> Result<Option<(Id, Digest)>> {
        let key = self.root.log(lsn);
        let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
        if etag.is_none() {
            return Ok(None);
        }
        if is_remnant(&stored) {
            return self.name_in_remnant(&key, &stored, lsn).map(Some);
        }
        let id = Opened::new(&key, &stored, &self.cipher)?.id_at(self.database, lsn)?;
        Ok(Some((id, Digest::of(&stored))))
    }

    /// Applies the next record, if there is one. `ahead` has it, and asks for more, none of them after `last`.
    async fn advance(&self, ahead: &mut Ahead<'_>, last: u64) -> Result<Next> {
        let Some(read) = ahead.next(last).await? else {
            return Ok(Next::NotAsked);
        };
        let Read {
            lsn,
            key,
            stored,
            damaged,
        } = read;
        let Some(stored) = stored else {
            return Ok(Next::Nothing { lsn, damaged });
        };
        if is_remnant(&stored) {
            let applied = self.state.applied();
            // Another call may have gone past it meanwhile, to the newest checkpoint: then there is
            // none after it.
            if applied < lsn {
                self.load_checkpoint(applied, lsn).await?;
            }
            ahead.start_again();
            return Ok(Next::Remnant);
        }
        // It may have been there already, as many others behind it: without this the thread would be kept until all
        // of them are applied.
        tokio::task::yield_now().await;
        let opened = Opened::new(&key, &stored, &self.cipher)?;
        self.apply(&key, &opened, lsn, &stored).await?;
        Ok(Next::Record)
    }

    pub(super) async fn apply(&self, key: &str, opened: &Opened<'_>, lsn: u64, stored: &[u8]) -> Result<()> {
        let record = opened.record(self.database, lsn)?;
        let digest = Digest::of(stored);
        let losing = self.state.losing(key, &record, digest).await?;
        self.state.apply(key, record, digest, &losing)
    }
}
