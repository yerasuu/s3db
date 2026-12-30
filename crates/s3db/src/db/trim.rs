//! Trimming the log, sections 4.3 and 8.3 of `docs/s3db-commit-log.md`: the records that a stored
//! checkpoint stands for are replaced by remnants, which keep their positions taken for good.
//!
//! This is the only thing that destroys what was committed. Whatever isn't as expected stops it.

use super::bin::{Digest, Id, digested};
use super::checkpoint::{Checkpoint, PAGE_KEYS, warn_of_damage};
use super::format::{decode, unseal};
use super::forms::{REMNANT, before_digest, root_of_data};
use super::log::Log;
use super::patience::{MAX_TURNS, answered, gave_up, insist, is_definitive, pause};
use super::record::{Opened, Sst, is_remnant};
use super::sst::{Live, open_as};
use crate::backend::Cas;
use crate::cipher::{Cipher, CompressionStrategy};
use crate::error::{ErrorKind, check, fail, is_corrupt};
use anyhow::{Context, Result};
use futures::future::try_join_all;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// How many records are trimmed at once. No later one is until all of these are, so whoever goes on
/// from where another one died finds what is left within as many positions.
const MAX_TRIMS: u64 = 16;
/// How many positions of checkpoints [`Log::checkpoints_before`] gives at most. There is one for each that was ever
/// stored and not deleted, and whoever writes to the bucket can make up more.
const MAX_LISTED_CHECKPOINTS: usize = PAGE_KEYS;
/// How many footers of SSTs are read at once.
const MAX_FOOTERS: usize = 16;
/// How many SSTs are read whole at once, each a part at a time.
const MAX_WHOLE: usize = 4;

/// What is sealed of a remnant, between [`REMNANT`] and the digest of both.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Remnant {
    pub(super) database: Id,
    lsn: u64,
    /// Of the record that was there, with the digest of its stored bytes. Whoever sent it and got no answer goes
    /// by these: the identifier alone would also be that of one that was altered.
    id: Id,
    digest: Digest,
}

/// The sealed part of `object`, and what it is sealed as, if it is what a trimmed record leaves at
/// `key`, unchanged.
pub(super) fn sealed_in_remnant<'a>(key: &str, object: &'a [u8]) -> Option<(String, &'a [u8])> {
    let sealed = before_digest(object)?.strip_prefix(REMNANT)?;
    root_of_data(key).map(|_| (format!("{key}#remnant"), sealed))
}

/// The remnant `stored` at `key`, the position `lsn`, of whatever database it is.
pub(super) fn open_remnant(cipher: &Cipher, key: &str, stored: &[u8], lsn: u64) -> Result<Remnant> {
    let Some((aad, sealed)) = sealed_in_remnant(key, stored) else {
        fail!(
            Corrupt,
            "{key}, what is left of a trimmed record, isn't what was stored there: it is damaged"
        );
    };
    let remnant: Remnant = decode(key, &open_as(cipher, key, &aad, sealed)?)?;
    check!(Corrupt, remnant.lsn == lsn, "{key} {OF_ANOTHER_PLACE}");
    Ok(remnant)
}

const OF_ANOTHER_PLACE: &str = "has what is left of the record of another place: it was copied there";

/// A checkpoint that this handle stored, or that it read.
#[derive(Clone, Copy)]
struct Stored {
    lsn: u64,
    flushed: u64,
    /// Of what is inside its seal.
    content: Digest,
}

/// What this handle knows of the log before the records that it still needs.
#[derive(Default)]
pub(super) struct Past(Mutex<Known>);

#[derive(Default)]
struct Known {
    /// The newest one.
    checkpoint: Option<Stored>,
    /// Up to here all are remnants.
    trimmed: u64,
    /// The position of the newest one that was found damaged, or 0.
    damaged: u64,
}

impl Past {
    fn lock(&self) -> MutexGuard<'_, Known> {
        // Each change of it is a single assignment.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The checkpoint `lsn` is stored, with `plain` inside its seal.
    pub(super) fn has_checkpoint(&self, lsn: u64, flushed: u64, plain: &[u8]) {
        let content = Digest::of(plain);
        let mut known = self.lock();
        if known.checkpoint.is_none_or(|newest| newest.lsn < lsn) {
            known.checkpoint = Some(Stored { lsn, flushed, content });
        }
    }

    /// The checkpoint `lsn` is there, and can't be read.
    pub(super) fn has_damaged(&self, lsn: u64) {
        let mut known = self.lock();
        known.damaged = known.damaged.max(lsn);
    }

    pub(super) fn damaged(&self) -> u64 {
        self.lock().damaged
    }
}

pub(super) fn missing(key: &str) -> anyhow::Error {
    ErrorKind::Corrupt.tag(anyhow::anyhow!(
        "{key} is missing, and nothing of a log is ever deleted: restore it from a backup"
    ))
}

/// How much of an SST is checked.
#[derive(Clone, Copy)]
enum Extent {
    Footer,
    Whole,
}

impl Log {
    /// The identifier and the digest of the record that left the remnant `stored` at the position `lsn`.
    pub(super) fn name_in_remnant(&self, key: &str, stored: &[u8], lsn: u64) -> Result<(Id, Digest)> {
        let remnant = open_remnant(&self.cipher, key, stored, lsn)?;
        check!(Corrupt, remnant.database == self.database, "{key} {OF_ANOTHER_PLACE}");
        Ok((remnant.id, remnant.digest))
    }

    /// Trims the records that the two newest checkpoints known to be stored make needless, and deletes the
    /// checkpoints before them. How many it trimmed.
    ///
    /// It goes up to where the older one has the rows flushed. So with either of them lost or damaged, the
    /// other one and the log still have everything.
    pub(super) async fn trim(&self) -> Result<u64> {
        let Some(newest) = self.checkpoint_to_go_by().await? else {
            return Ok(0);
        };
        let mut before = self.checkpoints_before(newest.applied).await?;
        let Some(older) = self.sound_one_of(&before).await? else {
            return Ok(0);
        };
        let end = older.flushed;
        check!(
            Corrupt,
            end <= newest.flushed,
            "{} has more rows flushed than {}, which is later: one of the two is damaged, and nothing was trimmed",
            self.root.checkpoint(older.applied),
            self.root.checkpoint(newest.applied)
        );
        let next = self.first_record(end).await?;
        if next <= end {
            // The newest one says where the rows are now.
            self.check_ssts(&newest.sst, next, end).await?;
        }
        let trimmed = self.trim_between(next, end).await?;
        before.retain(|lsn| *lsn < older.applied);
        self.delete_checkpoints(&before).await?;
        Ok(trimmed)
    }

    /// The last one of the checkpoints at `positions`, in order, from which the database could be opened. `None`
    /// if there is none, or if others have trimmed further by now, going by later ones.
    async fn sound_one_of(&self, positions: &[u64]) -> Result<Option<Checkpoint>> {
        for &lsn in positions.iter().rev() {
            let key = self.root.checkpoint(lsn);
            let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
            if etag.is_none() {
                continue;
            }
            let checkpoint = match Checkpoint::open(self, &key, &stored, lsn) {
                // It is of no use to whoever opens the database either. It goes once there are two later ones.
                Err(error) if is_corrupt(&error) => {
                    warn_of_damage(&key, &error);
                    continue;
                }
                opened => opened?.0,
            };
            let at = self.root.log(lsn);
            let (record, etag) = insist(&at, || self.backend.get_uncached(&at)).await?;
            if etag.is_none() {
                return Err(missing(&at));
            }
            if is_remnant(&record) {
                return Ok(None);
            }
            check!(
                Corrupt,
                Digest::of(&record) == checkpoint.digest,
                "{at} isn't the record that {key} was made from: one of the two was replaced, and nothing was trimmed"
            );
            return Ok(Some(checkpoint));
        }
        Ok(None)
    }

    /// An error unless all of `ssts` are there, and those with rows of the records from `next` to `end`, which
    /// are about to be nowhere else, are the ones that were stored, to the last byte.
    ///
    /// The others are only looked for in a listing, which costs next to nothing. Their records are gone, but
    /// whatever deletes them, such as a lifecycle rule, may get to the rest: then the log is what has the rows.
    async fn check_ssts(&self, ssts: &[Sst], next: u64, end: u64) -> Result<()> {
        let mut unseen: HashSet<String> = ssts.iter().map(|sst| self.root.sst(&sst.name)).collect();
        let prefix = self.root.ssts();
        let mut from = Some(prefix.clone());
        while let Some(after) = from.filter(|_| !unseen.is_empty()) {
            let page = insist(&prefix, || self.backend.list_page(&prefix, Some(&after), PAGE_KEYS)).await?;
            for (key, _) in &page.entries {
                unseen.remove(key);
            }
            from = page.next_after;
        }
        let has_rows = |sst: &&Sst| sst.oldest.0 <= end && sst.newest.0 >= next;
        let (with_rows, others): (Vec<_>, Vec<_>) = ssts.iter().partition(has_rows);
        // Also what isn't listed is asked for by its name, as some stores leave keys out.
        let unlisted = others.iter().filter(|sst| unseen.contains(&self.root.sst(&sst.name)));
        for some in unlisted.collect::<Vec<_>>().chunks(MAX_FOOTERS) {
            try_join_all(some.iter().map(|sst| self.check_sst(sst, Extent::Footer))).await?;
        }
        for some in with_rows.chunks(MAX_WHOLE) {
            try_join_all(some.iter().map(|sst| self.check_sst(sst, Extent::Whole))).await?;
        }
        Ok(())
    }

    /// An error unless `sst` is in the store, and is the one that the log names, as far as `extent` goes.
    async fn check_sst(&self, sst: &Sst, extent: Extent) -> Result<()> {
        let key = self.root.sst(&sst.name);
        // Not the one that the state has: that one may have been read long ago.
        let live = Live::new(sst.clone());
        let read = async {
            let footer = insist(&key, || live.read_footer(self)).await?;
            match extent {
                Extent::Footer => Ok(()),
                // Not by the blocks that this handle keeps, for the same reason.
                Extent::Whole => live.check_blocks(self, &footer).await,
            }
        };
        read.await.map_err(|error| match ErrorKind::of(&error) {
            ErrorKind::NotFound | ErrorKind::Corrupt => ErrorKind::Corrupt.context(
                error,
                format!(
                    "nothing was trimmed: {key}, which has rows of the database, is missing or damaged. Restore it \
                     from a backup, and see that no lifecycle rule of the bucket deletes objects of the database"
                ),
            ),
            _ => error,
        })
    }

    /// Trims the records up to the position `end`, which nobody may need any more. How many it trimmed.
    pub(super) async fn trim_to(&self, end: u64) -> Result<u64> {
        let next = self.first_untrimmed(end).await?;
        self.trim_between(next, end).await
    }

    /// Trims the records from `next`, which [`Self::first_untrimmed`] gave, to `end`. How many it trimmed.
    async fn trim_between(&self, mut next: u64, end: u64) -> Result<u64> {
        let mut trimmed = 0;
        while next <= end {
            let last = end.min(next.saturating_add(MAX_TRIMS - 1));
            let batch = try_join_all((next..=last).map(|lsn| self.trim_record(lsn))).await?;
            trimmed += batch.into_iter().map(u64::from).sum::<u64>();
            let mut known = self.past.lock();
            known.trimmed = known.trimmed.max(last);
            next = last + 1;
        }
        Ok(trimmed)
    }

    /// The newest checkpoint that this handle knows of. `None` if there is none, or none that makes
    /// any record needless. It is read again, as what it says is about to be nowhere else.
    async fn checkpoint_to_go_by(&self) -> Result<Option<Checkpoint>> {
        loop {
            let known = self.past.lock().checkpoint;
            let Some(known) = known.filter(|known| known.flushed > 0) else {
                return Ok(None);
            };
            let key = self.root.checkpoint(known.lsn);
            let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
            if etag.is_some() {
                let plain = unseal(&self.cipher, &key, &stored)?;
                check!(
                    Corrupt,
                    Digest::of(&plain) == known.content,
                    "{key} doesn't say what it did when it was stored: it was replaced, and nothing was trimmed"
                );
                return Checkpoint::decode(&key, &plain, self.database, known.lsn).map(Some);
            }
            // Others only delete it once there is a later one, which has as much. Finding it makes it
            // the newest known, so this ends.
            self.load_checkpoint(known.lsn, known.flushed)
                .await
                .with_context(|| format!("{key} is gone"))?;
        }
    }

    /// The first position up to `flushed` that may not be a remnant, or the one after it.
    async fn first_untrimmed(&self, flushed: u64) -> Result<u64> {
        let known = self.past.lock().trimmed;
        let (mut trimmed, mut end) = (known, flushed.saturating_add(1));
        while end.saturating_sub(trimmed) > MAX_TRIMS {
            let middle = trimmed + (end - trimmed) / 2;
            let key = self.root.log(middle);
            let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
            if etag.is_none() {
                return Err(missing(&key));
            }
            match is_remnant(&stored) {
                true => trimmed = middle,
                false => end = middle,
            }
        }
        // Somebody may have died among the last ones.
        Ok(known.max(trimmed.saturating_sub(MAX_TRIMS)) + 1)
    }

    /// The first position up to `end` that isn't a remnant, or the one after it. [`Self::first_untrimmed`] may give one
    /// some before it, and then whoever calls this now and then would read again the SSTs of the last time.
    async fn first_record(&self, end: u64) -> Result<u64> {
        let mut next = self.first_untrimmed(end).await?;
        // One at first: whoever trimmed the last time knows where to go on, and a record is read again to trim it.
        let mut width = 1;
        while next <= end {
            let last = end.min(next.saturating_add(width - 1));
            width = MAX_TRIMS;
            let found = try_join_all((next..=last).map(|lsn| async move {
                let key = self.root.log(lsn);
                let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
                match etag {
                    Some(_) => Ok((!is_remnant(&stored)).then_some(lsn)),
                    None => Err(missing(&key)),
                }
            }));
            if let Some(first) = found.await?.into_iter().flatten().min() {
                return Ok(first);
            }
            next = last + 1;
        }
        let mut known = self.past.lock();
        known.trimmed = known.trimmed.max(end);
        Ok(next)
    }

    /// Leaves a remnant at the position `lsn`. `false` if there was one already.
    pub(super) async fn trim_record(&self, lsn: u64) -> Result<bool> {
        let key = self.root.log(lsn);
        // The remnant, the version of the record that it takes the place of, and what came of it.
        let mut sent: Option<(Vec<u8>, String, anyhow::Error)> = None;
        let mut turn = 0;
        loop {
            let (stored, etag) = insist(&key, || self.backend.get_uncached(&key)).await?;
            let Some(etag) = etag else {
                return Err(missing(&key));
            };
            if is_remnant(&stored) {
                return Ok(sent.is_some_and(|(remnant, ..)| remnant == stored));
            }
            let (remnant, version) = match sent.take() {
                None => {
                    let opened = Opened::new(&key, &stored, &self.cipher)?;
                    if opened.is_fence_of(self.database, lsn) {
                        // It has nothing to free, and whoever gets here is told more than by a remnant.
                        return Ok(false);
                    }
                    let id = opened.id_at(self.database, lsn)?;
                    (self.remnant_of(&key, id, Digest::of(&stored), lsn)?, etag)
                }
                Some((remnant, version, error)) => {
                    check!(
                        Corrupt,
                        version == etag,
                        "{key} changed, and not to what a trimmed record leaves: it was replaced"
                    );
                    turn += 1;
                    if turn == MAX_TURNS {
                        return Err(gave_up(error, &key));
                    }
                    pause(turn - 1).await;
                    (remnant, version)
                }
            };
            let replace = self.backend.put_cas(&key, remnant.clone(), Some(&version));
            let error = match answered(replace, remnant.len()).await {
                Ok(Cas::Ok) => return Ok(true),
                // S3 also answers so to a request that overlaps with another one, of whoever trims too or
                // of this call. What is there tells which it was.
                Ok(Cas::Conflict) => anyhow::anyhow!("the store says that {key} changed, and it is the same"),
                Err(error) if is_definitive(&error) => return Err(error),
                Err(error) => error,
            };
            sent = Some((remnant, version, error));
        }
    }

    /// What a trimmed record leaves at `key`, the position `lsn`.
    pub(super) fn remnant_of(&self, key: &str, id: Id, digest: Digest, lsn: u64) -> Result<Vec<u8>> {
        let remnant = Remnant {
            database: self.database,
            lsn,
            id,
            digest,
        };
        let plain = rmp_serde::to_vec_named(&remnant).with_context(|| format!("encoding what is left of {key}"))?;
        let sealed = self
            .cipher
            .seal(&format!("{key}#remnant"), &plain, CompressionStrategy::None)
            .with_context(|| format!("sealing what is left of {key}"))?;
        Ok(digested([REMNANT.as_slice(), &sealed].concat()))
    }

    /// The positions of the checkpoints listed before the one at `lsn`, in order. Only the last
    /// [`MAX_LISTED_CHECKPOINTS`] of them: those are the ones to go by, and a trim that deletes them leaves the earlier
    /// ones for the next.
    pub(super) async fn checkpoints_before(&self, lsn: u64) -> Result<Vec<u64>> {
        let (prefix, end) = (self.root.checkpoints(), self.root.checkpoint(lsn));
        let mut found = BTreeSet::new();
        let mut from = Some(prefix.clone());
        while let Some(after) = from.filter(|after| *after < end) {
            let page = insist(&prefix, || self.backend.list_page(&prefix, Some(&after), PAGE_KEYS)).await?;
            let listed = page.entries.iter().filter_map(|(key, _)| self.root.checkpoint_of(key));
            for listed in listed.filter(|found| *found < lsn) {
                found.insert(listed);
                if found.len() > MAX_LISTED_CHECKPOINTS {
                    found.pop_first();
                }
            }
            from = page.next_after;
        }
        Ok(found.into_iter().collect())
    }

    async fn delete_checkpoints(&self, positions: &[u64]) -> Result<()> {
        let prefix = self.root.checkpoints();
        for some in positions.chunks(PAGE_KEYS) {
            let keys: Vec<String> = some.iter().map(|lsn| self.root.checkpoint(*lsn)).collect();
            insist(&prefix, || async {
                self.backend.delete_many(&keys).await?.ensure_complete()
            })
            .await?;
        }
        Ok(())
    }
}
