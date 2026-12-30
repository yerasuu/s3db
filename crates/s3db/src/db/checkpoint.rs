//! The state as of a position, stored so that nobody has to read the records before it: sections
//! 4.5, 7.1 and 8.2 of `docs/s3db-commit-log.md`.
//!
//! A listing only proposes which one is the newest. What shows that it wasn't is the log: a record
//! that was trimmed is only so because a later checkpoint has what it said. Two of them do, so one that is
//! damaged is passed over: the one before it and the log tell the same.

use super::Version;
use super::ahead::MAX_READS;
use super::bin::{Digest, Id, digested};
use super::format::{decode, unseal};
use super::forms::before_digest;
use super::log::Log;
use super::patience::{MAX_TURNS, answered, gave_up, insist, is_definitive, pause};
use super::record::{IdempotencyKey, Opened, Sst, SstName, VERSION, is_remnant};
use super::state::{Keyed, State};
use super::thread::computed;
use crate::backend::Cas;
use crate::cipher::{Cipher, CompressionStrategy};
use crate::error::{ErrorKind, check, fail, is_corrupt};
use anyhow::{Context, Result};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::pin::pin;
use std::sync::Arc;

const COMPRESSION: CompressionStrategy = CompressionStrategy::auto(4096);
/// A checkpoint with more things than this takes too long to seal for the thread of the caller, and it can't
/// be done in parts.
const SEALED_HERE: usize = 1024;
pub(super) const PAGE_KEYS: usize = 1000;

/// Its bytes depend on the records up to `applied` and on nothing else, so all the lists have an
/// order: two processes that store the same one compare them.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Checkpoint {
    pub(super) requires: u32,
    pub(super) database: Id,
    pub(super) applied: u64,
    /// The rows of the records after this one are only in the log.
    pub(super) flushed: u64,
    /// Of the stored bytes of the record `applied`.
    pub(super) digest: Digest,
    pub(super) next_table: u32,
    pub(super) tables: Vec<Table>,
    pub(super) sst: Vec<Sst>,
    pub(super) retired: Vec<Retired>,
    pub(super) options: Kept,
    /// How many transactions the records up to `applied` have.
    pub(super) committed: u64,
    pub(super) keys_since: u64,
    pub(super) keys: Vec<Remembered>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Table {
    pub(super) id: u32,
    pub(super) name: String,
}

/// An SST or the object of a transaction that isn't needed any more.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Retired {
    pub(super) name: SstName,
    /// The position since which it isn't.
    pub(super) at: u64,
    /// How many transactions there were up to that position.
    pub(super) committed: u64,
}

impl Retired {
    /// Whether nobody may delete it yet, with the records up to `applied`, which have `committed` transactions.
    ///
    /// Both have to pass. Records alone aren't commits: maintenance adds some without any. And a single record can
    /// have a thousand, which would leave those who still read it no time at all.
    pub(super) fn is_kept(&self, retention: u64, applied: u64, committed: u64) -> bool {
        let has_passed = |since: u64, now: u64| now.saturating_sub(since) >= retention;
        !(has_passed(self.at, applied) && has_passed(self.committed, committed))
    }

    /// In the order of the log, and in that of their names within a record.
    fn is_before(&self, other: &Self) -> bool {
        (self.at, &self.name) < (other.at, &other.name)
            && match self.at == other.at {
                true => self.committed == other.committed,
                false => self.committed <= other.committed,
            }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Kept {
    pub(super) key_window: u64,
    pub(super) retention: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Remembered {
    pub(super) at: (u64, u32),
    /// How many transactions there were up to this one.
    pub(super) number: u64,
    pub(super) key: IdempotencyKey,
}

/// What the checkpoints of every version have, whatever else a newer one adds.
#[derive(Deserialize)]
struct Header {
    requires: u32,
    database: Id,
}

impl Checkpoint {
    /// The one at `lsn`, whose key is `key`, from what is `stored` there. Also what is inside its seal.
    pub(super) fn open(log: &Log, key: &str, stored: &[u8], lsn: u64) -> Result<(Self, Vec<u8>)> {
        let plain = unseal(&log.cipher, key, stored)?;
        Ok((Self::decode(key, &plain, log.database, lsn)?, plain))
    }

    /// The one of `database` at `lsn`, from what is inside the seal of the object `key`.
    pub(super) fn decode(key: &str, plain: &[u8], database: Id, lsn: u64) -> Result<Self> {
        check_header(key, plain, database)?;
        let checkpoint: Checkpoint = decode(key, plain)?;
        check!(
            Corrupt,
            checkpoint.applied == lsn,
            "{key} has the checkpoint of another place: it was copied there"
        );
        checkpoint.check(key)?;
        Ok(checkpoint)
    }

    /// Also before storing one: the records that it stands for may be trimmed once it is there.
    fn check(&self, key: &str) -> Result<()> {
        check!(
            Corrupt,
            self.requires == VERSION && self.has_its_positions() && self.has_its_tables() && self.has_its_keys(),
            "{key} breaks the rules of its format: it is damaged"
        );
        Ok(())
    }

    fn has_its_positions(&self) -> bool {
        let Kept { key_window, retention } = self.options;
        // The record that says up to where the rows are flushed comes after them.
        self.flushed < self.applied
            // There has to be a next one.
            && self.applied < u64::MAX
            && key_window > 0
            && retention > 0
            && self.sst.is_sorted_by(|a, b| (a.level, &a.name) < (b.level, &b.name))
            && self.sst.iter().all(|sst| sst.is_well_formed(self.flushed))
            && self.retired.is_sorted_by(Retired::is_before)
            && self.retired.iter().all(|gone| {
                gone.at <= self.applied
                    && gone.committed <= self.committed
                    && gone.is_kept(retention, self.applied, self.committed)
            })
    }

    fn has_its_tables(&self) -> bool {
        let mut names = HashSet::new();
        // Without gaps, since none can be deleted.
        let are_numbered = (1..).zip(&self.tables).all(|(id, table)| table.id == id);
        are_numbered
            && u32::try_from(self.tables.len())
                .ok()
                .and_then(|last| last.checked_add(1))
                == Some(self.next_table)
            && self.tables.iter().all(|table| names.insert(table.name.as_str()))
    }

    fn has_its_keys(&self) -> bool {
        let mut names = HashSet::new();
        let forgotten = self.committed.saturating_sub(self.options.key_window);
        // The number of the first transaction of its record, if there can be so many before it in the record.
        let first = |key: &Remembered| key.number.checked_sub(u64::from(key.at.1)).filter(|first| *first > 0);
        (1..=self.applied + 1).contains(&self.keys_since)
            && self.keys.is_sorted_by(|a, b| {
                a.at < b.at
                    && match a.at.0 == b.at.0 {
                        true => first(a) == first(b),
                        false => first(b) > Some(a.number),
                    }
            })
            && self.keys.iter().all(|remembered| {
                let (lsn, number) = (remembered.at.0, remembered.number);
                first(remembered).is_some()
                    && number > forgotten
                    && number <= self.committed
                    // Others of the same record as the last one forgotten may be left.
                    && (self.keys_since.max(2) - 1..=self.applied).contains(&lsn)
                    && names.insert(remembered.key.name())
            })
    }

    /// How many things it lists.
    fn len(&self) -> usize {
        self.tables.len() + self.sst.len() + self.retired.len() + self.keys.len()
    }

    /// [`Self::seal`], in a thread apart if it takes long.
    pub(super) async fn sealed(self, key: &str, cipher: &Arc<Cipher>) -> Result<(Vec<u8>, Vec<u8>)> {
        if self.len() <= SEALED_HERE {
            return self.seal(key, cipher);
        }
        let (key, cipher) = (key.to_string(), Arc::clone(cipher));
        let sealing = computed(move || self.seal(&key, &cipher));
        sealing.await.context("sealing the checkpoint")?
    }

    /// What goes inside the seal, and the object.
    fn seal(&self, key: &str, cipher: &Cipher) -> Result<(Vec<u8>, Vec<u8>)> {
        self.check(key)?;
        let plain = rmp_serde::to_vec_named(self).with_context(|| format!("encoding {key}"))?;
        let sealed = cipher.seal(key, &plain, COMPRESSION);
        let object = sealed.map(digested).with_context(|| format!("sealing {key}"))?;
        Ok((plain, object))
    }
}

/// Before the strict decoding, which would take a field of a newer version for damage.
fn check_header(key: &str, plain: &[u8], of: Id) -> Result<()> {
    let Header { requires, database } = decode(key, plain)?;
    check!(
        Corrupt,
        database == of,
        "{key} has the checkpoint of another database: it was copied there"
    );
    check!(
        Config,
        requires <= VERSION,
        "{key} needs format {requires}, and this version of s3db knows up to {VERSION}: use a newer one"
    );
    Ok(())
}

/// An error unless what is `stored` at `key` is a checkpoint of the database `of`.
pub(super) fn check_is_of(cipher: &Cipher, key: &str, stored: &[u8], of: Id) -> Result<()> {
    check_header(key, &unseal(cipher, key, stored)?, of)
}

/// The database that the checkpoint `stored` at `key`, the position `lsn`, says that it is of. All of it has to be sound:
/// nothing else says so.
pub(super) fn database_of_checkpoint(cipher: &Cipher, key: &str, stored: &[u8], lsn: u64) -> Result<Id> {
    let plain = unseal(cipher, key, stored)?;
    let Header { database, .. } = decode(key, &plain)?;
    Checkpoint::decode(key, &plain, database, lsn)?;
    Ok(database)
}

/// Nobody gets an error for it, and there is one less to fall back on.
pub(super) fn warn_of_damage(key: &str, error: &anyhow::Error) {
    let error = format!("{error:#}");
    tracing::warn!(target: "s3db::db", key, error, "passed over a damaged checkpoint");
}

/// What came of a checkpoint that was listed.
enum Load {
    Done,
    /// A later one took its place, and it was deleted.
    Gone,
    /// The record at this position was trimmed, so there is a later one.
    Trimmed(u64),
    /// What is there is no checkpoint of this database at that position. The log is sound for all that is known.
    Damaged(anyhow::Error),
}

/// What there is where this handle is storing a checkpoint.
enum There {
    Nothing,
    Same,
    /// Not what anybody stored: its digest is of something else. With its etag.
    Damaged(String),
}

/// The position that a checkpoint was asked for, once it is stored. 0 if there are no records.
pub(super) enum Placed {
    /// Nothing was there before.
    New(u64),
    Known(u64),
}

impl Log {
    /// Follows the log and stores its state.
    pub(super) async fn checkpoint(&self) -> Result<Placed> {
        // A handle that only does this would never see anything new.
        self.follow().await?;
        let Some(checkpoint) = self.state.checkpoint(self.database) else {
            return Ok(Placed::Known(0));
        };
        let (lsn, flushed) = (checkpoint.applied, checkpoint.flushed);
        let key = self.root.checkpoint(lsn);
        let (plain, sealed) = checkpoint.sealed(&key, &self.cipher).await?;
        // The etag of what is damaged there, and nothing else is ever replaced.
        let mut damaged: Option<String> = None;
        let mut turn = 0;
        loop {
            let put = self.backend.put_cas(&key, sealed.clone(), damaged.as_deref());
            let error = match answered(put, sealed.len()).await {
                Ok(Cas::Ok) => {
                    self.past.has_checkpoint(lsn, flushed, &plain);
                    return Ok(match damaged {
                        None => Placed::New(lsn),
                        Some(_) => Placed::Known(lsn),
                    });
                }
                Ok(Cas::Conflict) => anyhow::anyhow!("the store says that {key} changed, and it is the same"),
                Err(error) if is_definitive(&error) => return Err(error),
                Err(error) => error,
            };
            match self.look_at(&key, &plain).await? {
                There::Nothing => damaged = None,
                There::Same => {
                    self.past.has_checkpoint(lsn, flushed, &plain);
                    return Ok(Placed::Known(lsn));
                }
                There::Damaged(etag) => {
                    if damaged.is_none() {
                        self.may_replace(&key).await?;
                    }
                    damaged = Some(etag);
                }
            }
            turn += 1;
            if turn == MAX_TURNS {
                return Err(gave_up(error, &key));
            }
            pause(turn - 1).await;
        }
    }

    /// Whether the checkpoint at `key` is stored, by this handle or by another one. If it is whole it has to say
    /// what is in `plain`: if it doesn't, one of the two would lose what the other has.
    ///
    /// Also one that is whole and doesn't open is an error: it may be sealed under a key that this process
    /// wasn't given.
    async fn look_at(&self, key: &str, plain: &[u8]) -> Result<There> {
        let (stored, etag) = insist(key, || self.backend.get_uncached(key)).await?;
        let Some(etag) = etag else {
            return Ok(There::Nothing);
        };
        if before_digest(&stored).is_none() {
            return Ok(There::Damaged(etag));
        }
        let stored = unseal(&self.cipher, key, &stored)?;
        if stored != plain {
            check_header(key, &stored, self.database)?;
            fail!(
                Corrupt,
                "{key} doesn't say the same as the log up to there: one of the two is damaged"
            );
        }
        Ok(There::Same)
    }

    /// An error if the damaged checkpoint at `key` may be of another database: one that was created here since this
    /// one was destroyed, which a handle that was left behind doesn't know.
    async fn may_replace(&self, key: &str) -> Result<()> {
        check!(
            Corrupt,
            self.place().still_has(self.database).await?,
            "{key} is damaged, and it isn't replaced: {} isn't that of this database any more",
            self.root.format()
        );
        tracing::warn!(target: "s3db::db", key, "replacing a damaged checkpoint");
        Ok(())
    }

    /// Goes on to the newest checkpoint, if there is any after the position `after`. If `trimmed`
    /// isn't 0, there has to be one that covers that position, as its record was trimmed, or nothing
    /// else would have it. If another call takes the state past `trimmed` meanwhile, none is needed.
    ///
    /// One that is damaged is passed over for the one before it, or for none if the log is whole. Whoever
    /// follows the log from there checks that it gets as far as that one did.
    pub(super) async fn load_checkpoint(&self, mut after: u64, mut trimmed: u64) -> Result<()> {
        let mut tried = HashSet::new();
        let mut damage = None;
        let mut turn = 0;
        // Whoever trims looks for one with the state past it from the start, and does need it.
        let is_behind = self.state.applied() < trimmed;
        loop {
            if is_behind && self.state.applied() >= trimmed {
                return Ok(());
            }
            if let Some(lsn) = self.newest_checkpoint(after, &tried).await? {
                // One more each time, so this ends: it only has to insist with a listing that
                // doesn't show what there is.
                tried.insert(lsn);
                turn = 0;
                match self.load(lsn, trimmed).await? {
                    Load::Done => return Ok(()),
                    Load::Gone => {}
                    // Those before it cover less.
                    Load::Trimmed(at) => (after, trimmed) = (lsn, at),
                    Load::Damaged(error) => {
                        warn_of_damage(&self.root.checkpoint(lsn), &error);
                        self.past.has_damaged(lsn);
                        damage.get_or_insert(error);
                    }
                }
                continue;
            }
            if trimmed == 0 {
                return Ok(());
            }
            turn += 1;
            if turn == 1 {
                // Then they are gone for good. Whether `FORMAT` is there at all is of no matter here.
                self.place().still_has(self.database).await?;
            }
            if turn == MAX_TURNS {
                let record = self.root.log(trimmed);
                return Err(match damage {
                    Some(error) => ErrorKind::Corrupt.context(
                        error,
                        format!("no checkpoint that can be read has what {record} said: restore one from a backup"),
                    ),
                    None => ErrorKind::Corrupt.tag(anyhow::anyhow!(
                        "there is no checkpoint with what {record} said: it was lost, or the store doesn't list it"
                    )),
                });
            }
            pause(turn - 1).await;
        }
    }

    /// The position of the newest checkpoint listed after `after`, but for those that were `tried`.
    async fn newest_checkpoint(&self, after: u64, tried: &HashSet<u64>) -> Result<Option<u64>> {
        let prefix = self.root.checkpoints();
        let mut newest = None;
        let mut from = Some(self.root.checkpoint(after));
        while let Some(last) = from {
            let page = insist(&prefix, || self.backend.list_page(&prefix, Some(&last), PAGE_KEYS)).await?;
            let listed = page.entries.iter().filter_map(|(key, _)| self.root.checkpoint_of(key));
            let untried = listed.filter(|lsn| *lsn > after && !tried.contains(lsn));
            newest = untried.chain(newest).max();
            from = page.next_after;
        }
        Ok(newest)
    }

    /// Goes on to the checkpoint `lsn`, with the rows that only the log has. The state changes at
    /// the end, once all of it was read.
    async fn load(&self, lsn: u64, trimmed: u64) -> Result<Load> {
        let at = self.root.checkpoint(lsn);
        let (stored, etag) = insist(&at, || self.backend.get_uncached(&at)).await?;
        if etag.is_none() {
            return Ok(Load::Gone);
        }
        let (checkpoint, plain) = match Checkpoint::open(self, &at, &stored, lsn) {
            Err(error) if is_corrupt(&error) => return Ok(Load::Damaged(error)),
            opened => opened?,
        };
        drop(stored);
        let Checkpoint { flushed, digest, .. } = checkpoint;
        if flushed < trimmed {
            return Ok(Load::Trimmed(trimmed));
        }
        let mut state = State::of(checkpoint);
        let reads = futures::stream::iter(flushed + 1..=lsn).map(|lsn| async move {
            let key = self.root.log(lsn);
            let read = insist(&key, || self.backend.get_uncached(&key)).await;
            read.map(|(stored, etag)| (lsn, key, stored, etag))
        });
        let mut reads = pin!(reads.buffered(MAX_READS));
        let mut last = None;
        while let Some(read) = reads.next().await {
            let (lsn, key, stored, etag) = read?;
            check!(
                Corrupt,
                etag.is_some(),
                "{key} is missing, and {at} needs it: restore it from a backup"
            );
            if is_remnant(&stored) {
                return Ok(Load::Trimmed(lsn));
            }
            // Not in a thread for what blocks: there may be none left until this ends, if those who wait for it
            // have them all. So the thread of the caller is kept for one record at most.
            tokio::task::yield_now().await;
            let record = Opened::new(&key, &stored, &self.cipher)?.record(self.database, lsn)?;
            check!(
                Corrupt,
                last.is_none_or(|last| record.previous == last),
                "{key} doesn't follow the record before it: one of them was replaced"
            );
            last = Some(Digest::of(&stored));
            state.restore_rows(&key, record).await?;
        }
        check!(
            Corrupt,
            last == Some(digest),
            "{} isn't the record that {at} was made from: one of the two was replaced",
            self.root.log(lsn)
        );
        self.past.has_checkpoint(lsn, flushed, &plain);
        self.state.jump(state);
        Ok(Load::Done)
    }
}

impl From<Keyed> for Remembered {
    fn from(Keyed { version, number, key }: Keyed) -> Self {
        let at = (version.lsn, version.index);
        Remembered { at, number, key }
    }
}

impl From<Remembered> for Keyed {
    fn from(Remembered { at, number, key }: Remembered) -> Self {
        let (lsn, index) = at;
        let version = Version { lsn, index };
        Keyed { version, number, key }
    }
}
