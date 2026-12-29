//! What the records say when they are applied one after another, section 4.5 of
//! `docs/s3db-commit-log.md`. It depends on them and on nothing else, or two processes would
//! have different databases.

use super::Version;
use super::bin::{Digest, Id};
use super::record::{Edit, IdempotencyKey, Record};
use crate::error::{ErrorKind, check, fail};
use anyhow::Result;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// The state of a handle, shared with its snapshots.
pub(super) struct Shared(RwLock<State>);

struct State {
    applied: u64,
    /// Of the bytes of the record `applied`.
    digest: Digest,
    tables: Arc<Tables>,
    key_window: u64,
    keys: Remembered,
    rows: Rows,
}

/// The end of the log, as far as this handle knows.
pub(super) struct Tail {
    pub(super) applied: u64,
    pub(super) digest: Digest,
    pub(super) tables: Arc<Tables>,
}

/// The tables by name. Their identifiers go from 1 up without gaps, since none can be
/// deleted.
#[derive(Clone, Default)]
pub(super) struct Tables(BTreeMap<String, u32>);

impl Tables {
    pub(super) fn id(&self, name: &str) -> Option<u32> {
        self.0.get(name).copied()
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    fn has(&self, id: u32) -> bool {
        id > 0 && usize::try_from(id).is_ok_and(|id| id <= self.0.len())
    }

    fn create(&mut self, name: String) -> Result<()> {
        let Some(id) = u32::try_from(self.0.len()).ok().and_then(|last| last.checked_add(1)) else {
            fail!(Corrupt, "the log creates more tables than there are identifiers for");
        };
        self.0.insert(name, id);
        Ok(())
    }
}

pub(super) fn no_table(name: &str) -> anyhow::Error {
    ErrorKind::NotFound.tag(anyhow::anyhow!("there is no table {name:?}"))
}

/// The idempotency keys of the transactions from position `since` on.
struct Remembered {
    since: u64,
    /// In the order of the log.
    keys: VecDeque<(Version, IdempotencyKey)>,
    names: HashSet<KeyName>,
}

/// Which key it is. One of a client is never one of this crate's, whatever its bytes.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum KeyName {
    Own(Id),
    Client(Id),
}

impl IdempotencyKey {
    fn name(&self) -> KeyName {
        match self {
            IdempotencyKey::Own { id, .. } => KeyName::Own(*id),
            IdempotencyKey::Client { id, .. } => KeyName::Client(*id),
        }
    }
}

impl Remembered {
    fn remember(&mut self, at: Version, key: IdempotencyKey) {
        self.names.insert(key.name());
        self.keys.push_back((at, key));
    }

    fn forget_before(&mut self, since: u64) {
        self.since = self.since.max(since);
        while let Some((_, key)) = self.keys.pop_front_if(|(at, _)| at.lsn < self.since) {
            self.names.remove(&key.name());
        }
    }
}

/// The versions of each row that somebody can still read, oldest first.
#[derive(Default)]
struct Rows {
    tables: BTreeMap<u32, BTreeMap<Vec<u8>, Vec<Stored>>>,
    /// How many snapshots there are of each position.
    snapshots: BTreeMap<u64, usize>,
}

struct Stored {
    version: Version,
    /// `None` for a deletion.
    value: Option<Vec<u8>>,
}

impl Rows {
    fn write(&mut self, table: u32, key: Vec<u8>, new: Stored) {
        let versions = self.tables.entry(table).or_default().entry(key).or_default();
        // A replaced version only matters to the snapshots taken while it was the last one.
        // Nobody would drop it otherwise: a row that is written often would keep them all.
        let mut next = new.version.lsn;
        let mut kept: Vec<Stored> = std::mem::take(versions)
            .into_iter()
            .rev()
            .filter(|old| {
                let is_seen = self.snapshots.range(old.version.lsn..next).next().is_some();
                next = old.version.lsn;
                is_seen
            })
            .collect();
        kept.reverse();
        kept.push(new);
        *versions = kept;
    }
}

impl Shared {
    /// Of a database without records.
    pub(super) fn new(key_window: u64) -> Self {
        Shared(RwLock::new(State {
            applied: 0,
            digest: Digest::NONE,
            tables: Arc::default(),
            key_window,
            keys: Remembered {
                since: 1,
                keys: VecDeque::new(),
                names: HashSet::new(),
            },
            rows: Rows::default(),
        }))
    }

    // Not poisoned for good: `State::apply` changes nothing until it can't fail.
    fn read(&self) -> RwLockReadGuard<'_, State> {
        self.0.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, State> {
        self.0.write().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn applied(&self) -> u64 {
        self.read().applied
    }

    pub(super) fn tail(&self) -> Tail {
        let state = self.read();
        Tail {
            applied: state.applied,
            digest: state.digest,
            tables: Arc::clone(&state.tables),
        }
    }

    /// Applies the record at `key`, whose stored bytes have this `digest`. One that is applied
    /// already is fine: several calls follow the log at once, and all of them read the same.
    ///
    /// # Errors
    ///
    /// Nothing is applied.
    pub(super) fn apply(&self, key: &str, record: Record, digest: Digest) -> Result<()> {
        let mut state = self.write();
        match record.lsn <= state.applied {
            true => Ok(()),
            false => state.apply(key, record, digest),
        }
    }

    /// The version of the row after the last position known. `None` if it isn't there, also if
    /// it was deleted.
    pub(super) fn version(&self, table: u32, key: &[u8]) -> Option<Version> {
        let state = self.read();
        let last = state.rows.tables.get(&table)?.get(key)?.last()?;
        last.value.is_some().then_some(last.version)
    }

    /// Keeps what the last position known has until [`Self::release`]d.
    pub(super) fn hold(&self) -> (u64, Arc<Tables>) {
        let mut state = self.write();
        let lsn = state.applied;
        *state.rows.snapshots.entry(lsn).or_default() += 1;
        (lsn, Arc::clone(&state.tables))
    }

    pub(super) fn release(&self, lsn: u64) {
        let snapshots = &mut self.write().rows.snapshots;
        if let Some(count) = snapshots.get_mut(&lsn) {
            *count -= 1;
            if *count == 0 {
                snapshots.remove(&lsn);
            }
        }
    }

    /// The row as of `lsn`, a position that is [`Self::hold`].
    pub(super) fn row(&self, lsn: u64, table: u32, key: &[u8]) -> Option<(Version, Vec<u8>)> {
        let state = self.read();
        let versions = state.rows.tables.get(&table)?.get(key)?;
        let last = versions.iter().rev().find(|stored| stored.version.lsn <= lsn)?;
        Some((last.version, last.value.clone()?))
    }
}

impl State {
    fn apply(&mut self, key: &str, record: Record, digest: Digest) -> Result<()> {
        let lsn = record.lsn;
        check!(
            Corrupt,
            self.applied.checked_add(1) == Some(lsn) && record.previous == self.digest,
            "{key} doesn't follow the record before it: one of them was replaced"
        );

        let mut tables = Arc::clone(&self.tables);
        let mut key_window = self.key_window;
        for edit in record.edits {
            // Whoever wrote the record knew all of the log before it, so an edit that doesn't
            // hold is a mistake of theirs. Passed over the same way by every process.
            let holds = match edit {
                Edit::Noop | Edit::Candidates { .. } => true,
                Edit::CreateTable { name } => {
                    let is_free = tables.id(&name).is_none();
                    if is_free {
                        Arc::make_mut(&mut tables).create(name)?;
                    }
                    is_free
                }
                Edit::Options {
                    key_window: window,
                    retention,
                } => {
                    let holds = window > 0 && retention > 0;
                    if holds {
                        key_window = window;
                    }
                    holds
                }
                // Nothing was moved out of the log yet, and no SST is live.
                Edit::Tables { from, to, remove, .. } => {
                    let holds = from == 0 && to < lsn && remove.is_empty();
                    check!(Config, !holds, "{key} moves rows to SSTs: use a newer version of s3db");
                    false
                }
            };
            if !holds {
                tracing::warn!(target: "s3db::db", lsn, "passed over a change that doesn't hold in its position");
            }
        }

        let mut used = HashSet::new();
        for txn in &record.txns {
            check!(
                Corrupt,
                txn.writes.iter().all(|write| tables.has(write.table)),
                "{key} writes to a table that doesn't exist"
            );
            check!(
                Config,
                txn.data.is_none(),
                "{key} has a transaction with its rows in another object: use a newer version of s3db"
            );
            if let Some(name) = txn.key.as_ref().map(IdempotencyKey::name) {
                check!(
                    Corrupt,
                    !self.keys.names.contains(&name) && used.insert(name),
                    "{key} repeats a transaction that is in the log already"
                );
            }
        }

        // From here on nothing fails.
        for (index, txn) in (0..).zip(record.txns) {
            let version = Version { lsn, index };
            for write in txn.writes {
                let value = write.value.map(|value| value.0);
                self.rows.write(write.table, write.key.0, Stored { version, value });
            }
            if let Some(key) = txn.key {
                self.keys.remember(version, key);
            }
        }
        self.keys.forget_before((lsn + 1).saturating_sub(key_window));
        self.applied = lsn;
        self.digest = digest;
        self.tables = tables;
        self.key_window = key_window;
        Ok(())
    }
}
