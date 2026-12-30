//! What the records say when they are applied one after another, section 4.5 of
//! `docs/s3db-commit-log.md`. It depends on them and on nothing else, or two processes would
//! have different databases.

use super::Version;
use super::bin::{Digest, Id};
use super::checkpoint::{Checkpoint, Kept, Retired, Table};
use super::lookup::Ssts;
use super::record::{At, Edit, IdempotencyKey, Place, Record, Sst, SstName, VERSION};
use super::rows::{Rows, Stored};
use super::sst::{Live, Row};
use crate::error::{ErrorKind, check, fail};
use anyhow::Result;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// The state of a handle, shared with its snapshots.
pub(super) struct Shared(RwLock<State>);

pub(super) struct State {
    applied: u64,
    /// Of the bytes of the record `applied`.
    digest: Digest,
    tables: Arc<Tables>,
    key_window: u64,
    retention: u64,
    keys: Remembered,
    /// Those of the records that no SST has.
    rows: Rows,
    ssts: Ssts,
    /// The SSTs that aren't needed any more, and since which position, in its order. Nobody deletes
    /// one while it is here.
    retired: VecDeque<(u64, SstName)>,
    /// What this process has stored, or is about to, and no record names. One that is announced for
    /// deletion leaves this, and can't be named any more.
    uploads: HashSet<SstName>,
}

/// The end of the log, as far as this handle knows.
pub(super) struct Tail {
    pub(super) applied: u64,
    pub(super) digest: Digest,
    pub(super) tables: Arc<Tables>,
    /// The rows of the records up to this one are in SSTs.
    pub(super) flushed: u64,
}

/// What a snapshot is made of: all of it as of one position.
pub(super) struct View {
    pub(super) lsn: u64,
    pub(super) flushed: u64,
    pub(super) tables: Arc<Tables>,
    pub(super) ssts: Ssts,
}

/// What the SSTs have of a row, for as long as the rows of the same records are in them.
#[derive(Clone, Copy)]
pub(super) struct Flushed {
    pub(super) up_to: u64,
    /// `None` if it isn't there, also if it was deleted.
    pub(super) version: Option<Version>,
}

/// The version of a row after the last position known.
pub(super) enum Current {
    /// `None` if it isn't there, also if it was deleted.
    Known(Option<Version>),
    /// The SSTs have to be read.
    InSsts,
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
pub(super) enum KeyName {
    Own(Id),
    Client(Id),
}

impl IdempotencyKey {
    pub(super) fn name(&self) -> KeyName {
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

impl Shared {
    /// Of a database without records.
    pub(super) fn new(key_window: u64, retention: u64) -> Self {
        Shared(RwLock::new(State {
            applied: 0,
            digest: Digest::NONE,
            tables: Arc::default(),
            key_window,
            retention,
            keys: Remembered {
                since: 1,
                keys: VecDeque::new(),
                names: HashSet::new(),
            },
            rows: Rows::default(),
            ssts: Arc::default(),
            retired: VecDeque::new(),
            uploads: HashSet::new(),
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
            flushed: state.rows.flushed(),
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

    /// The version of the row after the last position known. `flushed` is what the SSTs said of it,
    /// if they were asked.
    pub(super) fn version(&self, row: At<'_>, flushed: Option<Flushed>) -> Current {
        let state = self.read();
        let up_to = state.rows.flushed();
        if let Some(last) = state.rows.find(row, up_to, u64::MAX) {
            return Current::Known(last.value.is_some().then_some(last.version));
        }
        match flushed {
            Some(flushed) if flushed.up_to == up_to => Current::Known(flushed.version),
            _ if state.ssts.iter().any(|live| live.sst.covers(row)) => Current::InSsts,
            _ => Current::Known(None),
        }
    }

    /// The SSTs with the rows of the records up to the first of the two.
    pub(super) fn ssts(&self) -> (u64, Ssts) {
        let state = self.read();
        (state.rows.flushed(), Arc::clone(&state.ssts))
    }

    /// Whether the SST is still needed, or was until not long ago.
    pub(super) fn may_not_be_deleted(&self, name: &SstName) -> bool {
        let state = self.read();
        state.ssts.iter().any(|live| live.sst.name == *name) || state.retired.iter().any(|(_, retired)| retired == name)
    }

    /// Keeps what the last position known has until [`Self::release`]d.
    pub(super) fn hold(&self) -> View {
        let mut state = self.write();
        let lsn = state.applied;
        state.rows.hold(lsn);
        View {
            lsn,
            flushed: state.rows.flushed(),
            tables: Arc::clone(&state.tables),
            ssts: Arc::clone(&state.ssts),
        }
    }

    pub(super) fn release(&self, view: &View) {
        self.write().rows.release(view.lsn);
    }

    /// The row as `view` has it, which is held: its version, and its value if it wasn't deleted.
    /// `None` if the SSTs have to tell.
    pub(super) fn row(&self, view: &View, row: At<'_>) -> Option<(Version, Option<Vec<u8>>)> {
        let state = self.read();
        let last = state.rows.find(row, view.flushed, view.lsn)?;
        Some((last.version, last.value.clone()))
    }

    /// [`Rows::behind`], of a `view` that is held.
    pub(super) fn rows_behind(&self, view: &View, after: Option<&Place>, bytes: usize) -> Vec<Row> {
        self.read().rows.behind(after, view.flushed, view.lsn, bytes)
    }

    /// An SST with this name is about to be stored. To be called before that, so that no record
    /// that announces it for deletion is missed.
    pub(super) fn uploads(&self, name: &SstName) {
        self.write().uploads.insert(name.clone());
    }

    /// Whether a record may name it: it was stored by this process, and nobody has announced it for
    /// deletion.
    pub(super) fn may_name(&self, name: &SstName) -> bool {
        self.read().uploads.contains(name)
    }

    /// The state to store, of `database`. `None` if there are no records.
    pub(super) fn checkpoint(&self, database: Id) -> Option<Checkpoint> {
        let state = self.read();
        (state.applied > 0).then(|| state.checkpoint(database))
    }

    /// Goes on to a later state. One that isn't is fine: others may have followed the log since it
    /// was asked for, and a handle never goes back.
    pub(super) fn jump(&self, later: State) {
        let mut state = self.write();
        // Nor to one with rows that are here already.
        if later.rows.flushed() < state.applied || later.applied <= state.applied {
            return;
        }
        let mut rows = std::mem::take(&mut state.rows);
        rows.go_on_to(later.rows);
        // What was stored and not named is forgotten with the rest: it may have been announced for
        // deletion in a record that nobody can read any more.
        *state = State { rows, ..later };
    }

    pub(super) fn forget_uploads(&self, names: &[SstName]) {
        let uploads = &mut self.write().uploads;
        for name in names {
            uploads.remove(name);
        }
    }
}

impl State {
    /// That of `checkpoint`, which is well formed, without the rows that only the log has.
    pub(super) fn of(checkpoint: Checkpoint) -> Self {
        let ssts = checkpoint.sst.into_iter().map(|sst| Arc::new(Live::new(sst)));
        let mut ssts: Vec<_> = ssts.collect();
        ssts.sort_by_key(|live| std::cmp::Reverse(live.sst.newest));
        let mut keys = Remembered {
            since: checkpoint.keys_since,
            keys: VecDeque::with_capacity(checkpoint.keys.len()),
            names: HashSet::with_capacity(checkpoint.keys.len()),
        };
        for remembered in checkpoint.keys {
            let (lsn, index) = remembered.at;
            keys.remember(Version { lsn, index }, remembered.key);
        }
        let tables = checkpoint.tables.into_iter().map(|table| (table.name, table.id));
        State {
            applied: checkpoint.applied,
            digest: checkpoint.digest,
            tables: Arc::new(Tables(tables.collect())),
            key_window: checkpoint.options.key_window,
            retention: checkpoint.options.retention,
            keys,
            rows: Rows::after(checkpoint.flushed),
            ssts: Arc::new(ssts),
            retired: checkpoint
                .retired
                .into_iter()
                .map(|gone| (gone.at, gone.name))
                .collect(),
            uploads: HashSet::new(),
        }
    }

    fn checkpoint(&self, database: Id) -> Checkpoint {
        let tables = self.tables.0.iter().map(|(name, id)| Table {
            id: *id,
            name: name.clone(),
        });
        let mut tables: Vec<_> = tables.collect();
        tables.sort_unstable_by_key(|table| table.id);
        let mut sst: Vec<_> = self.ssts.iter().map(|live| live.sst.clone()).collect();
        sst.sort_unstable_by(|a, b| (a.level, &a.name).cmp(&(b.level, &b.name)));
        let retired = self.retired.iter().map(|(at, name)| Retired {
            name: name.clone(),
            at: *at,
        });
        let mut retired: Vec<_> = retired.collect();
        // Those of one record are in the order of its changes.
        retired.sort_unstable_by(|a, b| (a.at, &a.name).cmp(&(b.at, &b.name)));
        Checkpoint {
            requires: VERSION,
            database,
            applied: self.applied,
            flushed: self.rows.flushed(),
            digest: self.digest,
            next_table: tables.last().map_or(1, |table| table.id.saturating_add(1)),
            tables,
            sst,
            retired,
            options: Kept {
                key_window: self.key_window,
                retention: self.retention,
            },
            keys_since: self.keys.since,
            keys: self.keys.keys.iter().cloned().map(Into::into).collect(),
        }
    }

    /// Adds the rows of a record that the state counts already, but for them.
    pub(super) fn restore_rows(&mut self, key: &str, record: Record) -> Result<()> {
        for (index, txn) in (0..).zip(record.txns) {
            check!(
                Config,
                txn.data.is_none(),
                "{key} has a transaction with its rows in another object: use a newer version of s3db"
            );
            let version = Version { lsn: record.lsn, index };
            for write in txn.writes {
                check!(
                    Corrupt,
                    self.tables.has(write.table),
                    "{key} writes to a table that doesn't exist"
                );
                let value = write.value.map(|value| value.0);
                self.rows.write(write.table, write.key.0, Stored { version, value });
            }
        }
        Ok(())
    }

    fn apply(&mut self, key: &str, record: Record, digest: Digest) -> Result<()> {
        let lsn = record.lsn;
        check!(
            Corrupt,
            self.applied.checked_add(1) == Some(lsn) && record.previous == self.digest,
            "{key} doesn't follow the record before it: one of them was replaced"
        );

        // The next one is always asked for. Only a checkpoint that was forged gets anywhere near.
        check!(Corrupt, lsn < u64::MAX, "{key} is past the end of any log");

        let mut tables = Arc::clone(&self.tables);
        let (mut key_window, mut retention) = (self.key_window, self.retention);
        let mut flushed = self.rows.flushed();
        let mut ssts = Arc::clone(&self.ssts);
        let mut retired = Vec::new();
        let mut announced = Vec::new();
        for edit in record.edits {
            // Whoever wrote the record knew all of the log before it, so an edit that doesn't
            // hold is a mistake of theirs. Passed over the same way by every process.
            let holds = match edit {
                Edit::Noop => true,
                Edit::Candidates { names } => {
                    announced.extend(names);
                    true
                }
                Edit::CreateTable { name } => {
                    let is_free = tables.id(&name).is_none();
                    if is_free {
                        Arc::make_mut(&mut tables).create(name)?;
                    }
                    is_free
                }
                Edit::Options {
                    key_window: window,
                    retention: kept,
                } => {
                    let holds = window > 0 && kept > 0;
                    if holds {
                        (key_window, retention) = (window, kept);
                    }
                    holds
                }
                Edit::Tables { from, to, remove, add } => {
                    let is_live = |name: &SstName| ssts.iter().any(|live| live.sst.name == *name);
                    let was_retired = |name: &SstName| {
                        let mut all = self.retired.iter().map(|(_, name)| name).chain(&retired);
                        all.any(|retired| retired == name)
                    };
                    let is_new = |sst: &Sst| !is_live(&sst.name) && !was_retired(&sst.name);
                    let holds = from == flushed
                        && (from..lsn).contains(&to)
                        && remove.iter().all(is_live)
                        && add.iter().all(is_new);
                    if holds {
                        check!(
                            Corrupt,
                            !self.rows.would_lose(from, to, &add),
                            "{key} moves rows out of the log, and names no SST that has them"
                        );
                        flushed = to;
                        let ssts = Arc::make_mut(&mut ssts);
                        ssts.retain(|live| !remove.contains(&live.sst.name));
                        ssts.extend(add.into_iter().map(|sst| Arc::new(Live::new(sst))));
                        ssts.sort_by_key(|live| std::cmp::Reverse(live.sst.newest));
                        retired.extend(remove);
                    }
                    holds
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
        self.retention = retention;
        self.ssts = ssts;
        self.retired.extend(retired.into_iter().map(|name| (lsn, name)));
        while self
            .retired
            .pop_front_if(|(at, _)| at.saturating_add(retention) <= lsn)
            .is_some()
        {}
        self.uploads.retain(|name| !announced.iter().any(|gone| gone.is(name)));
        self.rows.flush(flushed);
        Ok(())
    }
}
