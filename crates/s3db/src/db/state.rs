//! What the records say when they are applied one after another, section 4.5 of
//! `docs/s3db-commit-log.md`. It depends on them and on nothing else, or two processes would
//! have different databases.

use super::Version;
use super::bin::{Digest, Id};
use super::checkpoint::{Checkpoint, Kept, Retired, Table};
use super::lookup::{Objects, Ssts};
use super::record::{At, Data, Edit, IdempotencyKey, Place, Record, Sst, SstName, VERSION, at};
use super::rows::{AT_ONCE, Released, Rows, Stored, Sweep};
use super::sst::{Live, Row};
use crate::error::{ErrorKind, check, fail};
use anyhow::Result;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// How long whoever goes over all the rows lets others go first each time, at most. Waking up takes
/// far less, unless the machine is so busy that there is no point in waiting for them.
const MAX_COURTESY: Duration = Duration::from_millis(1);

/// The state of a handle, shared with its snapshots.
pub(super) struct Shared {
    state: RwLock<State>,
    /// How many times somebody found it locked and had to wait, and how many of them got it since.
    waited: AtomicU64,
    got_it: AtomicU64,
    /// How far [`Self::losing`] got with the record of this digest, the last one that it went over. That
    /// holds for as long as anybody asks: the record has the digest of the one before it, so the state it is
    /// checked against is always the same one, and what is swept meanwhile was flushed before.
    checked: Mutex<Option<(Digest, Checked)>>,
    sweeping: Mutex<Sweeping>,
    /// [`State::unflushed_bytes`], without locking it.
    unflushed_bytes: AtomicUsize,
    /// They were less than before, or may be after [`Self::sweep_rest`]. Only the committer waits for it.
    freed: Notify,
}

/// Whether anybody is [sweeping](Shared::sweep). Each pass goes over all the rows, so two at once would
/// only be in the way of each other, and of everybody else.
#[derive(Default)]
struct Sweeping {
    is_running: bool,
    /// There may be more to free since the last pass started.
    is_asked_for: bool,
    /// There may be more to free, which is left for when somebody needs the memory.
    is_left: bool,
}

/// Goes on with a pass from `next`, and with others for as long as anybody asks for them. It doesn't keep
/// the state for itself: without a handle nobody needs it.
fn go_on_sweeping(state: &Weak<Shared>, mut next: Option<Sweep>) {
    while let Some(state) = state.upgrade() {
        next = match next {
            Some(start) => state.sweep_some(start),
            None if state.ends_sweeping() => return,
            None => state.sweep_some(Sweep::new()),
        };
    }
}

/// In the order of the check, so the greatest one is the furthest.
#[derive(Clone, Default, PartialEq, PartialOrd)]
struct Checked {
    /// How many edits of the record it is done with.
    edits: usize,
    /// The last row that it looked at for the next one.
    after: Option<Place>,
    losing: Vec<usize>,
}

pub(super) struct State {
    applied: u64,
    /// Of the bytes of the record `applied`.
    digest: Digest,
    /// The position of the last record that isn't [maintenance](Record::is_maintenance), or 0 if it is known to be
    /// flushed.
    last_work: u64,
    tables: Arc<Tables>,
    key_window: u64,
    retention: u64,
    keys: Remembered,
    /// Those of the records that no SST has.
    rows: Rows,
    ssts: Ssts,
    /// See [`Objects::data`].
    data: Ssts,
    /// What [`Self::data`] takes up.
    data_bytes: usize,
    /// The SSTs and the objects of transactions that aren't needed any more, and since which
    /// position, in its order. Nobody deletes one while it is here.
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
    /// Whether a flush would let anything else be trimmed than the records of others like it. One that counted
    /// those would always have the last one to do, and add another.
    pub(super) has_work: bool,
    pub(super) tables: Arc<Tables>,
    pub(super) objects: Objects,
}

/// What the objects of a state have of a row, for as long as the SSTs have the rows of the same
/// records.
#[derive(Clone, Copy)]
pub(super) struct Flushed {
    /// The SSTs had the rows of the records up to this one.
    pub(super) up_to: u64,
    /// The state was the one after this record.
    pub(super) applied: u64,
    /// The last version, and whether the row is there with it: it may have been deleted.
    pub(super) found: Option<(Version, bool)>,
}

/// The version of a row after the last position known.
pub(super) enum Current {
    /// `None` if it isn't there, also if it was deleted.
    Known(Option<Version>),
    /// The objects that may have it have to be read, for a version after this one.
    Unread(Option<Version>),
}

/// The edits of a record that move rows out of the log and to no SST, by their number.
pub(super) struct Losing(Vec<usize>);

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

/// The idempotency keys of the last transactions. Counting positions instead would keep up to a thousand times as
/// many, as that is how many transactions a record can have.
struct Remembered {
    /// Those of all the transactions from this position on are here. A few before it may be too.
    since: u64,
    /// How many transactions there were in the whole log, with a key or without.
    committed: u64,
    /// In the order of the log.
    keys: VecDeque<Keyed>,
    names: HashSet<KeyName>,
}

/// A transaction with an idempotency key.
#[derive(Clone)]
pub(super) struct Keyed {
    pub(super) version: Version,
    /// How many transactions there were up to this one.
    pub(super) number: u64,
    pub(super) key: IdempotencyKey,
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
    fn remember(&mut self, keyed: Keyed) {
        self.names.insert(keyed.key.name());
        self.keys.push_back(keyed);
    }

    /// Leaves those of the last `window` transactions.
    fn forget(&mut self, window: u64) {
        let forgotten = self.committed.saturating_sub(window);
        while let Some(keyed) = self.keys.pop_front_if(|keyed| keyed.number <= forgotten) {
            self.names.remove(&keyed.key.name());
            // Whoever may have written this one can't be told whether it did, so it is turned down by its position.
            self.since = keyed.version.lsn + 1;
        }
    }
}

impl Shared {
    /// Of a database without records.
    pub(super) fn new(key_window: u64, retention: u64) -> Self {
        let state = State {
            applied: 0,
            digest: Digest::NONE,
            last_work: 0,
            tables: Arc::default(),
            key_window,
            retention,
            keys: Remembered {
                since: 1,
                committed: 0,
                keys: VecDeque::new(),
                names: HashSet::new(),
            },
            rows: Rows::default(),
            ssts: Arc::default(),
            data: Arc::default(),
            data_bytes: 0,
            retired: VecDeque::new(),
            uploads: HashSet::new(),
        };
        Shared {
            state: RwLock::new(state),
            waited: AtomicU64::new(0),
            got_it: AtomicU64::new(0),
            checked: Mutex::new(None),
            sweeping: Mutex::default(),
            unflushed_bytes: AtomicUsize::new(0),
            freed: Notify::new(),
        }
    }

    /// How much memory the rows take up that no SST has. Those that a snapshot needs count too, and those that
    /// are about to be freed. It is that of the last position known, or of a later one.
    pub(super) fn unflushed_bytes(&self) -> usize {
        self.unflushed_bytes.load(Ordering::Relaxed)
    }

    /// Comes when [`Self::unflushed_bytes`] is less than before, or may be after [`Self::sweep_rest`]. Also if
    /// that was since the last time.
    pub(super) async fn freed(&self) {
        self.freed.notified().await;
    }

    /// To be called with `state` still locked, or an older number could take the place of a newer one.
    fn count(&self, state: &State) {
        let now = state.unflushed_bytes();
        if now < self.unflushed_bytes.swap(now, Ordering::Relaxed) {
            self.freed.notify_one();
        }
    }

    // Not poisoned for good: `State::apply` changes nothing until it can't fail.
    fn read(&self) -> RwLockReadGuard<'_, State> {
        if let Ok(state) = self.state.try_read() {
            return state;
        }
        self.waited.fetch_add(1, Ordering::Relaxed);
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        self.got_it.fetch_add(1, Ordering::Relaxed);
        state
    }

    fn write(&self) -> RwLockWriteGuard<'_, State> {
        if let Ok(state) = self.state.try_write() {
            return state;
        }
        self.waited.fetch_add(1, Ordering::Relaxed);
        let state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        self.got_it.fetch_add(1, Ordering::Relaxed);
        state
    }

    fn sweeping(&self) -> MutexGuard<'_, Sweeping> {
        self.sweeping.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Lets those who wait for the state have it. Unlocking it isn't enough: the lock isn't fair, and
    /// whoever locks it again at once does so before the others wake up, time after time.
    fn give_way(&self) {
        let waited = self.waited.load(Ordering::Relaxed);
        let is_anybody_left = || self.got_it.load(Ordering::Relaxed) < waited;
        if !is_anybody_left() {
            return;
        }
        let start = Instant::now();
        while is_anybody_left() && start.elapsed() < MAX_COURTESY {
            std::thread::yield_now();
        }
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

    /// What [`Self::apply`] has to know of the `record` at `key`, whose stored bytes have this `digest`. It
    /// may go over millions of rows, so it lets others at the state, and at the thread, every so often.
    ///
    /// It can be dropped halfway: the next call goes on from there. Otherwise a caller who never waits for
    /// long enough would never get past the record.
    pub(super) async fn losing(&self, key: &str, record: &Record, digest: Digest) -> Result<Losing> {
        let mut checked = self.checked(digest);
        while let Some(edit) = record.edits.get(checked.edits) {
            let Edit::Tables { from, to, add, .. } = edit else {
                checked.edits += 1;
                continue;
            };
            let answer = {
                let state = self.read();
                if record.lsn <= state.applied {
                    // Another call has applied it meanwhile, so nobody needs the answer.
                    return Ok(Losing(Vec::new()));
                }
                state.check_next(key, record)?;
                let is_replaced = |row: At<'_>, version| replaces(&state.data, row, version);
                state
                    .rows
                    .would_lose(&mut checked.after, (*from, *to), add, is_replaced)
            };
            let Some(is_lost) = answer else {
                self.keep_checked(digest, &checked);
                self.give_way();
                tokio::task::yield_now().await;
                continue;
            };
            if is_lost {
                checked.losing.push(checked.edits);
            }
            checked.edits += 1;
            checked.after = None;
        }
        Ok(Losing(checked.losing))
    }

    /// How far any call got with the record of this `digest`.
    fn checked(&self, digest: Digest) -> Checked {
        let last = self.checked.lock().unwrap_or_else(PoisonError::into_inner);
        let its = last.as_ref().filter(|(of, _)| *of == digest);
        its.map(|(_, checked)| checked.clone()).unwrap_or_default()
    }

    fn keep_checked(&self, digest: Digest, checked: &Checked) {
        let mut last = self.checked.lock().unwrap_or_else(PoisonError::into_inner);
        // Several calls may be at it, and one that is behind the others doesn't take them back.
        if last
            .as_ref()
            .is_none_or(|(of, before)| *of != digest || before < checked)
        {
            *last = Some((digest, checked.clone()));
        }
    }

    /// Applies the record at `key`, whose stored bytes have this `digest`. One that is applied
    /// already is fine: several calls follow the log at once, and all of them read the same.
    ///
    /// `losing` is what [`Self::losing`] said of it. It still holds: only the next record changes the
    /// answer, and that is this one.
    ///
    /// # Errors
    ///
    /// Nothing is applied.
    pub(super) fn apply(self: &Arc<Self>, key: &str, record: Record, digest: Digest, losing: &Losing) -> Result<()> {
        let is_flushed = {
            let mut state = self.write();
            if record.lsn <= state.applied {
                return Ok(());
            }
            let flushed = state.rows.flushed();
            state.apply(key, record, digest, &losing.0)?;
            self.count(&state);
            state.rows.flushed() > flushed
        };
        if is_flushed {
            self.sweep();
        }
        Ok(())
    }

    /// Frees the rows that nobody needs in memory any more, letting others at the state every so
    /// often. What is written meanwhile needs no sweeping, and neither does what a snapshot that is
    /// released meanwhile had: that is up to whoever releases it.
    ///
    /// Nobody waits for the end of it. Whoever dropped a snapshot can't, and one who left halfway would
    /// leave the rows there. Only the first step is done here, and the rest in a thread of its own: those of
    /// a runtime may all be taken, or shut down before they get to it.
    fn sweep(self: &Arc<Self>) {
        {
            let mut sweeping = self.sweeping();
            // Whoever is at it goes over the rows again.
            sweeping.is_asked_for = sweeping.is_running;
            sweeping.is_left = false;
            if std::mem::replace(&mut sweeping.is_running, true) {
                return;
            }
        }
        // Most of the time there are few, which isn't worth a thread.
        let mut next = self.sweep_some(Sweep::new());
        if next.is_none() {
            if self.ends_sweeping() {
                return;
            }
            // The request made meanwhile has just been taken: the thread must not look for it again.
            next = Some(Sweep::new());
        }
        let state = Arc::downgrade(self);
        let thread = std::thread::Builder::new().name("s3db-sweep".to_string());
        if let Err(error) = thread.spawn(move || go_on_sweeping(&state, next)) {
            // The rows only take up memory until somebody asks again.
            *self.sweeping() = Sweeping {
                is_left: true,
                ..Sweeping::default()
            };
            tracing::warn!(target: "s3db::db", %error, "no thread to free the rows that were flushed");
        }
    }

    /// Frees the rows that were left for later. Whoever waits for room would wait for good otherwise.
    pub(super) fn sweep_rest(self: &Arc<Self>) {
        let is_left = self.sweeping().is_left;
        if is_left {
            self.sweep();
        }
    }

    /// Whether nobody has asked for another pass since the last one started. Then the next one to ask starts it.
    fn ends_sweeping(&self) -> bool {
        // Without unlocking it in between, or whoever asked then would count on this one.
        let mut sweeping = self.sweeping();
        sweeping.is_running = std::mem::take(&mut sweeping.is_asked_for);
        !sweeping.is_running
    }

    /// Where to go on, or `None` at the end.
    fn sweep_some(&self, start: Sweep) -> Option<Sweep> {
        let (rows, next) = {
            let mut state = self.write();
            let swept = state.rows.sweep(start);
            self.count(&state);
            swept
        };
        // Only now that the state is unlocked.
        drop(rows);
        self.give_way();
        next
    }

    /// The version of the row after the last position known. `flushed` is what the objects said of
    /// it, if they were read.
    pub(super) fn version(&self, row: At<'_>, flushed: Option<Flushed>) -> Current {
        let state = self.read();
        let up_to = state.rows.flushed();
        let last = state.rows.find(row, up_to, u64::MAX);
        let held = last.map(|last| (last.version, last.value.is_some()));
        let flushed = flushed.filter(|flushed| flushed.up_to == up_to);
        // Whichever is newer: the deletion of a large transaction, too, hides an older row.
        let last = held.max(flushed.and_then(|flushed| flushed.found));
        let read = flushed.map_or(0, |flushed| flushed.applied);
        let is_later =
            |live: &Live| live.sst.newest.0 > read && last.is_none_or(|(version, _)| version < live.newest());
        let is_unread = state.data.iter().any(|live| is_later(live) && live.covers(row))
            || (flushed.is_none() && last.is_none() && state.ssts.iter().any(|live| live.covers(row)));
        match is_unread {
            true => Current::Unread(held.map(|(version, _)| version)),
            false => Current::Known(last.and_then(|(version, is_there)| is_there.then_some(version))),
        }
    }

    /// The objects with rows, and which they are of, without anything found in them yet.
    pub(super) fn objects(&self) -> (Flushed, Objects) {
        let state = self.read();
        let flushed = Flushed {
            up_to: state.rows.flushed(),
            applied: state.applied,
            found: None,
        };
        (flushed, state.objects())
    }

    /// Whether the object is still needed, or was until not long ago.
    pub(super) fn may_not_be_deleted(&self, name: &SstName) -> bool {
        self.read().is_known(name)
    }

    /// Keeps what the last position known has until [`Self::release`]d.
    pub(super) fn hold(&self) -> View {
        let mut state = self.write();
        let lsn = state.applied;
        state.rows.hold(lsn);
        View {
            lsn,
            flushed: state.rows.flushed(),
            has_work: state.last_work > state.rows.flushed(),
            tables: Arc::clone(&state.tables),
            objects: state.objects(),
        }
    }

    pub(super) fn release(self: &Arc<Self>, view: &View) {
        // Unlocked before going on.
        let released = self.write().rows.release(view.lsn);
        match released {
            Released::Nothing => {}
            Released::Some => {
                self.sweeping().is_left = true;
                // Whoever waits for room has to ask for them.
                self.freed.notify_one();
            }
            Released::Rest => self.sweep(),
        }
    }

    /// The row as `view` has it, which is held: its version, and its value if it wasn't deleted.
    /// `None` if it isn't in memory. Only the objects tell whether there is a newer one.
    pub(super) fn row(&self, view: &View, row: At<'_>) -> Option<(Version, Option<Vec<u8>>)> {
        let state = self.read();
        let last = state.rows.find(row, view.flushed, view.lsn)?;
        Some((last.version, last.value.clone()))
    }

    /// [`Rows::behind`], of a `view` that is held, letting others at the state afterwards.
    pub(super) fn rows_behind(&self, view: &View, after: Option<&Place>, bytes: usize) -> Option<(Vec<Row>, Place)> {
        let some = self.read().rows.behind(after, view.flushed, view.lsn, bytes);
        self.give_way();
        some
    }

    /// An object with this name is about to be stored. To be called before that, so that no record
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
    pub(super) fn jump(self: &Arc<Self>, mut later: State) {
        let mut state = self.write();
        // Nor to one with rows that are here already.
        if later.rows.flushed() < state.applied || later.applied <= state.applied {
            return;
        }
        let mut rows = std::mem::take(&mut state.rows);
        rows.go_on_to(state.applied, std::mem::take(&mut later.rows));
        // What was stored and not named is forgotten with the rest: it may have been announced for
        // deletion in a record that nobody can read any more.
        later.rows = rows;
        let before = std::mem::replace(&mut *state, later);
        self.count(&state);
        drop(state);
        drop(before);
        self.sweep();
    }

    pub(super) fn forget_uploads(&self, names: &[SstName]) {
        let uploads = &mut self.write().uploads;
        for name in names {
            uploads.remove(name);
        }
    }
}

/// Whether one of the transactions with `data` may have written `row` after that `version`.
fn replaces(data: &[Arc<Live>], row: At<'_>, version: Version) -> bool {
    data.iter().any(|live| live.newest() > version && live.covers(row))
}

/// What the objects of transactions take up.
fn bytes_of(data: &[Arc<Live>]) -> usize {
    let bytes = data.iter().map(|live| live.bytes_apart());
    bytes.fold(0, usize::saturating_add)
}

impl State {
    /// That of `checkpoint`, which is well formed, without the rows that only the log has.
    pub(super) fn of(checkpoint: Checkpoint) -> Self {
        let ssts = checkpoint.sst.into_iter().map(|sst| Arc::new(Live::new(sst)));
        let mut ssts: Vec<_> = ssts.collect();
        ssts.sort_by_key(|live| std::cmp::Reverse(live.sst.newest));
        let mut keys = Remembered {
            since: checkpoint.keys_since,
            committed: checkpoint.committed,
            keys: VecDeque::with_capacity(checkpoint.keys.len()),
            names: HashSet::with_capacity(checkpoint.keys.len()),
        };
        for remembered in checkpoint.keys {
            keys.remember(remembered.into());
        }
        let tables = checkpoint.tables.into_iter().map(|table| (table.name, table.id));
        State {
            applied: checkpoint.applied,
            digest: checkpoint.digest,
            // Those after `flushed` are read next, by [`Self::restore_rows`].
            last_work: 0,
            tables: Arc::new(Tables(tables.collect())),
            key_window: checkpoint.options.key_window,
            retention: checkpoint.options.retention,
            keys,
            rows: Rows::after(checkpoint.flushed),
            ssts: Arc::new(ssts),
            data: Arc::default(),
            data_bytes: 0,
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
            committed: self.keys.committed,
            keys_since: self.keys.since,
            keys: self.keys.keys.iter().cloned().map(Into::into).collect(),
        }
    }

    /// Adds the rows of a record that the state counts already, but for them. Those that it has in an
    /// object of its own aren't read. It lets others at the thread every so often, so the state isn't to be
    /// seen by anybody until all of it is done.
    pub(super) async fn restore_rows(&mut self, key: &str, record: Record) -> Result<()> {
        if !record.is_maintenance() {
            self.last_work = record.lsn;
        }
        let mut written = 0_usize;
        for (index, txn) in (0..).zip(record.txns) {
            let version = Version { lsn: record.lsn, index };
            if let Some(named) = txn.data {
                let live = self.data_of(key, named, version, &self.tables)?;
                self.data_bytes = self.data_bytes.saturating_add(live.bytes_apart());
                Arc::make_mut(&mut self.data).push(Arc::new(live));
            }
            for write in txn.writes {
                check!(
                    Corrupt,
                    self.tables.has(write.table),
                    "{key} writes to a table that doesn't exist"
                );
                let value = write.value.map(|value| value.0);
                self.rows.write(write.table, write.key.0, Stored { version, value });
                written += 1;
                if written.is_multiple_of(AT_ONCE) {
                    tokio::task::yield_now().await;
                }
            }
        }
        Ok(())
    }

    fn unflushed_bytes(&self) -> usize {
        self.rows.bytes().saturating_add(self.data_bytes)
    }

    fn objects(&self) -> Objects {
        Objects {
            ssts: Arc::clone(&self.ssts),
            data: Arc::clone(&self.data),
        }
    }

    fn is_live(&self, name: &SstName) -> bool {
        self.ssts
            .iter()
            .chain(self.data.iter())
            .any(|live| live.sst.name == *name)
    }

    /// Whether an object is live, or was until not long ago.
    fn is_known(&self, name: &SstName) -> bool {
        self.is_live(name) || self.retired.iter().any(|(_, retired)| retired == name)
    }

    /// The object `named` by the transaction `version` of the record at `key`, when there are these
    /// `tables`. Passing over one that breaks the rules, as over a change, would lose the transaction.
    fn data_of(&self, key: &str, named: Data, version: Version, tables: &Tables) -> Result<Live> {
        let Some(live) = Live::of_txn(named, version) else {
            fail!(Corrupt, "{key} names an object that can't have rows");
        };
        check!(
            Corrupt,
            !self.is_known(&live.sst.name),
            "{key} has a transaction whose rows are those of another one"
        );
        check!(
            Corrupt,
            live.ranges().iter().all(|((table, _), _)| tables.has(*table)),
            "{key} writes to a table that doesn't exist"
        );
        Ok(live)
    }

    /// The objects of the transactions of the records after `from` up to `to`.
    fn data_between(&self, from: u64, to: u64) -> impl Iterator<Item = &Arc<Live>> {
        self.data
            .iter()
            .filter(move |live| (from + 1..=to).contains(&live.sst.newest.0))
    }

    /// As [`Rows::would_lose`], of the rows that large transactions have in objects of their own.
    /// Without reading them only the first and the last one of each table are known to be there.
    fn would_lose_data(&self, from: u64, to: u64, add: &[Sst]) -> bool {
        self.data_between(from, to).any(|live| {
            let version = live.newest();
            let ends = live.ranges().iter().flat_map(|(min, max)| [at(min), at(max)]);
            let mut lost = ends.filter(|end| !add.iter().any(|sst| sst.may_have(*end, version)));
            lost.any(|end| {
                let held = self.rows.find(end, from, u64::MAX);
                !held.is_some_and(|last| last.version > version) && !replaces(&self.data, end, version)
            })
        })
    }

    fn check_next(&self, key: &str, record: &Record) -> Result<()> {
        check!(
            Corrupt,
            self.applied.checked_add(1) == Some(record.lsn) && record.previous == self.digest,
            "{key} doesn't follow the record before it: one of them was replaced"
        );
        Ok(())
    }

    /// `losing` are the numbers of the edits that move rows of [`Self::rows`] out of the log and to no SST.
    /// The rows that nobody needs any more after it are to be [swept](Rows::sweep).
    fn apply(&mut self, key: &str, mut record: Record, digest: Digest, losing: &[usize]) -> Result<()> {
        let lsn = record.lsn;
        self.check_next(key, &record)?;

        // The next one is always asked for. Only a checkpoint that was forged gets anywhere near.
        check!(Corrupt, lsn < u64::MAX, "{key} is past the end of any log");
        let before = self.keys.committed;
        let Some(committed) = before.checked_add(record.txns.len() as u64) else {
            fail!(Corrupt, "{key} has more transactions than can be counted");
        };

        let last_work = if record.is_maintenance() { self.last_work } else { lsn };
        let mut tables = Arc::clone(&self.tables);
        let (mut key_window, mut retention) = (self.key_window, self.retention);
        let mut flushed = self.rows.flushed();
        let mut ssts = Arc::clone(&self.ssts);
        let mut retired = Vec::new();
        let mut announced = Vec::new();
        for (number, edit) in record.edits.into_iter().enumerate() {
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
                    let is_sst = |name: &SstName| ssts.iter().any(|live| live.sst.name == *name);
                    let was_retired = |name: &SstName| {
                        let mut all = self.retired.iter().map(|(_, name)| name).chain(&retired);
                        all.any(|retired| retired == name)
                    };
                    let is_new = |sst: &Sst| !is_sst(&sst.name) && !self.is_live(&sst.name) && !was_retired(&sst.name);
                    let holds = from == flushed
                        && (from..lsn).contains(&to)
                        && remove.iter().all(is_sst)
                        && add.iter().all(is_new);
                    if holds {
                        check!(
                            Corrupt,
                            !losing.contains(&number) && !self.would_lose_data(from, to, &add),
                            "{key} moves rows out of the log, and names no SST that has them"
                        );
                        flushed = to;
                        let ssts = Arc::make_mut(&mut ssts);
                        ssts.retain(|live| !remove.contains(&live.sst.name));
                        ssts.extend(add.into_iter().map(|sst| Arc::new(Live::new(sst))));
                        ssts.sort_by_key(|live| std::cmp::Reverse(live.sst.newest));
                        retired.extend(remove);
                        retired.extend(self.data_between(from, to).map(|live| live.sst.name.clone()));
                    }
                    holds
                }
            };
            if !holds {
                tracing::warn!(target: "s3db::db", lsn, "passed over a change that doesn't hold in its position");
            }
        }

        let mut used = HashSet::new();
        let mut data: Vec<Arc<Live>> = Vec::new();
        for (index, txn) in (0..).zip(&mut record.txns) {
            check!(
                Corrupt,
                txn.writes.iter().all(|write| tables.has(write.table)),
                "{key} writes to a table that doesn't exist"
            );
            if let Some(named) = txn.data.take() {
                let live = self.data_of(key, named, Version { lsn, index }, &tables)?;
                let name = &live.sst.name;
                // Nor one that this same record names or retires.
                check!(
                    Corrupt,
                    !ssts.iter().chain(&data).any(|known| known.sst.name == *name) && !retired.contains(name),
                    "{key} has a transaction whose rows are those of another one"
                );
                data.push(Arc::new(live));
            }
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
                let number = before + u64::from(index) + 1;
                self.keys.remember(Keyed { version, number, key });
            }
        }
        self.keys.committed = committed;
        self.keys.forget(key_window);
        self.applied = lsn;
        self.digest = digest;
        self.last_work = last_work;
        self.tables = tables;
        self.key_window = key_window;
        self.retention = retention;
        self.ssts = ssts;
        if flushed > self.rows.flushed() {
            let data = Arc::make_mut(&mut self.data);
            data.retain(|live| live.sst.newest.0 > flushed);
            self.data_bytes = bytes_of(data);
        }
        if !data.is_empty() {
            self.data_bytes = self.data_bytes.saturating_add(bytes_of(&data));
            Arc::make_mut(&mut self.data).extend(data);
        }
        // In the order that a checkpoint has them in.
        retired.sort_unstable();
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
