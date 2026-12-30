//! The processes and every step they, the network and a crash may take next.
//!
//! Three things keep the number of states down without leaving behaviour out:
//!
//! - Reading an object is one step together with what the process does about it. The process may
//!   wait as long as it likes before its next one, which is all that a slow reply amounts to.
//! - A process sends what it can as soon as it can, since what was sent may arrive at any later time.
//!   It checks a transaction no later than that: one that conflicts, or has landed, still does or has
//!   at every later position.
//! - A process has at most one record on its way, as the protocol asks.

use crate::Bug;
use crate::database::{ClientRequest, Database, Key, Lsn, ObjectId, Place, Record, RecordId, Txn, TxnId, Verdict};
use crate::guarantees;
use crate::store::{Loaded, Request, Slot, Store};
use stateright::{Model, Property};
use std::sync::Arc;

/// With a key, the caller sends its transaction again if it doesn't learn what happened.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum KeyKind {
    #[default]
    Without,
    Own,
    Client(ClientRequest),
}

/// What a transaction does, besides writing the row.
#[derive(Debug, Clone, Copy, Default)]
pub struct Kind {
    /// It read the row before.
    pub reads: bool,
    /// Its data goes in an object of its own.
    pub is_big: bool,
    pub key: KeyKind,
}

impl Kind {
    fn is_keyed(&self) -> bool {
        self.key != KeyKind::Without
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Budget {
    pub crashes: u8,
    /// How many times a caller stops waiting for its answer.
    pub timeouts: u8,
    pub flushes: u8,
    pub checkpoints: u8,
    pub collections: u8,
}

pub type Situation = fn(&Scenario, &State) -> bool;

#[derive(Debug, Clone, Default)]
pub struct Scenario {
    /// The transactions of each writer, one session each.
    pub writers: Vec<Vec<Kind>>,
    pub maintainers: usize,
    pub readers: usize,
    /// How many transactions a record may have.
    pub batch: usize,
    /// For how many commits an idempotency key is remembered. `None`: always.
    /// In transactions.
    pub key_window: Option<u8>,
    pub budget: Budget,
    pub bug: Option<Bug>,
    /// What has to happen in some run, or the scenario proves less than it says.
    pub reaches: Vec<(&'static str, Situation)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Pending {
    pub record: Arc<Record>,
    /// Its callers were already told that nobody knows.
    pub is_abandoned: bool,
}

/// What a process has in memory about the database.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Process {
    pub database: Option<Database>,
    /// The checkpoint it found and is about to load.
    pub opening: Option<Lsn>,
    /// The furthest it has been, below which it may not go back.
    pub floor: Lsn,
    /// Always for the position after `database`.
    pub pending: Option<Pending>,
}

/// What the caller of a transaction was told.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Answer {
    Committed(Lsn),
    Failed,
    /// Its key is that of another request, at this position. It failed too.
    KeyReused(Lsn),
    /// It may be at this position or nowhere.
    Unknown(Lsn),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Begun {
    pub reads: Option<Option<Place>>,
    pub object: Option<ObjectId>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Writer {
    pub process: Process,
    /// The first transaction without a final answer.
    pub next: usize,
    pub attempt: u8,
    /// Of `next` and the ones after it.
    pub begun: Vec<Begun>,
    /// When the library made the key of each transaction, which its caller keeps.
    pub keys: Vec<Option<Lsn>>,
    pub uploads: u8,
    pub answers: Vec<(TxnId, u8, Answer)>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Maintainer {
    pub process: Process,
    /// The position and the flushed rows of a checkpoint it sent and hasn't seen stored yet.
    pub checkpoint: Option<(Lsn, Lsn)>,
    pub serial: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct State {
    pub store: Store,
    pub writers: Vec<Writer>,
    pub maintainers: Vec<Maintainer>,
    pub readers: Vec<Process>,
    pub left: Budget,
    /// The first record there was at each position. Nobody sees this: the guarantees compare with it.
    pub history: Vec<Arc<Record>>,
    pub went_back: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Who {
    Writer(usize),
    Maintainer(usize),
    Reader(usize),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Arrive(Request),
    /// Look for the newest checkpoint, or load the one found.
    Open(Who),
    /// Look at the position after the last one it knows.
    Look(Who),
    /// The caller stops waiting.
    TimeOut(usize),
    Crash(Who),
    Flush(usize),
    WriteCheckpoint(usize),
    /// Having seen that its checkpoint is stored, drop what it stands for.
    Trim(usize),
    Collect(usize),
}

/// What a process found after the last record it knew.
enum Found {
    Nothing,
    Own(Pending),
    /// And what nothing names from there on.
    Another(Vec<ObjectId>),
    /// The log was trimmed past it: it has to start from a checkpoint.
    Trimmed,
}

impl State {
    pub fn process(&self, who: Who) -> &Process {
        match who {
            Who::Writer(index) => &self.writers[index].process,
            Who::Maintainer(index) => &self.maintainers[index].process,
            Who::Reader(index) => &self.readers[index],
        }
    }

    fn process_mut(&mut self, who: Who) -> &mut Process {
        match who {
            Who::Writer(index) => &mut self.writers[index].process,
            Who::Maintainer(index) => &mut self.maintainers[index].process,
            Who::Reader(index) => &mut self.readers[index],
        }
    }

    pub fn everyone(&self) -> impl Iterator<Item = Who> + use<> {
        let writers = (0..self.writers.len()).map(Who::Writer);
        let maintainers = (0..self.maintainers.len()).map(Who::Maintainer);
        writers
            .chain(maintainers)
            .chain((0..self.readers.len()).map(Who::Reader))
    }
}

impl Process {
    fn new() -> Self {
        Process {
            database: Some(Database::default()),
            ..Process::default()
        }
    }

    fn commit(&mut self, store: &mut Store, record: Record, bug: Option<Bug>) {
        let Some(database) = &self.database else { return };
        let record = Arc::new(record);
        store.send(Request::Commit(database.applied + 1, Arc::clone(&record)), bug);
        self.pending = Some(Pending {
            record,
            is_abandoned: false,
        });
    }

    /// Also gives the objects that its own record leaves without a name.
    fn look(&mut self, store: &Store, scenario: &Scenario, may_skip: bool) -> (Found, Vec<ObjectId>) {
        let Some(database) = &mut self.database else {
            return (Found::Nothing, Vec::new());
        };
        let own: Option<RecordId> = self.pending.as_ref().map(|pending| pending.record.id());
        let (is_own, garbage) = match store.log.get(&(database.applied + 1)) {
            None => return (Found::Nothing, Vec::new()),
            Some(Slot::Record(record)) => {
                let garbage = database.apply(record, scenario.key_window, scenario.bug);
                (own == Some(record.id()), Some(garbage))
            }
            Some(Slot::Remnant(_)) if may_skip => {
                database.applied += 1;
                return (Found::Another(Vec::new()), Vec::new());
            }
            Some(Slot::Remnant(id)) => (own.is_some() && own == *id, None),
        };
        self.floor = self.floor.max(database.applied);
        if garbage.is_none() {
            self.database = None;
        }
        match (self.pending.take_if(|_| is_own), garbage) {
            (Some(pending), garbage) => (Found::Own(pending), garbage.unwrap_or_default()),
            (None, Some(garbage)) => (Found::Another(garbage), Vec::new()),
            (None, None) => (Found::Trimmed, Vec::new()),
        }
    }
}

impl Scenario {
    fn script(&self, writer: usize) -> &[Kind] {
        &self.writers[writer]
    }

    fn client(&self, id: TxnId) -> Option<ClientRequest> {
        match self.script(id.writer.into())[usize::from(id.seq)].key {
            KeyKind::Client(request) => Some(request),
            KeyKind::Without | KeyKind::Own => None,
        }
    }

    /// Whether they ask for the same, so that either one landing answers both.
    pub fn is_same_request(&self, one: TxnId, other: TxnId) -> bool {
        one == other
            || self
                .client(one)
                .is_some_and(|request| self.client(other) == Some(request))
    }

    pub fn is_same_key(&self, one: TxnId, other: TxnId) -> bool {
        let key = |id| self.client(id).map(|request| request.key);
        one == other || key(one).is_some_and(|one| key(other) == Some(one))
    }

    fn is_done(&self, state: &State, writer: usize) -> bool {
        state.writers[writer].next >= self.script(writer).len()
    }

    fn answer(writer: &mut Writer, index: usize, seq: usize, answer: Answer) {
        let id = TxnId {
            writer: index as u8,
            seq: seq as u8,
        };
        writer.answers.push((id, writer.attempt, answer));
    }

    /// Sends the next transactions of a writer that has nothing on its way.
    fn send_next(&self, state: &mut State, index: usize) {
        let State { store, writers, .. } = state;
        let writer = &mut writers[index];
        let script = self.script(index);
        while writer.next < script.len() {
            let Some(database) = &writer.process.database else {
                return;
            };
            let kinds = &script[writer.next..script.len().min(writer.next + self.batch.max(1))];
            let mut txns = Vec::new();
            for (offset, kind) in kinds.iter().enumerate() {
                let seq = writer.next + offset;
                if writer.begun.len() == offset {
                    writer.begun.push(Begun {
                        reads: kind.reads.then_some(database.last_write),
                        object: None,
                    });
                }
                let begun = &mut writer.begun[offset];
                if kind.is_big && begun.object.is_none() {
                    let object = ObjectId {
                        process: index as u8,
                        serial: writer.uploads,
                    };
                    writer.uploads += 1;
                    store.objects.insert(object, None);
                    begun.object = Some(object);
                }
                let key = match kind.key {
                    KeyKind::Without => None,
                    KeyKind::Own => Some(Key::Own {
                        made_at: *writer.keys[seq].get_or_insert(database.applied),
                    }),
                    KeyKind::Client(request) => Some(Key::Client(request)),
                };
                txns.push(Txn {
                    id: TxnId {
                        writer: index as u8,
                        seq: seq as u8,
                    },
                    attempt: writer.attempt,
                    reads: begun.reads,
                    object: begun.object,
                    key,
                });
            }
            let (fitting, verdict) = database.validate(&txns, self.bug);
            if fitting > 0 {
                // It repeats one of the same record, which hasn't landed yet and may never do.
                if self.bug == Some(Bug::AnsweredByItsOwnBatch)
                    && let Verdict::Already(lsn) = verdict
                {
                    Self::answer(writer, index, writer.next + fitting, Answer::Committed(lsn));
                }
                txns.truncate(fitting);
                writer.process.commit(store, Record::Txns(txns), self.bug);
                return;
            }
            writer.begun.remove(0);
            let answer = match verdict {
                Verdict::Already(lsn) => Answer::Committed(lsn),
                Verdict::KeyReused(lsn) => Answer::KeyReused(lsn),
                Verdict::Fits | Verdict::Conflict | Verdict::KeyTooOld => Answer::Failed,
            };
            Self::answer(writer, index, writer.next, answer);
            writer.next += 1;
            if !matches!(answer, Answer::Committed(_)) {
                self.end_session(writer, index);
            }
        }
        // It has nothing left to do, and the readers are there to look on.
        writer.process = Process::default();
        writer.begun.clear();
    }

    /// The transactions behind one that failed fail as well.
    fn end_session(&self, writer: &mut Writer, index: usize) {
        if self.bug == Some(Bug::SessionGoesOnAfterFailure) {
            return;
        }
        while writer.next < self.script(index).len() {
            Self::answer(writer, index, writer.next, Answer::Failed);
            writer.next += 1;
        }
    }

    fn tell_unknown(writer: &mut Writer, index: usize, pending: &Pending, lsn: Lsn) {
        for offset in 0..pending.record.txns().len() {
            Self::answer(writer, index, writer.next + offset, Answer::Unknown(lsn));
        }
    }

    /// The callers, told that nobody knows, send again what has a key. The rest ends there.
    fn send_again(&self, writer: &mut Writer, index: usize, sent: usize) {
        writer.attempt += 1;
        writer.begun.clear();
        if !self.script(index)[writer.next].is_keyed() {
            writer.next += sent;
            self.end_session(writer, index);
        }
    }

    fn writer_looks(&self, state: &mut State, index: usize) -> bool {
        let State { store, writers, .. } = state;
        let writer = &mut writers[index];
        let (found, _) = writer.process.look(store, self, false);
        let taken = match found {
            Found::Nothing => return false,
            Found::Own(pending) => {
                let lsn = writer.process.floor + u8::from(writer.process.database.is_none());
                let sent = pending.record.txns().len();
                if pending.is_abandoned {
                    writer.attempt += 1;
                    writer.begun.clear();
                    // With a key, the caller asks again and gets the position it is at.
                    if !self.script(index)[writer.next].is_keyed() {
                        writer.next += sent;
                    }
                } else {
                    writer.begun.drain(..sent);
                    for _ in 0..sent {
                        Self::answer(writer, index, writer.next, Answer::Committed(lsn));
                        writer.next += 1;
                    }
                }
                self.send_next(state, index);
                return true;
            }
            Found::Another(taken) => Some(taken),
            Found::Trimmed => None,
        };
        let keeps_objects = self.bug == Some(Bug::UploadKeptAcrossTrimmedLog);
        for begun in &mut writer.begun {
            // Without the records in between nobody knows whether it was collected.
            let is_lost = |id| taken.as_ref().map_or(!keeps_objects, |taken| taken.contains(&id));
            begun.object = begun.object.filter(|id| !is_lost(*id));
        }
        if let Some(pending) = writer.process.pending.take() {
            if pending.is_abandoned && self.bug != Some(Bug::MovesAfterUnknown) {
                self.send_again(writer, index, pending.record.txns().len());
            } else if self.bug == Some(Bug::NotCheckedAfterLosing) && writer.process.database.is_some() {
                let record = Record::clone(&pending.record);
                writer.process.commit(store, record, self.bug);
                return true;
            }
        }
        self.send_next(state, index);
        true
    }

    fn maintainer_looks(&self, state: &mut State, index: usize) -> bool {
        let State { store, maintainers, .. } = state;
        let process = &mut maintainers[index].process;
        let (found, own_garbage) = process.look(store, self, false);
        let garbage = match found {
            Found::Nothing => return false,
            Found::Own(_) => own_garbage,
            Found::Another(garbage) => {
                let pending = process.pending.take();
                let flushed = process.database.as_ref().map_or(0, |database| database.flushed);
                let still_fits = |record: &Record| match record {
                    Record::Flush { from, output, .. } => {
                        (*from == flushed || self.bug == Some(Bug::FlushOverAnother)) && !garbage.contains(output)
                    }
                    Record::Collect { .. } | Record::Txns(_) => true,
                };
                if let Some(pending) = pending.filter(|pending| still_fits(&pending.record)) {
                    process.commit(store, Record::clone(&pending.record), self.bug);
                }
                garbage
            }
            Found::Trimmed => {
                process.pending = None;
                Vec::new()
            }
        };
        for id in garbage {
            store.send(Request::DropObject(id), self.bug);
        }
        true
    }

    fn open(&self, state: &mut State, who: Who) {
        let newest = state.store.newest_checkpoint();
        let Some(checkpoint) = state.process_mut(who).opening.take() else {
            state.process_mut(who).opening = Some(newest);
            return;
        };
        let Loaded::Whole(database) = state.store.load(checkpoint) else {
            return;
        };
        let process = state.process_mut(who);
        let went_back = database.applied < process.floor;
        process.floor = process.floor.max(database.applied);
        process.database = Some(database);
        state.went_back |= went_back;
        if let Who::Writer(index) = who {
            self.send_next(state, index);
        }
    }

    fn time_out(&self, state: &mut State, index: usize) {
        let writer = &mut state.writers[index];
        let lsn = writer.process.database.as_ref().map_or(0, |database| database.applied) + 1;
        let Some(mut pending) = writer.process.pending.take() else {
            return;
        };
        if self.bug == Some(Bug::TimeoutTakenForFailure) {
            for _ in 0..pending.record.txns().len() {
                Self::answer(writer, index, writer.next, Answer::Failed);
                writer.next += 1;
            }
            self.end_session(writer, index);
            writer.process = Process::default();
            return;
        }
        Self::tell_unknown(writer, index, &pending, lsn);
        pending.is_abandoned = true;
        writer.process.pending = Some(pending);
    }

    fn crash(&self, state: &mut State, who: Who) {
        let process = std::mem::take(state.process_mut(who));
        match who {
            Who::Writer(index) => {
                let writer = &mut state.writers[index];
                writer.begun.clear();
                if let Some(pending) = process.pending {
                    let lsn = process.database.map_or(0, |database| database.applied) + 1;
                    if !pending.is_abandoned {
                        Self::tell_unknown(writer, index, &pending, lsn);
                    }
                    self.send_again(writer, index, pending.record.txns().len());
                }
            }
            Who::Maintainer(index) => state.maintainers[index].checkpoint = None,
            Who::Reader(_) => {}
        }
    }

    fn flush(&self, state: &mut State, index: usize) -> Option<()> {
        let State { store, maintainers, .. } = state;
        let maintainer = &mut maintainers[index];
        let database = maintainer.process.database.as_ref()?;
        let rows = store.read(database, None)?;
        let output = ObjectId {
            process: (self.writers.len() + index) as u8,
            serial: maintainer.serial,
        };
        maintainer.serial += 1;
        store.objects.insert(output, Some(rows));
        let record = Record::Flush {
            from: database.flushed,
            to: database.applied,
            output,
        };
        maintainer.process.commit(store, record, self.bug);
        Some(())
    }

    fn write_checkpoint(&self, state: &mut State, index: usize) -> Option<()> {
        let State { store, maintainers, .. } = state;
        let maintainer = &mut maintainers[index];
        let checkpoint = maintainer.process.database.as_ref()?.checkpoint(self.bug);
        let written = (checkpoint.applied, checkpoint.flushed);
        maintainer.checkpoint = Some(written);
        store.send(Request::Checkpoint(Box::new(checkpoint)), self.bug);
        if self.bug == Some(Bug::TrimsBeforeCheckpointIsStored) {
            self.trim(store, written);
        }
        Some(())
    }

    fn trim(&self, store: &mut Store, (applied, flushed): (Lsn, Lsn)) {
        let end = if self.bug == Some(Bug::TrimsWhatIsNotFlushed) {
            applied
        } else {
            flushed
        };
        for lsn in 1..=end {
            store.send(Request::Trim(lsn), self.bug);
        }
        let older: Vec<Lsn> = store.checkpoints.range(..applied).map(|(lsn, _)| *lsn).collect();
        for lsn in older {
            store.send(Request::DropCheckpoint(lsn), self.bug);
        }
    }

    fn collect(&self, state: &mut State, index: usize) -> Option<()> {
        let State { store, maintainers, .. } = state;
        let maintainer = &mut maintainers[index];
        let database = maintainer.process.database.as_ref()?;
        let objects: Vec<ObjectId> = store
            .objects
            .keys()
            .copied()
            .filter(|id| !database.names(*id))
            .collect();
        if objects.is_empty() {
            return None;
        }
        if self.bug == Some(Bug::CollectsWithoutCommit) {
            for id in objects {
                store.send(Request::DropObject(id), self.bug);
            }
            return Some(());
        }
        // Set apart from those of another maintainer.
        let serial = maintainer.serial * 8 + index as u8;
        maintainer.serial += 1;
        maintainer
            .process
            .commit(store, Record::Collect { serial, objects }, self.bug);
        Some(())
    }
}

impl Model for Scenario {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let writers = self.writers.iter().map(|script| Writer {
            process: Process::new(),
            keys: vec![None; script.len()],
            ..Writer::default()
        });
        let maintainer = Maintainer {
            process: Process::new(),
            ..Maintainer::default()
        };
        let mut state = State {
            store: Store::default(),
            writers: writers.collect(),
            maintainers: vec![maintainer; self.maintainers],
            readers: vec![Process::new(); self.readers],
            left: self.budget,
            history: Vec::new(),
            went_back: false,
        };
        for index in 0..self.writers.len() {
            self.send_next(&mut state, index);
        }
        vec![state]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        actions.extend(state.store.on_their_way.iter().cloned().map(Action::Arrive));
        let left = &state.left;
        for who in state.everyone() {
            if matches!(who, Who::Writer(index) if self.is_done(state, index)) {
                continue;
            }
            let process = state.process(who);
            let Some(database) = &process.database else {
                actions.push(Action::Open(who));
                continue;
            };
            if state.store.log.contains_key(&(database.applied + 1)) {
                actions.push(Action::Look(who));
            }
            if left.crashes > 0 && !matches!(who, Who::Reader(_)) {
                actions.push(Action::Crash(who));
            }
            let is_waiting = process.pending.as_ref().is_some_and(|pending| !pending.is_abandoned);
            match who {
                Who::Writer(index) if is_waiting && left.timeouts > 0 => actions.push(Action::TimeOut(index)),
                Who::Writer(_) | Who::Reader(_) => {}
                Who::Maintainer(index) => {
                    let is_idle = process.pending.is_none();
                    if is_idle && left.flushes > 0 && !database.recent.is_empty() {
                        actions.push(Action::Flush(index));
                    }
                    if is_idle && left.collections > 0 {
                        actions.push(Action::Collect(index));
                    }
                    if left.checkpoints > 0 && database.flushed > 0 {
                        actions.push(Action::WriteCheckpoint(index));
                    }
                    let written = state.maintainers[index].checkpoint;
                    if written.is_some_and(|(lsn, _)| state.store.checkpoints.contains_key(&lsn)) {
                        actions.push(Action::Trim(index));
                    }
                }
            }
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::Arrive(request) => {
                if !state.store.arrive(&request, self.bug) {
                    return None;
                }
                if let Request::Commit(lsn, record) = request
                    && usize::from(lsn) == state.history.len() + 1
                {
                    state.history.push(record);
                }
            }
            Action::Open(who) => self.open(&mut state, who),
            Action::Look(Who::Writer(index)) => return self.writer_looks(&mut state, index).then_some(state),
            Action::Look(Who::Maintainer(index)) => return self.maintainer_looks(&mut state, index).then_some(state),
            Action::Look(Who::Reader(index)) => {
                let State { store, readers, .. } = &mut state;
                let _ = readers[index].look(store, self, self.bug == Some(Bug::ReaderSkipsRemnants));
            }
            Action::TimeOut(index) => {
                state.left.timeouts -= 1;
                self.time_out(&mut state, index);
            }
            Action::Crash(who) => {
                state.left.crashes -= 1;
                self.crash(&mut state, who);
            }
            Action::Flush(index) => {
                state.left.flushes -= 1;
                self.flush(&mut state, index)?;
            }
            Action::WriteCheckpoint(index) => {
                state.left.checkpoints -= 1;
                self.write_checkpoint(&mut state, index)?;
            }
            Action::Trim(index) => {
                let written = state.maintainers[index].checkpoint.take()?;
                self.trim(&mut state.store, written);
            }
            Action::Collect(index) => {
                state.left.collections -= 1;
                self.collect(&mut state, index)?;
            }
        }
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let reached = self
            .reaches
            .iter()
            .map(|(name, reached)| Property::sometimes(name, *reached));
        guarantees::all().into_iter().chain(reached).collect()
    }
}
