//! The guarantees of `docs/s3db-commit-log.md`, each looked at in every state there can be.
//!
//! What was committed is compared with `State::history`, the first record there was at each
//! position. A later one in its place is the damage that these are here to find.

use crate::Bug;
use crate::database::{Lsn, Place, Record, RecordId, Txn, TxnId};
use crate::model::{Answer, Process, Scenario, State};
use crate::store::{Request, Rows, Slot};
use stateright::Property;

pub const DURABLE: &str = "G1: a committed transaction stays, where its caller was told";
pub const TRUTHFUL: &str = "G2: a failed one never lands, an unknown one only where it was sent, none twice \
                            while its key is known";
pub const ORDERED: &str = "G3: the database is the records of the log, in the order of their positions";
pub const PREFIX: &str = "G4: a read gives a whole prefix of the log or fails, and nobody goes back";
pub const FRESH: &str = "G4: at the end of the log a reader has everything committed";
pub const IN_SESSION_ORDER: &str = "G5: a session lands in order, and nothing after its first failure";
pub const NOT_OVERWRITTEN: &str = "G6: no position takes a second record";
pub const SERIALIZABLE: &str = "a transaction lands only over what it read";
pub const SAME_CHECKPOINT: &str = "two checkpoints of a position are the same";

pub fn all() -> Vec<Property<Scenario>> {
    vec![
        Property::always(DURABLE, is_durable),
        Property::always(TRUTHFUL, is_truthful),
        Property::always(ORDERED, |_, state: &State| {
            state.store.recover() == Some(rows_up_to(state, state.history.len()))
        }),
        Property::always(PREFIX, reads_a_prefix),
        Property::always(FRESH, |_, state| is_fresh(state)),
        Property::always(IN_SESSION_ORDER, is_in_session_order),
        Property::always(NOT_OVERWRITTEN, |_, state| is_not_overwritten(state)),
        Property::always(SERIALIZABLE, |_, state| is_serializable(state)),
        Property::always(SAME_CHECKPOINT, |_, state| has_same_checkpoints(state)),
    ]
}

fn rows_up_to(state: &State, end: usize) -> Rows {
    let records = (1..).zip(&state.history[..end]);
    records
        .flat_map(|(lsn, record)| record.txns().iter().map(move |txn| (lsn, txn.id)))
        .collect()
}

/// Told so, a caller finds there what it asked for, whichever attempt or process it was that landed.
fn is_durable(scenario: &Scenario, state: &State) -> bool {
    let mut answers = state.writers.iter().flat_map(|writer| &writer.answers).peekable();
    if answers.peek().is_none() {
        return true;
    }
    let stored = state.store.recover();
    answers.all(|(id, _, answer)| match answer {
        Answer::Committed(lsn) => stored.as_ref().is_some_and(|rows| {
            rows.iter()
                .any(|(at, landed)| at == lsn && scenario.is_same_request(*landed, *id))
        }),
        Answer::Failed | Answer::KeyReused(_) | Answer::Unknown(_) => true,
    })
}

fn landed(state: &State) -> impl Iterator<Item = (Lsn, &Txn)> {
    let records = (1..).zip(&state.history);
    records.flat_map(|(lsn, record)| record.txns().iter().map(move |txn| (lsn, txn)))
}

/// Of two transactions, whether the later one, with so many others `between`, may be there as well. A client's key
/// promises nothing further on than the window, and up to there it stands for one request, whatever the other says.
fn may_both_land(scenario: &Scenario, first: &Txn, between: usize, txn: &Txn) -> bool {
    let key = |txn: &Txn| txn.client().map(|request| request.key);
    if key(txn).is_some() && key(txn) == key(first) {
        return scenario.key_window.is_some_and(|window| between >= usize::from(window));
    }
    txn.id != first.id
}

fn is_truthful(scenario: &Scenario, state: &State) -> bool {
    let is_once = (1..).zip(landed(state)).all(|(next, (_, first))| {
        let mut later = landed(state).skip(next).enumerate();
        later.all(|(between, (_, txn))| may_both_land(scenario, first, between, txn))
    });
    let mut answers = state.writers.iter().flat_map(|writer| &writer.answers);
    is_once
        && answers.all(|(id, attempt, answer)| {
            let mut places = landed(state).filter(|(_, txn)| txn.id == *id && txn.attempt == *attempt);
            match answer {
                Answer::Failed => places.next().is_none(),
                Answer::KeyReused(at) => {
                    let is_other =
                        |txn: &Txn| scenario.is_same_key(txn.id, *id) && !scenario.is_same_request(txn.id, *id);
                    places.next().is_none() && landed(state).any(|(lsn, txn)| lsn == *at && is_other(txn))
                }
                Answer::Unknown(at) => places.all(|(lsn, _)| lsn == *at),
                Answer::Committed(_) => true,
            }
        })
}

fn reads_a_prefix(scenario: &Scenario, state: &State) -> bool {
    let reader_bug = scenario.bug.filter(|bug| *bug == Bug::MissingObjectReadAsEmpty);
    !state.went_back
        && state.everyone().all(|who| {
            let Some(database) = &state.process(who).database else {
                return true;
            };
            match state.store.read(database, reader_bug) {
                Some(rows) => rows == rows_up_to(state, usize::from(database.applied)),
                // Its snapshot is too old, so there has to be something newer to go on to.
                None => state.store.log.contains_key(&(database.applied + 1)),
            }
        })
}

fn is_fresh(state: &State) -> bool {
    let committed = state.writers.iter().flat_map(|writer| &writer.answers);
    let last = committed.filter_map(|(_, _, answer)| match answer {
        Answer::Committed(lsn) => Some(*lsn),
        Answer::Failed | Answer::KeyReused(_) | Answer::Unknown(_) => None,
    });
    let last = last.max().unwrap_or(0);
    state.everyone().all(|who| {
        let database = state.process(who).database.as_ref();
        database
            .is_none_or(|database| database.applied >= last || state.store.log.contains_key(&(database.applied + 1)))
    })
}

/// A request that another attempt answered for has no place of its own, and one whose key was
/// forgotten may have two.
fn is_in_session_order(scenario: &Scenario, state: &State) -> bool {
    (0..state.writers.len()).all(|index| {
        let mut last = None;
        let mut of_session = (0..)
            .zip(landed(state))
            .filter(|(_, (_, txn))| usize::from(txn.id.writer) == index);
        of_session.all(|(before, (_, txn))| {
            let previous = last.replace(txn.id.seq);
            let is_after = previous.is_none_or(|seq| seq < txn.id.seq || (seq == txn.id.seq && txn.client().is_some()));
            is_after
                && (0..txn.id.seq).all(|seq| {
                    let id = TxnId { seq, ..txn.id };
                    let mut earlier = landed(state).take(before);
                    earlier.any(|(_, other)| scenario.is_same_request(other.id, id))
                })
        })
    })
}

fn is_not_overwritten(state: &State) -> bool {
    state.store.log.iter().all(|(lsn, slot)| {
        let first = state.history.get(usize::from(*lsn) - 1);
        match (slot, first) {
            (Slot::Record(record), Some(first)) => record == first,
            (Slot::Remnant(Some(id)), Some(first)) => *id == first.id(),
            (Slot::Remnant(None), Some(_)) => true,
            (_, None) => false,
        }
    })
}

fn is_serializable(state: &State) -> bool {
    let mut last = None;
    (1..).zip(&state.history).all(|(lsn, record)| {
        (0..).zip(record.txns()).all(|(index, txn)| {
            let read = last.replace(Place { lsn, index });
            txn.reads.is_none_or(|version| version == read)
        })
    })
}

fn has_same_checkpoints(state: &State) -> bool {
    state.store.on_their_way.iter().all(|request| match request {
        Request::Checkpoint(sent) => {
            let stored = state.store.checkpoints.get(&sent.applied);
            stored.is_none_or(|stored| stored == &**sent)
        }
        _ => true,
    })
}

/// Whether something was sent for a position that somebody else's record already has.
pub fn lost_a_position(_: &Scenario, state: &State) -> bool {
    state.everyone().any(|who| {
        let process = state.process(who);
        let (Some(database), Some(pending)) = (&process.database, &process.pending) else {
            return false;
        };
        let slot = state.store.log.get(&(database.applied + 1));
        matches!(slot, Some(Slot::Record(record)) if *record != pending.record)
    })
}

/// Whether a writer learns from a remnant alone that its record landed.
pub fn only_the_remnant_tells(_: &Scenario, state: &State) -> bool {
    remnant_ahead(state).any(|(own, id)| own == id)
}

/// Whether a writer finds at its position the remnant of another's record.
pub fn trimmed_past_a_writer(_: &Scenario, state: &State) -> bool {
    remnant_ahead(state).any(|(own, id)| own != id)
}

fn remnant_ahead(state: &State) -> impl Iterator<Item = (Option<RecordId>, Option<RecordId>)> {
    state.writers.iter().filter_map(|writer| {
        let database = writer.process.database.as_ref()?;
        let pending = writer.process.pending.as_ref()?;
        match state.store.log.get(&(database.applied + 1))? {
            Slot::Remnant(id) => Some((Some(pending.record.id()), id.clone())),
            Slot::Record(_) => None,
        }
    })
}

/// Whether a caller sent its transaction again and it had landed the first time.
pub fn sent_again_after_landing(_: &Scenario, state: &State) -> bool {
    state.writers.iter().any(|writer| {
        let known = |id, at| {
            writer
                .answers
                .iter()
                .any(|(other, _, answer)| *other == id && *answer == Answer::Committed(at))
        };
        let mut answers = writer.answers.iter();
        answers.any(|(id, _, answer)| matches!(answer, Answer::Unknown(at) if known(*id, *at)))
    })
}

/// Whether a caller is told of a commit that another process made for the same client.
pub fn answered_by_another(_: &Scenario, state: &State) -> bool {
    state
        .writers
        .iter()
        .flat_map(|writer| &writer.answers)
        .any(|(id, _, answer)| {
            let Answer::Committed(at) = answer else { return false };
            landed(state)
                .filter(|(lsn, _)| lsn == at)
                .all(|(_, txn)| txn.id.writer != id.writer)
        })
}

/// Whether a client's request is there twice, its key having been forgotten.
pub fn landed_twice(_: &Scenario, state: &State) -> bool {
    (1..).zip(landed(state)).any(|(next, (_, first))| {
        first.client().is_some()
            && landed(state)
                .skip(next)
                .any(|(_, later)| later.client() == first.client())
    })
}

/// Whether a key is refused because it came with something else.
pub fn refused_a_reused_key(_: &Scenario, state: &State) -> bool {
    let mut answers = state.writers.iter().flat_map(|writer| &writer.answers);
    answers.any(|(_, _, answer)| matches!(answer, Answer::KeyReused(_)))
}

/// Whether a reader lacks an object that its snapshot needs.
pub fn snapshot_too_old(_: &Scenario, state: &State) -> bool {
    state.readers.iter().any(|reader| {
        let database = reader.database.as_ref();
        database.is_some_and(|database| state.store.read(database, None).is_none())
    })
}

/// Whether an object that a writer was about to name was collected.
pub fn collected_under_a_writer(_: &Scenario, state: &State) -> bool {
    let collected: Vec<_> = state
        .history
        .iter()
        .filter_map(|record| match &**record {
            Record::Collect { objects, .. } => Some(objects),
            Record::Txns(_) | Record::Flush { .. } => None,
        })
        .flatten()
        .collect();
    state.writers.iter().any(|writer| {
        let held = writer.begun.iter().filter_map(|begun| begun.object);
        held.into_iter().any(|id| collected.contains(&&id))
    })
}

/// Whether two maintainers flush at once.
pub fn two_flushes_at_once(_: &Scenario, state: &State) -> bool {
    let is_flushing = |process: &Process| {
        let pending = process.pending.as_ref();
        pending.is_some_and(|pending| matches!(*pending.record, Record::Flush { .. }))
    };
    state
        .maintainers
        .iter()
        .filter(|maintainer| is_flushing(&maintainer.process))
        .count()
        > 1
}

/// Whether a checkpoint that was dropped may still come back.
pub fn old_checkpoint_comes_late(_: &Scenario, state: &State) -> bool {
    let newest = state.store.newest_checkpoint();
    state.store.on_their_way.iter().any(|request| {
        matches!(request, Request::Checkpoint(sent) if sent.applied < newest && !state.store.checkpoints.contains_key(&sent.applied))
    })
}
