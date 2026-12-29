//! What is in a record of the log, and the state that a prefix of the log adds up to.
//!
//! One row stands for the whole key space: every transaction writes it, so any two of them meet, and
//! its contents are the transactions that wrote it, in order. A lost, repeated or moved write shows.

use crate::Bug;
use std::sync::Arc;

pub type Lsn = u8;

/// What the caller calls its transaction, also when it sends it again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TxnId {
    pub writer: u8,
    pub seq: u8,
}

/// A name nobody uses twice, as the random one of the real object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObjectId {
    pub process: u8,
    pub serial: u8,
}

/// Where a write is in the order of the database: never a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Place {
    pub lsn: Lsn,
    pub index: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Txn {
    pub id: TxnId,
    pub attempt: u8,
    /// The version of the row it read, `None` inside if there was none. A blind write has no reads.
    pub reads: Option<Option<Place>>,
    /// Where its data is, if it was too much for the record.
    pub object: Option<ObjectId>,
    /// The end of the log when the caller made its idempotency key. Without one, nobody can tell a
    /// second attempt from a new transaction.
    pub key: Option<Lsn>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Record {
    Txns(Vec<Txn>),
    /// `output` has the rows up to `to`, and takes the place of those of the log after `from` and of
    /// the table there was.
    Flush {
        from: Lsn,
        to: Lsn,
        output: ObjectId,
    },
    /// Objects that nothing names. From here on nothing may.
    Collect {
        serial: u8,
        objects: Vec<ObjectId>,
    },
}

/// The random name of a record, which its remnant keeps.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RecordId {
    Txn(TxnId, u8),
    Flush(ObjectId),
    Collect(u8),
}

impl Record {
    pub fn id(&self) -> RecordId {
        match self {
            Record::Txns(txns) => RecordId::Txn(txns[0].id, txns[0].attempt),
            Record::Flush { output, .. } => RecordId::Flush(*output),
            Record::Collect { serial, .. } => RecordId::Collect(*serial),
        }
    }

    pub fn txns(&self) -> &[Txn] {
        match self {
            Record::Txns(txns) => txns,
            Record::Flush { .. } | Record::Collect { .. } => &[],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Verdict {
    Fits,
    /// By an earlier attempt, at this position.
    Already(Lsn),
    Conflict,
    /// Whether an earlier attempt landed is no longer known.
    KeyTooOld,
}

/// The state after the records up to `applied`. A checkpoint is one without `recent`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Database {
    pub applied: Lsn,
    /// The rows of the records up to here are in `table`. Those after it are only in the log.
    pub flushed: Lsn,
    pub table: Option<ObjectId>,
    pub last_write: Option<Place>,
    /// The idempotency keys still known, and the position each was committed at.
    pub keys: Vec<(TxnId, Lsn)>,
    pub recent: Vec<(Lsn, Arc<Record>)>,
}

impl Database {
    /// Goes on to the next record, and gives the objects that nothing names any more.
    pub fn apply(&mut self, record: &Arc<Record>, key_window: Option<Lsn>, bug: Option<Bug>) -> Vec<ObjectId> {
        self.applied += 1;
        let lsn = self.applied;
        let garbage = match &**record {
            Record::Txns(txns) => {
                for (index, txn) in txns.iter().enumerate() {
                    self.write(txn, index);
                }
                self.recent.push((lsn, Arc::clone(record)));
                Vec::new()
            }
            Record::Flush { to, output, .. } => {
                let (old, recent) = std::mem::take(&mut self.recent)
                    .into_iter()
                    .partition(|(lsn, _)| lsn <= to);
                self.recent = recent;
                self.flushed = *to;
                let old: Vec<(Lsn, Arc<Record>)> = old;
                let staged = old
                    .iter()
                    .flat_map(|(_, record)| record.txns())
                    .filter_map(|txn| txn.object);
                self.table.replace(*output).into_iter().chain(staged).collect()
            }
            // One may have been named between the listing and this position.
            Record::Collect { objects, .. } => {
                let takes_all = bug == Some(Bug::CollectsWhatWasNamedSince);
                let ids = objects.iter().copied();
                ids.filter(|id| takes_all || !self.names(*id)).collect()
            }
        };
        if let Some(window) = key_window {
            self.keys.retain(|(_, at)| lsn - at < window);
        }
        garbage
    }

    fn write(&mut self, txn: &Txn, index: usize) {
        self.last_write = Some(Place {
            lsn: self.applied,
            index: index as u8,
        });
        if txn.key.is_some() {
            self.keys.push((txn.id, self.applied));
        }
    }

    /// Whether these transactions can go in the next record, each after the ones before it. The first
    /// that can't ends it: the later ones of a session don't go without it.
    pub fn validate(&self, txns: &[Txn], key_window: Option<Lsn>, bug: Option<Bug>) -> (usize, Verdict) {
        let mut after = self.clone();
        after.applied += 1;
        for (index, txn) in txns.iter().enumerate() {
            let seen = if bug == Some(Bug::BatchCheckedOnlyAgainstTheLog) {
                self
            } else {
                &after
            };
            let verdict = seen.verdict(self.applied, txn, key_window, bug);
            if verdict != Verdict::Fits {
                return (index, verdict);
            }
            after.write(txn, index);
        }
        (txns.len(), Verdict::Fits)
    }

    fn verdict(&self, end: Lsn, txn: &Txn, key_window: Option<Lsn>, bug: Option<Bug>) -> Verdict {
        if let Some(made_at) = txn.key {
            if let Some((_, at)) = self.keys.iter().find(|(id, _)| *id == txn.id) {
                return Verdict::Already(*at);
            }
            let is_forgotten = key_window.is_some_and(|window| end.saturating_sub(made_at) > window);
            if is_forgotten && bug != Some(Bug::OldKeyTakenForNew) {
                return Verdict::KeyTooOld;
            }
        }
        match txn.reads {
            Some(version) if version != self.last_write => Verdict::Conflict,
            _ => Verdict::Fits,
        }
    }

    pub fn names(&self, id: ObjectId) -> bool {
        self.table == Some(id)
            || self
                .recent
                .iter()
                .flat_map(|(_, record)| record.txns())
                .any(|txn| txn.object == Some(id))
    }

    pub fn checkpoint(&self) -> Database {
        Database {
            recent: Vec::new(),
            ..self.clone()
        }
    }
}
