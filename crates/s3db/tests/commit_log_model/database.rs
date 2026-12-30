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

/// What an application passes on from its client: the key, and what the client asks for with it. The
/// same request may come again from the same caller, or reach another process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ClientRequest {
    pub key: u8,
    pub content: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Key {
    /// Made by the library, with the end of the log at that moment. That is what tells an old key
    /// from a new one.
    Own { made_at: Lsn },
    /// Says nothing about when it was made, so one that was forgotten looks new.
    Client(ClientRequest),
}

/// What two attempts have in common. The two kinds of key are apart: a client can't pick a key that
/// the library made.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum KeyId {
    Own(TxnId),
    Client(u8),
}

/// Stands for what a client asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Fingerprint {
    content: u8,
    /// Only in the variant that takes the fingerprint of what is written, which depends on what was
    /// read.
    reads: Option<Option<Place>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct KnownKey {
    pub id: KeyId,
    /// Of a client's key only.
    pub fingerprint: Option<Fingerprint>,
    pub at: Lsn,
    /// How many transactions there were up to this one.
    pub number: u8,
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
    /// Its idempotency key. Without one, nobody can tell a second attempt from a new transaction.
    pub key: Option<Key>,
}

impl Txn {
    pub fn client(&self) -> Option<ClientRequest> {
        match self.key? {
            Key::Client(request) => Some(request),
            Key::Own { .. } => None,
        }
    }

    fn known_key(&self, at: Lsn, number: u8, bug: Option<Bug>) -> Option<KnownKey> {
        let (id, fingerprint) = match self.key? {
            Key::Own { .. } => (KeyId::Own(self.id), None),
            Key::Client(ClientRequest { key, content }) => {
                let reads = self.reads.filter(|_| bug == Some(Bug::FingerprintOfWhatIsWritten));
                (KeyId::Client(key), Some(Fingerprint { content, reads }))
            }
        };
        Some(KnownKey {
            id,
            fingerprint,
            at,
            number,
        })
    }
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
    /// By a client, for something else, which is at this position.
    KeyReused(Lsn),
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
    /// The idempotency keys still known.
    pub keys: Vec<KnownKey>,
    /// How many transactions the records have.
    pub committed: u8,
    /// The position of the last key that was forgotten.
    pub forgotten: Lsn,
    pub recent: Vec<(Lsn, Arc<Record>)>,
}

impl Database {
    /// Goes on to the next record, and gives the objects that nothing names any more.
    pub fn apply(&mut self, record: &Arc<Record>, key_window: Option<u8>, bug: Option<Bug>) -> Vec<ObjectId> {
        self.applied += 1;
        let lsn = self.applied;
        let garbage = match &**record {
            Record::Txns(txns) => {
                for (index, txn) in txns.iter().enumerate() {
                    self.write(txn, index, bug);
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
            let early = u8::from(bug == Some(Bug::KeyForgottenTooSoon));
            let (committed, forgotten) = (self.committed, &mut self.forgotten);
            self.keys.retain(|key| {
                let is_kept = committed - key.number + early < window;
                if !is_kept {
                    *forgotten = key.at;
                }
                is_kept
            });
        }
        garbage
    }

    fn write(&mut self, txn: &Txn, index: usize, bug: Option<Bug>) {
        self.last_write = Some(Place {
            lsn: self.applied,
            index: index as u8,
        });
        self.committed += 1;
        self.keys.extend(txn.known_key(self.applied, self.committed, bug));
    }

    /// Whether these transactions can go in the next record, each after the ones before it. The first
    /// that can't ends it: the later ones of a session don't go without it.
    pub fn validate(&self, txns: &[Txn], bug: Option<Bug>) -> (usize, Verdict) {
        let mut after = self.clone();
        after.applied += 1;
        for (index, txn) in txns.iter().enumerate() {
            let seen = if bug == Some(Bug::BatchCheckedOnlyAgainstTheLog) {
                self
            } else {
                &after
            };
            let verdict = seen.verdict(self.applied, txn, bug);
            if verdict != Verdict::Fits {
                return (index, verdict);
            }
            after.write(txn, index, bug);
        }
        (txns.len(), Verdict::Fits)
    }

    fn verdict(&self, end: Lsn, txn: &Txn, bug: Option<Bug>) -> Verdict {
        if let Some(asked) = txn.known_key(end + 1, self.committed + 1, bug)
            && let Some(known) = self.keys.iter().find(|known| known.id == asked.id)
        {
            let is_same = known.fingerprint == asked.fingerprint || bug == Some(Bug::OtherContentTakenForSame);
            return if is_same {
                Verdict::Already(known.at)
            } else {
                Verdict::KeyReused(known.at)
            };
        }
        if let Some(Key::Own { made_at }) = txn.key {
            // An earlier attempt can only be after the position that it was made at.
            if made_at < self.forgotten && bug != Some(Bug::OldKeyTakenForNew) {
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

    pub fn checkpoint(&self, bug: Option<Bug>) -> Database {
        let mut checkpoint = Database {
            recent: Vec::new(),
            ..self.clone()
        };
        if bug == Some(Bug::CheckpointWithoutKeys) {
            checkpoint.keys.clear();
        }
        checkpoint
    }
}
