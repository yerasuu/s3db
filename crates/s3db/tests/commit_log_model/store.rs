//! The store, and the requests on their way to it.
//!
//! A request that was sent stays on its way for good: it may arrive at any later step, after its
//! sender died too, more than once, or never. That is a delayed, a repeated and a lost request, and
//! sending the same one again adds nothing. A reply that is lost or late is a process that doesn't
//! take the step of looking.

use crate::Bug;
use crate::database::{Database, Lsn, ObjectId, Record, RecordId, TxnId};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Slot {
    Record(Arc<Record>),
    /// `None` only in the variant that doesn't keep the name of the record.
    Remnant(Option<RecordId>),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Request {
    /// Only if there is nothing at that position.
    Commit(Lsn, Arc<Record>),
    /// Only over the record, by its etag.
    Trim(Lsn),
    /// Only if there is none for that position.
    Checkpoint(Box<Database>),
    /// These two have no condition: a store may not have conditional deletes.
    DropCheckpoint(Lsn),
    DropObject(ObjectId),
}

/// The rows of the table, or of one transaction whose data didn't fit in its record.
pub type Rows = Vec<(Lsn, TxnId)>;

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Store {
    pub log: BTreeMap<Lsn, Slot>,
    pub checkpoints: BTreeMap<Lsn, Database>,
    /// `None` for the data of a transaction, whose position isn't known when it is stored.
    pub objects: BTreeMap<ObjectId, Option<Rows>>,
    pub on_their_way: BTreeSet<Request>,
}

/// How a process that opens a checkpoint ends.
#[derive(Debug)]
pub enum Loaded {
    Whole(Database),
    /// The checkpoint, or part of the log after it, has gone: there is a newer one.
    Superseded,
}

impl Store {
    pub fn send(&mut self, request: Request, bug: Option<Bug>) {
        if !self.is_settled(&request, bug) {
            self.on_their_way.insert(request);
        }
    }

    /// Whether `request` can't do anything any more, whenever it arrives. Forgetting those leaves
    /// fewer states that behave the same.
    fn is_settled(&self, request: &Request, bug: Option<Bug>) -> bool {
        match request {
            Request::Commit(lsn, _) => {
                let may_empty = matches!(bug, Some(Bug::TrimDeletes | Bug::CommitsWithoutCondition));
                !may_empty && self.log.contains_key(lsn)
            }
            Request::Trim(lsn) => !matches!(self.log.get(lsn), Some(Slot::Record(_))),
            Request::DropObject(id) => !self.objects.contains_key(id),
            // A late one of the other kind can undo either.
            Request::Checkpoint(_) | Request::DropCheckpoint(_) => false,
        }
    }

    /// Whether the request did something.
    pub fn arrive(&mut self, request: &Request, bug: Option<Bug>) -> bool {
        let has_effect = match request {
            Request::Commit(lsn, record) => {
                let is_free = !self.log.contains_key(lsn) || bug == Some(Bug::CommitsWithoutCondition);
                let slot = Slot::Record(Arc::clone(record));
                is_free && self.log.insert(*lsn, slot.clone()) != Some(slot)
            }
            Request::Trim(lsn) => match self.log.get(lsn) {
                Some(Slot::Record(_)) if bug == Some(Bug::TrimDeletes) => self.log.remove(lsn).is_some(),
                Some(Slot::Record(record)) => {
                    let id = (bug != Some(Bug::RemnantWithoutId)).then(|| record.id());
                    self.log.insert(*lsn, Slot::Remnant(id)).is_some()
                }
                Some(Slot::Remnant(_)) | None => false,
            },
            Request::Checkpoint(database) => {
                let is_free = !self.checkpoints.contains_key(&database.applied);
                if is_free {
                    self.checkpoints.insert(database.applied, (**database).clone());
                }
                is_free
            }
            Request::DropCheckpoint(lsn) => self.checkpoints.remove(lsn).is_some(),
            Request::DropObject(id) => self.objects.remove(id).is_some(),
        };
        if has_effect {
            let settled: Vec<Request> = self
                .on_their_way
                .iter()
                .filter(|request| self.is_settled(request, bug))
                .cloned()
                .collect();
            for request in settled {
                self.on_their_way.remove(&request);
            }
        }
        has_effect
    }

    pub fn newest_checkpoint(&self) -> Lsn {
        self.checkpoints.keys().next_back().copied().unwrap_or(0)
    }

    pub fn load(&self, checkpoint: Lsn) -> Loaded {
        let found = match self.checkpoints.get(&checkpoint) {
            Some(found) => found.clone(),
            None if checkpoint == 0 => Database::default(),
            None => return Loaded::Superseded,
        };
        let mut database = found;
        for lsn in database.flushed + 1..=database.applied {
            match self.log.get(&lsn) {
                Some(Slot::Record(record)) if record.txns().is_empty() => {}
                Some(Slot::Record(record)) => database.recent.push((lsn, Arc::clone(record))),
                Some(Slot::Remnant(_)) | None => return Loaded::Superseded,
            }
        }
        Loaded::Whole(database)
    }

    /// Everything `database` holds, or `None` if an object it names isn't there.
    pub fn read(&self, database: &Database, bug: Option<Bug>) -> Option<Rows> {
        let mut rows = match database.table {
            None => Rows::new(),
            Some(table) => match self.objects.get(&table) {
                Some(rows) => rows.clone().unwrap_or_default(),
                None if bug == Some(Bug::MissingObjectReadAsEmpty) => Rows::new(),
                None => return None,
            },
        };
        for (lsn, record) in &database.recent {
            for txn in record.txns() {
                if txn.object.is_some_and(|id| !self.objects.contains_key(&id)) {
                    return None;
                }
                rows.push((*lsn, txn.id));
            }
        }
        Some(rows)
    }

    /// What a process that opens the database now, with nothing else going on, gets to read.
    pub fn recover(&self) -> Option<Rows> {
        let Loaded::Whole(mut database) = self.load(self.newest_checkpoint()) else {
            return None;
        };
        loop {
            match self.log.get(&(database.applied + 1)) {
                Some(Slot::Record(record)) => drop(database.apply(record, None, None)),
                Some(Slot::Remnant(_)) => return None,
                None => return self.read(&database, None),
            }
        }
    }
}
