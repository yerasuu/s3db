//! Writing to the log, section 5 of `docs/s3db-commit-log.md`: one record at a time, each
//! with one transaction or one change.

use super::Version;
use super::batch::{Batch, validate_table_name};
use super::bin::{Digest, Id};
use super::log::Log;
use super::patience::{is_definitive, pause};
use super::record::{Edit, Opened, Record, Txn, VERSION, is_remnant};
use super::state::Tail;
use crate::backend::{Cas, is_permanent, never_deleted};
use crate::error::check;
use crate::resilience::in_doubt;
use anyhow::Result;
use tokio::sync::Mutex;

const MAX_TABLES: usize = 4096;

pub(super) struct Committer {
    pub(super) log: Log,
    /// Whoever holds it is the one writing. It is handed over in the order it was asked for,
    /// which is that of the commits.
    turn: Mutex<()>,
}

/// What a record is about, apart from its position.
struct Content {
    txns: Vec<Txn>,
    edits: Vec<Edit>,
}

enum Race {
    Won,
    /// The position has the record of somebody else, which is applied by now.
    Lost(Content),
}

/// A record on its way to its position.
struct Proposal {
    key: String,
    lsn: u64,
    id: Id,
    sealed: Vec<u8>,
}

impl Proposal {
    fn in_doubt(&self, error: &anyhow::Error) -> anyhow::Error {
        in_doubt(&format!("the write of {}", self.key), error)
    }
}

impl Committer {
    pub(super) fn new(log: Log) -> Self {
        Committer {
            log,
            turn: Mutex::default(),
        }
    }

    pub(super) async fn create_table(&self, name: &str) -> Result<()> {
        validate_table_name(name)?;
        let _turn = self.turn.lock().await;
        let mut content = Content {
            txns: Vec::new(),
            edits: vec![Edit::CreateTable { name: name.to_string() }],
        };
        loop {
            // Looked at again after each lost position: its record may have created it.
            let tail = self.log.state.tail();
            if tail.tables.id(name).is_some() {
                return Ok(());
            }
            check!(
                InvalidInput,
                tail.tables.len() < MAX_TABLES,
                "a database has {MAX_TABLES} tables at most"
            );
            match self.attempt(&tail, content).await? {
                Race::Won => return Ok(()),
                Race::Lost(again) => content = again,
            }
        }
    }

    pub(super) async fn commit(&self, batch: Batch) -> Result<Version> {
        batch.validate()?;
        // Before looking for the tables: a commit asked for later must not overtake this one
        // while it reads the log for them.
        let _turn = self.turn.lock().await;
        if !batch.has_its_tables_in(&self.log.state.tail().tables) {
            // Another process may have created it.
            self.log.follow().await?;
        }
        let mut tail = self.log.state.tail();
        let mut content = Content {
            txns: vec![Txn {
                key: None,
                writes: batch.resolve(&tail.tables)?,
                data: None,
            }],
            edits: Vec::new(),
        };
        loop {
            match self.attempt(&tail, content).await? {
                Race::Won => {
                    return Ok(Version {
                        lsn: tail.applied + 1,
                        index: 0,
                    });
                }
                // It only writes, so it holds after any other record too.
                Race::Lost(again) => content = again,
            }
            tail = self.log.state.tail();
        }
    }

    /// Tries to write a record with `content` right after `tail`.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Unconfirmed`](crate::ErrorKind::Unconfirmed) if it may be there, or get
    /// there later. With any other it isn't, and never will be.
    async fn attempt(&self, tail: &Tail, content: Content) -> Result<Race> {
        let log = &self.log;
        let lsn = tail.applied + 1;
        let record = Record {
            requires: VERSION,
            database: log.database,
            lsn,
            // Of this position alone: at another one it would tell of a write that isn't there.
            id: Id::random()?,
            previous: tail.digest,
            txns: content.txns,
            edits: content.edits,
        };
        let key = log.root.log(lsn);
        let proposal = Proposal {
            sealed: record.seal(&key, &log.cipher)?,
            key,
            lsn,
            id: record.id,
        };
        if self.propose(&proposal).await? {
            let applied = log.state.apply(&proposal.key, record, Digest::of(&proposal.sealed));
            // It is stored, so no error may say that it isn't.
            return applied.map(|()| Race::Won).map_err(|e| proposal.in_doubt(&e));
        }
        Ok(Race::Lost(Content {
            txns: record.txns,
            edits: record.edits,
        }))
    }

    /// Whether the position went to `proposal`. If not, the record that has it is applied.
    ///
    /// It insists for as long as the store fails: giving up without knowing would leave the
    /// caller with a write that may be there.
    async fn propose(&self, proposal: &Proposal) -> Result<bool> {
        let Proposal { key, sealed, .. } = proposal;
        // Whether an earlier request may have written it, or may still do it.
        let mut is_sent = false;
        let mut pauses = 0;
        loop {
            // A record leaves a remnant behind, never a deleted object.
            let created = never_deleted(self.log.backend.put_cas(key, sealed.clone(), None)).await;
            let refusal = match created {
                Ok(Cas::Ok) => return Ok(true),
                Err(error) if is_permanent(&error) => {
                    if !is_sent {
                        return Err(error);
                    }
                    Some(error)
                }
                // A conflict too: a proxy may have sent it twice, and the first one won.
                Ok(Cas::Conflict) | Err(_) => None,
            };
            is_sent = true;
            if let Some(stored) = self.occupant(proposal, &mut pauses).await? {
                return self.is_ours(proposal, &stored);
            }
            if let Some(error) = refusal {
                // It would be refused again, for as long as anybody waits.
                return Err(proposal.in_doubt(&error));
            }
            pause(pauses).await;
            pauses += 1;
        }
    }

    /// What is stored at the position of `proposal`.
    async fn occupant(&self, proposal: &Proposal, pauses: &mut u32) -> Result<Option<Vec<u8>>> {
        loop {
            match self.log.backend.get_uncached(&proposal.key).await {
                Ok((stored, etag)) => return Ok(etag.map(|_| stored)),
                Err(error) if is_definitive(&error) => return Err(proposal.in_doubt(&error)),
                Err(_) => {
                    pause(*pauses).await;
                    *pauses += 1;
                }
            }
        }
    }

    /// Whether what is `stored` at the position of `proposal` is that. Applies it if it is the
    /// record of somebody else.
    fn is_ours(&self, proposal: &Proposal, stored: &[u8]) -> Result<bool> {
        let Proposal { key, lsn, id, sealed } = proposal;
        if stored == sealed.as_slice() {
            return Ok(true);
        }
        if is_remnant(stored) {
            // It may be the remnant of this very record.
            let error = anyhow::anyhow!("the log was trimmed there: use a newer version of s3db");
            return Err(proposal.in_doubt(&error));
        }
        let opened = Opened::new(key, stored, &self.log.cipher).map_err(|e| proposal.in_doubt(&e))?;
        if opened.id() == *id {
            return Ok(true);
        }
        // The position is taken for good, so from here on no error leaves any doubt.
        self.log.apply(key, &opened, *lsn, stored)?;
        Ok(false)
    }
}
