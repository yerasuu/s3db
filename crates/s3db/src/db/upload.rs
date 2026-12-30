//! Storing rows as an object before a record names it: sections 4.2, 5.7 and 9 of
//! `docs/s3db-commit-log.md`.

use super::log::Log;
use super::patience::{answered, is_definitive, pause};
use super::record::{At, Data, Sst, SstName};
use super::sst::{Row, as_data, build};
use super::state::Shared;
use crate::backend::Cas;
use anyhow::{Context, Result};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

const MAX_UPLOADS: u32 = 5;

/// The names under which something was stored, or may have been, while no record names them. The
/// state watches over them until this is dropped.
pub(super) struct Uploads {
    log: Arc<Log>,
    names: Vec<SstName>,
}

impl Uploads {
    pub(super) fn new(log: &Arc<Log>) -> Self {
        Uploads {
            log: Arc::clone(log),
            names: Vec::new(),
        }
    }

    fn new_name(&mut self) -> Result<SstName> {
        let name = SstName::new(self.log.state.applied())?;
        self.log.state.uploads(&name);
        self.names.push(name.clone());
        Ok(name)
    }
}

impl Drop for Uploads {
    fn drop(&mut self) {
        self.log.state.forget_uploads(&self.names);
    }
}

impl Log {
    /// Stores `rows` as one object. Each request has a name of its own: one without an answer may
    /// still arrive, and nobody names that object.
    pub(super) async fn store(&self, rows: &Arc<Vec<Row>>, uploads: &mut Uploads) -> Result<Sst> {
        let mut turn = 0;
        loop {
            let name = uploads.new_name()?;
            let key = self.root.sst(&name);
            // Sealing this much takes too long for the thread of the caller.
            let sealing = {
                let (rows, cipher, key) = (Arc::clone(rows), Arc::clone(&self.cipher), key.clone());
                let database = self.database;
                tokio::task::spawn_blocking(move || build(&rows, name, &key, database, &cipher))
            };
            let (object, sst) = sealing.await.context("sealing the rows")??;
            let len = object.len();
            let error = match answered(self.backend.put_cas(&key, object, None), len).await {
                Ok(Cas::Ok) => return Ok(sst),
                Ok(Cas::Conflict) => anyhow::anyhow!("{key} exists already"),
                Err(error) if is_definitive(&error) => return Err(error),
                Err(error) => error,
            };
            turn += 1;
            if turn == MAX_UPLOADS {
                return Err(error.context(format!("gave up on storing the rows after {MAX_UPLOADS} attempts")));
            }
            pause(turn - 1).await;
        }
    }
}

/// The rows of a transaction that go in an object of their own.
pub(super) struct Apart {
    /// Kept until the record is stored: the object may have to be stored again under another name.
    rows: Arc<Vec<Row>>,
    upload: Upload,
}

enum Upload {
    Pending,
    Running(Running),
    Done(Box<Stored>),
}

struct Stored {
    data: Data,
    /// Until the record that names it is decided.
    _uploads: Uploads,
}

/// Not detached, or it would go on for a commit that nobody waits for.
struct Running(JoinHandle<Result<Stored>>);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Apart {
    pub(super) fn new(rows: Vec<Row>) -> Self {
        Apart {
            rows: Arc::new(rows),
            upload: Upload::Pending,
        }
    }

    /// The rows it writes, and whether each is there afterwards.
    pub(super) fn written(&self) -> impl Iterator<Item = (At<'_>, bool)> {
        self.rows.iter().map(|row| (row.at(), row.value.is_some()))
    }

    /// What names the object in a record, once it is stored.
    pub(super) fn data(&self) -> Option<&Data> {
        match &self.upload {
            Upload::Done(stored) => Some(&stored.data),
            Upload::Pending | Upload::Running(_) => None,
        }
    }

    /// Whether the next record may name the object.
    pub(super) fn is_ready(&self, state: &Shared) -> bool {
        self.data().is_some_and(|data| state.may_name(&data.name))
    }

    /// Stores the object in the background, unless that was done already or is being done. No
    /// more of them at once than `limit` allows.
    pub(super) fn start(&mut self, log: &Arc<Log>, limit: &Arc<Semaphore>) {
        if matches!(self.upload, Upload::Running(_)) || self.is_ready(&log.state) {
            return;
        }
        let (rows, log, limit) = (Arc::clone(&self.rows), Arc::clone(log), Arc::clone(limit));
        self.upload = Upload::Running(Running(tokio::spawn(async move {
            let _permit = limit.acquire().await?;
            let mut uploads = Uploads::new(&log);
            let sst = log.store(&rows, &mut uploads).await?;
            Ok(Stored {
                data: as_data(sst, &rows),
                _uploads: uploads,
            })
        })));
    }

    pub(super) fn has_ended(&self) -> bool {
        matches!(&self.upload, Upload::Running(running) if running.0.is_finished())
    }

    /// Waits for what [`Self::start`] began. It can be dropped halfway and called again.
    pub(super) async fn end(&mut self) -> Result<()> {
        if let Upload::Running(running) = &mut self.upload {
            let ended = (&mut running.0).await;
            // Before anything else: a task that ended can't be waited for again.
            self.upload = Upload::Pending;
            self.upload = Upload::Done(Box::new(ended.context("storing the rows")??));
        }
        Ok(())
    }
}
