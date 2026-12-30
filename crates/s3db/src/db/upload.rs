//! Storing rows as an object before a record names it: sections 4.2, 5.7 and 9 of
//! `docs/s3db-commit-log.md`.

use super::drive::{Drive, PATIENCE, Reachable};
use super::log::Log;
use super::patience::{answered, is_definitive, pause};
use super::record::{At, Data, Sst, SstName};
use super::sst::{Row, as_data, build};
use super::state::Shared;
use crate::backend::Cas;
use anyhow::{Context, Result};
use futures::FutureExt;
use std::sync::Arc;
use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinHandle;

const MAX_UPLOADS: u32 = 5;

/// What the large transactions of a handle share to store their objects.
pub(super) struct Limit {
    at_once: Semaphore,
    /// To build a block of one. Each lets others at the thread after a block, but without this each of them would do
    /// one before anybody else.
    turns: Mutex<()>,
}

impl Limit {
    pub(super) fn new(at_once: usize) -> Self {
        Limit {
            at_once: Semaphore::new(at_once),
            turns: Mutex::new(()),
        }
    }
}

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
    /// still arrive, and nobody names that object. `turns` is as for [`build`].
    pub(super) async fn store(&self, rows: &[Row], uploads: &mut Uploads, turns: Option<&Mutex<()>>) -> Result<Sst> {
        let mut turn = 0;
        loop {
            let name = uploads.new_name()?;
            let key = self.root.sst(&name);
            let (object, sst) = build(rows, name, &key, (self.database, &self.cipher), turns).await?;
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
    /// Kept until the record is stored: the object may have to be stored again under another name. None while they
    /// are [lent](Self::lend).
    rows: Lent,
    upload: Upload,
}

pub(super) type Lent = Arc<Vec<Row>>;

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
pub(super) struct Running {
    task: JoinHandle<Option<Result<Stored>>>,
    work: Arc<Reachable<Result<Stored>>>,
}

impl Running {
    /// What it stored, if it ended well and nobody was told yet. It says so also if its runtime is gone.
    fn stored(&mut self) -> Option<Stored> {
        if !self.task.is_finished() {
            return None;
        }
        // Whoever asks may have used up its turns, and would be told that it hasn't ended.
        let ended = tokio::task::coop::unconstrained(&mut self.task).now_or_never()?;
        ended.ok()??.ok()
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        // This is enough if it is being polled.
        self.task.abort();
        // Its runtime may never get to abort it, and it has one of the few permits there are for this, and maybe
        // one of the store.
        drop(self.work.take());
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

    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }

    /// Hands out the rows while a record names the object, when nothing here needs them.
    pub(super) fn lend(&mut self) -> Lent {
        std::mem::take(&mut self.rows)
    }

    /// What [`Self::lend`] handed out.
    pub(super) fn get_back(&mut self, rows: Lent) {
        self.rows = rows;
    }

    /// What names the object in a record, once it is stored.
    pub(super) fn data(&self) -> Option<&Data> {
        match &self.upload {
            Upload::Done(stored) => Some(&stored.data),
            Upload::Pending | Upload::Running(_) => None,
        }
    }

    /// The record that names the object is decided, so the state needn't watch over it any more.
    pub(super) fn forget_upload(&mut self) {
        self.upload = Upload::Pending;
    }

    /// Whether the next record may name the object.
    pub(super) fn is_ready(&self, state: &Shared) -> bool {
        self.data().is_some_and(|data| state.may_name(&data.name))
    }

    /// Stores the object in the background, unless that was done already or is being done. No
    /// more of them at once than `limit` allows.
    pub(super) fn start(&mut self, log: &Arc<Log>, limit: &Arc<Limit>) {
        if matches!(self.upload, Upload::Running(_)) || self.is_ready(&log.state) {
            return;
        }
        let (rows, log, limit) = (Arc::clone(&self.rows), Arc::clone(log), Arc::clone(limit));
        let work = Arc::new(Reachable::new(PATIENCE));
        work.put(async move {
            let _permit = limit.at_once.acquire().await?;
            let mut uploads = Uploads::new(&log);
            let sst = log.store(&rows, &mut uploads, Some(&limit.turns)).await?;
            Ok(Stored {
                data: as_data(sst, &rows),
                _uploads: uploads,
            })
        });
        let task = tokio::spawn(Drive(Arc::clone(&work)));
        self.upload = Upload::Running(Running { task, work });
    }

    /// What [`Self::start`] began, if it hasn't stored the object yet. Then it has to be started again.
    pub(super) fn stop(&mut self) -> Option<Running> {
        match std::mem::replace(&mut self.upload, Upload::Pending) {
            Upload::Running(mut running) => match running.stored() {
                Some(stored) => {
                    self.upload = Upload::Done(Box::new(stored));
                    None
                }
                None => Some(running),
            },
            before @ (Upload::Pending | Upload::Done(_)) => {
                self.upload = before;
                None
            }
        }
    }

    pub(super) fn is_running(&self) -> bool {
        matches!(&self.upload, Upload::Running(running) if !running.task.is_finished())
    }

    pub(super) fn has_ended(&self) -> bool {
        matches!(&self.upload, Upload::Running(running) if running.task.is_finished())
    }

    /// Waits for what [`Self::start`] began. It can be dropped halfway and called again. Without an error the
    /// object may still have to be stored, by another [`Self::start`].
    pub(super) async fn end(&mut self) -> Result<()> {
        if let Upload::Running(running) = &mut self.upload {
            let ended = (&mut running.task).await;
            // Before anything else: a task that ended can't be waited for again.
            self.upload = Upload::Pending;
            let stored = match ended {
                Ok(stored) => stored,
                Err(error) if error.is_cancelled() => None,
                Err(error) => return Err(error).context("storing the rows"),
            };
            match stored {
                Some(stored) => self.upload = Upload::Done(Box::new(stored?)),
                // Nobody stops one that is waited for but its runtime, when it is shut down. The task that waits
                // is of the same one: here it is dropped too, and another runtime goes on with both.
                None => tokio::task::yield_now().await,
            }
        }
        Ok(())
    }
}
