//! Moving rows out of the log into SSTs, section 8.1 of `docs/s3db-commit-log.md`. It is done by the
//! caller, and the committer only gets the change that names what is stored by then.

use super::committer::Committer;
use super::error::not_stored;
use super::log::Log;
use super::patience::{answered, is_definitive, pause};
use super::queue::Size;
use super::record::{Place, Sst, SstName};
use super::snapshot::Snapshot;
use super::sst::{Row, build};
use super::ticket::{Flush, Work};
use crate::backend::Cas;
use crate::error::ErrorKind;
use anyhow::{Context, Result};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// An SST is closed before it goes over this, unless it has a single row.
const MAX_SST_BYTES: usize = 64 * 1024 * 1024;
/// How much is copied without letting others write to the state.
const COPIED_AT_ONCE: usize = 1024 * 1024;
const MAX_UPLOADS: u32 = 5;

/// The names under which something was stored, or may have been, while no record names them. The
/// state watches over them until this is dropped.
struct Uploads<'a> {
    log: &'a Log,
    names: Vec<SstName>,
}

impl Uploads<'_> {
    fn new_name(&mut self) -> Result<SstName> {
        let name = SstName::new(self.log.state.applied())?;
        self.log.state.uploads(&name);
        self.names.push(name.clone());
        Ok(name)
    }
}

impl Drop for Uploads<'_> {
    fn drop(&mut self) {
        self.log.state.forget_uploads(&self.names);
    }
}

impl Committer {
    pub(super) async fn flush(self: &Arc<Self>, timeout: Duration) -> Result<bool> {
        let start = Instant::now();
        // Until the record is decided, as the committer goes by them.
        let mut uploads = Uploads {
            log: &self.log,
            names: Vec::new(),
        };
        let stored = tokio::time::timeout(timeout, self.log.store_rows(&mut uploads)).await;
        let change = match stored {
            Ok(Ok(Some(change))) => change,
            Ok(Ok(None)) => return Ok(false),
            Ok(Err(error)) => return Err(not_stored(error)),
            Err(_) => {
                let error = anyhow::anyhow!("nothing was written: the rows weren't stored in {timeout:?}");
                return Err(ErrorKind::Unavailable.tag(error));
            }
        };
        let left = timeout.saturating_sub(start.elapsed());
        let done = self.submit(Work::Flush(change), Size::default()).answer(left).await?;
        Ok(done.is_written)
    }
}

impl Log {
    /// Stores the rows that are only in the log as SSTs. `None` if there are none.
    async fn store_rows(self: &Arc<Self>, uploads: &mut Uploads<'_>) -> Result<Option<Flush>> {
        // A handle that only does this would never see anything to flush.
        self.follow().await?;
        // It keeps the rows as they are, whoever writes meanwhile. Not until the change is applied,
        // which would have to leave them in memory for it.
        let snapshot = Snapshot::new(self);
        let view = &snapshot.view;
        let mut add: Vec<Sst> = Vec::new();
        let mut rest = Vec::new();
        let mut after: Option<Place> = None;
        loop {
            let mut rows: Vec<Row> = std::mem::take(&mut rest);
            let mut bytes: usize = rows.iter().map(Row::size).sum();
            while bytes < MAX_SST_BYTES {
                let more = self.state.rows_behind(view, after.as_ref(), COPIED_AT_ONCE);
                let Some(last) = more.last() else { break };
                after = Some(last.place());
                bytes += more.iter().map(Row::size).sum::<usize>();
                rows.extend(more);
                tokio::task::yield_now().await;
            }
            if rows.is_empty() {
                break;
            }
            let mut taken = 0;
            let fit = rows.iter().take_while(|row| {
                taken += row.size();
                taken <= MAX_SST_BYTES
            });
            rest = rows.split_off(fit.count().max(1));
            add.push(self.store(Arc::new(rows), uploads).await?);
        }
        add.sort_by(|a, b| (a.level, &a.name).cmp(&(b.level, &b.name)));
        Ok((!add.is_empty()).then_some(Flush {
            from: view.flushed,
            to: view.lsn,
            add,
        }))
    }

    /// Stores `rows` as one SST. Each request has a name of its own: one without an answer may still
    /// arrive, and nobody names that object.
    async fn store(&self, rows: Arc<Vec<Row>>, uploads: &mut Uploads<'_>) -> Result<Sst> {
        let mut turn = 0;
        loop {
            let name = uploads.new_name()?;
            let key = self.root.sst(&name);
            // Sealing this much takes too long for the thread of the caller.
            let sealing = {
                let (rows, cipher, key) = (Arc::clone(&rows), Arc::clone(&self.cipher), key.clone());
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
