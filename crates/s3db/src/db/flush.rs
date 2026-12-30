//! Moving rows out of the log into SSTs, section 8.1 of `docs/s3db-commit-log.md`. It is done by the
//! caller, and the committer only gets the change that names what is stored by then.

use super::committer::Committer;
use super::error::not_stored;
use super::log::Log;
use super::lookup::Failure;
use super::merge::Merge;
use super::queue::Size;
use super::record::Sst;
use super::rows::drop_apart;
use super::snapshot::Snapshot;
use super::sst::Row;
use super::state::View;
use super::ticket::{Flush, Work};
use super::upload::Uploads;
use crate::error::ErrorKind;
use anyhow::Result;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// An SST is closed before it goes over this, unless it has a single row.
const MAX_SST_BYTES: usize = 64 * 1024 * 1024;

/// The rows of the next SST, up to millions of them. Whoever waits for a flush may leave at any point,
/// and then they are dropped in a thread of the runtime.
#[derive(Default)]
struct Gathered(Vec<Row>);

impl Drop for Gathered {
    fn drop(&mut self) {
        if !self.0.is_empty() {
            drop_apart(std::mem::take(&mut self.0));
        }
    }
}

impl Committer {
    pub(super) async fn flush(self: &Arc<Self>, timeout: Duration) -> Result<bool> {
        let start = Instant::now();
        // Until the record is decided, as the committer goes by them.
        let mut uploads = Uploads::new(&self.log);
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
    /// Stores the rows that no SST has as SSTs, those of large transactions included. `None` if there are none.
    async fn store_rows(self: &Arc<Self>, uploads: &mut Uploads) -> Result<Option<Flush>> {
        // A handle that only does this would never see anything to flush.
        self.follow().await?;
        // It keeps the rows as they are, whoever writes meanwhile. Not until the change is applied,
        // which would have to leave them in memory for it.
        let snapshot = Snapshot::new(self);
        let add = match self.store_view(&snapshot.view, uploads).await {
            Ok(add) => add,
            Err(Failure::Other(error)) => return Err(error),
            // Another process has moved them, so long ago that their objects are gone.
            Err(Failure::TooOld) => return Ok(None),
        };
        Ok((!add.is_empty()).then_some(Flush {
            from: snapshot.view.flushed,
            to: snapshot.view.lsn,
            add,
        }))
    }

    async fn store_view(&self, view: &View, uploads: &mut Uploads) -> Result<Vec<Sst>, Failure> {
        let mut merge = match Merge::new(self, view).await {
            Ok(merge) => merge,
            Err(error) => return Err(self.failure(error).await),
        };
        let mut add: Vec<Sst> = Vec::new();
        let mut rest = Gathered::default();
        loop {
            let mut rows = std::mem::take(&mut rest);
            let mut bytes: usize = rows.0.iter().map(Row::size).sum();
            while bytes < MAX_SST_BYTES {
                let more = match merge.next().await {
                    Ok(more) if more.is_empty() => break,
                    Ok(more) => more,
                    Err(error) => return Err(self.failure(error).await),
                };
                bytes += more.iter().map(Row::size).sum::<usize>();
                rows.0.extend(more);
            }
            if rows.0.is_empty() {
                break;
            }
            let mut taken = 0;
            let fit = rows.0.iter().take_while(|row| {
                taken += row.size();
                taken <= MAX_SST_BYTES
            });
            rest = Gathered(rows.0.split_off(fit.count().max(1)));
            add.push(self.store(&rows.0, uploads).await.map_err(Failure::Other)?);
        }
        add.sort_by(|a, b| (a.level, &a.name).cmp(&(b.level, &b.name)));
        Ok(add)
    }
}
