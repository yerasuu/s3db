//! What a spool still owes the store, for whoever must not go on until it is
//! delivered. See the notes of [`super`].

use super::{Claim, SpooledBackend, file_claim, open_if_unlocked, pending_in, pending_one, restore_modified};
use crate::blocking;
use anyhow::Result;
use redb::Database;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Whether a write matters to who asks, by its key and its body.
pub(crate) type Counts<'a> = &'a (dyn Fn(&str, &[u8]) -> bool + Send + Sync);

#[derive(Default)]
pub(crate) struct Queued {
    pub(crate) writes: usize,
    /// Those that hold the writes, and those that can't be read, which may hold more.
    pub(crate) files: Vec<PathBuf>,
    /// Files that somebody else has open, or may be about to: whether they hold writes
    /// can't be told, so each caller has to say that they are there.
    pub(crate) not_seen: Vec<PathBuf>,
}

impl Queued {
    /// Whether a file that wasn't seen has since been let go of, as `later` tells. What
    /// it held may be in the bucket, put there by a sweep of another process.
    pub(crate) fn may_have_landed(&self, later: &Queued) -> bool {
        let still_there = |path| later.not_seen.contains(path) || later.files.contains(path);
        !self.not_seen.iter().all(still_there)
    }

    /// A file that can't be read counts as holding something, as it does in a sweep.
    fn add(&mut self, path: &Path, outcome: Result<usize>) {
        let writes = outcome.unwrap_or_else(|e| {
            tracing::warn!(target: "s3db::spool", path = %path.display(), cause = %crate::redact::cause(e.as_ref()), "couldn't read a spool file");
            1
        });
        if writes > 0 {
            self.writes += writes;
            self.files.push(path.to_path_buf());
        }
    }
}

impl SpooledBackend {
    /// The writes that a [`Self::recover_pending`] would find and `counts` accepts, by
    /// key and body, delivering none. Those that can't be read are included, as nothing
    /// tells what they are.
    pub(crate) async fn queued(&self, counts: Counts<'_>) -> Result<Queued> {
        let mut queued = Queued::default();
        // One may be sealed under the key that is about to be forgotten.
        self.spool.writes_ended().await;
        if let Some((path, db)) = self.spool.own.get() {
            let outcome = self.left_in_own(db, counts).await;
            queued.add(path, outcome);
        }
        let _sweeps_ended = self.claim_siblings().await?;
        for (path, modified) in self.spool.orphan_candidates(&mut queued.not_seen).await? {
            match open_if_unlocked(path.clone()).await {
                Ok(None) => queued.not_seen.push(path),
                Ok(Some(db)) => {
                    let outcome = left_in_orphan(db, counts).await;
                    restore_modified(&path, modified).await;
                    queued.add(&path, outcome);
                }
                // Drained by a sweep since it was listed.
                Err(_) if matches!(blocking::on_path(&path, |path| path.try_exists()).await, Ok(false)) => {}
                Err(e) => {
                    restore_modified(&path, modified).await;
                    queued.add(&path, Err(e));
                }
            }
        }
        Ok(queued)
    }

    /// Waits for the sweeps of this backend that have a sibling file open, and keeps
    /// others from opening one: nobody else can look into it until they end, and it
    /// looks new for as long.
    async fn claim_siblings(&self) -> Result<Vec<Arc<Claim>>> {
        let mut paths = Vec::new();
        let old_enough = self.spool.orphan_candidates(&mut paths).await?;
        paths.extend(old_enough.into_iter().map(|(path, _)| path));
        // In one order, so that two of these can't wait for each other.
        paths.sort();
        let mut claims = Vec::with_capacity(paths.len());
        for path in paths {
            claims.push(self.spool.claim_waiting(&file_claim(&path)).await);
        }
        Ok(claims)
    }

    /// Waits for whoever is delivering a write, or deleting its key, to end: it may be gone
    /// by then.
    async fn left_in_own(&self, db: &Arc<Database>, counts: Counts<'_>) -> Result<usize> {
        let scan = pending_in(Arc::clone(db)).await?;
        let mut left = scan.undecodable;
        for (op_id, pending) in scan.pending {
            if !counts(&pending.key, &pending.body) {
                continue;
            }
            let _claim = self.spool.claim_waiting(&op_id).await;
            if pending_one(Arc::clone(db), op_id).await?.is_some() {
                left += 1;
            }
        }
        Ok(left)
    }
}

async fn left_in_orphan(db: Arc<Database>, counts: Counts<'_>) -> Result<usize> {
    let scan = pending_in(Arc::clone(&db)).await;
    super::close(db).await?;
    let scan = scan?;
    let pending = scan.pending.iter().filter(|(_, write)| counts(&write.key, &write.body));
    Ok(pending.count() + scan.undecodable)
}
