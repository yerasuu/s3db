//! What a spool still owes the store, for whoever must not go on until it is
//! delivered. See the notes of [`super`].

use super::file::SpoolFile;
use super::pulse::watched;
use super::{Claim, PendingWrite, SpooledBackend, file_claim, left_by_key, pending_one, restore_modified, scan};
use crate::blocking;
use crate::capped::Capped;
use anyhow::Result;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Whether a write matters to who asks, by its key and its body. Shared, as it is asked where the file
/// is read, for one write at a time.
pub(crate) type Counts = Arc<dyn Fn(&str, &[u8]) -> bool + Send + Sync>;

#[derive(Default)]
pub(crate) struct Queued {
    pub(crate) writes: usize,
    /// Those that hold the writes, and those that can't be read, which may hold more.
    pub(crate) files: Capped<PathBuf>,
    /// Files that somebody else has open, or may be about to: whether they hold writes
    /// can't be told, so each caller has to say that they are there.
    pub(crate) not_seen: Capped<PathBuf>,
}

impl Queued {
    /// Whether a file that wasn't seen has since been let go of, as `later` tells. What
    /// it held may be in the bucket, put there by a sweep of another process.
    pub(crate) fn may_have_landed(&self, later: &Queued) -> bool {
        let still_there = |path| later.not_seen.kept().contains(path) || later.files.kept().contains(path);
        // Of those that aren't kept nothing tells, and going over everything once more does no harm.
        self.not_seen.omitted() > 0 || !self.not_seen.iter().all(still_there)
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
    ///
    /// Fails if it has to wait for a call that nobody goes on with.
    pub(crate) async fn queued(&self, counts: &Counts) -> Result<Queued> {
        watched(self.look(counts)).await
    }

    async fn look(&self, counts: &Counts) -> Result<Queued> {
        let mut queued = Queued::default();
        // One may be sealed under the key that is about to be forgotten.
        self.spool.writes_ended().await?;
        if let Some(own) = self.spool.own.get() {
            let outcome = self.left_in_own(own, counts).await?;
            queued.add(own.path(), outcome);
        }
        let _sweeps_ended = self.claim_siblings().await?;
        let mut young = Vec::new();
        let candidates = self.spool.orphan_candidates(&mut young).await?;
        young.into_iter().for_each(|path| queued.not_seen.push(path));
        for (path, modified) in candidates {
            match SpoolFile::open_if_unlocked(path.clone()).await {
                Ok(None) => queued.not_seen.push(path),
                Ok(Some(file)) => {
                    let outcome = left_in_orphan(file, counts).await;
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

    /// The keys under `prefix` that a queued write is to create, for whoever goes by a listing that doesn't show them.
    /// What is in a file that nobody can look into, as that of another process that is running, is left out with a
    /// warning: waiting for all of them to have nothing queued at once could take for ever.
    pub(crate) async fn queued_creations(&self, prefix: &str) -> Result<Vec<String>> {
        watched(self.look_for_creations(prefix)).await
    }

    async fn look_for_creations(&self, prefix: &str) -> Result<Vec<String>> {
        let mut keys = match self.spool.own.get() {
            Some(own) => creations_in(own, prefix).await?,
            None => Vec::new(),
        };
        let _sweeps_ended = self.claim_siblings().await?;
        let mut young = Vec::new();
        let candidates = self.spool.orphan_candidates(&mut young).await?;
        let mut unseen = young.len();
        for (path, modified) in candidates {
            let found = match SpoolFile::open_if_unlocked(path.clone()).await {
                Ok(None) => {
                    unseen += 1;
                    continue;
                }
                Ok(Some(file)) => {
                    let found = creations_in(&file, prefix).await;
                    file.close().await.and(found)
                }
                Err(e) => Err(e),
            };
            restore_modified(&path, modified).await;
            match found {
                Ok(found) => keys.extend(found),
                Err(e) => {
                    tracing::warn!(target: "s3db::spool", path = %path.display(), cause = %crate::redact::cause(e.as_ref()), "couldn't read a spool file");
                    unseen += 1;
                }
            }
        }
        if unseen > 0 && self.spool.ordering(|order| order.has_any_left()).await? {
            tracing::warn!(target: "s3db::spool", prefix = %crate::redact::key(prefix), files = unseen, "there are spool files that can't be looked into, whose queued writes could still create keys here");
        }
        Ok(keys)
    }

    /// Waits for the sweeps of this backend that have a sibling file open, and keeps
    /// others from opening one: nobody else can look into it until they end, and it
    /// looks new for as long.
    pub(super) async fn claim_siblings(&self) -> Result<Vec<Arc<Claim>>> {
        let mut paths = Vec::new();
        let old_enough = self.spool.orphan_candidates(&mut paths).await?;
        paths.extend(old_enough.into_iter().map(|(path, _)| path));
        // In one order, so that two of these can't wait for each other.
        paths.sort();
        let mut claims = Vec::with_capacity(paths.len());
        for path in paths {
            claims.push(self.spool.claim_waiting(&file_claim(&path)).await?);
        }
        Ok(claims)
    }

    /// Waits for whoever is delivering a write, or deleting its key, to end: it may be gone
    /// by then. The inner error is that of a file that can't be read.
    async fn left_in_own(&self, own: &SpoolFile, counts: &Counts) -> Result<Result<usize>> {
        let counts = Arc::clone(counts);
        let scan = match scan(own, move |write| counts(&write.key, &write.body)).await {
            Ok(scan) => scan,
            Err(e) => return Ok(Err(e)),
        };
        let mut left = scan.undecodable;
        for op_id in scan.op_ids {
            let _claim = self.spool.claim_waiting(&op_id).await?;
            match pending_one(own, op_id).await {
                Ok(write) => left += usize::from(write.is_some()),
                Err(e) => return Ok(Err(e)),
            }
        }
        Ok(Ok(left))
    }
}

async fn creations_in(file: &SpoolFile, prefix: &str) -> Result<Vec<String>> {
    let under = prefix.to_string();
    let creates = move |write: &PendingWrite| write.expected_etag.is_none() && write.key.starts_with(&under);
    let scan = scan(file, creates).await?;
    Ok(left_by_key(file, scan.op_ids).await?.into_keys().collect())
}

async fn left_in_orphan(file: SpoolFile, counts: &Counts) -> Result<usize> {
    let counts = Arc::clone(counts);
    let scan = scan(&file, move |write| counts(&write.key, &write.body)).await;
    file.close().await?;
    let scan = scan?;
    Ok(scan.op_ids.len() + scan.undecodable)
}
