//! Dropping what is queued for a key that a removal found nothing at, see [`crate::queued_at`].

use super::file::SpoolFile;
use super::pulse::watched;
use super::sending::{Change, Kind};
use super::turns::Doomed;
use super::{SpooledBackend, pending_one, restore_modified, scan};
use crate::error::{ErrorKind, check};
use crate::migrate::digest;
use crate::queued_at::{Look, QueuedWrite, Which};
use anyhow::Result;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

fn may_remain(key: &str) -> impl Fn(anyhow::Error) -> anyhow::Error {
    move |e| {
        let what = format!("{key}: what is queued for it couldn't be dropped, and may be delivered yet");
        ErrorKind::Unconfirmed.context(e, what)
    }
}

/// What is queued for a key.
struct QueuedIds {
    own: Vec<String>,
    /// Of others, but maybe also of this instance: the digest of each by its op id.
    owed: HashMap<String, String>,
}

impl SpooledBackend {
    /// [`Self::read_in_turn`], telling [`crate::queued_at`] of what is queued if there is nothing.
    pub(super) async fn read_noticing<F>(
        &self,
        key: &str,
        look: Look,
        read: impl Fn() -> F,
    ) -> Result<(Vec<u8>, Option<String>)>
    where
        F: Future<Output = Result<(Vec<u8>, Option<String>)>>,
    {
        loop {
            // Before reading: a sweep may deliver it right after that, and then it is no longer queued.
            let queued = self.queued_ids(key, look).await;
            let found = self.read_in_turn(key, &read).await?;
            if found.1.is_some() {
                // Whatever is queued is up to the delete that follows, which a queue that can't be read doesn't stop.
                return Ok(found);
            }
            let Some(queued) = queued.map_err(may_remain(key))? else {
                return Ok(found);
            };
            let noticed = match look {
                Look::ForAny => Some((Vec::new(), HashMap::new())),
                Look::AtValues => self
                    .queued_writes(key, queued)
                    .await?
                    .map(|writes| (writes, HashMap::new())),
                Look::AtDigests => self.digests(queued).await?.map(|digests| (Vec::new(), digests)),
            };
            if let Some((writes, digests)) = noticed {
                crate::queued_at::notice_queued(key, writes, digests);
                return Ok(found);
            }
        }
    }

    /// Whether any process has a write of `key` queued.
    pub(crate) async fn is_queued(&self, key: &str) -> Result<bool> {
        Ok(watched(self.queued_ids(key, Look::ForAny)).await?.is_some())
    }

    /// `None` if nothing is queued for `key`. Not always all of them if the writes aren't looked for.
    async fn queued_ids(&self, key: &str, look: Look) -> Result<Option<QueuedIds>> {
        let owed = self.owed(key).await?;
        let own = match look {
            Look::ForAny if !owed.is_empty() => Vec::new(),
            // Also if the log has none: what couldn't be recorded there is only logged.
            _ => self.own_queued(key).await?,
        };
        let is_none = own.is_empty() && owed.is_empty();
        Ok((!is_none).then_some(QueuedIds { own, owed }))
    }

    /// The digests of the writes that `queued` names, by their op ids. `None` if one has left its queue since.
    async fn digests(&self, queued: QueuedIds) -> Result<Option<HashMap<String, String>>> {
        let QueuedIds { mut own, owed } = queued;
        own.retain(|op_id| !owed.contains_key(op_id));
        // What couldn't be recorded in the log.
        let mut unnoted = Vec::new();
        if let Some(file) = self.spool.own.get() {
            take_bodies(file, &own, &mut unnoted).await?;
        }
        if unnoted.len() < own.len() {
            return Ok(None);
        }
        let mut digests = owed;
        let of_own = unnoted.into_iter().map(|write| (write.op_id, digest(&write.body)));
        digests.extend(of_own);
        Ok(Some(digests))
    }

    /// The writes that `queued` names. `None` if one has left its queue since: it may have been delivered.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Conflict`] if another process that is running has one whose body it didn't note.
    async fn queued_writes(&self, key: &str, queued: QueuedIds) -> Result<Option<Vec<QueuedWrite>>> {
        let mut writes = Vec::new();
        let QueuedIds { own, owed } = queued;
        if let Some(file) = self.spool.own.get() {
            take_bodies(file, &own, &mut writes).await?;
        }
        if writes.len() < own.len() {
            return Ok(None);
        }
        let mut others: HashSet<String> = owed.into_keys().filter(|op_id| !own.contains(op_id)).collect();
        if others.is_empty() {
            return Ok(Some(writes));
        }
        let owned = key.to_string();
        let noted = self.spool.ordering(move |order| order.noted_bodies(&owned)).await;
        for (op_id, body) in noted.map_err(may_remain(key))? {
            if others.remove(&op_id) {
                writes.push(QueuedWrite { op_id, body });
            }
        }
        if others.is_empty() {
            return Ok(Some(writes));
        }
        let _sweeps_ended = self.claim_siblings().await?;
        let mut young = Vec::new();
        let candidates = self.spool.orphan_candidates(&mut young).await?;
        let mut unseen = young.len();
        for (path, modified) in candidates {
            let Some(file) = open_orphan(&path, modified).await else {
                unseen += 1;
                continue;
            };
            let op_ids: Vec<String> = others.iter().cloned().collect();
            let taken = take_bodies(&file, &op_ids, &mut writes).await;
            let closed = file.close().await;
            restore_modified(&path, modified).await;
            closed.and(taken)?;
        }
        for write in &writes {
            others.remove(&write.op_id);
        }
        if others.is_empty() {
            return Ok(Some(writes));
        }
        let owed = self.owed(key).await.map_err(may_remain(key))?;
        if !others.iter().all(|op_id| owed.contains_key(op_id)) {
            return Ok(None);
        }
        // With every file seen, what is noted is of writes that are no longer anywhere.
        check!(
            Conflict,
            unseen == 0,
            "{key}: another process has a write queued for it, and nothing tells whose it is. Call \
             SpooledBackend::recover_pending there, or here if it is gone, and try again"
        );
        Ok(Some(writes))
    }

    /// The op ids of what this instance has queued for `key`, in order.
    async fn own_queued(&self, key: &str) -> Result<Vec<String>> {
        let Some(own) = self.spool.own.get() else {
            return Ok(Vec::new());
        };
        let key = key.to_string();
        Ok(scan(own, move |pending| pending.key == key).await?.op_ids)
    }

    /// What the logs say that some process has queued for `key`: the digest of each by its op id.
    async fn owed(&self, key: &str) -> Result<HashMap<String, String>> {
        let key = key.to_string();
        self.spool.ordering(move |order| order.owed(&key)).await
    }

    /// Drops `which` of what is queued for `key` if `read`, a read of it, finds nothing, and returns what it finds.
    ///
    /// Meanwhile nothing is delivered there, as in a delete. Unlike there, it fails if the queue can't be changed: nothing was
    /// done yet that has to be told, and the removal can be run again.
    pub(super) async fn drop_queued(
        &self,
        key: &str,
        which: &Which,
        read: impl Future<Output = Result<(Vec<u8>, Option<String>)>>,
    ) -> Result<(Vec<u8>, Option<String>)> {
        let doomed = Doomed::Keys(Arc::new(HashSet::from([key.to_string()])));
        let _turn = self.spool.removal_turn(doomed).await?;
        let mut op_ids = self.own_queued(key).await.map_err(may_remain(key))?;
        if let Which::These(these) = which {
            op_ids.retain(|op_id| these.contains(op_id));
        }
        let mut held = Vec::with_capacity(op_ids.len());
        for op_id in &op_ids {
            held.push(self.spool.claim_waiting(op_id).await?);
        }
        let removal = Change {
            keys: Arc::new([key.to_string()]),
            len: 0,
            kind: Kind::Remove,
        };
        self.spool.late_ended(&removal).await?;
        self.spool.learn_cut_offs().await;
        let number = match which {
            // Before reading, so that what is queued from here on isn't older.
            Which::All => {
                let keys = [key.to_string()];
                let numbered = self.spool.ordering(move |order| order.next_if_left(&keys)).await;
                numbered.map_err(may_remain(key))?
            }
            Which::These(_) => None,
        };
        let found = read.await?;
        if found.1.is_some() {
            return Ok(found);
        }
        self.spool.ensure_lands_last(&removal)?;
        if let Some(number) = number {
            let owned = key.to_string();
            let settled = self
                .spool
                .ordering_under(&held, move |order| order.settle(&owned, number));
            settled.await.map_err(may_remain(key))?;
        }
        if let Some(own) = self.spool.own.get() {
            for claim in &held {
                self.spool.clear_intent(own, claim).await.map_err(may_remain(key))?;
            }
        }
        if let Which::These(these) = which {
            let others: Vec<String> = these.iter().filter(|op_id| !op_ids.contains(op_id)).cloned().collect();
            if !others.is_empty() {
                // Every sweep passes over them. A number in the order wouldn't do, as it would count for the other writes of
                // their key too.
                let owned = key.to_string();
                let dropped = self.spool.ordering(move |order| order.drop_queued(&owned, others));
                dropped.await.map_err(may_remain(key))?;
            }
        }
        Ok(found)
    }
}

/// `None` if somebody has it open, or it can't be: what it holds stays unknown.
async fn open_orphan(path: &Path, modified: SystemTime) -> Option<SpoolFile> {
    match SpoolFile::open_if_unlocked(path.to_path_buf()).await {
        Ok(file) => file,
        Err(e) => {
            tracing::warn!(target: "s3db::spool", path = %path.display(), cause = %crate::redact::cause(e.as_ref()), "couldn't read a spool file");
            restore_modified(path, modified).await;
            None
        }
    }
}

/// Adds to `writes` those of `op_ids` that `file` has.
async fn take_bodies(file: &SpoolFile, op_ids: &[String], writes: &mut Vec<QueuedWrite>) -> Result<()> {
    for op_id in op_ids {
        if let Some(pending) = pending_one(file, op_id.clone()).await? {
            writes.push(QueuedWrite {
                op_id: op_id.clone(),
                body: pending.body,
            });
        }
    }
    Ok(())
}
