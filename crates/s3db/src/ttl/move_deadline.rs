//! Moving a deadline from its hashed key to its usual one, for
//! [`crate::compat::Step::MoveTimes`]. Its due marker stays: any store finds it.
//!
//! While both keys have a record, everyone goes by the one at the usual key. A local
//! engine goes back to the other one if that is deleted, so the two can't just be there:
//!
//! 1. The copy is stored, as a [`Twin::CopyOf`] the etag of what it was copied from.
//!    Until the end nobody deletes it, not even to cancel the deadline.
//! 2. The original is written over as [`Twin::Moved`], if it still has that etag. If not,
//!    a call that had found it before the copy was there has changed it: the copy is made
//!    again, unless it was written over too, which was then later.
//! 3. The copy stops being one, and the original is deleted.
//!
//! What is stored tells which of these comes next, so a run that died is taken up by
//! another one, and so is one by a second one at the same time.
//!
//! The call of step 2 may even have cancelled the deadline before the copy was there. If the
//! run dies then, only the copy is left, and no other run comes to it. So a copy never
//! counts by itself: whoever reads one asks [`what_counts`], and whoever changes the deadline,
//! or deletes the entry for it, finishes the move first.

use super::{
    CLAIMED_FOR_PURGE_MS, CLEARED_MS, NEVER_MS, ReverseMarker, Twin, create_due, drop_replaced_due, due_key,
    expiry_at_prefix,
};
use crate::backend::{Backend, Cas, is_clash};
use crate::cipher::Cipher;
use crate::collection::{Collection, MAX_UPDATE_ATTEMPTS};
use crate::payload::{delete_best_effort, delete_unchanged, get_record};
use crate::record_keys::{Layout, RecordKey};
use anyhow::Result;

/// Moves the deadline of `name` that is at its hashed key, if one is. If there is another
/// one at the usual key, that one stays: every store reads it first.
///
/// # Errors
///
/// Among others, a [clash](crate::backend::clash) if it can't be at the usual key. The
/// deadline is as it was then.
pub(crate) async fn move_deadline(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
) -> Result<()> {
    let prefix = expiry_at_prefix(collection);
    let [usual, hashed] = [Layout::Usual, Layout::Hashed].map(|layout| RecordKey::new(&prefix, name, layout));
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        // A conflict in any of the writes is looked into by the next round.
        let copy = get_record::<ReverseMarker>(backend, &usual.key, cipher).await?;
        let original = get_record::<ReverseMarker>(backend, &hashed.key, cipher).await?;
        let Some((original, etag)) = original else {
            let Some((copy, copy_etag)) = copy else { return Ok(()) };
            let untwinned = match copy.twin {
                // The original only goes after the copy stops being one, unless its deadline
                // was cancelled by a call that didn't see the copy.
                Some(Twin::CopyOf(_)) => ReverseMarker {
                    expires_at_ms: CLEARED_MS,
                    fenced: copy.fenced,
                    ..Default::default()
                },
                Some(_) => ReverseMarker { twin: None, ..copy },
                None => return Ok(()),
            };
            if usual.put_here(backend, cipher, &untwinned, Some(&copy_etag)).await? == Cas::Ok {
                return Ok(());
            }
            continue;
        };
        if original.twin == Some(Twin::Moved) {
            if let Some((copy, copy_etag)) = copy
                && copy.twin.is_some()
            {
                let settled = ReverseMarker { twin: None, ..copy };
                if usual.put_here(backend, cipher, &settled, Some(&copy_etag)).await? == Cas::Conflict {
                    continue;
                }
            }
            if delete_unchanged(backend, &hashed.key, &etag).await? == Cas::Ok {
                return Ok(());
            }
            continue;
        }
        let is_current = copy.as_ref().is_some_and(|(copy, _)| match &copy.twin {
            Some(Twin::CopyOf(copied)) => *copied == etag,
            Some(_) => true,
            // A sweep of a store that doesn't look at the original leaves this when it finds
            // its due marker.
            None => copy.expires_at_ms != CLEARED_MS,
        });
        if is_current {
            let moved = ReverseMarker {
                expires_at_ms: CLEARED_MS,
                twin: Some(Twin::Moved),
                ..Default::default()
            };
            let was_moved = hashed.put_here(backend, cipher, &moved, Some(&etag)).await?;
            if was_moved == Cas::Ok && copy.is_some_and(|(copy, _)| copy.due_id != original.due_id) {
                drop_replaced_due(backend, collection, name, &original).await;
            }
        } else {
            // After the record it is written over was read, and before that: see
            // `ReverseMarker::fenced`.
            let mut created = Vec::new();
            let mut copied = with_due(backend, cipher, collection, name, original, &mut created).await?;
            copied.fenced |= copy.as_ref().is_some_and(|(copy, _)| copy.fenced);
            copied.twin = Some(Twin::CopyOf(etag));
            let copy_etag = copy.map(|(_, etag)| etag);
            let stored = usual.put_here(backend, cipher, &copied, copy_etag.as_deref()).await;
            if stored.as_ref().is_err_and(is_clash) {
                for key in &created {
                    delete_best_effort(backend, key).await;
                }
            }
            let _ = stored?;
        }
    }
    crate::error::fail!(
        Conflict,
        "{}: kept changing while it was being moved, try again",
        hashed.key
    )
}

/// What the deadline of `name` is, for `marker` from its record. If that is a copy, it only
/// is what it says while the original is as it was copied, or out of the way.
pub(super) async fn what_counts(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    mut marker: ReverseMarker,
) -> Result<ReverseMarker> {
    let prefix = expiry_at_prefix(collection);
    let [usual, hashed] = [Layout::Usual, Layout::Hashed].map(|layout| RecordKey::new(&prefix, name, layout));
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        let Some(Twin::CopyOf(copied)) = &marker.twin else {
            return Ok(marker);
        };
        match get_record::<ReverseMarker>(backend, &hashed.key, cipher).await? {
            Some((original, etag)) if etag == *copied || original.twin == Some(Twin::Moved) => return Ok(marker),
            Some((original, _)) => return Ok(original),
            None => {}
        }
        // Cancelled, unless the move was finished since the copy was read.
        let cancelled = ReverseMarker {
            expires_at_ms: CLEARED_MS,
            ..Default::default()
        };
        match get_record::<ReverseMarker>(backend, &usual.key, cipher).await? {
            Some((now, _)) if now.twin != marker.twin => marker = now,
            _ => return Ok(cancelled),
        }
    }
    crate::error::fail!(
        Conflict,
        "{}: kept changing while it was being read, try again",
        usual.key
    )
}

/// `marker` with a due marker that is there, whose key is in `created` if it is a new one. A sweep of a store that didn't find the
/// deadline has dropped its own, and builds of v0.8.0 from before its release named none.
async fn with_due(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    mut marker: ReverseMarker,
    created: &mut Vec<String>,
) -> Result<ReverseMarker> {
    if marker.is_old_never_or_claim() {
        // No release that stored a claim like that had hashed keys.
        marker.expires_at_ms = NEVER_MS;
    }
    let deadline = match &marker.claim {
        Some(claim) => claim.deadline_ms,
        None => Some(marker.expires_at_ms),
    };
    let Some(deadline) = deadline.filter(|deadline| ![CLAIMED_FOR_PURGE_MS, NEVER_MS, CLEARED_MS].contains(deadline))
    else {
        return Ok(marker);
    };
    if let Some(id) = marker.due_id {
        let key = due_key(collection, name, deadline, id);
        if backend.get_uncached(&key).await?.1.is_some() {
            return Ok(marker);
        }
    }
    let id = create_due(backend, cipher, collection, name, deadline, created).await?;
    marker.due_id = Some(id);
    Ok(marker)
}
