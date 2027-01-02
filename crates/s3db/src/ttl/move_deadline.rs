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
//!
//! That can't be done if the original can't be read. A sweep may have claimed it after it was
//! copied, or claimed the entry as it is now, so what the copy says of that proves nothing. See
//! [`give_up_original`].

use super::{
    CLAIMED_FOR_PURGE_MS, CLEARED_MS, Claim, NEVER_MS, ReverseMarker, Twin, create_due, drop_replaced_due, due_key,
    expiry_at_prefix, put_cleared,
};
use crate::backend::{Backend, Cas, delete_marking, is_clash};
use crate::cipher::Cipher;
use crate::collection::{Collection, MAX_UPDATE_ATTEMPTS};
use crate::doubt::or_look_again;
use crate::payload::{delete_best_effort, get_record};
use crate::record_format::open_readable;
use crate::record_keys::{Layout, RecordKey};
use anyhow::Result;

/// Before the etag of an original that can't be read, in the [`Twin::CopyOf`] of a copy that
/// [`give_up_original`] has written a claim to. That is the etag of nothing, so if the original can
/// be read again, by whoever has its key for one, it counts and is copied anew.
const UNREAD: &str = "unread:";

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
            if or_look_again(delete_marking(backend, &hashed.key, &etag).await)? == Cas::Ok {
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
            let was_moved = hashed.put_here(backend, cipher, &moved(), Some(&etag)).await?;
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

/// What is written over an original that doesn't count any more.
fn moved() -> ReverseMarker {
    ReverseMarker {
        expires_at_ms: CLEARED_MS,
        twin: Some(Twin::Moved),
        ..Default::default()
    }
}

/// Puts the original of a copy out of the way, for a change of the deadline of `name`, after
/// [`move_deadline`] failed with `unreadable`. That can then finish.
///
/// The original may hold the claim of a sweep, on any version of the entry there has been. While
/// it stands, that sweep can also claim a later one: it may have a key that isn't known here. So
/// this takes two calls, unless there is no entry:
///
/// 1. The version there is now and the etag of the original are noted in the copy, as a claim,
///    and the call fails. The original stays.
/// 2. Once there is another version, the original is written over if it still has that etag. No
///    sweep has claimed anything else in between then, nor will one, and every delete already
///    sent is of the version noted or one before it.
///
/// # Errors
///
/// `unreadable`, with what to do, while the entry is the one that a sweep may be deleting. Also
/// if the original is of a newer version, which is never written over.
pub(super) async fn give_up_original(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    unreadable: anyhow::Error,
) -> Result<()> {
    let prefix = expiry_at_prefix(collection);
    let [usual, hashed] = [Layout::Usual, Layout::Hashed].map(|layout| RecordKey::new(&prefix, name, layout));
    let entry_key = collection.key(name)?;
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        let copy = get_record::<ReverseMarker>(backend, &usual.key, cipher).await?;
        let Some((copy, copy_etag)) = copy else { return Ok(()) };
        let Some(Twin::CopyOf(copied)) = &copy.twin else {
            return Ok(());
        };
        let (sealed, etag) = backend.get_uncached(&hashed.key).await?;
        let Some(etag) = etag else { return Ok(()) };
        match open_readable::<ReverseMarker>(&hashed.key, &sealed, cipher) {
            Ok(Err(_)) => {}
            // It was something else that couldn't be read.
            Ok(Ok(_)) => return Err(unreadable),
            Err(newer) => return Err(left_to_newer(name, newer)),
        }
        // After the original, whose claim is then on this version or one before it.
        let entry_etag = backend.get_uncached(&entry_key).await?.1;
        let noted = format!("{UNREAD}{etag}");
        let claim = copy.claim.as_ref().filter(|_| *copied == noted);
        let Some(claim) = claim else {
            let deadline_ms = match &copy.claim {
                Some(claim) => claim.deadline_ms,
                None => Some(copy.expires_at_ms),
            };
            let claimed = ReverseMarker {
                expires_at_ms: CLAIMED_FOR_PURGE_MS,
                claim: Some(Claim {
                    entry_etag,
                    takeovers: 0,
                    deadline_ms,
                    queued: Vec::new(),
                }),
                twin: Some(Twin::CopyOf(noted)),
                ..copy
            };
            // Either way the next round goes by what is there.
            let _ = usual.put_here(backend, cipher, &claimed, Some(&copy_etag)).await?;
            continue;
        };
        if entry_etag.is_some() && entry_etag == claim.entry_etag {
            return Err(unreadable.context(format!(
                "{name}: an expiry sweep may be deleting this entry: the record that would tell, {}, can't be read. To \
                 keep the entry, write the entry again, with the same value if need be; if not, delete it. Then try \
                 again. Don't delete that record",
                hashed.key
            )));
        }
        if hashed.put_here(backend, cipher, &moved(), Some(&etag)).await? == Cas::Ok {
            tracing::warn!(target: "s3db::ttl", collection = %collection.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(unreadable.as_ref()), "replaced a deadline that can't be read, which is being changed");
            return Ok(());
        }
    }
    crate::error::fail!(
        Conflict,
        "{}: kept changing while its deadline was being changed, try again",
        hashed.key
    )
}

/// `error`, that an original is of a newer version, for a call that has to change the deadline.
fn left_to_newer(name: &str, error: anyhow::Error) -> anyhow::Error {
    error.context(format!(
        "{name}: an expiry sweep of a newer version may be deleting this entry. Change its deadline with that version"
    ))
}

/// Writes that there is no deadline over the record of `name` at the usual key, which has
/// `copy_etag` and can't be read, for a restore.
///
/// It may have been a copy, and a sweep may have claimed the original. While that claim stands,
/// the sweep takes the restored entry for the one that was due. So what is written is a copy too,
/// of the original as it is now: the deadline can't be changed then until the original is out of
/// the way, and no sweep goes by the original if this dies here. It may be of an earlier deadline.
///
/// An original that can't be read is written over here, without the two calls of
/// [`give_up_original`]: every delete already sent is of a version that the restore replaces.
///
/// # Errors
///
/// Among others, if the original is of a newer version. Nothing is written then.
pub(super) async fn replace_damaged_copy(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    copy_etag: &str,
) -> Result<()> {
    let prefix = expiry_at_prefix(collection);
    let [usual, hashed] = [Layout::Usual, Layout::Hashed].map(|layout| RecordKey::new(&prefix, name, layout));
    let (sealed, original_etag) = backend.get_uncached(&hashed.key).await?;
    let Some(original_etag) = original_etag else {
        let _ = put_cleared(backend, cipher, &usual, copy_etag, (false, None)).await?;
        return Ok(());
    };
    let original =
        open_readable::<ReverseMarker>(&hashed.key, &sealed, cipher).map_err(|newer| left_to_newer(name, newer))?;
    let fenced = original.as_ref().is_ok_and(|original| original.fenced);
    let twin = Some(Twin::CopyOf(original_etag.clone()));
    let written = put_cleared(backend, cipher, &usual, copy_etag, (fenced, twin)).await?;
    // After a conflict in either, the change of the deadline goes by what is there.
    if written == Cas::Ok && original.is_err() {
        let _ = hashed.put_here(backend, cipher, &moved(), Some(&original_etag)).await?;
    }
    Ok(())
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
