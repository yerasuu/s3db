//! The object that says when a version of a [`Collection`] entry was archived: where
//! it is, and how it goes once its version has.
//!
//! It is `<version>.meta.json`, next to the value at `<version>.json`. Where a store
//! takes that key and not the longer one, it is `<version>.time`, which has room
//! wherever the value has. Which stores do that can't be told by the length alone
//! (on the `files` engine it depends on where the bucket is), so the short key is
//! for when the usual one is refused. And since a bucket can be moved to where
//! either fits, a time not found at one is looked for at the other. With both there,
//! the usual one counts, unless it is damaged and the other isn't.
//!
//! # Which sweep pruned a version
//!
//! The delete of a version doesn't say whether there was anything to delete, so of
//! several sweeps at once the one that removes its time is who pruned it. That is
//! whoever deletes it, where the store has conditional deletes. Where it hasn't, whoever
//! first writes in it that they do, [`HistoryTimestamp::removed_by`]: of several only one
//! can, and the rest delete it all the same, since that one may have died.
//!
//! The version always goes before its time says so. One that is there with a time that
//! somebody was removing has been restored since, and is pruned anew.
//!
//! # What a plain delete can take
//!
//! Without conditional deletes, whatever is written between the last look at a time and its
//! delete goes with it. So a time that somebody may write another over is replaced by a
//! marker instead, see [`delete_marking`]: one that a sweep made up or that can't be read,
//! which gives way to a backup's, or one that nobody has opened to tell. The marker stays.
//!
//! Any other goes with a plain delete, or each version ever pruned would leave a marker,
//! and the history of an entry that is often replaced would never stop growing. This
//! release writes no other time over such a one. If its version is back by then, the time is
//! put back as it was read. What a later release had written there in between is lost, as
//! is the time itself if the process dies before it is back.

use crate::backend::{Backend, Cas, delete_marking, is_permanent, is_refused, is_replaced};
use crate::cipher::Cipher;
use crate::collection::{Collection, HistoryTimestamp, StoredTimes};
use crate::doubt::or_look_again;
use crate::error::{is_corrupt, unreadable_record};
use crate::naming::validate_segment;
use crate::payload::{delete_confirmed, put_json};
use crate::tombstones::random_claimant;
use anyhow::Result;

const USUAL_SUFFIX: &str = ".meta.json";
/// As long as the `.json` of the value, so that it fits wherever that one does.
const SHORT_SUFFIX: &str = ".time";

/// The version whose times are in `file`, `None` if it isn't such a file.
pub(crate) fn dated_version(file: &str) -> Option<&str> {
    file.strip_suffix(USUAL_SUFFIX)
        .or_else(|| file.strip_suffix(SHORT_SUFFIX))
}

/// The times of one version as stored, sealed.
pub(crate) struct TimeRecord {
    pub(crate) key: String,
    pub(crate) sealed: Vec<u8>,
    /// `None` if there is no such object, or it is damaged.
    pub(crate) etag: Option<String>,
    /// Why the store can't give the object it has, as the `files` engine if the
    /// version counter is damaged.
    pub(crate) damage: Option<anyhow::Error>,
    /// Whether a restore may write another over it. `true` until it has been opened and
    /// says when its version was archived.
    pub(crate) gives_way: bool,
    /// The one at the other key, if it is known to be there: a damaged one that this is
    /// read in place of, or what [`Collection::with_second_time`] found. Without its
    /// version it says nothing, so it goes with this one.
    other: Option<Box<TimeRecord>>,
    /// Why the one that [`Collection::with_second_time`] found can't be read. That one
    /// stays when this one goes.
    pub(crate) unreadable_other: Option<anyhow::Error>,
}

impl TimeRecord {
    /// What reading `key` gave. An error is one that another read may not give.
    pub(crate) fn of(key: String, read: Result<(Vec<u8>, Option<String>)>) -> Result<Self> {
        let (sealed, etag, damage) = match read {
            Ok((sealed, etag)) => (sealed, etag, None),
            Err(error) if is_corrupt(&error) => (Vec::new(), None, Some(error)),
            Err(error) => return Err(error),
        };
        Ok(TimeRecord {
            key,
            sealed,
            etag,
            damage,
            gives_way: true,
            other: None,
            unreadable_other: None,
        })
    }

    fn is_there(&self) -> bool {
        self.etag.is_some() || self.damage.is_some()
    }
}

/// What [`Collection::forget_times`] did.
pub(crate) struct ForgottenTimes {
    /// Whether it is for this call to say that the version was pruned.
    pub(crate) is_ours: bool,
    /// Why each of its times that may still be there is. With an [`unreadable_record`], it
    /// was written meanwhile by a newer version of this crate, or can't be read by now.
    pub(crate) left: Vec<anyhow::Error>,
}

/// Of two failures about one time, the one that says that it can't be read: the sweep
/// counts that, and only logs any other.
fn more_telling(first: Result<()>, second: Result<()>) -> Option<anyhow::Error> {
    match (first.err(), second.err()) {
        (Some(first), Some(second)) if unreadable_record(&first).is_none() && unreadable_record(&second).is_some() => {
            Some(second)
        }
        (first, second) => first.or(second),
    }
}

/// [`StoredTimes::ensure_readable`] of what is at `key` by now.
async fn ensure_readable_at(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Result<()> {
    let record = TimeRecord::of(key.to_string(), backend.get_uncached(key).await)?;
    StoredTimes::open(record, cipher).ensure_readable()
}

/// Who removed the time of a version.
enum Remover {
    Us,
    /// Or nobody yet, and then the sweep that does will say so.
    Another,
    /// Nobody: a restore wrote its own over it, for the version that it brought back.
    Restored,
}

impl Collection {
    pub(crate) fn history_timestamp_key(&self, name: &str, version: &str) -> Result<String> {
        self.time_key(name, version, USUAL_SUFFIX)
    }

    /// For a store that refuses [`Self::history_timestamp_key`].
    pub(crate) fn short_timestamp_key(&self, name: &str, version: &str) -> Result<String> {
        self.time_key(name, version, SHORT_SUFFIX)
    }

    fn time_key(&self, name: &str, version: &str, suffix: &str) -> Result<String> {
        validate_segment(version, "etag")?;
        Ok(format!("{}/{version}{suffix}", self.history_prefix(name)?))
    }

    /// What is stored now as the times of a `version` of `name`.
    pub(crate) async fn find_times(&self, backend: &dyn Backend, name: &str, version: &str) -> Result<TimeRecord> {
        let key = self.history_timestamp_key(name, version)?;
        let read = backend.get_uncached(&key).await;
        match TimeRecord::of(key, read) {
            Ok(record) if record.is_there() => return Ok(record),
            Err(error) if !is_refused(&error) => return Err(error),
            Ok(_) | Err(_) => {}
        }
        let key = self.short_timestamp_key(name, version)?;
        let read = backend.get_uncached(&key).await;
        TimeRecord::of(key, read)
    }

    /// [`Self::find_times`] where an answer from a cache will do.
    pub(crate) async fn find_times_cached(
        &self,
        backend: &dyn Backend,
        name: &str,
        version: &str,
    ) -> Result<TimeRecord> {
        let key = self.history_timestamp_key(name, version)?;
        let read = backend.get(&key).await;
        match TimeRecord::of(key, read) {
            Ok(record) if record.is_there() => return Ok(record),
            Err(error) if !is_refused(&error) => return Err(error),
            Ok(_) | Err(_) => {}
        }
        let key = self.short_timestamp_key(name, version)?;
        let read = backend.get(&key).await;
        TimeRecord::of(key, read)
    }

    /// `found`, or what is at the short key if `found` is damaged and that one says
    /// more. One of a later format does: it dates the version, for the release that
    /// reads it.
    pub(crate) async fn readable_times(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (name, version): (&str, &str),
        found: StoredTimes,
    ) -> Result<StoredTimes> {
        let StoredTimes::Damaged { record, .. } = &found else {
            return Ok(found);
        };
        let key = self.short_timestamp_key(name, version)?;
        if record.key == key {
            return Ok(found);
        }
        // Uncached whatever `found` came from: this is rare, and a cache may be what
        // damaged it.
        let read = backend.get_uncached(&key).await;
        let record = match TimeRecord::of(key, read) {
            Err(error) if is_refused(&error) => return Ok(found),
            record => record?,
        };
        Ok(match StoredTimes::open(record, cipher) {
            StoredTimes::Found { times, mut record } => {
                if let StoredTimes::Damaged {
                    error,
                    record: mut usual,
                } = found
                {
                    // As it was read: one that the store can't give is deleted otherwise.
                    usual.damage = usual.etag.is_none().then_some(error);
                    record.other = Some(Box::new(usual));
                }
                StoredTimes::Found { times, record }
            }
            newer @ StoredTimes::NewerFormat(_) => newer,
            StoredTimes::Missing | StoredTimes::Damaged { .. } => found,
        })
    }

    /// Stores `times` over `replaced`, what is stored of that `version`, or
    /// where there are none if that is `None`.
    ///
    /// A `replaced` without an etag is one that the store has and can't give. No
    /// conditional write can land on it, so it is deleted first, unless it can be read
    /// by now. Whoever is at the same record has seen the version there as well, before
    /// it is replaced, so whichever of the two times stays is not later than that.
    ///
    /// On [`Cas::Conflict`] this one may have been there for a moment: look at what is.
    pub(crate) async fn store_times(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (name, version): (&str, &str),
        times: &HistoryTimestamp,
        replaced: Option<&TimeRecord>,
    ) -> Result<Cas> {
        if let Some(TimeRecord {
            key, etag: Some(etag), ..
        }) = replaced
        {
            return or_look_again(put_json(backend, key, times, Some(etag), cipher).await);
        }
        if let Some(TimeRecord { key, .. }) = replaced {
            match backend.get_uncached(key).await {
                Err(error) if is_corrupt(&error) => delete_confirmed(backend, key).await?,
                Err(error) => return Err(error),
                Ok((_, Some(_))) => return Ok(Cas::Conflict),
                Ok((_, None)) => {}
            }
        }
        let key = self.history_timestamp_key(name, version)?;
        match put_json(backend, &key, times, None, cipher).await {
            Err(error) if is_refused(&error) => {
                let key = self.short_timestamp_key(name, version)?;
                or_look_again(put_json(backend, &key, times, None, cipher).await)
            }
            stored => or_look_again(stored),
        }
    }

    /// `found` with the time that the same version has at the short key, if that is
    /// another one that can be read. Left behind, it would be taken for that of one more
    /// version by the next sweep. One that can't be read is left, for the sweep to tell.
    pub(crate) async fn with_second_time(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (name, version): (&str, &str),
        mut found: TimeRecord,
    ) -> Result<TimeRecord> {
        let key = self.short_timestamp_key(name, version)?;
        if found.key == key || found.other.is_some() {
            return Ok(found);
        }
        let read = backend.get_uncached(&key).await;
        match StoredTimes::open(TimeRecord::of(key, read)?, cipher) {
            StoredTimes::Found { record, .. } => found.other = Some(Box::new(record)),
            stored => found.unreadable_other = stored.ensure_readable().err(),
        }
        Ok(found)
    }

    /// Deletes `found`, the `times` of a `version` that was seen not to be there after
    /// it stopped being live, and the one it has at the other key. `was_there` if the
    /// version still was after `found` was read, and this call deleted it.
    ///
    /// The other one first: were this cut off in between, only `found` tells the next
    /// sweep that both can go.
    ///
    /// Restoring a backup may archive that version again meanwhile. It stores the
    /// value first and then its time, unless it finds one, so the order here is the
    /// opposite: the value is looked for once the time is gone, and if it is back
    /// the time goes back too.
    ///
    /// Without a conditional delete a plain one does, because here nobody has a new
    /// time to write. No two sealed objects are the same, with encryption disabled
    /// either, so this version doesn't go live again. Whoever replaced it had stored
    /// its archive before that, so the one missing now was removed on purpose. Only a
    /// time that a sweep made up gives way to the backup's, which a plain delete could
    /// take: a marker replaces that one. On a store that can't do that either it stays,
    /// and it is an error.
    pub(crate) async fn forget_times(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (name, version): (&str, &str),
        (times, mut found): (&HistoryTimestamp, TimeRecord),
        was_there: bool,
    ) -> ForgottenTimes {
        let mut left: Vec<_> = found.unreadable_other.take().into_iter().collect();
        if let Some(other) = found.other.take() {
            let key = other.key.clone();
            match self.forget_time(backend, name, version, *other).await {
                Ok(Cas::Ok) => {}
                // One that can't be read doesn't go with this version, so `found` needn't
                // wait for it.
                Ok(Cas::Conflict) => {
                    let (_, other_left) = self.who_changed_time(backend, cipher, (name, version), &key).await;
                    left.extend(other_left.err());
                }
                // With `found` still there, the next sweep counts it.
                Err(error) => {
                    let is_readable = ensure_readable_at(backend, cipher, &key).await;
                    left.extend(more_telling(Err(error), is_readable));
                    return ForgottenTimes { is_ours: false, left };
                }
            }
        }
        let is_counted = times.removed_by.is_some() && !was_there;
        let (remover, removed) = self
            .remove_time(backend, cipher, (name, version), (times, &found), is_counted)
            .await;
        // Not after a conflict: what is there is the time of whoever brought it back.
        // But after an error, which may only be a lost reply.
        let kept = if matches!(remover, Remover::Us) || removed.is_err() {
            self.keep_time_of_restored(backend, cipher, (name, version), (&found.key, times))
                .await
        } else {
            Ok(())
        };
        left.extend(more_telling(removed, kept));
        ForgottenTimes {
            is_ours: match remover {
                Remover::Us => !is_counted,
                Remover::Another => false,
                Remover::Restored => was_there,
            },
            left,
        }
    }

    /// The part of [`Self::forget_times`] that removes the time. If `is_counted`, a call
    /// that wrote in it that it was removing it has answered for that, or died.
    async fn remove_time(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (name, version): (&str, &str),
        (times, found): (&HistoryTimestamp, &TimeRecord),
        is_counted: bool,
    ) -> (Remover, Result<()>) {
        let TimeRecord { key, etag, .. } = found;
        let Some(etag) = etag else {
            return (Remover::Another, Ok(()));
        };
        let deleted = if found.gives_way {
            delete_marking(backend, key, etag).await
        } else {
            backend.delete_cas(key, etag).await
        };
        let refusal = match deleted {
            Ok(Cas::Ok) => return (Remover::Us, Ok(())),
            Ok(Cas::Conflict) => return self.who_changed_time(backend, cipher, (name, version), key).await,
            Err(error) if is_replaced(&error) => {
                return self.who_changed_time(backend, cipher, (name, version), key).await;
            }
            Err(error) if is_permanent(&error) => error,
            // Only the reply may be lost, and then no other sweep finds anything to count.
            Err(error) => {
                return match TimeRecord::of(key.clone(), backend.get_uncached(key).await) {
                    Ok(record) if !record.is_there() => (Remover::Us, Ok(())),
                    Ok(record) => {
                        let left = StoredTimes::open(record, cipher).ensure_readable();
                        (Remover::Another, left.and(Err(error)))
                    }
                    Err(_) => (Remover::Another, Err(error)),
                };
            }
        };
        if is_counted {
            // No write of this call has told that it is still as it was read, and a later
            // release may have written it since.
            match backend.get_uncached(key).await {
                Ok((_, Some(current))) if current == *etag => {}
                Err(error) if !is_corrupt(&error) => return (Remover::Another, Err(error)),
                Ok(_) | Err(_) => return self.who_changed_time(backend, cipher, (name, version), key).await,
            }
        } else {
            match self.claim_time(backend, cipher, (times, key, etag)).await {
                Ok(true) => {}
                Ok(false) => return self.who_changed_time(backend, cipher, (name, version), key).await,
                Err(error) => return (Remover::Another, Err(error)),
            }
        }
        if found.gives_way {
            return (Remover::Us, Err(refusal));
        }
        (Remover::Us, delete_confirmed(backend, key).await)
    }

    /// Writes in the time at `key`, read as `times` with `etag`, that this call is
    /// removing it. `false` if it isn't any more as it was read.
    async fn claim_time(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (times, key, etag): (&HistoryTimestamp, &str, &str),
    ) -> Result<bool> {
        let claimed = HistoryTimestamp {
            removed_by: Some(random_claimant()?),
            ..times.clone()
        };
        let written = put_json(backend, key, &claimed, Some(etag), cipher).await;
        if matches!(written, Ok(Cas::Ok)) {
            return Ok(true);
        }
        // The write may have landed and only its reply be lost, which a client that
        // sends it again by itself gets a conflict for.
        let read = TimeRecord::of(key.to_string(), backend.get_uncached(key).await);
        let stored = read.map(|record| StoredTimes::open(record, cipher));
        match (stored, written) {
            (Ok(StoredTimes::Found { times: stored, .. }), _) if stored.removed_by == claimed.removed_by => Ok(true),
            (_, Ok(_)) => Ok(false),
            // What is there may be why, and says more to the sweep than the failure.
            (Ok(stored), Err(error)) => stored.ensure_readable().and(Err(error)),
            (Err(_), Err(error)) => Err(error),
        }
    }

    /// Who is behind the time at `key` not being as it was read. One that can't be read by
    /// now stays, which is an error: nothing else tells the sweep that it left something.
    async fn who_changed_time(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (name, version): (&str, &str),
        key: &str,
    ) -> (Remover, Result<()>) {
        let record = match TimeRecord::of(key.to_string(), backend.get_uncached(key).await) {
            Ok(record) if record.is_there() => record,
            Ok(_) => return (Remover::Another, Ok(())),
            Err(error) => return (Remover::Another, Err(error)),
        };
        let left = StoredTimes::open(record, cipher).ensure_readable();
        match self.is_archived(backend, name, version).await {
            Ok(true) => (Remover::Restored, left),
            Ok(false) => (Remover::Another, left),
            // The sweep counts `left`, and only logs this one.
            Err(error) => (Remover::Another, left.and(Err(error))),
        }
    }

    /// Puts `times` back at `key` if their `version` is there again.
    async fn keep_time_of_restored(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (name, version): (&str, &str),
        (key, times): (&str, &HistoryTimestamp),
    ) -> Result<()> {
        if self.is_archived(backend, name, version).await? {
            // Whoever was removing them did so with the version that is gone.
            let times = HistoryTimestamp {
                removed_by: None,
                ..times.clone()
            };
            // A conflict is a time the version has already, which may be a later release's.
            if put_json(backend, key, &times, None, cipher).await? == Cas::Conflict {
                return ensure_readable_at(backend, cipher, key).await;
            }
        }
        Ok(())
    }

    /// Deletes whatever is stored as the times of a `version` that is gone, at either
    /// key, whether it can be read or not. Tries both, and returns why each one that may
    /// still be there without its version is.
    pub(crate) async fn forget_any_times(
        &self,
        backend: &dyn Backend,
        name: &str,
        version: &str,
    ) -> Result<Vec<anyhow::Error>> {
        let mut left = Vec::new();
        for key in [
            self.history_timestamp_key(name, version)?,
            self.short_timestamp_key(name, version)?,
        ] {
            let read = backend.get_uncached(&key).await;
            let forgotten = match TimeRecord::of(key.clone(), read) {
                Ok(found) if found.is_there() => self.forget_time(backend, name, version, found).await,
                Ok(_) => continue,
                Err(error) if is_refused(&error) => continue,
                Err(error) => Err(error),
            };
            let is_over = match forgotten {
                Ok(Cas::Ok) => Ok(()),
                Ok(Cas::Conflict) => self.ensure_not_left(backend, name, version, &key).await,
                Err(error) => Err(error),
            };
            left.extend(is_over.err());
        }
        Ok(left)
    }

    /// An error if there is a time at `key` and not the `version` it is of.
    async fn ensure_not_left(&self, backend: &dyn Backend, name: &str, version: &str, key: &str) -> Result<()> {
        let record = TimeRecord::of(key.to_string(), backend.get_uncached(key).await)?;
        if record.is_there() && !self.is_archived(backend, name, version).await? {
            crate::error::fail!(
                Conflict,
                "{key}: another one was written while it was being removed, and it was left there"
            );
        }
        Ok(())
    }

    /// [`Self::forget_times`] for one record, without the cipher and so without knowing
    /// what it says, nor telling whether it was this call that deleted it.
    /// [`Cas::Conflict`] if there may be another at its key by now, which it left there
    /// without looking at what it says.
    ///
    /// One that [`TimeRecord::gives_way`] is replaced by a marker where there is no
    /// conditional delete, and stays, with an error, on a backend that has no markers either.
    /// Any other goes with a plain delete there: the value is looked for before it too, and the
    /// time left alone if it is back, or if it isn't any more as it was `found`. Only what is
    /// written between that last look and the delete can be lost.
    async fn forget_time(&self, backend: &dyn Backend, name: &str, version: &str, found: TimeRecord) -> Result<Cas> {
        let TimeRecord {
            key,
            sealed,
            etag,
            damage,
            gives_way,
            other: _,
            unreadable_other: _,
        } = found;
        let Some(etag) = etag else {
            // No conditional delete can land on a damaged one, nor could it go back.
            if damage.is_none() || self.is_archived(backend, name, version).await? {
                return Ok(Cas::Conflict);
            }
            // Whoever wrote one that can be read by now may be a later release.
            return match backend.get_uncached(&key).await {
                Err(error) if is_corrupt(&error) => delete_confirmed(backend, &key).await.map(|()| Cas::Ok),
                read => read.map(|_| Cas::Conflict),
            };
        };
        let deleted = if gives_way {
            delete_marking(backend, &key, &etag).await.map(Some)
        } else {
            match backend.delete_cas(&key, &etag).await {
                Err(error) if is_permanent(&error) => Ok(None),
                deleted => deleted.map(Some),
            }
        };
        let deleted = match deleted {
            // The time of whoever brought the version back, or nothing.
            Ok(Some(Cas::Conflict)) => return Ok(Cas::Conflict),
            Ok(None) => {
                if self.is_archived(backend, name, version).await? {
                    return Ok(Cas::Conflict);
                }
                // As the conditional delete would: a later release may have written it.
                if backend.get_uncached(&key).await?.1.as_ref() != Some(&etag) {
                    return Ok(Cas::Conflict);
                }
                delete_confirmed(backend, &key).await.map(|()| Cas::Ok)
            }
            Ok(Some(Cas::Ok)) => Ok(Cas::Ok),
            Err(error) => Err(error),
        };
        // Also after an error, which may only be a lost reply.
        if self.is_archived(backend, name, version).await? {
            // Under the same key, so what was sealed for it still opens.
            let put_back = backend.put_cas(&key, sealed, None).await?;
            // Not over a failed delete, which may be why it is taken.
            return or_look_again(deleted).map(|_| put_back);
        }
        or_look_again(deleted)
    }

    /// Whether the value of that `version` of `name` is there now, also if the store
    /// can't give it.
    pub(crate) async fn is_archived(&self, backend: &dyn Backend, name: &str, version: &str) -> Result<bool> {
        let key = self.history_key(name, version)?;
        match backend.get_uncached(&key).await {
            Err(error) if is_corrupt(&error) => Ok(true),
            read => Ok(read?.1.is_some()),
        }
    }
}
