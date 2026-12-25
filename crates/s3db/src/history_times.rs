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

use crate::backend::{Backend, Cas, is_permanent, is_refused};
use crate::cipher::Cipher;
use crate::collection::{Collection, HistoryTimestamp, StoredTimes};
use crate::error::is_corrupt;
use crate::naming::validate_segment;
use crate::payload::{delete_confirmed, put_json};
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
    /// The damaged one at the usual key that this one is read in place of. Without
    /// its version it says nothing, so it goes with this one.
    instead_of: Option<Box<TimeRecord>>,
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
            instead_of: None,
        })
    }

    fn is_there(&self) -> bool {
        self.etag.is_some() || self.damage.is_some()
    }
}

/// Whose the times of a version are, for [`Collection::forget_times`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TimesOrigin {
    /// Those of whoever archived it: a restore leaves them.
    Archived,
    /// A sweep's, for want of any: a restore puts the backup's in their place.
    MadeUp,
    /// Can't be told without the cipher.
    Unknown,
}

impl TimesOrigin {
    pub(crate) fn of(times: &HistoryTimestamp) -> Self {
        if times.first_seen_at_ms.is_some() {
            TimesOrigin::MadeUp
        } else {
            TimesOrigin::Archived
        }
    }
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
                    record.instead_of = Some(Box::new(usual));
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
            return put_json(backend, key, times, Some(etag), cipher).await;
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
                put_json(backend, &key, times, None, cipher).await
            }
            stored => stored,
        }
    }

    /// Deletes `found`, the time of a `version` that was seen not to be there after
    /// it stopped being live, and the damaged one it is read in place of.
    ///
    /// That one first: were this cut off in between, only the readable one tells the
    /// next sweep that both can go.
    ///
    /// [`Cas::Ok`] if it was this call that deleted `found`, and [`Cas::Conflict`] if
    /// another had. `None` if that can't be told: the store has no conditional delete, or
    /// there is another record in its place, as after a restore.
    pub(crate) async fn forget_times(
        &self,
        backend: &dyn Backend,
        name: &str,
        version: &str,
        mut found: TimeRecord,
        origin: TimesOrigin,
    ) -> Result<Option<Cas>> {
        if let Some(damaged) = found.instead_of.take() {
            self.forget_time(backend, name, version, *damaged, TimesOrigin::Unknown)
                .await?;
        }
        self.forget_time(backend, name, version, found, origin).await
    }

    /// Deletes whatever is stored as the times of a `version` that is gone, at either
    /// key, whether it can be read or not. Tries both and returns the first error.
    pub(crate) async fn forget_any_times(&self, backend: &dyn Backend, name: &str, version: &str) -> Result<()> {
        let mut outcome = Ok(());
        for key in [
            self.history_timestamp_key(name, version)?,
            self.short_timestamp_key(name, version)?,
        ] {
            let read = backend.get_uncached(&key).await;
            let forgotten = match TimeRecord::of(key, read) {
                Ok(found) if found.is_there() => self
                    .forget_time(backend, name, version, found, TimesOrigin::Unknown)
                    .await
                    .map(|_| ()),
                Ok(_) => Ok(()),
                Err(error) if is_refused(&error) => Ok(()),
                Err(error) => Err(error),
            };
            outcome = outcome.and(forgotten);
        }
        outcome
    }

    /// The part of [`Self::forget_times`] for one record, with the same answer.
    ///
    /// Restoring a backup may archive that version again meanwhile. It stores the
    /// value first and then its time, unless it finds one, so the order here is the
    /// opposite: the value is looked for once the time is gone, and if it is back
    /// the time goes back too, as it was.
    ///
    /// Without a conditional delete a plain one does, because here nobody has a new
    /// time to write. No two sealed objects are the same, with encryption disabled
    /// either, so this version doesn't go live again. Whoever replaced it had stored
    /// its archive before that, so the one missing now was removed on purpose. Only a
    /// time that a sweep made up, or a damaged one, gives way to the backup's, which a
    /// plain delete could take. The first stays, and it is an error; the second is of
    /// unknown `origin`. If that doesn't tell, the value is looked for before the
    /// delete too, and the time left alone if it is back. A restore stores the value
    /// first, so the time can only be the backup's by the delete if all of that restore
    /// of the version happens between the two requests.
    async fn forget_time(
        &self,
        backend: &dyn Backend,
        name: &str,
        version: &str,
        found: TimeRecord,
        origin: TimesOrigin,
    ) -> Result<Option<Cas>> {
        let TimeRecord {
            key,
            sealed,
            etag,
            damage,
            instead_of: _,
        } = found;
        let Some(etag) = etag else {
            // No conditional delete can land on a damaged one, nor could it go back.
            if damage.is_none() || self.is_archived(backend, name, version).await? {
                return Ok(None);
            }
            return delete_confirmed(backend, &key).await.map(|()| None);
        };
        let deleted = match backend.delete_cas(&key, &etag).await {
            Err(error) if is_permanent(&error) && origin != TimesOrigin::MadeUp => {
                if origin == TimesOrigin::Unknown && self.is_archived(backend, name, version).await? {
                    return Ok(None);
                }
                delete_confirmed(backend, &key).await.map(|()| None)
            }
            deleted => deleted.map(Some),
        };
        // Also after an error, which may only be a lost reply.
        if !matches!(deleted, Ok(Some(Cas::Conflict))) && self.is_archived(backend, name, version).await? {
            // Under the same key, so what was sealed for it still opens. A conflict is
            // the time of whoever brought the version back.
            let _ = backend.put_cas(&key, sealed, None).await?;
        }
        if matches!(deleted, Ok(Some(Cas::Conflict))) && backend.get_uncached(&key).await?.1.is_some() {
            return Ok(None);
        }
        deleted
    }

    /// Whether the value of that `version` of `name` is there now.
    pub(crate) async fn is_archived(&self, backend: &dyn Backend, name: &str, version: &str) -> Result<bool> {
        let key = self.history_key(name, version)?;
        Ok(backend.get_uncached(&key).await?.1.is_some())
    }
}
