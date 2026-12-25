//! The object that says when a version of a [`Collection`] entry was archived: where
//! it is, and how it goes once its version has.

use crate::backend::{Backend, Cas, is_permanent};
use crate::collection::Collection;
use crate::payload::delete_confirmed;
use anyhow::Result;

/// The times of one version as stored, sealed.
pub(crate) struct TimeRecord {
    pub(crate) key: String,
    pub(crate) sealed: Vec<u8>,
    /// `None` if there is no such object.
    pub(crate) etag: Option<String>,
}

impl Collection {
    /// What is stored now as the times of a `version` of `name`.
    pub(crate) async fn find_times(&self, backend: &dyn Backend, name: &str, version: &str) -> Result<TimeRecord> {
        let key = self.history_timestamp_key(name, version)?;
        let (sealed, etag) = backend.get_uncached(&key).await?;
        Ok(TimeRecord { key, sealed, etag })
    }

    /// Deletes `found`, the time of a `version` that was seen not to be there after
    /// it stopped being live.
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
    /// time that a sweep made up (`is_made_up`) gives way to the backup's, which a
    /// plain delete could take: that one stays, and it is an error.
    pub(crate) async fn forget_times(
        &self,
        backend: &dyn Backend,
        name: &str,
        version: &str,
        found: TimeRecord,
        is_made_up: bool,
    ) -> Result<()> {
        let TimeRecord { key, sealed, etag } = found;
        let Some(etag) = etag else {
            return Ok(());
        };
        let deleted = match backend.delete_cas(&key, &etag).await {
            Err(error) if is_permanent(&error) && !is_made_up => {
                delete_confirmed(backend, &key).await.map(|()| Cas::Ok)
            }
            deleted => deleted,
        };
        // Also after an error, which may only be a lost reply.
        if !matches!(deleted, Ok(Cas::Conflict)) && self.is_archived(backend, name, version).await? {
            // Under the same key, so what was sealed for it still opens. A conflict is
            // the time of whoever brought the version back.
            let _ = backend.put_cas(&key, sealed, None).await?;
        }
        deleted.map(|_| ())
    }

    /// Whether the value of that `version` of `name` is there now.
    pub(crate) async fn is_archived(&self, backend: &dyn Backend, name: &str, version: &str) -> Result<bool> {
        let key = self.history_key(name, version)?;
        Ok(backend.get_uncached(&key).await?.1.is_some())
    }
}
