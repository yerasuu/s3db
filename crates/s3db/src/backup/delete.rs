#[cfg(doc)]
use super::abandon_restore;
use super::{MANIFEST_SUFFIX, id_prefix};
use crate::backend::{Backend, before_removing};
use crate::payload::{list_all_keys, sweep_prefix};
use anyhow::Result;

/// Deletes everything stored under `backup_id` in `backend`, for good: the backup
/// of every collection and blobs that shares the id, finished or not.
///
/// The manifests go first, and nothing else until they are confirmed gone. So
/// after a deletion cut off halfway, a backup under this id is either still whole
/// or one that no restore accepts. Call this again to finish it.
///
/// Don't run it next to a backup under the same id, nor to a restore from it,
/// which would be left unfinished (see [`abandon_restore`]).
///
/// # Errors
///
/// `backup_id` isn't a valid id, nothing is stored under it, or the backend didn't
/// confirm every delete. [`crate::ErrorKind::Conflict`] while a write of the backup that was cut off may still land,
/// as with [`crate::delete_prefix`].
pub async fn delete_backup(backend: &dyn Backend, backup_id: &str) -> Result<()> {
    let prefix = id_prefix(backup_id)?;
    let mut manifests = before_removing(list_all_keys(backend, &prefix)).await?;
    if manifests.is_empty() {
        crate::error::fail!(NotFound, "delete_backup: nothing is stored under backup id {backup_id}");
    }
    // An entry named `x.manifest` passes for one, which does no harm: whatever
    // backup loses it either loses its manifest too or no longer adds up to it.
    manifests.retain(|key| key.ends_with(MANIFEST_SUFFIX));
    if !manifests.is_empty() {
        let outcome = backend.delete_many(&manifests).await?;
        if !outcome.all_confirmed() {
            crate::error::fail!(
                Unconfirmed,
                "delete_backup: {backup_id}: the backend didn't confirm the delete of every manifest, call it again"
            );
        }
    }
    let report = sweep_prefix(backend, &prefix).await?;
    if !report.is_complete() {
        crate::error::fail!(
            Unconfirmed,
            "delete_backup: {backup_id}: {} objects are still there, call it again",
            report.remaining
        );
    }
    Ok(())
}
