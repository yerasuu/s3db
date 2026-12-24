//! The writes that a spool set aside (see [`crate::spool`]). They are on local disk,
//! where going over the bucket doesn't find them, but each may be the only copy of
//! its value and stays under the key it was sealed with until a person deals with it.

use super::{KeyRing, KeyUsageReport, ReencryptReport, SkipReason, stored};
use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::spool::{Rejected, RejectedFile, spool_of};
use anyhow::Result;
use std::path::PathBuf;

async fn files(backend: &dyn Backend) -> Result<Vec<(PathBuf, u64)>> {
    match spool_of(backend) {
        Some(spool) => spool.rejected_files().await,
        None => Ok(Vec::new()),
    }
}

/// Adds to `report` the files whose key starts with `prefix`, judged as
/// [`super::usage`] does an object: `own` is the key in question, if the ring has
/// it, and `others` all the rest.
pub(super) async fn usage(
    backend: &dyn Backend,
    own: Option<&Cipher>,
    others: &Cipher,
    prefix: &str,
    report: &mut KeyUsageReport,
) -> Result<()> {
    for (path, _size) in files(backend).await? {
        let file = match RejectedFile::read(&path).await? {
            Rejected::Gone => continue,
            Rejected::Damaged => {
                report.set_aside_unreadable.push(path);
                continue;
            }
            Rejected::File(file) => file,
        };
        if !file.key().starts_with(prefix) {
            continue;
        }
        if let Some(own) = own
            && stored::needs(own, file.key(), file.body()).await
        {
            report.set_aside_under_this_key.push(path);
        } else if !stored::opens(others, file.key(), file.body()).await {
            report.set_aside_unreadable.push(path);
        }
    }
    Ok(())
}

/// Seals again under the active key the files that a retired one sealed.
pub(super) async fn reencrypt(
    backend: &dyn Backend,
    ring: &KeyRing,
    cipher: &Cipher,
    max_bytes: u64,
    report: &mut ReencryptReport,
) -> Result<()> {
    for (path, size) in files(backend).await? {
        if size > max_bytes {
            report.set_aside_skipped.push((path, SkipReason::TooLarge));
            continue;
        }
        let file = match RejectedFile::read(&path).await? {
            Rejected::Gone => continue,
            Rejected::Damaged => {
                report.set_aside_unreadable.push(path);
                continue;
            }
            Rejected::File(file) => file,
        };
        if stored::opens(ring.active_only(), file.key(), file.body()).await {
            continue;
        }
        if !stored::opens(cipher, file.key(), file.body()).await {
            report.set_aside_unreadable.push(path);
            continue;
        }
        // Not as a rewrite of its `expected_etag`: stored later, it would be taken
        // for that version, and a delete still owed to that one would remove it.
        let resealed = stored::reseal(cipher, file.key(), file.body(), None).await?;
        if file.replace_body(&resealed).await? {
            report.set_aside_rewritten += 1;
        } else {
            report.set_aside_skipped.push((path, SkipReason::Contended));
        }
    }
    Ok(())
}
