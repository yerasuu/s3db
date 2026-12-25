//! The writes that a spool set aside (see [`crate::spool`]). They are on local disk,
//! where going over the bucket doesn't find them, but each may be the only copy of
//! its value and stays under the key it was sealed with until a person deals with it.

use super::reencrypt::Target;
use super::{KeyUsageReport, ReencryptReport, SkipReason, stored};
use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::spool::{Rejected, RejectedFile};
use anyhow::Result;
use std::path::PathBuf;

async fn files(backend: &dyn Backend) -> Result<Vec<(PathBuf, u64)>> {
    match backend.as_spool() {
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

/// The files with a write in a format this release reads but no longer writes.
pub(crate) async fn in_older_formats(backend: &dyn Backend) -> Result<Vec<PathBuf>> {
    let mut older = Vec::new();
    for (path, _size) in files(backend).await? {
        if let Rejected::File(file) = RejectedFile::read(&path).await?
            && !stored::in_current_format(file.key(), file.body())
        {
            older.push(path);
        }
    }
    Ok(older)
}

/// Seals again, under the key `cipher` seals with, the files that don't meet `target`.
pub(super) async fn reencrypt(
    backend: &dyn Backend,
    target: Target<'_>,
    cipher: &Cipher,
    max_bytes: u64,
    report: &mut ReencryptReport,
) -> Result<()> {
    if let Some(spool) = backend.as_spool() {
        spool.remove_unfinished_files().await;
    }
    for (path, size) in files(backend).await? {
        if size > max_bytes {
            report.set_aside_skipped.push((path, SkipReason::TooLarge));
            continue;
        }
        let file = match RejectedFile::read(&path).await? {
            Rejected::Gone => continue,
            // Nothing says that it is in an older format, as with such an object.
            Rejected::Damaged if matches!(target, Target::CurrentFormat) => continue,
            Rejected::Damaged => {
                report.set_aside_unreadable.push(path);
                continue;
            }
            Rejected::File(file) => file,
        };
        if target.met_by(file.key(), file.body()).await {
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
