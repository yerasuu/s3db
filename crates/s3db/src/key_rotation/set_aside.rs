//! The writes that a spool set aside (see [`crate::spool`]). They are on local disk,
//! where going over the bucket doesn't find them, but each may be the only copy of
//! its value and stays under the key it was sealed with until a person deals with it.

use super::reencrypt::Target;
use super::{KeyUsageReport, ReencryptReport, SkipReason, stored};
use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::spool::Rejected;
use anyhow::Result;
use std::path::PathBuf;

/// Adds to `report` the files whose key starts with `prefix`, judged as
/// [`super::scan_key_usage`] does an object: `own` is the key in question, if the ring has
/// it, and `others` all the rest.
pub(super) async fn usage(
    backend: &dyn Backend,
    own: Option<&Cipher>,
    others: &Cipher,
    prefix: &str,
    report: &mut KeyUsageReport,
) -> Result<()> {
    let Some(spool) = backend.as_spool() else {
        return Ok(());
    };
    let mut files = spool.rejected_files();
    while let Some(batch) = files.next().await? {
        for (path, _size) in batch {
            let file = match spool.read_rejected(&path).await? {
                Rejected::Nothing => continue,
                Rejected::Damaged | Rejected::TooLarge => {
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
    }
    Ok(())
}

/// Gives to `found` each file with a write in a format this release reads but no longer writes, and those too large
/// to tell.
pub(crate) async fn in_older_formats(backend: &dyn Backend, mut found: impl FnMut(PathBuf)) -> Result<()> {
    let Some(spool) = backend.as_spool() else {
        return Ok(());
    };
    let mut files = spool.rejected_files();
    while let Some(batch) = files.next().await? {
        for (path, _size) in batch {
            let is_older = match spool.read_rejected(&path).await? {
                Rejected::File(file) => !stored::in_current_format(file.key(), file.body()),
                Rejected::TooLarge => true,
                Rejected::Nothing | Rejected::Damaged => false,
            };
            if is_older {
                found(path);
            }
        }
    }
    Ok(())
}

/// Seals again, under the key `cipher` seals with, the files that don't meet `target`.
pub(super) async fn reencrypt(
    backend: &dyn Backend,
    target: Target<'_>,
    cipher: &Cipher,
    max_bytes: u64,
    report: &mut ReencryptReport,
) -> Result<()> {
    let Some(spool) = backend.as_spool() else {
        return Ok(());
    };
    spool.remove_unfinished_files().await;
    let mut files = spool.rejected_files();
    while let Some(batch) = files.next().await? {
        for (path, size) in batch {
            if size > max_bytes {
                report.set_aside_skipped.push((path, SkipReason::TooLarge));
                continue;
            }
            let file = match spool.read_rejected(&path).await? {
                Rejected::Nothing => continue,
                Rejected::TooLarge => {
                    report.set_aside_skipped.push((path, SkipReason::TooLarge));
                    continue;
                }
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
    }
    Ok(())
}
