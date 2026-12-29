//! The version a conditional request names, checked before it becomes an `If-Match`.
//!
//! That header takes more than one version: `*` is met by whatever is there, and a list by
//! any of its members. A caller may have the etag from a client of its own, which would
//! then choose to overwrite or delete a version it never read.

use crate::error::ErrorKind;
use anyhow::Result;

/// Lenient about the shape, as whatever a server gives out has to be taken back: with
/// quotes or without, weak, or ending in the number of parts of a multipart upload.
///
/// # Errors
///
/// [`ErrorKind::InvalidInput`], if `etag` can't name exactly one version. Also marked as
/// never landing, so that nothing retries the request or keeps it in a spool.
pub(super) fn ensure_one_version(key: &str, etag: &str) -> Result<()> {
    if names_one_version(etag) {
        return Ok(());
    }
    Err(ErrorKind::InvalidInput.tag(crate::backend::refused(anyhow::anyhow!(
        "{key}: {etag:?} is no etag of a single version, so the request would not be conditional on one"
    ))))
}

fn names_one_version(etag: &str) -> bool {
    let tag = etag.strip_prefix("W/").unwrap_or(etag);
    let quoted = tag.strip_prefix('"').and_then(|tag| tag.strip_suffix('"'));
    let opaque = quoted.unwrap_or(tag);
    // Several servers take the header for absent when nothing is left of it.
    if opaque.trim().is_empty() || opaque.contains(|c: char| c == '"' || c.is_control()) {
        return false;
    }
    // Only quotes keep these from separating the members of a list.
    if quoted.is_none() && opaque.contains([',', ' ']) {
        return false;
    }
    // Inside quotes `*` is a tag like any other, but not to a server that drops the quotes
    // or splits the list before it looks at them.
    opaque.split(',').all(|part| part.trim() != "*")
}
