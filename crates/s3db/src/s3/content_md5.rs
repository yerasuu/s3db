//! The `Content-MD5` of an upload: the store compares it with what arrived, and stores nothing if they differ.
//!
//! Only for R2, whose documentation has that header for `PutObject` and none of the checksums that the SDK can add by
//! itself. It has been seen to refuse a request with both, so one that has this has no other. MD5 is enough for damage
//! on the way; against somebody who makes it on purpose there is TLS, and the seal of the object.

use crate::blocking;
use anyhow::{Context, Result};
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;
use md5::{Digest, Md5};

/// What takes longer than a few milliseconds doesn't run on the thread of the caller, which has other tasks to
/// attend to.
const DIGESTED_HERE: usize = 1024 * 1024;

fn header(digest: Md5) -> String {
    BASE64_STANDARD.encode(digest.finalize())
}

pub(super) async fn of_bytes(body: &Bytes) -> Result<String> {
    if body.len() <= DIGESTED_HERE {
        return Ok(header(Md5::new_with_prefix(body)));
    }
    let body = body.clone();
    blocking::run(move || header(Md5::new_with_prefix(&body)))
        .await
        .context("computing the MD5 of an upload")
}

/// Of the first `len` bytes of the file, read once more to be sent: the header goes before them. If the file is
/// changed in between, the store refuses it.
#[cfg(feature = "streaming")]
pub(super) async fn of_file(path: &std::path::Path, len: u64) -> Result<String> {
    let digest = blocking::fold_file(path, len, Md5::new(), |digest, part| digest.update(part)).await;
    let reading = || format!("computing the MD5 of {}", path.display());
    Ok(header(digest.with_context(reading)?))
}
