//! The `Content-MD5` of an upload or a batch delete: the store compares it with what arrived, and does nothing if they
//! differ.
//!
//! Only for R2, whose documentation has that header for `PutObject` and none of the checksums that the SDK can add by
//! itself. For `DeleteObjects` it names neither, but S3 asked for this header before there was any other, so it is what
//! a server compatible with S3 knows. It has been seen to refuse a request with both, so one that has this has no other. MD5 is enough for damage
//! on the way; against somebody who makes it on purpose there is TLS, and the seal of the object.

use crate::blocking;
use anyhow::{Context, Result};
use aws_sdk_s3::config::ConfigBag;
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::interceptors::context::BeforeTransmitInterceptorContextMut;
use aws_smithy_runtime_api::client::interceptors::{Intercept, dyn_dispatch_hint};
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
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

/// Puts the header in the place of the CRC32 that the SDK adds to a request it takes to need a checksum, whatever its
/// configuration says. An interceptor of a request with its body in memory.
#[derive(Debug)]
pub(super) struct InsteadOfCrc32;

#[dyn_dispatch_hint]
impl Intercept for InsteadOfCrc32 {
    fn name(&self) -> &'static str {
        "ContentMd5"
    }

    /// The SDK's own interceptors run before those of a single request, so the CRC32 is there by now.
    fn modify_before_signing(
        &self,
        context: &mut BeforeTransmitInterceptorContextMut<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let request = context.request_mut();
        let body = request.body().bytes().ok_or("a streamed body has no Content-MD5")?;
        let md5 = header(Md5::new_with_prefix(body));
        let headers = request.headers_mut();
        headers.remove("x-amz-checksum-crc32");
        headers.remove("x-amz-sdk-checksum-algorithm");
        headers.try_insert("content-md5", md5)?;
        Ok(())
    }
}
