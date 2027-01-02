//! The `Content-MD5` of an upload or a batch delete: the store compares it with what arrived, and does nothing if they
//! differ. And the MD5 that a download has to have.
//!
//! For R2, whose documentation has that header for `PutObject` and none of the checksums that the SDK can add by
//! itself. For `DeleteObjects` it names neither, but S3 asked for this header before there was any other, so it is what
//! a server compatible with S3 knows. R2 has been seen to refuse a request with both, so one that has this has no other.
//!
//! And for the uploads of ballots, on whatever server. MEGA S4 was seen to check it, and to take no notice of a CRC32 in
//! a header. It also refuses what doesn't match the signature, but as it would a wrong credential.
//!
//! A download is compared with the ETag, which is the MD5 of an object stored with one `PutObject`.
//!
//! MD5 is enough for damage on the way; against somebody who makes it on purpose there is TLS, and the seal of the
//! object.

use crate::blocking;
use anyhow::{Context, Result};
use aws_sdk_s3::config::ConfigBag;
use aws_sdk_s3::operation::get_object::GetObjectOutput;
use aws_sdk_s3::types::ServerSideEncryption;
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

/// Of a file to be uploaded.
#[cfg(feature = "streaming")]
pub(super) struct Sent([u8; 16]);

#[cfg(feature = "streaming")]
impl Sent {
    pub(super) fn header(&self) -> String {
        BASE64_STANDARD.encode(self.0)
    }

    /// The ETag of an object that has the bytes of the file, where that is their MD5.
    pub(super) fn etag(&self) -> String {
        format!("\"{:032x}\"", u128::from_be_bytes(self.0))
    }
}

/// Whether both are an MD5, and of different bytes. One of any other form, as that of an object stored in parts, says
/// nothing of what it has: a healthy object must never be taken for a damaged one. Neither is of a download, so it is no
/// matter if something on the way made it weak or took its quotes off.
#[cfg(feature = "streaming")]
pub(super) fn are_of_different_bytes(one: &str, other: &str) -> bool {
    let md5 = |etag: &str| md5_in(etag.strip_prefix("W/").unwrap_or(etag).trim_matches('"'));
    md5(one).zip(md5(other)).is_some_and(|(one, other)| one != other)
}

fn md5_in(digits: &str) -> Option<[u8; 16]> {
    if digits.len() != 32 || !digits.bytes().all(|digit| digit.is_ascii_hexdigit()) {
        return None;
    }
    u128::from_str_radix(digits, 16).ok().map(u128::to_be_bytes)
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
pub(super) async fn of_file(file: std::sync::Arc<std::fs::File>, len: u64) -> std::io::Result<Sent> {
    let digest = blocking::fold_file(file, len, Md5::new(), |digest, part| digest.update(part)).await;
    digest.map(|digest| Sent(digest.finalize().into()))
}

/// The MD5 that the body of a download has if it is as it was stored.
#[derive(Clone, Copy, Debug)]
pub(super) struct Expected([u8; 16]);

impl Expected {
    /// `None` if the ETag isn't one, or may not be: a healthy object must never be taken for a damaged one. It isn't for
    /// an object uploaded in parts, whose ETag ends in their number, nor for one under a key of the caller's or of a
    /// KMS. And a proxy that undoes a compression on the way passes on a body that was never stored.
    pub(super) fn of(object: &GetObjectOutput) -> Option<Self> {
        let is_as_stored = object.content_encoding().is_none_or(str::is_empty)
            && object.content_range().is_none()
            && object.content_length().is_some();
        let is_encrypted_otherwise = object.sse_customer_algorithm().is_some()
            || object
                .server_side_encryption()
                .is_some_and(|encryption| *encryption != ServerSideEncryption::Aes256);
        if !is_as_stored || is_encrypted_otherwise {
            return None;
        }
        let digits = object.e_tag()?.strip_prefix('"')?.strip_suffix('"')?;
        md5_in(digits).map(Expected)
    }

    /// `body`, or `None` if it is damaged.
    pub(super) async fn check(self, body: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let is_short = body.len() <= DIGESTED_HERE;
        let check = move || (Md5::digest(&body)[..] == self.0).then_some(body);
        if is_short {
            return Ok(check());
        }
        blocking::run(check).await.context("computing the MD5 of a download")
    }

    #[cfg(feature = "streaming")]
    pub(super) fn is_of(self, digest: Md5) -> bool {
        digest.finalize()[..] == self.0
    }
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
