//! [`Backend`] over real S3 (or any S3-compatible endpoint reachable via
//! `endpoint_url`/`path_style` — MinIO, etc). Also serves the `r2` driver
//! ([`S3Backend::new_r2`]): Cloudflare R2 speaks the same S3 API and
//! documents the same conditional-write (`If-Match`/`If-None-Match` on
//! `PutObject`) guarantee real S3 gives, so it only needs its endpoint/region derived
//! from an account id instead of typed in by hand — same `aws-sdk-s3`
//! client either way.
//!
//! Everything this crate promises rests on those two conditions, and a server that ignores
//! them answers as if they had been met. Others check them only against writes that are
//! over, and take all of several made at the same time, of which one stays. So the first
//! [`Backend::put_cas`] of each [`S3Backend`] finds out, whatever the endpoint: it creates a
//! small object under `.conf/s3-delete-probe/`, tries to create it again and to replace it
//! under a wrong etag, has four writers at once create another one and then replace the
//! first under its etag, and removes both. That is 17 requests in all: 11 `PUT`, 4 `HEAD`
//! and 2 `DELETE`. If either attempt is stored, or more than one of the writers wins (twice,
//! for a creation), every `put_cas` fails with [`ErrorKind::Refused`] and writes nothing. If
//! the endpoint can't be asked, or a write of a race gets no answer, that one write fails and
//! the next one asks again. Reads never ask. [`Backend::put_stream`] does, and goes without a condition
//! if it can't have one. The credentials need write access to
//! that prefix, and delete access or the object stays there.
//!
//! Before that, and before the first delete of any kind, the reads and listings that a removal goes by and the opening of
//! a database, one `GET` more looks for `.conf/s3-arbitration.json`. A bucket that has it is written with
//! [`experimental_arbitration`](crate::S3Params::experimental_arbitration), and to a backend without it each of those
//! fails with [`ErrorKind::Config`]: the bucket would look empty to it. Credentials that can't read that key go on.
//!
//! [`Backend::delete_cas`] is `DeleteObject` with `If-Match`, which AWS S3
//! honours on general-purpose buckets. Other endpoints ignore the header,
//! delete whatever is there and answer `204` exactly as if the etag had
//! matched; R2 doesn't list it among the conditions it supports. And one that
//! compares the etag only when the request arrives also deletes a version stored
//! while the request was under way, whose writer was told that it is there. So the
//! first `delete_cas` of each [`S3Backend`] finds out: it writes a small object under
//! `.conf/s3-delete-probe/` and sends a `DELETE` with a wrong `If-Match` for it. If
//! that is refused, two deletes and two writes at once compete for the object under
//! its etag, and then for a second one. Both are removed. That is 21 requests in all
//! (6 `PUT`, 8 `HEAD` and 7 `DELETE`), or 3 if the wrong etag isn't refused. A race that
//! shows nothing is held again, up to four in all.
//!
//! If the endpoint doesn't refuse the wrong etag, or carries out both a delete and a
//! write of the same version, every `delete_cas` fails with a permanent error and
//! deletes nothing, except those of what this crate deletes at keys that are used
//! again and of [`crate::delete_object_cas`] (see [below](#markers)). The races are a
//! sample: an endpoint that goes wrong only now and then can pass them. The
//! credentials need write and delete access to that prefix, and a process that dies
//! halfway leaves the objects behind, which are safe to delete.
//!
//! An expected etag has to name one version. `*`, a list of etags and anything else that
//! `If-Match` would take for more than that, or for no condition, is refused with
//! [`ErrorKind::InvalidInput`] by [`Backend::put_cas`] and [`Backend::delete_cas`], and
//! nothing is sent.
//!
//! The SDK retries transient failures on its own, except for the conditional
//! calls ([`Backend::put_cas`], [`Backend::delete_cas`]), which get a single
//! attempt and report a lost response as an error, not as a conflict with
//! their own write. Retrying those is [`crate::resilience::RetryBackend`]'s
//! job; a caller using this driver without it has to treat such an error as
//! "may have been applied". Under it the SDK leaves plain deletes, buffered reads
//! and listings to it as well, or the attempts of both would multiply; only the
//! later pages of a listing keep the SDK's, since a retry from above starts the
//! whole listing again.
//!
//! [`Backend::delete_many`] fails with a permanent error only if nothing was deleted. When
//! the SDK repeats a batch that got no answer and the repeated one is turned down for good,
//! the error is [`ErrorKind::Unconfirmed`]. When a request fails after others of the same
//! call (one carries 1000 keys at most), there is no error: [`DeleteOutcome`] counts what
//! was confirmed, and the rest as unconfirmed.
//!
//! # Requests without an answer
//!
//! One that timed out, or whose connection broke, may still be carried out up to 31 minutes later, whatever a retry was
//! told. A conditional write does no harm then, and an upload is one: it goes with the version that a `HEAD` has just
//! seen. For the rest this driver remembers the keys, and what such a request could undo isn't sent: after a plain delete,
//! a write of the key fails with [`ErrorKind::Conflict`] until then. After a creation nothing is refused, but a delete
//! leaves a [marker](#markers), on any endpoint, which keeps the key taken.
//!
//! Other [`S3Backend`]s of this machine, in other processes or made after a restart, only know of that if they are under
//! a [`crate::SpooledBackend`] with the same directory, as in [`crate::build_resilient_backend`]: the keys are noted in
//! its `unanswered` directory, and what they keep from being done is then for up to 32 minutes. Nobody else knows, and nor
//! does anybody of a request that was on its way when its process was killed.
//!
//! # Markers
//!
//! Where there is no conditional delete that can be used, what this crate deletes at a
//! key that is used again is replaced, with `If-Match`, by a marker: the 20 bytes
//! `s3db deleted object` and a newline. That is an entry or a blob, expired ones
//! included, a key of a transaction being undone, a lock and an index claim, the time
//! of an archived version if a restore
//! could be writing another over it, and whatever a caller deletes with
//! [`crate::delete_object_cas`]. A plain delete could take what somebody else had just
//! written there. This driver takes a marker for no object: reads don't find it, listings
//! leave it out, and a create replaces it. That costs a create that conflicts one more
//! request, to look at what is there, and a listing one or two for each marker if the
//! endpoint's etags aren't the MD5 of the body.
//!
//! A marker stays until its key is created or deleted again, or all under a prefix is, as
//! removing it safely would take the delete that is missing. s3db 0.7.x and other tools see
//! it as an object. To clean up, stop every process that uses the bucket and delete the
//! objects with exactly that body.
//!
//! Where there is one, a marker is only left by [a request without an answer](#requests-without-an-answer),
//! or if the credentials don't let that be found out. A [`Backend::list_prefix`] or
//! [`Backend::list_page`] that comes across one over 31 minutes old replaces it by a marker of
//! a second kind, as long and beginning with `s3db gone`, and one that finds that as old
//! deletes it, both with `If-Match`. That is up to 32 for each page, and none by a backend that
//! hasn't written and deleted anything on condition before. Releases before 0.9 take the
//! second kind for an object.
//!
//! # What the bucket has to be
//!
//! - A general purpose bucket. Directory buckets (S3 Express One Zone) don't
//!   list in key order, which paging relies on, nor take path-style requests.
//! - Unversioned. In a versioned one a delete only adds a marker: purged and
//!   expired entries stay readable by version id, under a lifecycle rule for
//!   noncurrent versions until it runs.
//! - The credentials need `s3:ListBucket` besides read, write and delete.
//!   Without it S3 answers `403` rather than `404` for a key that doesn't
//!   exist, so every read of an absent entry fails.
//! - R2 takes one write per second to the same key and answers `429` above
//!   that, which [`crate::resilience::RetryBackend`] retries.
//!
//! Uploads carry a checksum, so that one damaged on its way is turned down instead of stored,
//! and is sent again. It is the CRC32 of the SDK, or on R2 a `Content-MD5`, which is what its
//! documentation has, as with `experimental_arbitration`. As that goes before the body, [`Backend::put_stream`] reads the file twice
//! there. Batch deletes carry the same as uploads.
//!
//! Some servers say of a damaged upload that its signature doesn't match, as of a wrong credential. So an upload or a batch
//! delete refused for that is sent once more, and fails for good if it is refused again.
//!
//! That a server keeps other bytes than it was sent, and says that all went well, is found out by the ETag of its answer,
//! where that is the MD5 of the object: on R2, and on any other endpoint if it was so for what this driver stored to try
//! out conditional writes. Then [`Backend::put_cas`] and [`Backend::put_stream`] send it once more, on condition that the
//! key still has the damaged object. If that doesn't help they fail with [`ErrorKind::Unconfirmed`], and the key may have
//! the damaged object. It can't be told for an object encrypted with a KMS or a key of the
//! caller's, nor where the ETag is something else: then only the length of a [`Backend::put_stream`] is checked.
//!
//! What arrives damaged isn't returned either. The SDK compares downloads with the checksum that S3
//! has of the object. R2 gives none, so there it is the MD5 in the ETag, unless that has another
//! form, as for an object uploaded in parts. With both, [`Backend::get`] fails, for a decorator to retry,
//! [`Backend::get_stream`] downloads it again and [`Backend::get_stream_to`] fails, though the
//! writer has the bytes by then. A range can't be checked.
//!
//! No more than 8 MiB of a page of a listing or of the answer to a batch delete is read into memory, and 1 MiB of any
//! other answer that isn't an object, errors included, which is more than S3 has to say. Nor may the first two have over
//! 64000 XML tags, as the SDK takes far more memory for each than its text. A longer page of a listing is
//! a permanent error. After any other request it is one that leaves in doubt whether it was carried out.
//!
//! A listing has to advance: a key at or before one already listed, as when an endpoint takes no notice of where a page
//! has to begin, is a permanent error, and so are over 1000 pages in a row without any key. So is a key that isn't
//! under the prefix asked for: [`crate::delete_prefix`] and the sweeps delete what is listed.
//! [`Backend::list_prefix`] also fails once its keys take more memory than [`S3Params::max_list_bytes`], and
//! never returns a part of them.
//!
//! An upload is a single `PutObject`, so [`Backend::put_stream`] stops at
//! 5 GiB. Each attempt has a minute plus the time the file takes at 16 KiB/s,
//! and once the file has been handed to the connection the answer has to come
//! within a minute plus what the last 5 MiB take at that rate, 380 s at most.
//! A write to a key over 1024 bytes, the most S3 and R2 take, is refused
//! without being sent. So is a new key holding a character XML 1.0 can't carry
//! (`U+FFFE`, `U+FFFF`, most control characters): an endpoint that ignores
//! `encoding-type=url` couldn't list its prefix, and no batch delete can name
//! it.
//!
//! RustFS and MinIO take fewer keys than S3: at most 255 bytes between slashes
//! and, on RustFS, no empty, `.` or `..` part and not every control character.
//! That is left for the server to say. When its answer to a
//! [`Backend::put_cas`] is about the key, the write counts as refused as well,
//! so nothing tries it again.
//!
//! Some MinIO versions answer a write to a key that others are stored below (`p/par` next to
//! `p/par/kid`) with `XMinioObjectExistsAsDirectory`, as a 409 or, newer ones, a 400. It fails with
//! [`crate::ErrorKind::Refused`] and isn't retried, though it can succeed once those objects
//! are deleted. So does a write below an object (`p/par/kid` next to `p/par`) that they answer
//! with `400 XMinioParentIsObject`, until that object is deleted.
//!
//! MinIO also leaves out of its listings a key below another object's key
//! (`p/par.json/kid.json` next to `p/par.json`), though it stores it and reads it
//! back. [`Backend::hides_nested_keys`] finds that out, once for each [`S3Backend`],
//! with two objects under `.conf/s3-delete-probe/`, and where it is so this crate
//! refuses to create an entry with such a name, and [`crate::key_rotation::forget_key`]
//! refuses too. [`Backend::put_cas`] doesn't look: don't write such keys with it.

mod answer_limit;
mod attempts;
mod ballots;
mod body;
mod clients;
mod conditional_delete;
mod conditional_put;
mod content_md5;
mod expected_etag;
mod listing;
mod marker;
mod mending;
mod probing;
mod resolver;
mod store_time;
mod unanswered;
mod upload;

pub(crate) use conditional_delete::is_probe_body as is_delete_probe_body;
pub(crate) use conditional_put::is_probe_body as is_put_probe_body;

use crate::backend::{Backend, Cas, DeleteOutcome, StoredAt, is_permanent, tell_stored_time};
#[cfg(feature = "streaming")]
use crate::backend::{download_refused, open_upload, upload_changed};
#[cfg(feature = "streaming")]
use crate::blocking;
#[cfg(feature = "streaming")]
use crate::blocking::{PassedOn, Replacement};
use crate::config::{
    Arbitration, MIN_MAX_GET_BYTES, MIN_MAX_LIST_BYTES, R2Params, S3Params, ensure_max_get_bytes, ensure_max_list_bytes,
};
use crate::error::ErrorKind;
use crate::store_clock::{Readings, StoreClock, TimeServer};
use anyhow::{Context, Result};
use aws_sdk_s3::Client;
use aws_sdk_s3::client::customize::CustomizableOperation;
use aws_sdk_s3::config::{
    BehaviorVersion, Credentials, Region, RequestChecksumCalculation, ResponseChecksumValidation, retry::RetryConfig,
    timeout::TimeoutConfig,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::operation::delete_objects::DeleteObjectsOutput;
use aws_sdk_s3::operation::get_object::GetObjectOutput;
use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Output;
use aws_sdk_s3::operation::list_objects_v2::builders::ListObjectsV2FluentBuilder;
use aws_sdk_s3::operation::put_object::PutObjectOutput;
use aws_sdk_s3::primitives::{ByteStream, DateTime};
use aws_sdk_s3::types::{Delete, EncodingType, ObjectIdentifier};
use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use aws_smithy_runtime_api::client::result::SdkError;
use bytes::Bytes;
use conditional_delete::Verdict;
use conditional_put::REMOVAL_TIMEOUT;
#[cfg(feature = "streaming")]
use marker::Version;
#[cfg(feature = "streaming")]
use md5::Md5;
use sha2::{Digest, Sha256};
#[cfg(feature = "streaming")]
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
#[cfg(feature = "streaming")]
use tokio::io::{AsyncWrite, AsyncWriteExt};
use unanswered::{Flight, Kind, Removal, Unanswered};

/// Default region: many S3-compatibles ignore it, but the SDK requires one.
const DEFAULT_REGION: &str = "us-east-1";
/// Enough to retry transient outages without hanging a push/clone.
const MAX_RETRY_ATTEMPTS: u32 = 4;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long one attempt may go without the response's headers. A connection
/// that stays up but never answers would otherwise hold its caller, and the
/// throttle permit it runs under, forever.
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a request waits for another one that is finding out what the endpoint does, before finding out
/// for itself.
const PROBE_WAIT: Duration = Duration::from_secs(5);
/// Slowest upload that isn't taken for a hung one: the request body is sent
/// within the same attempt, so its time has to be allowed for on top of
/// [`RESPONSE_TIMEOUT`]. Low on purpose, since several uploads may be sharing
/// one slow link. The price is that a hung upload of a large in-memory body
/// takes as long to give up on: the SDK's stalled-stream protection doesn't
/// notice it, because such a body is handed to the connection in one piece.
/// Nor does it watch over the wait that follows a body sent whole, which for a
/// streamed file `upload::Watch` cuts short.
const MIN_UPLOAD_BYTES_PER_SEC: u64 = 16 * 1024;
/// `DeleteObjects` caps out at 1000 keys per request — chunking here used to
/// fall out for free from deleting one `ListObjectsV2` page at a time (a
/// page is never more than 1000 objects either, see `list_prefix`); now
/// that every caller goes through [`Backend::delete_many`] this makes that
/// same limit explicit in one place instead of duplicated at each call
/// site.
const DELETE_BATCH_SIZE: usize = 1000;
/// The most one `PutObject` carries, on S3 and on R2 alike.
const MAX_SINGLE_PUT_BYTES: u64 = 5 << 30;
/// How often an upload is tried again because others wrote its key meanwhile, before it goes without a condition.
#[cfg(feature = "streaming")]
const MAX_UPLOAD_CONFLICTS: u32 = 3;
/// The longest key S3 and R2 take, in bytes of UTF-8.
const MAX_KEY_BYTES: usize = 1024;
/// The longest part of a key between slashes that RustFS and MinIO take, each
/// one being a directory on their disks.
const MAX_SEGMENT_BYTES: usize = 255;
/// What the store answers, with a 400, to a body that isn't the one its checksum is of.
///
/// The first is that of S3 for any of its checksums. The second is about the SHA-256 in the signature. The last is how
/// MinIO calls it for the CRC32.
const DAMAGED: [&str; 3] = ["BadDigest", "XAmzContentSHA256Mismatch", "XAmzContentChecksumMismatch"];
/// What the store answers to a wrong credential, and some, as MEGA S4, also to a body that isn't the one that was signed.
const WRONG_SIGNATURE: &str = "SignatureDoesNotMatch";
/// Where [`S3Backend::conditional_delete`] and
/// [`S3Backend::ensure_conditional_put`] put their objects.
const DELETE_PROBE_PREFIX: &str = ".conf/s3-delete-probe";
/// Shaped like a real etag, so that an endpoint which validates the header
/// still has to compare it, and matching none.
const WRONG_ETAG: &str = "\"00000000000000000000000000000000\"";

pub struct S3Backend {
    clients: Arc<clients::Clients>,
    clock: StoreClock,
    bucket: String,
    /// See [`S3Backend::spool_owner`].
    spool_owner: String,
    conditional_put: conditional_put::ConditionalPut,
    conditional_delete: conditional_delete::ConditionalDelete,
    /// [`Backend::hides_nested_keys`], once a probe has told.
    hides_nested_keys: OnceLock<bool>,
    max_get_bytes: u64,
    max_list_bytes: u64,
    /// Whether uploads and batch deletes carry a [`content_md5`] also without `ballots`, as the checksums of the SDK aren't for this store,
    /// and downloads are checked against the ETag, as those have none.
    uses_md5: bool,
    unanswered: Unanswered,
    /// With `experimental_arbitration`: then nothing is written or read but by way of them.
    ballots: Option<ballots::Ballots>,
    /// Once the bucket is known not to be one of those.
    is_plain: OnceLock<()>,
}

/// Written out rather than derived: the client's own `Debug` is pages of SDK
/// internals and leaves out the checksum settings, which are what tells an `r2`
/// backend's requests apart.
impl std::fmt::Debug for S3Backend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let config = self.clients.config();
        f.debug_struct("S3Backend")
            .field("bucket", &self.bucket)
            .field("request_checksum_calculation", &config.request_checksum_calculation())
            .field("response_checksum_validation", &config.response_checksum_validation())
            .field("conditional_put", &self.conditional_put)
            .field("conditional_delete", &self.conditional_delete)
            .field("hides_nested_keys", &self.hides_nested_keys)
            .field("ballots", &self.ballots)
            .finish_non_exhaustive()
    }
}

impl S3Backend {
    fn client(&self) -> Client {
        self.clients.here()
    }

    pub fn new(cfg: &S3Params) -> Result<Self> {
        let region = cfg.region.clone().unwrap_or_else(|| DEFAULT_REGION.to_string());
        Ok(Self::from_parts(
            aws_sdk_s3::Config::builder().region(Region::new(region)),
            &cfg.bucket,
            &cfg.access_key_id,
            &cfg.secret_access_key,
            cfg.endpoint_url.as_deref(),
            cfg.path_style,
            cfg.allow_insecure_http,
        )?
        .limit_reads(cfg.max_get_bytes, cfg.max_list_bytes)?
        .with_time_servers(&cfg.time_servers)?
        .arbitrate(cfg))
    }

    fn arbitrate(self, cfg: &S3Params) -> Self {
        match cfg.experimental_arbitration {
            None => self,
            Some(Arbitration::Ballots) => {
                tracing::warn!(
                    target: "s3db::s3",
                    bucket = self.bucket,
                    "opened with experimental_arbitration: it loses writes without a sign if the server ever lists \
                     less than it has stored, so don't have here the only copy of anything"
                );
                S3Backend {
                    ballots: Some(ballots::Ballots::default()),
                    spool_owner: spool_owner(cfg.endpoint_url.as_deref(), &format!("{}\0ballots", self.bucket)),
                    ..self
                }
            }
        }
    }

    /// R2's own S3-compatible endpoint is derived from the account id
    /// (`https://<account_id>.r2.cloudflarestorage.com`), and R2 ignores
    /// region but the SDK still requires one — Cloudflare's own docs use
    /// `"auto"`. No path-style knob: R2 only supports path-style addressing,
    /// so there's nothing for a config field to toggle.
    pub fn new_r2(cfg: &R2Params) -> Result<Self> {
        // The id lands in the host signed requests go to: a `/`, `#`, `?`,
        // `@` or `:` would end the host early and send them somewhere else.
        // Dots stay, for jurisdiction endpoints (`<id>.eu`), since the
        // suffix below still pins the domain.
        let id = &cfg.account_id;
        crate::error::check!(
            Config,
            !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.'),
            "R2 account_id {id:?} may only hold ASCII letters, digits, \"-\" and \".\""
        );
        let endpoint = format!("https://{id}.r2.cloudflarestorage.com");
        // The SDK's default is a CRC32 on every call that can carry one,
        // `aws-chunked` trailers on streamed uploads included. R2 lists no
        // per-request CRC32 as supported and has been reported to reject
        // uploads with one. Uploads have a `Content-MD5` instead, which R2 does
        // list, and so has `DeleteObjects`, where the SDK takes no notice of this.
        let base = aws_sdk_s3::Config::builder()
            .region(Region::new("auto"))
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            .response_checksum_validation(ResponseChecksumValidation::WhenRequired);
        let backend = Self::from_parts(
            base,
            &cfg.bucket,
            &cfg.access_key_id,
            &cfg.secret_access_key,
            Some(&endpoint),
            true,
            false,
        )?
        .limit_reads(cfg.max_get_bytes, cfg.max_list_bytes)?
        .with_time_servers(&cfg.time_servers)?;
        Ok(S3Backend {
            uses_md5: true,
            ..backend
        })
    }

    /// Names the store behind this backend, the same from one run to the next,
    /// so that [`crate::spool`] doesn't deliver writes meant for another one
    /// that shares its directory. Credentials and region stay out of it: they
    /// change without the store changing.
    pub(crate) fn spool_owner(&self) -> &str {
        &self.spool_owner
    }

    /// Sends the `GET` of a streaming download and returns once its headers are
    /// in, the body still to be read.
    #[cfg(feature = "streaming")]
    async fn start_download(&self, key: &str) -> Result<GetObjectOutput> {
        if let Some(ballots) = &self.ballots {
            return Box::pin(self.start_download_by_ballots(ballots, key)).await;
        }
        match self.client().get_object().bucket(&self.bucket).key(key).send().await {
            Ok(object) if marker::has_size(object.content_length()) && self.marker_at(key).await?.is_some() => {
                crate::error::fail!(NotFound, "{key} doesn't exist in S3")
            }
            Ok(object) => Ok(object),
            Err(err) if is_not_found(&err) => crate::error::fail!(NotFound, "{key} doesn't exist in S3"),
            Err(err) => Err(err).with_context(|| format!("couldn't read {key} from S3")),
        }
    }

    /// What a download can be checked against, if anything.
    fn expected_md5(&self, object: &GetObjectOutput) -> Option<content_md5::Expected> {
        content_md5::Expected::of(object).filter(|_| self.uses_md5 || self.ballots.is_some())
    }

    /// [`Backend::get_range`] of no bytes, which no `Range` header can ask for:
    /// only the headers of the object are read, to fail as a longer range would
    /// on a missing key or an offset past the end. A `GET` and not a `HEAD`,
    /// whose 404 can't tell a missing key from a missing bucket.
    async fn empty_range(&self, key: &str, offset: u64) -> Result<Vec<u8>> {
        let req = self.client().get_object().bucket(&self.bucket).key(key).customize();
        let object = match Self::leave_retries_above(req).send().await {
            Ok(object) => object,
            Err(err) if is_not_found(&err) => return Err(no_such_object(key)),
            Err(err) => {
                let permanent = status_is_permanent(&err);
                return tag_if(
                    permanent,
                    Err(err).with_context(|| format!("couldn't read range of {key} from S3")),
                );
            }
        };
        let size = object
            .content_length()
            .and_then(|size| u64::try_from(size).ok())
            .with_context(|| format!("S3 returned {key} with no length"))?;
        if marker::has_size(object.content_length()) && self.marker_at(key).await?.is_some() {
            return Err(no_such_object(key));
        }
        if offset > size {
            return Err(past_the_end(anyhow::anyhow!(
                "get_range: offset {offset} is past the end of the {size} bytes of {key}"
            )));
        }
        Ok(Vec::new())
    }

    /// The page, and when the store sent it. `what` is for the error.
    async fn send_listing(
        &self,
        what: &str,
        req: ListObjectsV2FluentBuilder,
        retries: Retries,
    ) -> Result<(ListObjectsV2Output, Option<DateTime>)> {
        let first_page = req.get_continuation_token().is_none();
        let answered_at = marker::AnsweredAt::default();
        let req = req.encoding_type(EncodingType::Url).customize();
        let mut req = req.interceptor(answered_at.clone());
        self.clock.tell();
        // A retry from above starts again from the first page: without the
        // SDK's own, a long listing would need every page to work first time.
        if first_page && retries == Retries::LeftAbove {
            req = Self::leave_retries_above(req);
        }
        let page = req.send().await.or_else(|err| {
            // Not so for a request that changes something, which was carried out if it was answered like that.
            let is_too_long = raw_status(&err).is_some_and(|status| status < 300) && answer_limit::is_exceeded(&err);
            let permanent = is_too_long || status_is_permanent(&err);
            tag_if(
                permanent,
                Err(err).with_context(|| format!("listing {what} in {}", self.bucket)),
            )
        })?;
        Ok((page, answered_at.get()))
    }

    fn from_parts(
        base: aws_sdk_s3::config::Builder,
        bucket: &str,
        access_key_id: &str,
        secret_access_key: &str,
        endpoint_url: Option<&str>,
        path_style: bool,
        allow_insecure_http: bool,
    ) -> Result<Self> {
        if let Some(endpoint) = endpoint_url {
            // Case-insensitive: a URL scheme is defined case-insensitively,
            // and `HTTP://host` reaches the same cleartext endpoint while
            // sailing past a `starts_with("http://")` check.
            let is_plain_http = endpoint.len() >= 7 && endpoint[..7].eq_ignore_ascii_case("http://");
            crate::error::check!(
                Config,
                allow_insecure_http || !is_plain_http,
                "S3 endpoint_url {endpoint:?} is plain http:// -- credentials and object bodies \
                 would ride cleartext. Use https://, or set allow_insecure_http = true to opt in \
                 (e.g. a local MinIO/dev endpoint with no TLS in front of it)."
            );
        }

        let creds = Credentials::new(access_key_id, secret_access_key, None, None, "s3db");

        let mut builder = base
            .behavior_version(BehaviorVersion::latest())
            .credentials_provider(creds)
            .force_path_style(path_style)
            .retry_config(RetryConfig::standard().with_max_attempts(MAX_RETRY_ATTEMPTS))
            .timeout_config(call_timeouts(0, MAX_RETRY_ATTEMPTS))
            .interceptor(answer_limit::AnswerLimit);
        let readings = Arc::new(Readings::new(is_clock_kept(endpoint_url)));
        builder = builder.interceptor(store_time::StoreTime(Arc::clone(&readings)));

        if let Some(endpoint) = endpoint_url {
            builder = builder.endpoint_url(endpoint);
        }

        let clients = Arc::new(clients::Clients::new(builder.build()));
        Ok(S3Backend {
            clock: store_time::clock(readings, Arc::clone(&clients), bucket.to_string()),
            clients,
            bucket: bucket.to_string(),
            spool_owner: spool_owner(endpoint_url, bucket),
            conditional_put: conditional_put::ConditionalPut::default(),
            conditional_delete: conditional_delete::ConditionalDelete::default(),
            hides_nested_keys: OnceLock::new(),
            max_get_bytes: MIN_MAX_GET_BYTES,
            max_list_bytes: MIN_MAX_LIST_BYTES,
            uses_md5: false,
            unanswered: Unanswered::default(),
            ballots: None,
            is_plain: OnceLock::new(),
        })
    }

    fn with_time_servers(self, servers: &[String]) -> Result<Self> {
        let servers = servers
            .iter()
            .map(|server| server.parse())
            .collect::<Result<Vec<TimeServer>>>()?;
        Ok(S3Backend {
            clock: self.clock.with_time_servers(servers),
            ..self
        })
    }

    fn limit_reads(self, max_get_bytes: u64, max_list_bytes: u64) -> Result<Self> {
        ensure_max_get_bytes(max_get_bytes)?;
        ensure_max_list_bytes(max_list_bytes)?;
        Ok(S3Backend {
            max_get_bytes,
            max_list_bytes,
            ..self
        })
    }

    /// What is stored at `key`, a [`marker`] included. No body if it is longer than `limit`.
    async fn read(&self, key: &str, limit: u64) -> Result<(Option<Vec<u8>>, Option<String>)> {
        self.read_named(key, key, limit).await
    }

    /// [`Self::read`] of the object `name`, which errors call `key`.
    async fn read_named(&self, name: &str, key: &str, limit: u64) -> Result<(Option<Vec<u8>>, Option<String>)> {
        let req = self.client().get_object().bucket(&self.bucket).key(name).customize();
        match Self::leave_retries_above(req).send().await {
            Ok(out) => {
                // Returned as `None` it would read as "no such key", and a
                // caller would create over, or default, an object that is
                // there. Permanent: whatever drops the header does it again.
                let Some(etag) = out.e_tag().map(str::to_string) else {
                    return Err(crate::backend::permanent(anyhow::anyhow!(
                        "S3 returned {key} with no ETag header, which conditional writes depend on \
                         (check the S3 endpoint/proxy)"
                    )));
                };
                let md5 = self.expected_md5(&out);
                let body = match body::up_to(limit, out.body, out.content_length).await {
                    Err(error) if body::is_damaged(error.as_ref()) => return Err(damaged(key)),
                    body => body.with_context(|| format!("reading body of {key}"))?,
                };
                let body = match (body, md5) {
                    (Some(body), Some(md5)) => Some(md5.check(body).await?.ok_or_else(|| damaged(key))?),
                    (body, _) => body,
                };
                Ok((body, Some(etag)))
            }
            Err(err) if is_not_found(&err) => Ok((None, None)),
            Err(err) => {
                let permanent = status_is_permanent(&err);
                // Asked all the same, in case the endpoint takes longer keys
                // and an earlier version stored one.
                let never_stored = permanent && rejects_key(name, &err);
                let err = anyhow::Error::new(err).context(format!("couldn't read {key} from S3"));
                if never_stored {
                    return Err(crate::backend::refused(err));
                }
                tag_if(permanent, Err(err))
            }
        }
    }

    /// `PutObject` on condition that `key` is still the version `expected_etag` names, or
    /// that nothing is there, not even a [`marker`]. `kind` is what it is if it gets no answer.
    async fn put_if(
        &self,
        key: &str,
        body: Bytes,
        md5: Option<&content_md5::Sent>,
        expected_etag: Option<&str>,
        kind: Kind,
    ) -> Result<Cas> {
        // This late, as the check of the endpoint takes a while.
        self.unanswered.look().await;
        self.unanswered.ensure_would_stay(key)?;
        let flight = self.unanswered.begin(Arc::new([key.to_string()]), kind, || true)?;
        self.send_put(key, body, md5, expected_etag, Some(&flight)).await
    }

    /// [`Self::put_if`] by itself, for a write that `flight` follows or that does no harm however late it lands.
    async fn send_put(
        &self,
        key: &str,
        body: Bytes,
        md5: Option<&content_md5::Sent>,
        expected_etag: Option<&str>,
        flight: Option<&Flight>,
    ) -> Result<Cas> {
        let send = || {
            let req = self
                .client()
                .put_object()
                .bucket(&self.bucket)
                .key(key)
                .set_content_md5(md5.map(content_md5::Sent::header))
                .body(ByteStream::from(body.clone()));
            let req = match expected_etag {
                Some(etag) => req.if_match(etag),
                None => req.if_none_match("*"),
            };
            let config = Self::conditional_call(body.len() as u64);
            let mut req = req.customize().config_override(config);
            if let Some(flight) = flight {
                req = req.interceptor(flight.attempts());
            }
            req.send()
        };
        match twice_if(was_signed_wrong, send).await {
            Ok(stored) => {
                self.ensure_kept(key, &stored, &body, md5).await?;
                Ok(Cas::Ok)
            }
            Err(err) if is_precondition_failed(&err) => Ok(Cas::Conflict),
            // What S3 answers to `If-Match` when the object was deleted since
            // it was read: a lost race like any other.
            Err(err) if expected_etag.is_some() && is_not_found(&err) => Ok(Cas::Conflict),
            Err(err) => {
                let permanent = status_is_permanent(&err);
                let rejected = permanent && rejects_key(key, &err);
                let clashes = is_in_the_way(&err);
                let err = anyhow::Error::new(err).context(format!("couldn't write {key} to S3"));
                if clashes {
                    return Err(crate::backend::clash(err));
                }
                if rejected {
                    return Err(crate::backend::refused(err));
                }
                tag_if(permanent, Err(err))
            }
        }
    }

    /// What `stored`, the answer to an upload, says that the store has now, if that can be told.
    fn kept_md5(&self, stored: &PutObjectOutput) -> Option<content_md5::Expected> {
        let are_md5 = self.uses_md5 || self.conditional_put.etags.are_md5();
        content_md5::Expected::of_upload(stored).filter(|_| are_md5)
    }

    /// By the answer and not by reading it back: that takes another request, and somebody else may have written the key.
    /// If the store has other bytes than `body`, it [is sent again](Self::mend).
    ///
    /// # Errors
    ///
    /// If that didn't help. Nobody may send the write again then: its own damaged object would be taken for that of
    /// somebody else, and the caller told that nothing was written.
    async fn ensure_kept(
        &self,
        key: &str,
        stored: &PutObjectOutput,
        body: &Bytes,
        md5: Option<&content_md5::Sent>,
    ) -> Result<()> {
        let Some(kept) = self.kept_md5(stored) else {
            return Ok(());
        };
        let computed;
        let sent = match md5 {
            Some(sent) => sent,
            None => {
                computed = content_md5::of_bytes(body).await?;
                &computed
            }
        };
        if kept.is_sent(sent) {
            return Ok(());
        }
        let again = || ByteStream::from(body.clone());
        let mended = self.mend(key, stored, sent, body.len() as u64, again).await;
        mended.map_err(|error| {
            let error = error.context("the S3 provider acknowledged it, and had other bytes than those that were sent");
            crate::backend::undecided(&format!("the write to {key}"), &error)
        })
    }

    /// `DeleteObject` with `If-Match`, for an endpoint that honours it.
    async fn send_delete_if(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        let req = self
            .client()
            .delete_object()
            .bucket(&self.bucket)
            .key(key)
            .if_match(expected_etag)
            .customize()
            .config_override(Self::conditional_call(0));
        match req.send().await {
            Ok(_) => Ok(Cas::Ok),
            Err(err) if is_precondition_failed(&err) || is_not_found(&err) => Ok(Cas::Conflict),
            Err(err) => {
                let permanent = status_is_permanent(&err);
                tag_if(
                    permanent,
                    Err(err).with_context(|| format!("couldn't delete {key} from S3")),
                )
            }
        }
    }

    /// One `DeleteObjects`, of at most [`DELETE_BATCH_SIZE`] keys.
    ///
    /// # Errors
    ///
    /// As [`Backend::delete_many`] on this driver says.
    async fn delete_batch(&self, keys: &[&String]) -> Result<DeleteObjectsOutput> {
        let objects: Vec<ObjectIdentifier> = keys
            .iter()
            .map(|k| {
                ObjectIdentifier::builder()
                    .key(k.as_str())
                    .build()
                    .expect("ObjectIdentifier with a non-empty key is always valid")
            })
            .collect();
        let delete = Delete::builder()
            .set_objects(Some(objects))
            .build()
            .context("building the delete request")?;
        let named: Arc<[String]> = keys.iter().map(|key| key.to_string()).collect();
        let flight = self.unanswered.begin(named, Kind::Delete, || true)?;
        // One that was refused for its signature did nothing, so sending it again isn't what puts it in doubt.
        let is_repeated = &AtomicBool::new(false);
        let send = || {
            let attempts = attempts::Attempts::default();
            let mut req = self
                .client()
                .delete_objects()
                .bucket(&self.bucket)
                .delete(delete.clone())
                .customize()
                .interceptor(attempts.clone())
                .interceptor(flight.attempts());
            if self.uses_md5 {
                req = req.interceptor(content_md5::InsteadOfCrc32);
            }
            let sent = Self::leave_retries_above(req).send();
            async move {
                let answer = sent.await;
                is_repeated.fetch_or(attempts.is_repeated(), Ordering::Relaxed);
                answer
            }
        };
        twice_if(was_signed_wrong, send).await.map_err(|err| {
            let permanent = status_is_permanent(&err);
            let err = anyhow::Error::new(err).context("deleting objects from S3");
            match permanent {
                true if is_repeated.load(Ordering::Relaxed) => {
                    crate::resilience::in_doubt(&format!("a repeated delete of {} keys", keys.len()), &err)
                }
                true => crate::backend::permanent(err),
                false => err,
            }
        })
    }

    /// How much more than `room` bytes the listing of all that is under `prefix` may take once it has `entries` too.
    fn room_left(&self, prefix: &str, room: u64, entries: &[(String, u64)]) -> Result<u64> {
        let taken: usize = entries.iter().map(|entry| size_of_val(entry) + entry.0.len()).sum();
        room.checked_sub(taken as u64).ok_or_else(|| {
            crate::backend::permanent(anyhow::anyhow!(
                "listing {prefix} in {}: its keys take more than {} bytes, the most that a listing takes into memory: \
                 raise max_list_bytes, or list it by pages",
                self.bucket,
                self.max_list_bytes
            ))
        })
    }

    /// [`Backend::delete`] of a key that a creation without an answer could bring back otherwise.
    async fn delete_leaving_marker(&self, key: &str) -> DeleteOutcome {
        let marked = self.mark_whatever_is_there(key).await;
        if let Err(error) = &marked {
            if !is_permanent(error) {
                crate::backend::report_transient_delete(key);
            }
            tracing::warn!(target: "s3db::s3", key = %crate::redact::key(key), cause = %crate::redact::cause(error.as_ref()), "couldn't delete object from S3");
        }
        DeleteOutcome::new(1, usize::from(marked.is_ok()))
    }

    /// The condition that an upload to `key` can have, and what it is if it gets no answer. An upload replaces whatever
    /// is there, but with the condition that it is still what this has just seen, one that lands late does nothing.
    /// Without any where the endpoint has none that can be used.
    #[cfg(feature = "streaming")]
    async fn upload_condition(&self, key: &str) -> Result<(Condition, Kind)> {
        Ok(match self.version_at(key).await? {
            Version::Absent => (Condition::IfAbsent, Kind::Create),
            Version::Marker(marker) => (Condition::IfVersion(marker.etag), Kind::CreateOverMarker),
            Version::Object(Some(etag)) => (Condition::IfVersion(etag), Kind::Replace),
            Version::Object(None) => (Condition::Always, Kind::Store),
        })
    }

    /// Overrides for a conditional request sending `body_len` bytes: one
    /// attempt only. When a write lands but its response is lost, an SDK retry
    /// meets the object that write just stored and gets a 412, which reaches
    /// the caller as a lost race against itself.
    /// [`crate::resilience::RetryBackend`] retries too, but re-reads the
    /// object before believing a conflict, and it can only do that if the
    /// first failure is reported to it.
    fn conditional_call(body_len: u64) -> aws_sdk_s3::config::Builder {
        aws_sdk_s3::Config::builder()
            .retry_config(RetryConfig::disabled())
            .timeout_config(call_timeouts(body_len, 1))
    }

    /// A single attempt for `req`, which has no body to speak of, when a
    /// decorator retries it already.
    fn leave_retries_above<T, E, B>(req: CustomizableOperation<T, E, B>) -> CustomizableOperation<T, E, B> {
        if crate::backend::is_retried_above() {
            req.config_override(Self::conditional_call(0))
        } else {
            req
        }
    }
}

/// Who sends the first page of a listing again.
#[derive(Clone, Copy, PartialEq)]
enum Retries {
    /// A decorator, if there is one that does.
    LeftAbove,
    /// For what can't be begun again from above.
    OfTheSdk,
}

/// [`S3Backend::spool_owner`]: a digest, since it goes into a file name.
/// Without an endpoint the store is AWS, where bucket names are unique.
fn spool_owner(endpoint_url: Option<&str>, bucket: &str) -> String {
    let endpoint = endpoint_url.unwrap_or_default().trim_end_matches('/');
    let digest = Sha256::digest(format!("{endpoint}\0{bucket}"));
    let short: String = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
    format!("s3-{short}")
}

/// The owner that `name`, of a file for one store, starts with, if any. The shape is
/// checked, as whoever renames a file may put a `-` anywhere.
pub(crate) fn spool_owner_in(name: &str) -> Option<&str> {
    let (owner, rest) = name.split_at_checked("s3-0123456789abcdef".len())?;
    let digest = owner.strip_prefix("s3-")?;
    (rest.starts_with('-') && digest.bytes().all(|b| b.is_ascii_hexdigit())).then_some(owner)
}

/// Time limits for a call whose request carries `body_len` bytes and that the
/// SDK may attempt `attempts` times.
///
/// None of them covers a downloaded body: the SDK stops counting once a
/// streamed response's headers are in, and from there stalled-stream
/// protection (on by default) cuts a transfer that stops moving, however long
/// one that keeps moving takes.
///
/// The attempt timeout can't tell sending the body from waiting for the answer,
/// so a large body sent quickly leaves its whole allowance to the wait.
/// [`Backend::put_stream`] adds `upload::Watch` for that.
///
/// `read_timeout` is left unset on purpose. It measures the same wait as the
/// attempt timeout, but the HTTP client keeps a separate connection pool per
/// distinct value, and this one varies with the size of the body.
fn call_timeouts(body_len: u64, attempts: u32) -> TimeoutConfig {
    let attempt = RESPONSE_TIMEOUT + Duration::from_secs(body_len / MIN_UPLOAD_BYTES_PER_SEC);
    attempts_of(attempt, attempts)
}

/// Time limits for a call of so many attempts, each of which may take as long as `attempt`.
fn attempts_of(attempt: Duration, attempts: u32) -> TimeoutConfig {
    TimeoutConfig::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .operation_attempt_timeout(attempt)
        // Room for the backoff between attempts as well.
        .operation_timeout(attempt.saturating_mul(attempts).saturating_add(RESPONSE_TIMEOUT))
        .build()
}

#[async_trait::async_trait]
impl Backend for S3Backend {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        if let Some(ballots) = &self.ballots {
            return Box::pin(self.get_by_ballots(ballots, key)).await;
        }
        let is_forgetting = crate::backend::is_before_forgetting();
        // What isn't here to such a caller is gone, and one of ballots is only somewhere else.
        if crate::backend::is_for_database() || is_forgetting || crate::backend::is_before_removing() {
            self.ensure_plain_bucket().await?;
        }
        if is_forgetting || crate::backend::is_noticing_late() || crate::backend::is_before_removing() {
            self.unanswered.look().await;
        }
        if is_forgetting {
            self.unanswered.ensure_nothing_to_store()?;
        }
        if crate::backend::is_noticing_late() && !matches!(self.unanswered.removal(key), Ok(Removal::Any)) {
            crate::backend::notice_late();
        }
        let limit = crate::backend::get_limit(self.max_get_bytes);
        let mut looks = 0;
        loop {
            let (body, etag) = self.read(key, limit).await?;
            if etag.is_some() {
                let body =
                    body.ok_or_else(|| crate::backend::over_the_limit(key, limit, "read it by ranges or as a stream"))?;
                if !marker::is_marker(&body) {
                    return Ok((body, etag));
                }
            }
            if !crate::backend::is_before_removing() || self.keep_absent(key, etag.as_deref()).await? {
                break;
            }
            looks += 1;
            crate::error::check!(
                Conflict,
                looks < marker::MAX_MARKS,
                "{key} wasn't deleted: others kept writing it"
            );
        }
        if crate::backend::is_before_creating() {
            ensure_listable(key)?;
        }
        Ok((Vec::new(), None))
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        if let Some(ballots) = &self.ballots {
            return Box::pin(self.get_range_by_ballots(ballots, key, offset, len)).await;
        }
        if len == 0 {
            return self.empty_range(key, offset).await;
        }
        // `Range` is an inclusive-end HTTP byte range: `len` bytes starting
        // at `offset` ends at `offset + len - 1`.
        let end = offset
            .checked_add(len)
            .and_then(|end| end.checked_sub(1))
            .ok_or_else(|| {
                ErrorKind::InvalidInput.tag(anyhow::anyhow!("get_range: offset {offset} + len {len} overflows"))
            })?;
        let range = format!("bytes={offset}-{end}");
        let req = self
            .client()
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .range(range)
            .customize();
        let out = match Self::leave_retries_above(req).send().await {
            Ok(out) => out,
            Err(err) => {
                if is_not_found(&err) {
                    return Err(no_such_object(key));
                }
                if raw_status(&err) == Some(416) {
                    // A range past the end of a marker is one of an object that isn't there.
                    if self.marker_at(key).await?.is_some() {
                        return Err(no_such_object(key));
                    }
                    return Err(past_the_end(anyhow::Error::new(err).context(format!(
                        "get_range: {len} bytes at offset {offset} are past the end of {key}"
                    ))));
                }
                let permanent = status_is_permanent(&err);
                return tag_if(
                    permanent,
                    Err(err).with_context(|| format!("couldn't read range of {key} from S3")),
                );
            }
        };
        // An endpoint that ignores `Range` sends the whole object and no `Content-Range`.
        let size = match out.content_range().and_then(|range| range.rsplit_once('/')) {
            Some((_, size)) => size.parse().ok(),
            None => out.content_length(),
        };
        if marker::has_size(size) && self.marker_at(key).await?.is_some() {
            return Err(no_such_object(key));
        }
        // S3 cuts a range at the end of the object instead of refusing it. An
        // endpoint that ignored `Range` would otherwise have its first bytes
        // taken for the ones at `offset`.
        if let Some(size) = size.and_then(|size| u64::try_from(size).ok())
            && end >= size
        {
            return Err(past_the_end(anyhow::anyhow!(
                "get_range: {len} bytes at offset {offset} are past the end of the {size} bytes of {key}"
            )));
        }
        let bytes = body::up_to(len, out.body, out.content_length)
            .await
            .with_context(|| format!("reading ranged body of {key}"))?
            .with_context(|| format!("get_range: {key} returned more than the {len} bytes requested at {offset}"))?;
        // The trait's own contract (see `Backend::get_range`'s doc) is that
        // a short read is an error, never truncated-but-silently-accepted
        // data -- a provider or proxy returning fewer bytes than asked must
        // not be allowed to feed the LSM read path corrupted content with
        // no signal.
        anyhow::ensure!(
            bytes.len() as u64 == len,
            "get_range: {key} returned {} bytes for a {len}-byte request at offset {offset}",
            bytes.len()
        );
        Ok(bytes)
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if self.ballots.is_some() {
            return Box::pin(self.put_by_ballots(key, body, expected_etag)).await;
        }
        ensure_fits(key)?;
        match expected_etag {
            Some(etag) => expected_etag::ensure_one_version(key, etag)?,
            // Only a new key: one stored before this was checked stays writable.
            None => ensure_listable(key)?,
        }
        self.unanswered.look().await;
        self.unanswered.ensure_would_stay(key)?;
        self.ensure_conditional_put()
            .await
            .with_context(|| format!("couldn't write {key} to S3"))?;
        let body = Bytes::from(body);
        let md5 = match self.uses_md5 {
            true => Some(content_md5::of_bytes(&body).await?),
            false => None,
        };
        let md5 = md5.as_ref();
        let kind = match expected_etag {
            Some(_) => Kind::Replace,
            None if crate::backend::is_never_deleted() => Kind::CreateForGood,
            None => Kind::Create,
        };
        if self.put_if(key, body.clone(), md5, expected_etag, kind).await? == Cas::Ok {
            return Ok(Cas::Ok);
        }
        if expected_etag.is_some() || crate::backend::is_never_deleted() {
            return Ok(Cas::Conflict);
        }
        // To every reader a marker is nothing, so a create can't conflict with one.
        match self.marker_at(key).await? {
            Some(marker) => self.put_if(key, body, md5, Some(&marker), Kind::CreateOverMarker).await,
            None => Ok(Cas::Conflict),
        }
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        if self.ballots.is_some() {
            return Box::pin(self.delete_by_ballots(key)).await;
        }
        if let Err(error) = self.ensure_plain_bucket().await {
            if is_permanent(&error) {
                return Err(error);
            }
            crate::backend::report_transient_delete(key);
            tracing::warn!(target: "s3db::s3", key = %crate::redact::key(key), cause = %crate::redact::cause(error.as_ref()), "couldn't delete object from S3");
            return Ok(DeleteOutcome::new(1, 0));
        }
        self.unanswered.look().await;
        if self.unanswered.removal(key)? == Removal::LeavingMarker {
            return Ok(self.delete_leaving_marker(key).await);
        }
        let flight = self
            .unanswered
            .begin(Arc::new([key.to_string()]), Kind::Delete, || true)?;
        let req = self.client().delete_object().bucket(&self.bucket).key(key).customize();
        let req = req.interceptor(flight.attempts());
        match Self::leave_retries_above(req).send().await {
            Ok(_) => Ok(DeleteOutcome {
                attempted: 1,
                confirmed: 1,
            }),
            Err(err) if is_not_found(&err) => Ok(DeleteOutcome {
                attempted: 1,
                confirmed: 1,
            }),
            Err(err) => {
                if !status_is_permanent(&err) {
                    crate::backend::report_transient_delete(key);
                }
                tracing::warn!(target: "s3db::s3", key = %crate::redact::key(key), code = err.code().unwrap_or("none"), cause = %crate::redact::cause(&err), "couldn't delete object from S3");
                Ok(DeleteOutcome {
                    attempted: 1,
                    confirmed: 0,
                })
            }
        }
    }

    /// `DeleteObject` with `If-Match`. A missing key is a 404, reported as
    /// `Conflict` like a mismatched etag: the version the caller meant to
    /// delete is not there either way.
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        if self.ballots.is_some() {
            return Box::pin(self.delete_cas_by_ballots(key, expected_etag)).await;
        }
        let may_mark = crate::backend::may_mark_deleted();
        expected_etag::ensure_one_version(key, expected_etag)?;
        self.unanswered.look().await;
        let removal = self.unanswered.removal(key)?;
        // Before asking for a verdict, which would have no say in it.
        if removal == Removal::LeavingMarker {
            return self.mark_deleted(key, expected_etag).await;
        }
        let verdict = match self.conditional_delete().await {
            // Not allowed to probe. A marker is right on any endpoint.
            Err(error) if may_mark && removal == Removal::Any && is_permanent(&error) => {
                return self.mark_deleted(key, expected_etag).await;
            }
            known => known?,
        };
        let shortcoming = match verdict {
            Verdict::Honours => None,
            Verdict::Ignores => Some("it doesn't honour If-Match on DELETE"),
            Verdict::Overlaps => Some(
                "it honours If-Match on DELETE only if nothing else is under way, and would delete a version \
                 written at the same time",
            ),
        };
        if let Some(shortcoming) = shortcoming {
            if may_mark {
                if removal == Removal::LeavingNothing {
                    return Err(self.unanswered.needs_marker_gone(key));
                }
                return self.mark_deleted(key, expected_etag).await;
            }
            return Err(crate::backend::permanent(anyhow::anyhow!(
                "{key}: this S3 endpoint has no conditional delete that can be used ({shortcoming}), so nothing was \
                 deleted"
            )));
        }
        self.send_delete_if(key, expected_etag).await
    }

    /// Sent in requests of up to 1000 keys, after those of the keys that go on their own.
    /// Once one of them has been sent, the first batch that fails ends the call without an
    /// `Err`: its keys and those not sent yet are left unconfirmed.
    ///
    /// # Errors
    ///
    /// If the first request is a batch and fails, or the bucket isn't one for this backend or that can't be told. A
    /// permanent error means that nothing was
    /// deleted: it is [`ErrorKind::Unconfirmed`] instead if the SDK had sent the request
    /// before, as an attempt without an answer may have been carried out.
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        if self.ballots.is_some() {
            return Box::pin(self.delete_many_by_ballots(keys)).await;
        }
        if !keys.is_empty() {
            self.ensure_plain_bucket().await?;
        }
        // The batch request names its keys in XML; one XML can't carry would
        // get the whole batch rejected, so it goes on its own, in the URL.
        // So does one that needs a marker in its place. If any can't be deleted now, none is.
        self.unanswered.look().await;
        let mut batched = Vec::with_capacity(keys.len());
        let mut single = Vec::new();
        for key in keys {
            let is_batched = self.unanswered.removal(key)? != Removal::LeavingMarker && xml_can_carry(key);
            if is_batched { &mut batched } else { &mut single }.push(key);
        }
        let mut outcome = DeleteOutcome::default();
        for key in single {
            let one = match self.delete(key).await {
                // Turned down since the look above, and others are deleted already.
                Err(error) if outcome.attempted > 0 => {
                    tracing::warn!(target: "s3db::s3", key = %crate::redact::key(key), cause = %crate::redact::cause(error.as_ref()), "couldn't delete object from S3");
                    DeleteOutcome::new(1, 0)
                }
                one => one?,
            };
            outcome.attempted += one.attempted;
            outcome.confirmed += one.confirmed;
        }
        for (index, chunk) in batched.chunks(DELETE_BATCH_SIZE).enumerate() {
            let out = match self.delete_batch(chunk).await {
                Ok(out) => out,
                Err(err) if outcome.attempted == 0 => return Err(err),
                // An error would hide what the earlier requests deleted. It would also have a
                // retry from above send their keys again, which may hold newer objects by now.
                Err(err) => {
                    let left = &batched[index * DELETE_BATCH_SIZE..];
                    if !is_permanent(&err) {
                        for key in left {
                            crate::backend::report_transient_delete(key);
                        }
                    }
                    tracing::warn!(
                        target: "s3db::s3",
                        confirmed = outcome.confirmed,
                        left = left.len(),
                        cause = %crate::redact::cause(err.as_ref()),
                        "a batch delete from S3 stopped halfway"
                    );
                    outcome.attempted += left.len();
                    return Ok(outcome);
                }
            };
            outcome.attempted += chunk.len();
            outcome.confirmed += out.deleted().len();
            for err in out.errors() {
                if err.code().is_some_and(is_transient_key_error) {
                    // With no key named, the empty one sends the batch again.
                    crate::backend::report_transient_delete(err.key().unwrap_or_default());
                }
                // The service's message may quote the key.
                tracing::debug!(target: "s3db::detail", error = err.message(), "full error of the next report");
                tracing::warn!(
                    target: "s3db::s3",
                    key = %crate::redact::key(err.key().unwrap_or("?")),
                    code = err.code().unwrap_or("unknown"),
                    "couldn't delete object from S3"
                );
            }
        }
        Ok(outcome)
    }

    /// Pushes the cursor into the request itself: `start_after` is exactly
    /// this method's `after` (S3 lists lexicographically and skips up to and
    /// including that key server-side) and `max_keys` caps what the response
    /// carries, so neither this process nor the wire moves more than one
    /// page.
    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<crate::backend::ListPage> {
        if let Some(ballots) = &self.ballots {
            if let Some(after) = crate::arbitration::sweeping_after() {
                return Box::pin(self.sweep_page_by_ballots(ballots, after)).await;
            }
            return Box::pin(self.list_page_by_ballots(ballots, prefix, after, limit)).await;
        }
        // A later page is of a listing for which it was done.
        if after.is_none() {
            self.before_listing(prefix).await?;
        }
        let is_removing = crate::backend::is_removing_all();
        let mut listing = listing::Listing::new(&self.bucket, prefix, after);
        let mut tried = Vec::new();
        loop {
            let req = self
                .client()
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(prefix)
                .set_start_after(after.map(str::to_string))
                .set_continuation_token(listing.token().map(str::to_string))
                // S3 caps `max-keys` at 1000 and silently clamps a larger
                // value; ask for the clamped number rather than pretending a
                // bigger page was honoured.
                .max_keys(limit.clamp(1, 1000) as i32);
            let (out, sent_at) = self.send_listing(prefix, req, Retries::LeftAbove).await?;
            let listed = listed_entries(&out)?;
            // `is_truncated` is S3's own answer to "is there more", which is
            // more reliable than comparing the page's length against a
            // `max_keys` the service may have clamped.
            let has_more = listing.advance(&out, &listed)?;
            for listed in &listed {
                tell_stored_time(&listed.key, || listed.stored_at());
            }
            let mut seen = self.look_over(listed, sent_at).await?;
            if !is_removing {
                self.tidy_markers(&mut seen).await;
            } else if self.delete_markers(&mut seen, &mut tried).await? {
                listing = listing::Listing::new(&self.bucket, prefix, after);
                continue;
            }
            let entries = seen.entries;
            if is_removing && after.is_none() && !has_more && entries.is_empty() {
                self.ensure_not_hidden(prefix).await?;
            }
            // A caller takes a page without entries for the end of the listing.
            if has_more && entries.is_empty() {
                continue;
            }
            // Not the last of `entries`: the markers after it would be looked at again.
            let next_after = listing.last().filter(|_| has_more).map(str::to_string);
            return Ok(crate::backend::ListPage { entries, next_after });
        }
    }

    fn max_list_bytes(&self) -> u64 {
        self.clock.tell();
        if let Some(root) = crate::landing::take(&self.spool_owner) {
            self.unanswered.share(&root, &self.spool_owner);
        }
        self.max_list_bytes
    }

    /// Asked of the endpoint once. A probe that fails is an error and isn't remembered.
    async fn hides_nested_keys(&self) -> Result<bool> {
        // No object is below another one there.
        if self.ballots.is_some() {
            return Ok(false);
        }
        if let Some(&known) = self.hides_nested_keys.get() {
            return Ok(known);
        }
        let hides = crate::nesting::probe(self).await?;
        if self.hides_nested_keys.set(hides).is_ok() && hides {
            tracing::warn!(
                target: "s3db::s3",
                "this S3 endpoint leaves objects below another one's key out of its listings, so names such as \
                 `a.json/b` are refused and so is forget_key"
            );
        }
        Ok(hides)
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        if let Some(ballots) = &self.ballots {
            return Box::pin(self.list_prefix_by_ballots(ballots, prefix)).await;
        }
        self.before_listing(prefix).await?;
        let mut objects = Vec::new();
        let mut listing = listing::Listing::new(&self.bucket, prefix, None);
        let mut left = self.max_list_bytes;
        loop {
            let req = self
                .client()
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(prefix)
                .set_continuation_token(listing.token().map(str::to_string));
            let (out, sent_at) = self.send_listing(prefix, req, Retries::LeftAbove).await?;
            let listed = listed_entries(&out)?;
            let has_more = listing.advance(&out, &listed)?;
            let mut seen = self.look_over(listed, sent_at).await?;
            self.tidy_markers(&mut seen).await;
            let entries = seen.entries;
            left = self.room_left(prefix, left, &entries)?;
            objects.extend(entries);
            if !has_more {
                return Ok(objects);
            }
        }
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        if self.ballots.is_some() {
            return Box::pin(self.put_stream_by_ballots(key, source)).await;
        }
        ensure_fits(key)?;
        ensure_listable(key)?;
        let (file, expected_len) = open_for_one_put(key, source).await?;
        // Set by the body, which then fails before its last part: the store never has the whole of it.
        let changed = Arc::new(AtomicBool::new(false));
        // Whether an attempt before the last one may have stored the file, without telling.
        let mut may_have_landed = false;
        let mut attempts_left = MAX_RETRY_ATTEMPTS;
        self.unanswered.look().await;
        self.unanswered.ensure_would_stay(key)?;
        self.ensure_plain_bucket()
            .await
            .with_context(|| format!("couldn't upload {key} to S3"))?;
        // Also if it can't be told: the upload goes on as it can, and is noted if it gets no answer.
        let honours_conditions = self.ensure_conditional_put().await.is_ok();
        let mut conflicts = 0;
        let mut is_signed_again = false;
        let (stored, sent) = loop {
            // Each time: an attempt without an answer may be what is there now.
            let (condition, kind) = match honours_conditions && conflicts < MAX_UPLOAD_CONFLICTS {
                true => match self.upload_condition(key).await {
                    Err(error) if may_have_landed => {
                        return Err(crate::resilience::in_doubt(&format!("the upload of {key}"), &error));
                    }
                    condition => condition.with_context(|| format!("uploading {key} to S3"))?,
                },
                false => (Condition::Always, Kind::Store),
            };
            let md5 = match self.uses_md5 {
                true => Some(
                    content_md5::of_file(Arc::clone(&file), expected_len)
                        .await
                        .with_context(|| format!("computing the MD5 of {}", source.display()))?,
                ),
                false => None,
            };
            // Streams the file straight off disk instead of reading it into a
            // `Vec` first — bounded memory regardless of `source`'s size.
            let passed_on = (md5.is_none() && self.conditional_put.etags.are_md5()).then(PassedOn::default);
            let body = blocking::upload_body(Arc::clone(&file), expected_len, Arc::clone(&changed), passed_on.clone());
            let watch = upload::Watch::new(expected_len);
            let sent = watch.clone();
            let flight = self
                .unanswered
                .begin(Arc::new([key.to_string()]), kind, move || sent.was_sent())?;
            let request = self
                .client()
                .put_object()
                .bucket(&self.bucket)
                .key(key)
                .set_content_md5(md5.as_ref().map(content_md5::Sent::header))
                .body(body);
            let request = match &condition {
                Condition::Always => request,
                Condition::IfAbsent => request.if_none_match("*"),
                Condition::IfVersion(etag) => request.if_match(etag),
            };
            let request = request
                .customize()
                .config_override(
                    aws_sdk_s3::Config::builder()
                        .retry_config(RetryConfig::standard().with_max_attempts(attempts_left))
                        .timeout_config(call_timeouts(expected_len, attempts_left)),
                )
                .interceptor(watch.clone())
                .interceptor(flight.attempts());
            let limit = tokio::select! {
                // An answer that arrives with the limit still counts.
                biased;
                sent = request.send() => match sent {
                    Ok(stored) => break (stored, md5.or_else(|| Some(passed_on?.md5()?.into()))),
                    Err(_) if changed.load(Ordering::Relaxed) => {
                        let error = upload_changed(key, source);
                        if may_have_landed || watch.was_sent() {
                            crate::error::fail!(Unconfirmed, "an earlier attempt may have stored it: {error:#}");
                        }
                        return Err(error);
                    }
                    // Somebody else has written the key since it was looked at, or an earlier attempt did.
                    Err(err)
                        if condition != Condition::Always
                            && (is_precondition_failed(&err)
                                || condition != Condition::IfAbsent && is_not_found(&err)) =>
                    {
                        conflicts += 1;
                        may_have_landed |= watch.attempts() > 1;
                        // It was answered, so it doesn't use up what there is for those that aren't.
                        attempts_left = (attempts_left.saturating_sub(watch.attempts())).max(1);
                        continue;
                    }
                    // Damaged on its way, and nothing was stored. The SDK takes it for a fault of the request.
                    Err(err) if is_damaged_on_its_way(&err) && attempts_left > watch.attempts() => None,
                    Err(err)
                        if is_signed_wrong(&err) && !is_signed_again && attempts_left > watch.attempts() =>
                    {
                        is_signed_again = true;
                        None
                    }
                    Err(err) => {
                        let clashes = is_in_the_way(&err);
                        let err = anyhow::Error::new(err).context(format!("uploading {key} to S3"));
                        return Err(if clashes { crate::backend::clash(err) } else { err });
                    }
                },
                limit = watch.unanswered() => Some(limit),
            };
            // The SDK would have retried a timeout of its own, but this one
            // cancels its retry loop, so what it had left is carried over. The
            // same goes for an error that ended it.
            attempts_left = attempts_left.saturating_sub(watch.attempts());
            may_have_landed |= limit.is_some();
            if let Some(limit) = limit
                && attempts_left == 0
            {
                crate::error::fail!(
                    Unconfirmed,
                    "uploading {key} to S3: it was sent in full and not answered in {limit:?}"
                );
            }
        };
        // By the answer, as by the time of the `HEAD` below somebody else may have written the key.
        if let (Some(kept), Some(sent)) = (self.kept_md5(&stored), sent)
            && !kept.is_sent(&sent)
        {
            let again = || blocking::upload_body(Arc::clone(&file), expected_len, Arc::clone(&changed), None);
            let mended = match honours_conditions {
                true => self.mend(key, &stored, &sent, expected_len, again).await,
                false => Err(anyhow::anyhow!(
                    "it isn't sent again, as conditional writes can't be relied on here"
                )),
            };
            if let Err(error) = mended {
                crate::error::fail!(
                    Unconfirmed,
                    "damaged upload of {key}: the S3 provider acknowledged it, and had other bytes than those of the \
                     file: {error:#}"
                );
            }
        }
        // `put_object` returning Ok only means the endpoint accepted and
        // acknowledged the request — it doesn't guarantee the object it now
        // serves back is actually the same length that was sent (seen in
        // practice against this project's S3-compatible endpoint: a PUT
        // that returns success followed by a GET whose declared
        // Content-Length, and actual bytes, are both short). A HEAD here
        // catches that before the caller treats the push as done, instead
        // of a future read silently decrypting a truncated object.
        let head = self
            .client()
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .with_context(|| format!("verifying {key} just uploaded to S3"))?;
        let actual_len = head.content_length().unwrap_or(-1);
        if actual_len != expected_len as i64 {
            crate::error::fail!(
                Unconfirmed,
                "incomplete upload of {key}: the S3 provider acknowledged the upload but the \
                 object ended up at {actual_len} bytes, {expected_len} were uploaded \
                 (check the S3 endpoint/proxy, this isn't a local network issue)"
            );
        }
        Ok(())
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        let mut attempts_left = MAX_RETRY_ATTEMPTS;
        loop {
            // Before creating `dest`, so that a missing key doesn't leave a file.
            let object = self.start_download(key).await?;
            let md5 = self.expected_md5(&object);
            let creating = || format!("creating {}", dest.display());
            let download = Replacement::begin(dest, None, None)
                .await
                .map_err(|e| download_refused(e, creating()))?;
            let mut file = blocking::FileWriter::new(download.file().with_context(creating)?);
            if copy_body(key, object, md5, &mut file, dest.display()).await? == Copied::AsStored {
                let writing = || format!("writing {}", dest.display());
                return download.finish().await.map_err(|e| download_refused(e, writing()));
            }
            attempts_left -= 1;
            if attempts_left == 0 || !download.is_staged() {
                return Err(damaged(key));
            }
        }
    }

    #[cfg(feature = "streaming")]
    async fn get_stream_to(&self, key: &str, dest: &mut (dyn AsyncWrite + Send + Unpin)) -> Result<()> {
        let object = self.start_download(key).await?;
        let md5 = self.expected_md5(&object);
        match copy_body(key, object, md5, dest, "to the given writer").await? {
            Copied::AsStored => Ok(()),
            // `dest` has it already, so it can't be sent again.
            Copied::Damaged => Err(damaged(key)),
        }
    }
}

/// Opens the file of an upload, and says how long it is. It is opened once, so that every attempt reads the same file,
/// whatever the path names by then.
#[cfg(feature = "streaming")]
async fn open_for_one_put(key: &str, source: &Path) -> Result<(Arc<std::fs::File>, u64)> {
    let (file, len) = open_upload(key, source).await?;
    if len > MAX_SINGLE_PUT_BYTES {
        return Err(crate::backend::refused(anyhow::anyhow!(
            "{key}: {} is {len} bytes, and one upload to S3 takes at most 5 GiB",
            source.display()
        )));
    }
    let checked = Arc::clone(&file);
    if !blocking::run_io(move || blocking::ends_at(&checked, len)).await? {
        return Err(upload_changed(key, source));
    }
    Ok((file, len))
}

/// What has to be at a key for an upload to be stored.
#[cfg(feature = "streaming")]
#[derive(PartialEq)]
enum Condition {
    Always,
    IfAbsent,
    IfVersion(String),
}

#[cfg(feature = "streaming")]
#[derive(Clone, Copy, PartialEq)]
#[must_use]
enum Copied {
    /// As far as can be told.
    AsStored,
    Damaged,
}

/// Copies a download's body to `dest` chunk by chunk as it arrives instead of
/// `.collect()`-ing it first -- bounded memory regardless of `key`'s size.
/// `dest_name` is what a failed write is reported against.
#[cfg(feature = "streaming")]
async fn copy_body(
    key: &str,
    mut object: GetObjectOutput,
    md5: Option<content_md5::Expected>,
    dest: &mut (dyn AsyncWrite + Send + Unpin),
    dest_name: impl std::fmt::Display,
) -> Result<Copied> {
    // S3's own declared size for this object — checked against what actually
    // arrived below. Without this, a body stream that ends early (a dropped
    // connection, a proxy in front of the endpoint cutting the response
    // short) just makes `.next()` return `None` like a normal end-of-stream:
    // no error anywhere in this function, a silently truncated copy in
    // `dest`, and the corruption only surfaces later, confusingly, wherever
    // that copy next gets read (e.g. `Cipher::open_stream` failing on a
    // pack's ciphertext with "early eof").
    let expected_len = object.content_length();
    let mut actual_len: i64 = 0;
    let mut md5 = md5.map(|expected| (expected, Md5::new()));
    while let Some(chunk) = object.body.next().await {
        let chunk = match chunk {
            Err(error) if body::is_damaged(&error) => return Ok(Copied::Damaged),
            chunk => chunk.with_context(|| format!("reading body of {key}"))?,
        };
        actual_len += chunk.len() as i64;
        if let Some((_, digest)) = &mut md5 {
            digest.update(&chunk);
        }
        dest.write_all(&chunk)
            .await
            .with_context(|| format!("writing {dest_name}"))?;
    }
    if let Some(expected_len) = expected_len
        && actual_len != expected_len
    {
        crate::error::fail!(
            Unconfirmed,
            "incomplete download of {key}: {actual_len} bytes arrived, \
             S3 declared {expected_len} (connection cut off midway)"
        );
    }
    // `FileWriter::poll_write` returns once the bytes are taken, not once they land
    // — without this, the last `write_all` above can still be in flight when this
    // returns, racing whatever reads the file next (e.g. `Cipher::open_stream`).
    dest.flush().await.with_context(|| format!("writing {dest_name}"))?;
    let is_damaged = md5.is_some_and(|(expected, digest)| !expected.is_of(digest));
    Ok(if is_damaged { Copied::Damaged } else { Copied::AsStored })
}

/// Whether the store is AWS or R2, which keep their clocks, and says so over TLS: see [`crate::store_clock`].
fn is_clock_kept(endpoint_url: Option<&str>) -> bool {
    const KEPT: [&str; 3] = [".amazonaws.com", ".amazonaws.com.cn", ".r2.cloudflarestorage.com"];
    let Some(url) = endpoint_url else { return true };
    let Some(rest) = url
        .split_at_checked(8)
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("https://"))
    else {
        return false;
    };
    let authority = rest.1.split(['/', '?', '#']).next().unwrap_or_default();
    // With a user or a port it is none of them.
    let host = authority.strip_suffix(":443").unwrap_or(authority).to_ascii_lowercase();
    !host.contains('@') && KEPT.iter().any(|kept| host.ends_with(kept))
}

struct Listed {
    key: String,
    size: i64,
    etag: Option<String>,
    last_modified: Option<DateTime>,
}

/// The objects of a page, markers included. The keys are decoded only when the response
/// says they are encoded: an endpoint that ignores the request sends them as they
/// are, `%` and `+` included.
impl Listed {
    fn stored_ms(&self) -> Option<u64> {
        u64::try_from(self.last_modified?.to_millis().ok()?).ok()
    }

    fn stored_at(&self) -> Option<StoredAt> {
        Some(StoredAt::new(self.etag.as_deref()?, self.stored_ms()?))
    }
}

fn listed_entries(page: &ListObjectsV2Output) -> Result<Vec<Listed>> {
    let encoded = page.encoding_type() == Some(&EncodingType::Url);
    page.contents()
        .iter()
        .filter_map(|object| Some((object.key()?, object)))
        .map(|(key, object)| {
            Ok(Listed {
                key: if encoded { url_decode(key)? } else { key.to_string() },
                size: object.size().unwrap_or(0),
                etag: object.e_tag().map(str::to_string),
                last_modified: object.last_modified().copied(),
            })
        })
        .collect()
}

/// Undoes S3's `encoding-type=url`, which writes a space as `+`.
fn url_decode(key: &str) -> Result<String> {
    let mut bytes = Vec::with_capacity(key.len());
    let mut rest = key.bytes();
    while let Some(byte) = rest.next() {
        bytes.push(match byte {
            b'+' => b' ',
            b'%' => {
                let digit = |b: Option<u8>| b.and_then(|b| (b as char).to_digit(16));
                match (digit(rest.next()), digit(rest.next())) {
                    (Some(high), Some(low)) => (high * 16 + low) as u8,
                    _ => return Err(bad_listed_key()),
                }
            }
            other => other,
        });
    }
    // Kept for as long as the listing, and up to three times what it needs until here.
    bytes.shrink_to_fit();
    String::from_utf8(bytes).map_err(|_| bad_listed_key())
}

fn bad_listed_key() -> anyhow::Error {
    crate::backend::permanent(anyhow::anyhow!(
        "S3 listed a key that isn't valid URL encoding (check the S3 endpoint/proxy)"
    ))
}

/// The codes a `DeleteObjects` reply gives a single key, which come with no
/// status of their own, that another attempt can get past.
fn is_transient_key_error(code: &str) -> bool {
    matches!(
        code,
        "InternalError" | "SlowDown" | "ServiceUnavailable" | "RequestTimeout" | "OperationAborted"
    )
}

/// Whether `key` can appear in XML 1.0, which is how S3 lists keys and takes
/// them for a batch delete.
fn xml_can_carry(key: &str) -> bool {
    key.chars()
        .all(|c| matches!(c, '\t' | '\n' | '\r' | ' '..='\u{fffd}' | '\u{10000}'..))
}

fn fits(key: &str) -> bool {
    key.len() <= MAX_KEY_BYTES
}

/// Whether `key` has a shape that S3 takes and servers keeping objects in files
/// may turn down.
fn is_risky_as_path(key: &str) -> bool {
    key.contains(char::is_control)
        || key
            .split('/')
            .any(|segment| matches!(segment, "" | "." | "..") || segment.len() > MAX_SEGMENT_BYTES)
}

/// Whether the failed read or write of `key` says that the store can't hold such
/// a key, so that nothing was ever written there, nor will be. The callers forget
/// the key, or stop retrying the write, so anything less clear has to be a no.
///
/// RustFS calls this `InvalidArgument`, a code others also use for credentials
/// or headers they don't like, so there the key has to look the part as well.
fn rejects_key<E: ProvideErrorMetadata>(key: &str, err: &SdkError<E, HttpResponse>) -> bool {
    match (raw_status(err), err.code()) {
        (Some(400 | 414), _) if !fits(key) => true,
        (Some(400), Some("KeyTooLongError" | "XMinioInvalidObjectName")) => true,
        (Some(400), Some("InvalidArgument")) => is_risky_as_path(key),
        _ => false,
    }
}

/// Whether a write was turned down because of how other keys lie over this one, as some MinIO
/// versions answer: others are stored below it, or it is below an object. The first comes as a
/// 409 from older versions, which would otherwise be retried for as long as those objects are
/// there, and as a 400 from newer ones, which would pass for a key the store can never take.
/// Neither is for good: deleting what is in the way lets the write land.
fn is_in_the_way<E: ProvideErrorMetadata>(err: &SdkError<E, HttpResponse>) -> bool {
    matches!(
        (raw_status(err), err.code()),
        (Some(400 | 409), Some("XMinioObjectExistsAsDirectory")) | (Some(400), Some("XMinioParentIsObject"))
    )
}

/// Checked here so that the answer doesn't depend on reaching the endpoint.
fn ensure_fits(key: &str) -> Result<()> {
    if fits(key) {
        return Ok(());
    }
    Err(crate::backend::refused(anyhow::anyhow!(
        "{key}: the key is {} bytes long, and S3 takes at most {MAX_KEY_BYTES}",
        key.len()
    )))
}

fn ensure_listable(key: &str) -> Result<()> {
    if xml_can_carry(key) {
        return Ok(());
    }
    Err(crate::backend::refused(anyhow::anyhow!(
        "{key:?}: S3 can't list a key holding a character XML 1.0 doesn't allow"
    )))
}

/// Not permanent, so that [`crate::resilience::RetryBackend`] reads it again. Nor is it
/// [`ErrorKind::Corrupt`], which would say that what is stored is.
fn damaged(key: &str) -> anyhow::Error {
    ErrorKind::Unconfirmed.tag(anyhow::anyhow!(
        "damaged download of {key}: what arrived doesn't have the checksum that the store gives for the object"
    ))
}

fn no_such_object(key: &str) -> anyhow::Error {
    ErrorKind::NotFound.tag(crate::backend::permanent(anyhow::anyhow!("{key} doesn't exist in S3")))
}

/// Classed as the local drivers class it: a caller that computed the range from a
/// size it had listed tells by this that the object has changed since.
fn past_the_end(err: anyhow::Error) -> anyhow::Error {
    ErrorKind::InvalidInput.tag(crate::backend::permanent(err))
}

/// The key doesn't exist. A missing bucket answers 404 as well, but says
/// nothing about any key: taken for this, a mistyped bucket name would read as
/// an empty database.
pub fn is_not_found<E: ProvideErrorMetadata>(err: &SdkError<E, HttpResponse>) -> bool {
    raw_status(err) == Some(404) && err.code() != Some("NoSuchBucket") && !is_unread(err)
}

/// CAS precondition failure. AWS returns 412, and 409 when conditional
/// requests overlap; several S3-compatible implementations return 409 for
/// `If-None-Match: *`, so we accept both or the CAS would look like a hard
/// error instead of a retry. A 409 also means other things
/// (`OperationAborted`, `InvalidBucketState`), and a caller that re-reads and
/// retries on a conflict would never get out of those.
pub fn is_precondition_failed<E: ProvideErrorMetadata>(err: &SdkError<E, HttpResponse>) -> bool {
    match raw_status(err) {
        Some(412) => true,
        Some(409) if is_unread(err) => false,
        Some(409) => matches!(
            err.code(),
            None | Some("ConditionalRequestConflict" | "PreconditionFailed")
        ),
        _ => false,
    }
}

/// `true` for an SdkError whose status code `crate::backend::is_permanent_status`
/// says will never be fixed by retrying -- computed here, before the error
/// is consumed into an `anyhow::Error` by `.with_context`/`.context`, since
/// the status code only exists on the original `SdkError`.
fn status_is_permanent<E: ProvideErrorMetadata>(err: &SdkError<E, HttpResponse>) -> bool {
    // Each a 400, but about how the request arrived, too slowly or damaged, not what it said.
    err.code() != Some("RequestTimeout")
        && !is_damaged_on_its_way(err)
        // Nor is it known what wasn't found.
        && !(raw_status(err) == Some(404) && is_unread(err))
        && raw_status(err).is_some_and(crate::backend::is_permanent_status)
}

/// Whether what arrived isn't what was sent, of which the store has done nothing.
fn is_damaged_on_its_way<E: ProvideErrorMetadata>(err: &SdkError<E, HttpResponse>) -> bool {
    err.code().is_some_and(|code| DAMAGED.contains(&code))
}

fn is_signed_wrong<E: ProvideErrorMetadata>(err: &SdkError<E, HttpResponse>) -> bool {
    err.code() == Some(WRONG_SIGNATURE)
}

/// [`is_signed_wrong`] of an answer, for [`twice_if`].
fn was_signed_wrong<T, E: ProvideErrorMetadata>(answer: &Result<T, SdkError<E, HttpResponse>>) -> bool {
    answer.as_ref().is_err_and(is_signed_wrong)
}

/// The answer to a request with a body, sent once more if it is refused for its signature: that is also what some stores
/// say of a body damaged on its way, and nothing was done. Only once, and the second answer stays what it is, a permanent
/// error: for a wrong credential it is the same however often it is asked, and nobody above may go on.
async fn twice_if<A, Sent: Future<Output = A>>(is_signed_wrong: impl Fn(&A) -> bool, send: impl Fn() -> Sent) -> A {
    let answer = send().await;
    if is_signed_wrong(&answer) { send().await } else { answer }
}

/// Whether the answer broke off, or was longer than [`answer_limit`] allows, before it could be told what it says.
/// The status alone doesn't tell a missing key from a missing bucket, nor a lost race from other conflicts.
fn is_unread<E>(err: &SdkError<E, HttpResponse>) -> bool {
    matches!(err, SdkError::ResponseError(_))
}

/// Tags `result`'s error as [`crate::backend::permanent`] when `permanent`
/// is `true` -- a no-op passthrough otherwise (including on `Ok`).
fn tag_if<T>(permanent: bool, result: Result<T>) -> Result<T> {
    if permanent {
        result.map_err(crate::backend::permanent)
    } else {
        result
    }
}

fn raw_status<E>(err: &SdkError<E, HttpResponse>) -> Option<u16> {
    err.raw_response().map(|r| r.status().as_u16())
}
