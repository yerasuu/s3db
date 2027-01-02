//! The requests that the ballots take. None has a condition, and no object is written twice.

use super::super::{
    DELETE_BATCH_SIZE, RESPONSE_TIMEOUT, Retries, S3Backend, attempts_of, body, content_md5, is_damaged_on_its_way,
    is_not_found, listed_entries, listing, no_such_object, past_the_end, raw_status, rejects_key, status_is_permanent,
    tag_if, twice_if, was_signed_wrong,
};
use super::deciding::bare;
use super::names::Key;
use super::objects::{Content, Objects};
use crate::error::{check, fail};
use anyhow::{Context, Result};
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::{Builder, RequestChecksumCalculation};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{Delete, ObjectIdentifier};
use bytes::Bytes;
use std::collections::HashSet;
use std::fmt::Display;
use std::time::Duration;

/// As many as a page can have. Those of one key have to fit in it.
const PAGE: i32 = 1000;
/// The slowest copy that isn't taken for a hung one.
const MIN_COPY_BYTES_PER_SEC: u64 = 8 << 20;

/// What became of a `PUT` that the store may have carried out.
#[derive(Clone, Copy, PartialEq)]
#[must_use]
pub(super) enum Delivery {
    Arrived,
    /// It arrived as something else than was sent, so the store has nothing of it, and never will.
    Damaged,
}

pub(super) enum Copied {
    Done,
    /// It was replaced, and removed since. Nothing was stored.
    SourceGone,
}

/// Part of the value of a key.
pub(super) struct Range {
    pub(super) offset: u64,
    pub(super) len: u64,
}

impl S3Backend {
    /// All there is of `key`, or what fits in one page. Never more than one: only what is in the same page was there at
    /// the same time.
    pub(super) async fn list_ballots(&self, key: &Key, retries: Retries) -> Result<Objects> {
        self.list_ballots_after(key, None, retries).await
    }

    /// Those that come after the one of this name.
    pub(super) async fn list_ballots_after(
        &self,
        key: &Key,
        after: Option<String>,
        retries: Retries,
    ) -> Result<Objects> {
        let request = self.client().list_objects_v2().bucket(&self.bucket);
        let request = request
            .prefix(&key.prefix)
            .set_start_after(after.clone())
            .max_keys(PAGE);
        let shown = format!("the ballots of {key}");
        let (page, _) = self.send_listing(&shown, request, retries).await?;
        let listed = listed_entries(&page)?;
        let mut listing = listing::Listing::new(&self.bucket, &key.prefix, after.as_deref()).shown_as(&shown);
        let is_cut = listing.advance(&page, &listed)?;
        check!(
            Unconfirmed,
            !is_cut || !listed.is_empty(),
            "S3 says that there is more of {key}, and gave nothing of it"
        );
        Objects::read(key, listed, is_cut)
    }

    /// Sends it once: without an answer it may still land, and then it has to be the only one that does. One that was
    /// refused for its signature never will, so [that one goes again](twice_if).
    ///
    /// # Errors
    ///
    /// Only after a permanent one it is sure that it wasn't stored.
    pub(super) async fn put_once(&self, key: &Key, name: String, body: Bytes) -> Result<Delivery> {
        let len = body.len() as u64;
        let md5 = content_md5::of_bytes(&body).await?;
        let send = || {
            let put = self.client().put_object().bucket(&self.bucket).key(&name);
            let put = put.content_md5(md5.header()).body(ByteStream::from(body.clone()));
            let config = without_crc32(Self::conditional_call(len));
            put.customize().config_override(config).send()
        };
        let Err(err) = twice_if(was_signed_wrong, send).await else {
            return Ok(Delivery::Arrived);
        };
        if is_damaged_on_its_way(&err) {
            tracing::warn!(
                target: "s3db::s3",
                %key,
                size = len,
                "what was sent to the store arrived damaged, and it stored nothing: it is sent again"
            );
            return Ok(Delivery::Damaged);
        }
        let permanent = status_is_permanent(&err);
        let rejected = permanent && rejects_key(&name, &err);
        let err = anyhow::Error::new(err).context(format!("couldn't write {key} to S3"));
        if rejected {
            return Err(crate::backend::refused(err));
        }
        tag_if(permanent, Err(err))
    }

    /// [`Self::put_once`] of what `source` holds, without taking it into memory.
    pub(super) async fn copy_once(&self, key: &Key, source: &Content, name: String) -> Result<Copied> {
        let copy = self.client().copy_object().bucket(&self.bucket).key(name);
        let copy = copy.copy_source(url_encoded(&format!("{}/{}", self.bucket, source.name)));
        let limit = aws_sdk_s3::Config::builder()
            .retry_config(RetryConfig::disabled())
            .timeout_config(attempts_of(copy_time(source.size), 1));
        match copy.customize().config_override(limit).send().await {
            Ok(_) => Ok(Copied::Done),
            Err(err) if is_not_found(&err) => Ok(Copied::SourceGone),
            Err(err) => {
                let permanent = status_is_permanent(&err);
                let err = Err(err).with_context(|| format!("couldn't copy the last value of {key} in S3"));
                tag_if(permanent, err)
            }
        }
    }

    /// The value, and its etag. `None` if it was replaced, and removed since it was listed.
    pub(super) async fn fetch(&self, key: &Key, content: &Content, limit: u64) -> Result<Option<(Vec<u8>, String)>> {
        let too_long = || crate::backend::over_the_limit(&key.to_string(), limit, "read it by ranges");
        if content.size > limit {
            return Err(too_long());
        }
        let (body, etag) = self.read_named(&content.name, &format!("{key}"), limit).await?;
        let Some(etag) = etag else { return Ok(None) };
        let body = body.ok_or_else(too_long)?;
        check!(
            Corrupt,
            body.len() as u64 == content.size && bare(&etag) == bare(&content.etag),
            "{key}: its value isn't the one that was listed under the same name"
        );
        Ok(Some((body, etag)))
    }

    /// `None` as for [`Self::fetch`].
    pub(super) async fn fetch_range(&self, key: &Key, content: &Content, range: &Range) -> Result<Option<Vec<u8>>> {
        let Range { offset, len } = *range;
        let end = offset.checked_add(len).filter(|end| *end <= content.size);
        let Some(end) = end else {
            return Err(past_the_end(anyhow::anyhow!(
                "get_range: {len} bytes at offset {offset} are past the end of the {} bytes of {key}",
                content.size
            )));
        };
        if len == 0 {
            return Ok(Some(Vec::new()));
        }
        let asked = format!("bytes={offset}-{}", end - 1);
        let get = self.client().get_object().bucket(&self.bucket).key(&content.name);
        let got = match Self::leave_retries_above(get.range(asked).customize()).send().await {
            Ok(got) => got,
            Err(err) if is_not_found(&err) => return Ok(None),
            Err(err) => {
                let permanent = status_is_permanent(&err) && raw_status(&err) != Some(416);
                let err = Err(err).with_context(|| format!("couldn't read range of {key} from S3"));
                return tag_if(permanent, err);
            }
        };
        // One that takes no notice of `Range` sends all of it, from the beginning.
        let is_asked = match got.content_range() {
            Some(sent) => sent.starts_with(&format!("bytes {offset}-{}/", end - 1)),
            None => len == content.size,
        };
        if !is_asked {
            fail!(
                Unconfirmed,
                "get_range: S3 sent another range of {key} than the one asked for"
            );
        }
        let bytes = body::up_to(len, got.body, got.content_length)
            .await
            .with_context(|| format!("reading ranged body of {key}"))?
            .filter(|bytes| bytes.len() as u64 == len)
            .with_context(|| format!("get_range: {key} didn't return the {len} bytes requested at {offset}"))?;
        Ok(Some(bytes))
    }

    /// `Ok` only once the store has said of each of `names` that it is gone.
    pub(super) async fn remove_objects(&self, key: &impl Display, names: &[String]) -> Result<()> {
        for names in names.chunks(DELETE_BATCH_SIZE) {
            self.remove_batch(key, names).await?;
        }
        Ok(())
    }

    async fn remove_batch(&self, key: &impl Display, names: &[String]) -> Result<()> {
        let objects = names.iter().map(|name| ObjectIdentifier::builder().key(name).build());
        let objects = objects
            .collect::<Result<Vec<_>, _>>()
            .context("naming what to delete")?;
        let delete = Delete::builder()
            .set_objects(Some(objects))
            .build()
            .context("building the delete request")?;
        // One that is repeated does no harm, nor does one that lands late: nothing is stored there again.
        let send = || {
            let request = self.client().delete_objects().bucket(&self.bucket);
            request.delete(delete.clone()).send()
        };
        let answer = twice_if(was_signed_wrong, send).await;
        let answer = answer.with_context(|| format!("removing what is left of {key}"))?;
        let gone: HashSet<&str> = answer.deleted().iter().filter_map(|deleted| deleted.key()).collect();
        let left = names.iter().filter(|name| !gone.contains(name.as_str())).count();
        check!(
            Unconfirmed,
            left == 0,
            "S3 didn't confirm {left} of {} deletes",
            names.len()
        );
        Ok(())
    }
}

pub(super) fn absent(key: &Key) -> anyhow::Error {
    no_such_object(&key.to_string())
}

/// How long the store may take to copy so many bytes before it is taken for one that doesn't answer.
pub(super) fn copy_time(size: u64) -> Duration {
    RESPONSE_TIMEOUT + Duration::from_secs(size / MIN_COPY_BYTES_PER_SEC)
}

/// For `x-amz-copy-source`, which the SDK sends as it is given.
pub(super) fn url_encoded(text: &str) -> String {
    let mut encoded = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' | b'/' => {
                encoded.push(char::from(byte));
            }
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

/// For a `PutObject` with a [`content_md5`], which a store may refuse if it comes with another checksum. MEGA S4 takes no
/// notice of the CRC32 that the SDK would put in a header.
pub(super) fn without_crc32(config: Builder) -> Builder {
    config.request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
}

/// An object at a key that has one thing only, whoever writes it.
pub(super) async fn store(driver: &S3Backend, key: &str, body: &[u8]) -> Result<()> {
    let body = Bytes::copy_from_slice(body);
    let md5 = content_md5::of_bytes(&body).await?;
    let send = || {
        let put = driver.client().put_object().bucket(&driver.bucket).key(key);
        let put = put.content_md5(md5.header()).body(ByteStream::from(body.clone()));
        let config = without_crc32(aws_sdk_s3::Config::builder());
        put.customize().config_override(config).send()
    };
    let stored = twice_if(was_signed_wrong, send).await;
    stored.map(|_| ()).or_else(|err| {
        let permanent = status_is_permanent(&err);
        let err = Err(err).with_context(|| format!("couldn't write {key} to S3"));
        tag_if(permanent, err)
    })
}
