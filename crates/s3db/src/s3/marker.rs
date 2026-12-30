//! What stands for a deleted object on an endpoint without conditional deletes.
//!
//! There a plain `DELETE` can take a version nobody has looked at, while `PutObject`
//! does honour `If-Match`. So the version read is replaced instead, by a body that this
//! driver takes for no object at all, everywhere.
//!
//! A marker stays until something is created over it, and nobody deletes it afterwards:
//! that delete would be a plain one too, however late it lands, and take whatever was
//! created by then.

use super::{S3Backend, is_not_found, listed_entries, status_is_permanent, tag_if};
use crate::backend::Backend;
use anyhow::{Context, Result};
use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Output;
use futures::{StreamExt, TryStreamExt};

/// Shorter than anything sealed can be, so that a listing already tells almost every other
/// object apart by its size.
pub(super) const BODY: &[u8] = b"s3db deleted object\n";

/// The etag of [`BODY`] wherever it is the MD5 of the body, as on S3 without KMS, R2 and
/// MinIO: it saves a request for each marker listed. Elsewhere the body is read.
const ETAG: &str = "f6b911fa0dc14f103fcf3414121ac5ea";

/// Bodies read at once to find out about the objects of a page.
const CONCURRENT_LOOKS: usize = 16;

pub(super) fn has_size(size: Option<i64>) -> bool {
    size.and_then(|size| usize::try_from(size).ok()) == Some(BODY.len())
}

fn has_etag(etag: Option<&str>) -> bool {
    etag.is_some_and(|etag| etag.trim_matches('"') == ETAG)
}

impl S3Backend {
    /// The etag of the marker at `key`, if that is what is there.
    pub(super) async fn marker_at(&self, key: &str) -> Result<Option<String>> {
        let req = self.client().head_object().bucket(&self.bucket).key(key).customize();
        let head = match Self::leave_retries_above(req).send().await {
            Ok(head) => head,
            Err(err) if is_not_found(&err) => return Ok(None),
            Err(err) => {
                let permanent = status_is_permanent(&err);
                return tag_if(
                    permanent,
                    Err(err).with_context(|| format!("couldn't check whether {key} is deleted in S3")),
                );
            }
        };
        if !has_size(head.content_length()) {
            return Ok(None);
        }
        if has_etag(head.e_tag()) {
            return Ok(head.e_tag().map(str::to_string));
        }
        // Something larger, if it has been written meanwhile, is no marker, however much there is of it.
        let (body, etag) = self.read(key, BODY.len() as u64).await?;
        Ok(etag.filter(|_| body.as_deref() == Some(BODY)))
    }

    /// The keys and sizes of a page, without those of markers.
    pub(super) async fn live_entries(&self, page: &ListObjectsV2Output) -> Result<Vec<(String, u64)>> {
        let looks = listed_entries(page)?.into_iter().map(|listed| async move {
            let deleted = has_size(Some(listed.size))
                && (has_etag(listed.etag.as_deref()) || self.marker_at(&listed.key).await?.is_some());
            anyhow::Ok((!deleted).then_some((listed.key, listed.size.max(0) as u64)))
        });
        futures::stream::iter(looks)
            .buffered(CONCURRENT_LOOKS)
            .try_filter_map(|entry| async move { Ok(entry) })
            .try_collect()
            .await
    }

    /// [`Backend::delete_cas`] that leaves a marker behind.
    pub(super) async fn mark_deleted(&self, key: &str, expected_etag: &str) -> Result<crate::backend::Cas> {
        self.put_cas(key, BODY.to_vec(), Some(expected_etag))
            .await
            .with_context(|| format!("deleting {key}"))
    }
}
