//! What stands for a deleted object on an endpoint without conditional deletes.
//!
//! There a plain `DELETE` can take a version nobody has looked at, while `PutObject`
//! does honour `If-Match`. So the version read is replaced instead, by a body that this
//! driver takes for no object at all, everywhere.
//!
//! One is also left on any endpoint when a key is deleted while a creation of it may still land, see
//! [`super::unanswered`]: it keeps the key taken.
//!
//! A marker stays until something is created over it, and nobody deletes it afterwards:
//! that delete would be a plain one too, however late it lands, and take whatever was
//! created by then.

use super::{Listed, Removal, S3Backend, content_md5, is_not_found, status_is_permanent, tag_if};
use crate::backend::{Backend, Cas, delete_marking};
use anyhow::{Context, Result};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};

/// Shorter than anything sealed can be, so that a listing already tells almost every other
/// object apart by its size.
pub(super) const BODY: &[u8] = b"s3db deleted object\n";

/// The etag of [`BODY`] wherever it is the MD5 of the body, as on S3 without KMS, R2 and
/// MinIO: it saves a request for each marker listed. Elsewhere the body is read.
const ETAG: &str = "f6b911fa0dc14f103fcf3414121ac5ea";

/// Bodies read at once to find out about the objects of a page.
const CONCURRENT_LOOKS: usize = 16;

/// How often a key that others are writing is looked at again to leave a marker there.
pub(super) const MAX_MARKS: usize = 5;

/// What a key has.
pub(super) enum Version {
    Absent,
    /// With its etag.
    Marker(String),
    /// With its etag, if the endpoint told.
    Object(Option<String>),
}

pub(super) fn has_size(size: Option<i64>) -> bool {
    size.and_then(|size| usize::try_from(size).ok()) == Some(BODY.len())
}

fn has_etag(etag: Option<&str>) -> bool {
    etag.is_some_and(|etag| etag.trim_matches('"') == ETAG)
}

impl S3Backend {
    /// The etag of the marker at `key`, if that is what is there.
    pub(super) async fn marker_at(&self, key: &str) -> Result<Option<String>> {
        Ok(match self.version_at(key).await? {
            Version::Marker(etag) => Some(etag),
            Version::Absent | Version::Object(_) => None,
        })
    }

    pub(super) async fn version_at(&self, key: &str) -> Result<Version> {
        let req = self.client().head_object().bucket(&self.bucket).key(key).customize();
        let head = match Self::leave_retries_above(req).send().await {
            Ok(head) => head,
            Err(err) if is_not_found(&err) => return Ok(Version::Absent),
            Err(err) => {
                let permanent = status_is_permanent(&err);
                return tag_if(
                    permanent,
                    Err(err).with_context(|| format!("couldn't check whether {key} is deleted in S3")),
                );
            }
        };
        let etag = head.e_tag().map(str::to_string);
        if !has_size(head.content_length()) {
            return Ok(Version::Object(etag));
        }
        if has_etag(etag.as_deref()) {
            return Ok(etag.map_or(Version::Absent, Version::Marker));
        }
        // Something larger, if it has been written meanwhile, is no marker, however much there is of it.
        let (body, etag) = self.read(key, BODY.len() as u64).await?;
        Ok(match etag {
            None => Version::Absent,
            Some(etag) if body.as_deref() == Some(BODY) => Version::Marker(etag),
            Some(etag) => Version::Object(Some(etag)),
        })
    }

    /// The keys and sizes of what a page has, without those of markers.
    pub(super) async fn live_entries(&self, listed: Vec<Listed>) -> Result<Vec<(String, u64)>> {
        let looks = listed.into_iter().map(|listed| async move {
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

    /// [`crate::Backend::delete_cas`] that leaves a marker behind.
    pub(super) async fn mark_deleted(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        let marked = async {
            self.ensure_conditional_put().await?;
            self.put_marker(key, Some(expected_etag)).await
        };
        marked.await.with_context(|| format!("deleting {key}"))
    }

    /// Leaves a marker at `key`, whatever is there and also if nothing is. A creation that got no answer finds the key
    /// taken by it then, however late it lands.
    ///
    /// # Errors
    ///
    /// Also if others kept writing the key.
    pub(super) async fn mark_whatever_is_there(&self, key: &str) -> Result<()> {
        self.ensure_conditional_put().await?;
        for _ in 0..MAX_MARKS {
            let stored = match self.version_at(key).await? {
                Version::Marker(_) => return Ok(()),
                Version::Absent => None,
                Version::Object(Some(etag)) => Some(etag),
                Version::Object(None) => crate::error::fail!(Unconfirmed, "S3 didn't tell the etag of {key}"),
            };
            if self.put_marker(key, stored.as_deref()).await? == Cas::Ok {
                return Ok(());
            }
        }
        crate::error::fail!(Unconfirmed, "{key} wasn't deleted: others kept writing it")
    }

    /// Sees that no creation without an answer stores a value at `key`, where a read has just found none, but perhaps the
    /// marker that `marker` is the etag of. `false` if the key has changed since. Without such a creation it does
    /// nothing.
    ///
    /// # Errors
    ///
    /// Those of [`super::Unanswered::removal`], among others.
    pub(super) async fn keep_absent(&self, key: &str, marker: Option<&str>) -> Result<bool> {
        let kept = match (self.unanswered.removal(key)?, marker) {
            (Removal::LeavingMarker, None) => {
                self.ensure_conditional_put().await?;
                self.put_marker(key, None).await
            }
            // This one waits for a marker, which has to go, and on condition: somebody may be creating the key over it.
            (Removal::LeavingNothing, Some(etag)) => delete_marking(self, key, etag).await,
            _ => return Ok(true),
        };
        Ok(kept.with_context(|| format!("keeping {key} deleted"))? == Cas::Ok)
    }

    /// See [`crate::backend::before_removing`], for a listing: [`Self::keep_absent`] for every key under `prefix` that a
    /// creation without an answer may still store a value at. Before the listing, which shows those that are there after
    /// all, and what deletes them goes by the same notes. For one of [`crate::backend::creations_ended`] it only tells of
    /// those keys.
    ///
    /// # Errors
    ///
    /// Those of [`super::Unanswered::removal`], among others.
    pub(super) async fn before_listing(&self, prefix: &str) -> Result<()> {
        if crate::backend::is_noticing_creations() {
            crate::backend::notice_creations(self.unanswered.created_under(prefix)?);
        }
        if !crate::backend::is_before_removing() {
            return Ok(());
        }
        // Gathered first: borrowed lazily, the futures leave this one's not `Send`.
        let created: Vec<_> = self
            .unanswered
            .created_under(prefix)?
            .into_iter()
            .map(|key| async move {
                if self.unanswered.removal(&key)? != Removal::LeavingNothing {
                    // Whatever has taken the key meanwhile, it is taken.
                    let _ = self.keep_absent(&key, None).await?;
                } else if self.marker_at(&key).await?.is_some() {
                    // A plain delete, as everything under the prefix gets: one on condition is refused where it leaves a
                    // marker, which is what that creation waits for.
                    self.delete(&key).await?.ensure_complete()?;
                }
                anyhow::Ok(())
            })
            .collect();
        futures::stream::iter(created)
            .buffer_unordered(CONCURRENT_LOOKS)
            .try_collect()
            .await
    }

    /// Needs no note if it gets no answer: landing late, it only takes the place of the version that was to be deleted,
    /// or of nothing.
    async fn put_marker(&self, key: &str, expected_etag: Option<&str>) -> Result<Cas> {
        let body = Bytes::from_static(BODY);
        let md5 = match self.uses_md5 {
            true => Some(content_md5::of_bytes(&body).await?),
            false => None,
        };
        self.send_put(key, body, md5.as_deref(), expected_etag, None).await
    }
}
