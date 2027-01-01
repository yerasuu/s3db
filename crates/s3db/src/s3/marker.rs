//! What stands for a deleted object on an endpoint without conditional deletes.
//!
//! There a plain `DELETE` can take a version nobody has looked at, while `PutObject`
//! does honour `If-Match`. So the version read is replaced instead, by a body that this
//! driver takes for no object at all, everywhere.
//!
//! One is also left on any endpoint when a key is deleted while a creation of it may still land, see
//! [`super::unanswered`]: it keeps the key taken.
//!
//! # What takes them away again
//!
//! Where there is no conditional delete, only something created over it, a delete of its key or the removal of all
//! there is under a prefix. No other plain delete is ever sent for one: however late it lands, it would take whatever
//! was created by then.
//!
//! Where there is, the listings that come across an old one do it, in two steps. All markers have the same body, and so
//! mostly the same etag: a delete on condition of that one could take a marker that was left a moment ago, for a
//! creation that is still on its way. So an old marker is first replaced by a [closing](CLOSING) one, which has an etag
//! of its own, and that is deleted once it is old too. Old is what no request from before it can land after, see
//! [`MAY_STILL_LAND`].
//!
//! Whoever needs the key taken and finds a marker there, of either kind, stores a new one over it: that is as old as
//! what it is needed for, and a delete of the one before does nothing if that was closing.

use super::{
    Listed, REMOVAL_TIMEOUT, Removal, S3Backend, Verdict, content_md5, is_not_found, status_is_permanent, tag_if,
};
use crate::backend::{Backend, Cas, delete_marking};
use crate::landing::MAY_STILL_LAND;
use anyhow::{Context, Result};
use aws_sdk_s3::config::ConfigBag;
use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::interceptors::context::BeforeDeserializationInterceptorContextRef;
use aws_smithy_runtime_api::client::interceptors::{Intercept, dyn_dispatch_hint};
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use std::sync::{Arc, OnceLock};

/// Shorter than anything sealed can be, so that a listing already tells almost every other
/// object apart by its size.
pub(super) const BODY: &[u8] = b"s3db deleted object\n";

/// What a closing marker begins with. Random bytes follow, which make it as long as [`BODY`], so that telling it from
/// other objects costs no more. Releases before 0.9 take it for an object.
const CLOSING: &[u8] = b"s3db gone\n";

/// The etag of [`BODY`] wherever it is the MD5 of the body, as on S3 without KMS, R2 and
/// MinIO: it saves a request for each marker listed. Elsewhere the body is read.
const ETAG: &str = "f6b911fa0dc14f103fcf3414121ac5ea";

/// Bodies read at once to find out about the objects of a page.
const CONCURRENT_LOOKS: usize = 16;

/// How often a key that others are writing is looked at again to leave a marker there.
pub(super) const MAX_MARKS: usize = 5;

/// How many markers one page of a listing sees to, for the caller not to wait for thousands of them.
const MAX_TIDIED: usize = 32;

/// One that is there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Marker {
    pub(super) etag: String,
    /// Whether it is to be deleted next.
    pub(super) is_closing: bool,
}

/// What a key has.
pub(super) enum Version {
    Absent,
    Marker(Marker),
    /// With its etag, if the endpoint told.
    Object(Option<String>),
}

pub(super) fn has_size(size: Option<i64>) -> bool {
    size.and_then(|size| usize::try_from(size).ok()) == Some(BODY.len())
}

fn has_etag(etag: Option<&str>) -> bool {
    etag.is_some_and(|etag| etag.trim_matches('"') == ETAG)
}

/// Whether an object that holds `body` is a marker, of either kind.
pub(super) fn is_marker(body: &[u8]) -> bool {
    body == BODY || is_closing(body)
}

fn is_closing(body: &[u8]) -> bool {
    body.len() == BODY.len() && body.starts_with(CLOSING)
}

fn closing_body() -> Result<Bytes> {
    let mut body = [0u8; BODY.len()];
    let (start, id) = body.split_at_mut(CLOSING.len());
    start.copy_from_slice(CLOSING);
    getrandom::fill(id).context("generating the id of a marker")?;
    Ok(Bytes::copy_from_slice(&body))
}

/// When the store answered, by its own clock, as an interceptor of the request. This machine's may be wrong, and what an
/// object says of its age is by the store's.
#[derive(Clone, Debug, Default)]
pub(super) struct AnsweredAt(Arc<OnceLock<DateTime>>);

impl AnsweredAt {
    pub(super) fn get(&self) -> Option<DateTime> {
        self.0.get().copied()
    }
}

#[dyn_dispatch_hint]
impl Intercept for AnsweredAt {
    fn name(&self) -> &'static str {
        "AnsweredAt"
    }

    fn read_before_deserialization(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let date = context.response().headers().get("date");
        if let Some(at) = date.and_then(|date| DateTime::from_str(date, DateTimeFormat::HttpDate).ok()) {
            // If the SDK repeats the request the first one stays, which makes objects younger.
            let _ = self.0.set(at);
        }
        Ok(())
    }
}

/// What a page of a listing has.
#[derive(Default)]
pub(super) struct Seen {
    /// The keys and sizes of the objects.
    pub(super) entries: Vec<(String, u64)>,
    /// The markers that nothing sent before them can land after any more.
    old_markers: Vec<(String, Marker)>,
}

/// Whether what was stored at `since` is so old, `now`, that no request from before it can still land.
fn is_old(since: Option<DateTime>, now: Option<DateTime>) -> bool {
    let (Some(since), Some(now)) = (since, now) else {
        return false;
    };
    // Whole seconds, as `Date` has no more: up to one less than it was, and the limit has a minute to spare.
    let age = now.secs().saturating_sub(since.secs());
    u64::try_from(age).is_ok_and(|age| age > MAY_STILL_LAND.as_secs())
}

impl S3Backend {
    /// The etag of the marker at `key`, if that is what is there.
    pub(super) async fn marker_at(&self, key: &str) -> Result<Option<String>> {
        Ok(match self.version_at(key).await? {
            Version::Marker(marker) => Some(marker.etag),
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
            return Ok(etag.map_or(Version::Absent, |etag| {
                Version::Marker(Marker {
                    etag,
                    is_closing: false,
                })
            }));
        }
        // Something larger, if it has been written meanwhile, is no marker, however much there is of it.
        let (body, etag) = self.read(key, BODY.len() as u64).await?;
        Ok(match (etag, body) {
            (None, _) => Version::Absent,
            (Some(etag), Some(body)) if is_marker(&body) => Version::Marker(Marker {
                etag,
                is_closing: is_closing(&body),
            }),
            (Some(etag), _) => Version::Object(Some(etag)),
        })
    }

    /// Tells the markers of a page, which the store sent at `now`, from the rest.
    pub(super) async fn look_over(&self, listed: Vec<Listed>, now: Option<DateTime>) -> Result<Seen> {
        // The age of a marker is by that clock, and if it has been set since, it looks older than it is.
        let now = now.filter(|_| !self.clock.is_store_doubted());
        let looks = listed.into_iter().map(|listed| async move {
            let found = match has_size(Some(listed.size)) {
                false => None,
                true if has_etag(listed.etag.as_deref()) => listed.etag.clone().map(|etag| Marker {
                    etag,
                    is_closing: false,
                }),
                true => match self.version_at(&listed.key).await? {
                    Version::Marker(marker) => Some(marker),
                    Version::Absent | Version::Object(_) => None,
                },
            };
            // The age is of what was listed, which may not be what is there now.
            let is_same = |marker: &Marker| {
                let listed = listed.etag.as_deref().map(|etag| etag.trim_matches('"'));
                listed == Some(marker.etag.trim_matches('"'))
            };
            let is_old = found.as_ref().is_some_and(is_same) && is_old(listed.last_modified, now);
            anyhow::Ok((listed.key, listed.size.max(0) as u64, found, is_old))
        });
        let mut looks = futures::stream::iter(looks).buffered(CONCURRENT_LOOKS);
        let mut seen = Seen::default();
        while let Some((key, size, found, is_old)) = looks.try_next().await? {
            match found {
                None => seen.entries.push((key, size)),
                Some(marker) if is_old => seen.old_markers.push((key, marker)),
                Some(_) => {}
            }
        }
        Ok(seen)
    }

    /// Goes on taking away the old markers that a listing has `seen`, see the [module](self), but only with what the
    /// endpoint is known to honour by now: whoever only lists sends no writes, and may not be allowed to.
    ///
    /// Best-effort, as the listing is whole with them there.
    pub(super) async fn tidy_markers(&self, seen: &mut Seen) {
        let old = std::mem::take(&mut seen.old_markers);
        if old.is_empty() || !matches!(self.conditional_delete.known(), Some(Verdict::Honours)) {
            return;
        }
        let steps: Vec<_> = old
            .into_iter()
            .filter(|(_, marker)| marker.is_closing || self.conditional_put.is_known_to_honour())
            // This driver may know of a request that a marker left before it is needed for.
            .filter(|(key, _)| matches!(self.unanswered.removal(key), Ok(Removal::Any)))
            .take(MAX_TIDIED)
            .map(|(key, marker)| async move {
                let step = match marker.is_closing {
                    true => self.send_delete_if(&key, &marker.etag).await,
                    false => match closing_body() {
                        Ok(body) => self.put_marker_body(&key, body, Some(&marker.etag)).await,
                        Err(error) => Err(error),
                    },
                };
                if let Err(error) = step {
                    tracing::debug!(target: "s3db::s3", key = %crate::redact::key(&key), cause = %crate::redact::cause(error.as_ref()), "couldn't take away what is left of a deleted object");
                }
            })
            .collect();
        let all = futures::stream::iter(steps).for_each_concurrent(CONCURRENT_LOOKS, |step| step);
        // One cut short does no harm, whether it lands or not.
        let _ = tokio::time::timeout(REMOVAL_TIMEOUT, all).await;
    }

    /// Deletes the old markers that a listing has `seen`, for a removal of all that is under its prefix. `true` if there
    /// may be more to list for it: where [`Backend::hides_nested_keys`], a marker hides what is below its key, and that
    /// has to go too. Those of `tried` were deleted already, and an endpoint that lists them again would have this go on
    /// for ever.
    ///
    /// A plain delete is as right for them as for the objects there: whoever writes under the prefix meanwhile can lose
    /// that write anyway.
    pub(super) async fn delete_markers(&self, seen: &mut Seen, tried: &mut Vec<String>) -> Result<bool> {
        let old = std::mem::take(&mut seen.old_markers).into_iter().map(|(key, _)| key);
        let is_needed = |key: &String| matches!(self.unanswered.removal(key), Ok(Removal::LeavingMarker));
        let keys: Vec<String> = old.filter(|key| !tried.contains(key) && !is_needed(key)).collect();
        if keys.is_empty() {
            return Ok(false);
        }
        self.delete_many(&keys).await?.ensure_complete()?;
        *tried = keys;
        Ok(true)
    }

    /// For a removal of all that is under `prefix`, whose listing shows nothing.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Refused`] if that is because of a marker at the directory where it begins, which
    /// [`Self::delete_markers`] never sees: it isn't under the prefix.
    pub(super) async fn ensure_not_hidden(&self, prefix: &str) -> Result<()> {
        let Some((directory, _)) = prefix.rsplit_once('/') else {
            return Ok(());
        };
        let may_hide = !matches!(self.conditional_delete.known(), Some(Verdict::Honours))
            && self.hides_nested_keys.get() != Some(&false);
        if directory.is_empty() || !may_hide || self.marker_at(directory).await?.is_none() {
            return Ok(());
        }
        if self.hides_nested_keys().await? {
            return Err(crate::nesting::left_out(
                "the removal of a prefix",
                &format!("{directory}/"),
            ));
        }
        Ok(())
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
                // Again, or it would be older than what it is needed for.
                Version::Marker(marker) => Some(marker.etag),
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
            (Removal::LeavingMarker, _) => {
                self.ensure_conditional_put().await?;
                self.put_marker(key, marker).await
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
        let is_noticing = crate::backend::is_noticing_creations();
        if is_noticing || crate::backend::is_before_removing() {
            // Or everything under the prefix would be taken for removed.
            self.ensure_plain_bucket().await?;
            self.unanswered.look().await;
        }
        if is_noticing {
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
                    self.keep_taken(&key).await?;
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

    /// [`Self::keep_absent`] for a key that may have anything: an object is left there.
    async fn keep_taken(&self, key: &str) -> Result<()> {
        for _ in 0..MAX_MARKS {
            if self.keep_absent(key, None).await? {
                return Ok(());
            }
            match self.version_at(key).await? {
                Version::Absent => {}
                Version::Marker(marker) => {
                    if self.keep_absent(key, Some(&marker.etag)).await? {
                        return Ok(());
                    }
                }
                Version::Object(_) => return Ok(()),
            }
        }
        crate::error::fail!(Unconfirmed, "{key} wasn't deleted: others kept writing it")
    }

    /// Needs no note if it gets no answer: landing late, it only takes the place of the version that was to be deleted,
    /// or of nothing.
    async fn put_marker(&self, key: &str, expected_etag: Option<&str>) -> Result<Cas> {
        self.put_marker_body(key, Bytes::from_static(BODY), expected_etag).await
    }

    async fn put_marker_body(&self, key: &str, body: Bytes, expected_etag: Option<&str>) -> Result<Cas> {
        let md5 = match self.uses_md5 {
            true => Some(content_md5::of_bytes(&body).await?),
            false => None,
        };
        self.send_put(key, body, md5.as_deref(), expected_etag, None).await
    }
}
