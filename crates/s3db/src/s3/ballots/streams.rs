//! Values that are never in memory whole.
//!
//! An upload takes as long as it takes, and a turn has to be short, or somebody else would have it by then. So the file
//! goes to an object of its own first, which isn't of any key, and only then is a turn taken, whose value is a copy that
//! the store makes of it. Nobody looks at that object but the call that uploaded it, and it is deleted at the end
//! whatever came of it. One that is left, by a process that died or a request that landed late, is of no use to anybody.

use super::super::{
    MAX_RETRY_ATTEMPTS, REMOVAL_TIMEOUT, S3Backend, content_md5, ensure_listable, is_not_found, open_for_one_put,
    status_is_permanent, tag_if, twice_if, upload, was_signed_wrong,
};
use super::deciding::{Expected, Goal, New, bare};
use super::names::{Key, upload_name};
use super::objects::Content;
use super::requests::without_crc32;
use super::{Ballots, MAX_LOOKS, always_replaced};
use crate::backend::{Cas, is_permanent, upload_changed};
use crate::blocking;
use crate::error::{check, fail};
use crate::resilience::full_jitter_backoff;
use anyhow::{Context, Result};
use aws_sdk_s3::operation::get_object::GetObjectOutput;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// What the wait before another attempt grows from.
const FIRST_WAIT: Duration = Duration::from_millis(500);

/// A file to be uploaded, which every attempt reads from its beginning.
struct Source<'a> {
    path: &'a Path,
    file: Arc<File>,
    len: u64,
}

impl S3Backend {
    /// # Errors
    ///
    /// An [`undecided`](crate::backend::undecided) one if it may have been written, and after any other it wasn't.
    pub(in crate::s3) async fn put_stream_by_ballots(&self, name: &str, path: &Path) -> Result<()> {
        let key = Key::new(name)?;
        ensure_listable(name)?;
        let (file, len) = open_for_one_put(name, path).await?;
        // The mark has to be there first: without it a bucket that has anything isn't one of ballots.
        self.prepare_to_write().await?;
        let mut names = Vec::new();
        let written = self
            .upload_and_copy(&key, &Source { path, file, len }, &mut names)
            .await;
        // Also after an error. An upload that got no answer may be there, and a copy that got none doesn't need it: it
        // stores all of the value or nothing.
        let removal = tokio::time::timeout(REMOVAL_TIMEOUT, self.remove_objects(&key, &names)).await;
        if let Err(error) = removal.map_err(anyhow::Error::new).flatten() {
            tracing::warn!(
                target: "s3db::s3",
                %key,
                cause = %crate::redact::cause(error.as_ref()),
                "couldn't remove what was uploaded for a key, which stays in the bucket next to its value"
            );
        }
        written
    }

    /// Each name that something may be stored under is added to `names`.
    async fn upload_and_copy(&self, key: &Key, source: &Source<'_>, names: &mut Vec<String>) -> Result<()> {
        let uploaded = self.upload(key, source, names).await?;
        let goal = Goal::Write {
            expected: Expected::Anything,
            new: New::Uploaded(uploaded),
        };
        match self.change(key, &goal).await? {
            Cas::Ok => Ok(()),
            Cas::Conflict => fail!(Other, "{key}: a write that takes whatever there is found a conflict"),
        }
    }

    /// Each attempt goes to another name, so that one which lands late changes nothing that is being copied.
    async fn upload(&self, key: &Key, source: &Source<'_>, names: &mut Vec<String>) -> Result<Content> {
        let mut attempt = 0;
        loop {
            let name = upload_name()?;
            names.push(name.clone());
            let error = match self.upload_once(key, source, name).await {
                Ok(uploaded) => return Ok(uploaded),
                Err(error) => error,
            };
            attempt += 1;
            if is_permanent(&error) || attempt == MAX_RETRY_ATTEMPTS {
                return Err(error);
            }
            tracing::debug!(target: "s3db::s3", %key, error = %error, "an upload failed");
            tokio::time::sleep(full_jitter_backoff(FIRST_WAIT, attempt - 1)).await;
        }
    }

    async fn upload_once(&self, key: &Key, source: &Source<'_>, name: String) -> Result<Content> {
        let Source { path, file, len } = source;
        // Each time, as the file may not be the same as it was. The store would refuse it then.
        let md5 = content_md5::of_file(Arc::clone(file), *len)
            .await
            .with_context(|| format!("computing the MD5 of {}", path.display()))?;
        // Set by the body, which then fails before its last part: the store never has the whole of it.
        let changed = Arc::new(AtomicBool::new(false));
        let watch = upload::Watch::new(*len);
        let send = || {
            let body = blocking::upload_body(Arc::clone(file), *len, Arc::clone(&changed), None);
            let put = self.client().put_object().bucket(&self.bucket).key(&name);
            let put = put.content_md5(md5.header()).body(body).customize();
            let put = put.config_override(without_crc32(Self::conditional_call(*len)));
            put.interceptor(watch.clone()).send()
        };
        let sent = tokio::select! {
            // An answer that arrives with the limit still counts.
            biased;
            sent = twice_if(was_signed_wrong, send) => sent,
            limit = watch.unanswered() => {
                fail!(Unconfirmed, "uploading {key} to S3: it was sent in full and not answered in {limit:?}")
            }
        };
        if let Err(error) = sent {
            if changed.load(Ordering::Relaxed) {
                return Err(upload_changed(&key.to_string(), path));
            }
            return tag_if(
                status_is_permanent(&error),
                Err(error).with_context(|| format!("uploading {key} to S3")),
            );
        }
        // A server has been seen to say that it stored what it had cut short. Once it is copied everybody would see it.
        let head = self.client().head_object().bucket(&self.bucket).key(&name).send().await;
        let head = head.with_context(|| format!("verifying what was uploaded for {key} to S3"))?;
        let stored = head.content_length().and_then(|len| u64::try_from(len).ok());
        check!(
            Unconfirmed,
            stored == Some(*len),
            "incomplete upload of {key}: the S3 provider acknowledged the upload but the object ended up at \
             {stored:?} bytes, {len} were uploaded (check the S3 endpoint/proxy, this isn't a local network issue)"
        );
        // Once it is copied only this call could tell that it has other bytes, and others may have read them by then.
        let sent = md5.etag();
        let is_garbled = head
            .e_tag()
            .is_some_and(|stored| content_md5::are_of_different_bytes(stored, &sent));
        check!(
            Unconfirmed,
            !is_garbled,
            "damaged upload of {key}: the S3 provider acknowledged it, and has other bytes than those of the file"
        );
        Ok(Content {
            name,
            size: *len,
            // And not the one that the store gives it, so that the copy is compared with the file whatever that says.
            etag: sent,
            // Nobody lists it under this name.
            stored_at: None,
        })
    }

    /// Sends the `GET` of the last value of a key. Nothing is ever stored again under the name it has, so what comes is of
    /// that version alone, also if the key has another one by the time it ends.
    pub(in crate::s3) async fn start_download_by_ballots(
        &self,
        state: &Ballots,
        name: &str,
    ) -> Result<GetObjectOutput> {
        let key = Key::new(name)?;
        self.ensure_bucket_of_ballots(state).await?;
        for _ in 0..MAX_LOOKS {
            let Some(content) = self.find(&key).await? else {
                fail!(NotFound, "{key} doesn't exist in S3");
            };
            let get = self.client().get_object().bucket(&self.bucket).key(&content.name);
            let mut object = match get.send().await {
                Ok(object) => object,
                Err(error) if is_not_found(&error) => continue,
                Err(error) => return Err(error).with_context(|| format!("couldn't read {key} from S3")),
            };
            // Without a length whoever copies it couldn't tell one that is cut short.
            let size = *object.content_length.get_or_insert(content.size.cast_signed());
            check!(
                Corrupt,
                size == content.size.cast_signed()
                    && object.e_tag().is_none_or(|etag| bare(etag) == bare(&content.etag)),
                "{key}: its value isn't the one that was listed under the same name"
            );
            return Ok(object);
        }
        Err(always_replaced(&key))
    }
}
