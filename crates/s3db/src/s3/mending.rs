//! Stores again what the store says that it kept as other bytes than it was sent.

use super::content_md5::Sent;
use super::unanswered::Kind;
use super::{S3Backend, is_damaged_on_its_way, twice_if, upload, was_signed_wrong};
use anyhow::{Context, Result, bail, ensure};
#[cfg(feature = "streaming")]
use aws_sdk_s3::operation::head_object::HeadObjectOutput;
use aws_sdk_s3::operation::put_object::PutObjectOutput;
use aws_sdk_s3::primitives::ByteStream;
use std::sync::Arc;

impl S3Backend {
    /// Has [`Self::send_again`] replace an object that has other bytes than `sent` by the MD5 in its ETag.
    ///
    /// # Errors
    ///
    /// If `key` may have anything but `body`, or had it and somebody has written over it.
    pub(super) async fn mend(
        &self,
        key: &str,
        damaged: &PutObjectOutput,
        sent: &Sent,
        len: u64,
        body: impl Fn() -> ByteStream,
    ) -> Result<PutObjectOutput> {
        let stored = self.send_again(key, damaged, Some(sent), len, body).await?;
        let is_kept = self.kept_md5(&stored).is_some_and(|kept| kept.is_sent(sent));
        ensure!(is_kept, "it was sent again, with the same result");
        Ok(stored)
    }

    /// Writes `body`, of `len` bytes, over the damaged object that the store has at `key` by the answer `damaged`. The
    /// condition is the ETag of that very object, so what somebody else has stored there since stays as it is. Only for an
    /// endpoint that honours conditions. `sent` is needed where uploads carry a `Content-MD5`.
    ///
    /// Once: a store that damages the second one too would mostly go on doing so, and each takes the whole body.
    ///
    /// # Errors
    ///
    /// If it isn't known to be stored. That the store has kept it as it is remains to be checked.
    async fn send_again(
        &self,
        key: &str,
        damaged: &PutObjectOutput,
        sent: Option<&Sent>,
        len: u64,
        body: impl Fn() -> ByteStream,
    ) -> Result<PutObjectOutput> {
        let etag = damaged
            .e_tag()
            .context("the damaged object has no ETag to name it by")?;
        tracing::warn!(
            target: "s3db::s3",
            key = %crate::redact::key(key),
            size = len,
            "the store says that it stored an object, and has other bytes: it is sent again"
        );
        let flight = self
            .unanswered
            .begin(Arc::new([key.to_string()]), Kind::Replace, || true)?;
        let watch = upload::Watch::new(len);
        let send = || {
            let put = self.client().put_object().bucket(&self.bucket).key(key).if_match(etag);
            let put = put
                .set_content_md5(sent.filter(|_| self.uses_md5).map(Sent::header))
                .body(body());
            let put = put.customize().config_override(Self::conditional_call(len));
            put.interceptor(watch.clone()).interceptor(flight.attempts()).send()
        };
        // Nobody above can go on from here, so what is damaged on its way has to be sent again here as well.
        let is_refused_as_damaged =
            |answer: &_| was_signed_wrong(answer) || answer.as_ref().is_err_and(is_damaged_on_its_way);
        tokio::select! {
            // An answer that arrives with the limit still counts.
            biased;
            answer = twice_if(is_refused_as_damaged, send) => answer.context("sending it again failed"),
            limit = watch.unanswered() => bail!("it was sent again, and not answered in {limit:?}"),
        }
    }

    /// Checks that `key` has `len` bytes, after the answer `stored` to an upload of as many. `put_object` returning Ok
    /// only means that the endpoint acknowledged the request: one was seen to do so and then serve an object that is
    /// short, with a `Content-Length` to match. Otherwise a future read would silently decrypt a truncated object.
    ///
    /// If it is of another length and [can be replaced](Self::send_again), it is, with `body`. Only if it has the ETag of
    /// `stored`, or it may be what somebody else has written since. Somebody else can have that ETag too, by having stored
    /// the very bytes that were left of this upload. Replacing that is what an upload does with whatever it finds, and
    /// theirs was there before it.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Unconfirmed`] if it is of another length, and stays so or can't be replaced.
    #[cfg(feature = "streaming")]
    pub(super) async fn ensure_whole(
        &self,
        key: &str,
        stored: &PutObjectOutput,
        may_replace: bool,
        sent: Option<&Sent>,
        len: u64,
        body: impl Fn() -> ByteStream,
    ) -> Result<()> {
        let mut found = self.look_at_upload(key).await?;
        let is_whole = |found: &HeadObjectOutput| found.content_length().is_some_and(|found| found as u64 == len);
        if is_whole(&found) {
            return Ok(());
        }
        let is_this_upload = stored.e_tag().is_some() && found.e_tag() == stored.e_tag();
        let mut outcome = "it isn't sent again";
        // Without a length nothing says that it was cut.
        if may_replace && is_this_upload && found.content_length().is_some() {
            let again = self.send_again(key, stored, sent, len, body).await;
            let again = again.map_err(|error| incomplete(key, &found, len, &format!("{error:#}")))?;
            if let (Some(kept), Some(sent)) = (self.kept_md5(&again), sent)
                && !kept.is_sent(sent)
            {
                return Err(incomplete(key, &found, len, "it was sent again, and has other bytes"));
            }
            found = self.look_at_upload(key).await?;
            if is_whole(&found) {
                return Ok(());
            }
            outcome = "it was sent again, with the same result";
        }
        Err(incomplete(key, &found, len, outcome))
    }

    #[cfg(feature = "streaming")]
    async fn look_at_upload(&self, key: &str) -> Result<HeadObjectOutput> {
        let head = self.client().head_object().bucket(&self.bucket).key(key).send().await;
        head.with_context(|| format!("verifying {key} just uploaded to S3"))
    }
}

#[cfg(feature = "streaming")]
fn incomplete(key: &str, found: &HeadObjectOutput, len: u64, outcome: &str) -> anyhow::Error {
    let found = found.content_length().unwrap_or(-1);
    crate::ErrorKind::Unconfirmed.tag(anyhow::anyhow!(
        "incomplete upload of {key}: the S3 provider acknowledged the upload but the object ended up at {found} bytes, \
         {len} were uploaded (check the S3 endpoint/proxy, this isn't a local network issue): {outcome}"
    ))
}
