//! Stores again what the store says that it kept as other bytes than it was sent.

use super::content_md5::Sent;
use super::unanswered::Kind;
use super::{S3Backend, is_damaged_on_its_way, twice_if, upload, was_signed_wrong};
use anyhow::{Context, Result, bail, ensure};
use aws_sdk_s3::operation::put_object::PutObjectOutput;
use aws_sdk_s3::primitives::ByteStream;
use std::sync::Arc;

impl S3Backend {
    /// Writes `body`, of `len` bytes, over the damaged object that the store has at `key` by the answer `damaged`. The
    /// condition is the ETag of that very object, so what somebody else has stored there since stays as it is. Only for an
    /// endpoint that honours conditions.
    ///
    /// Once: a store that damages the second one too would mostly go on doing so, and each takes the whole body.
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
    ) -> Result<()> {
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
            let put = put.set_content_md5(self.uses_md5.then(|| sent.header())).body(body());
            let put = put.customize().config_override(Self::conditional_call(len));
            put.interceptor(watch.clone()).interceptor(flight.attempts()).send()
        };
        // Nobody above can go on from here, so what is damaged on its way has to be sent again here as well.
        let is_refused_as_damaged =
            |answer: &_| was_signed_wrong(answer) || answer.as_ref().is_err_and(is_damaged_on_its_way);
        let stored = tokio::select! {
            // An answer that arrives with the limit still counts.
            biased;
            answer = twice_if(is_refused_as_damaged, send) => answer.context("sending it again failed")?,
            limit = watch.unanswered() => bail!("it was sent again, and not answered in {limit:?}"),
        };
        let is_kept = self.kept_md5(&stored).is_some_and(|kept| kept.is_sent(sent));
        ensure!(is_kept, "it was sent again, with the same result");
        Ok(())
    }
}
