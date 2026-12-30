//! Limits how much of an answer the SDK takes into memory by itself.
//!
//! It reads whole whatever isn't the body of an object: listings, the result of a batch delete and the text of an
//! error, however long the endpoint makes them. The body of an object doesn't come through here: the driver reads it,
//! with a limit of its own, see [`super::body`].

use aws_sdk_s3::config::ConfigBag;
use aws_sdk_s3::primitives::SdkBody;
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::interceptors::context::BeforeDeserializationInterceptorContextMut;
use aws_smithy_runtime_api::client::interceptors::{Intercept, dyn_dispatch_hint};
use aws_smithy_runtime_api::client::orchestrator::Metadata;
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use std::pin::Pin;
use std::task::{Context, Poll, ready};

/// For an answer with up to 1000 keys, of 1024 bytes each. No byte of a key takes more than 6 in XML, as in `&quot;`,
/// which leaves 2 KiB of each for the rest.
const MAX_KEYS_BYTES: u64 = 8 * 1024 * 1024;
/// For the same answers. The SDK makes some 250 bytes of an element that takes 11 in XML, so 8 MiB of them could take
/// hundreds. A key has 14 elements at most, each with a tag at both ends, which leaves as many again for what a server
/// adds of its own. Text has no `<` in XML.
const MAX_KEYS_TAGS: u64 = 1000 * 64;
/// For the others, which are errors and next to nothing. A proxy on the way may answer with a page of its own.
const MAX_OTHER_BYTES: u64 = 1024 * 1024;

/// An interceptor for all the requests of a client.
#[derive(Debug)]
pub(super) struct AnswerLimit;

#[dyn_dispatch_hint]
impl Intercept for AnswerLimit {
    fn name(&self) -> &'static str {
        "AnswerLimit"
    }

    fn modify_before_deserialization(
        &self,
        context: &mut BeforeDeserializationInterceptorContextMut<'_>,
        _: &RuntimeComponents,
        config: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let operation = config.load::<Metadata>().map_or("", Metadata::name);
        let response = context.response_mut();
        let (bytes, tags) = match operation {
            "GetObject" if response.status().is_success() => return Ok(()),
            "ListObjectsV2" | "DeleteObjects" if response.status().is_success() => (MAX_KEYS_BYTES, MAX_KEYS_TAGS),
            // The SDK keeps two texts of an error, however many elements it has.
            _ => (MAX_OTHER_BYTES, u64::MAX),
        };
        let inner = std::mem::replace(response.body_mut(), SdkBody::taken());
        *response.body_mut() = SdkBody::from_body_1_x(LimitedBody {
            inner,
            bytes: Allowance::new(bytes, "bytes"),
            tags: Allowance::new(tags, "XML tags"),
        });
        Ok(())
    }
}

#[derive(Debug)]
struct TooLong {
    limit: u64,
    of: &'static str,
}

impl std::fmt::Display for TooLong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the answer has more than {} {}, the most that is read of one (check the S3 endpoint/proxy)",
            self.limit, self.of
        )
    }
}

impl std::error::Error for TooLong {}

/// Whether `error` is of a request whose answer was over the limit. That says nothing of whether it was carried out.
pub(super) fn is_exceeded(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |error| error.source()).any(|error| error.is::<TooLong>())
}

struct Allowance {
    limit: u64,
    of: &'static str,
    left: u64,
}

impl Allowance {
    fn new(limit: u64, of: &'static str) -> Self {
        Allowance { limit, of, left: limit }
    }

    fn take(&mut self, count: u64) -> Result<(), TooLong> {
        self.left = self.left.checked_sub(count).ok_or(self.exceeded())?;
        Ok(())
    }

    fn exceeded(&self) -> TooLong {
        TooLong {
            limit: self.limit,
            of: self.of,
        }
    }
}

struct LimitedBody {
    inner: SdkBody,
    bytes: Allowance,
    tags: Allowance,
}

impl LimitedBody {
    fn allow(&mut self, data: &[u8]) -> Result<(), TooLong> {
        self.bytes.take(data.len() as u64)?;
        self.tags.take(data.iter().filter(|byte| **byte == b'<').count() as u64)
    }
}

impl Body for LimitedBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        // What the server declares, so that nothing is read of a body known to be too long.
        if self.inner.size_hint().lower() > self.bytes.left {
            return Poll::Ready(Some(Err(self.bytes.exceeded().into())));
        }
        let frame = ready!(Pin::new(&mut self.inner).poll_frame(cx));
        if let Some(Ok(frame)) = &frame
            && let Some(data) = frame.data_ref()
            && let Err(too_long) = self.allow(data)
        {
            return Poll::Ready(Some(Err(too_long.into())));
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}
