//! Tells the time an upload takes to be sent from the wait for its answer,
//! which the SDK's timeouts measure as one.

use super::{MIN_UPLOAD_BYTES_PER_SEC, RESPONSE_TIMEOUT};
use aws_sdk_s3::config::ConfigBag;
use aws_sdk_s3::primitives::SdkBody;
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::interceptors::context::{
    BeforeTransmitInterceptorContextMut, FinalizerInterceptorContextRef,
};
use aws_smithy_runtime_api::client::interceptors::{Intercept, dyn_dispatch_hint};
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::sync::watch;

/// How much of a body can still be on this machine once its last byte has been
/// handed to the connection: Linux lets a socket's send buffer grow to 4 MiB,
/// and the HTTP client holds some 400 KiB more. Over a slow link that takes
/// minutes to leave, with nothing here to tell that it is moving.
const MAX_BUFFERED_BYTES: u64 = 5 << 20;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Phase {
    Sending,
    /// The connection has taken the whole body.
    Sent,
    Ended,
}

#[derive(Clone, Copy, Debug)]
struct Attempt {
    number: u32,
    phase: Phase,
    /// Whether the connection has taken the whole body in this attempt or in an earlier one.
    was_sent: bool,
}

/// Follows the attempts of one upload, as an interceptor of its request.
#[derive(Clone, Debug)]
pub(super) struct Watch {
    current: Arc<watch::Sender<Attempt>>,
    limit: Duration,
}

impl Watch {
    pub(super) fn new(body_len: u64) -> Self {
        let buffered = body_len.min(MAX_BUFFERED_BYTES);
        Self {
            current: Arc::new(watch::Sender::new(Attempt {
                number: 0,
                phase: Phase::Ended,
                was_sent: false,
            })),
            limit: RESPONSE_TIMEOUT + Duration::from_secs(buffered / MIN_UPLOAD_BYTES_PER_SEC),
        }
    }

    /// How many attempts have been started.
    pub(super) fn attempts(&self) -> u32 {
        self.current.borrow().number
    }

    /// Whether an attempt has sent its whole body, so that the store may have the object.
    #[cfg(feature = "streaming")]
    pub(super) fn was_sent(&self) -> bool {
        self.current.borrow().was_sent
    }

    /// Returns once an attempt has gone unanswered for too long after sending
    /// its whole body, with the time it was given.
    pub(super) async fn unanswered(&self) -> Duration {
        let mut current = self.current.subscribe();
        loop {
            // Neither wait fails: `self` holds the sender.
            let sent = current.wait_for(|a| a.phase == Phase::Sent).await.map(|a| a.number);
            let Ok(number) = sent else { continue };
            let over = current.wait_for(|a| a.number != number || a.phase != Phase::Sent);
            if tokio::time::timeout(self.limit, over).await.is_err() {
                return self.limit;
            }
        }
    }
}

#[dyn_dispatch_hint]
impl Intercept for Watch {
    fn name(&self) -> &'static str {
        "UploadWatch"
    }

    fn modify_before_transmit(
        &self,
        context: &mut BeforeTransmitInterceptorContextMut<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let request = context.request_mut();
        // The header rather than the file's size: checksums and their framing
        // are part of what is sent.
        let left = request
            .headers()
            .get("content-length")
            .and_then(|len| len.parse::<u64>().ok());
        self.current.send_modify(|attempt| {
            attempt.number += 1;
            attempt.phase = Phase::Sending;
            // Nobody reads a body of no bytes, so there is nothing to tell by.
            attempt.was_sent |= left == Some(0);
        });
        let inner = std::mem::replace(request.body_mut(), SdkBody::taken());
        *request.body_mut() = SdkBody::from_body_1_x(WatchedBody {
            inner,
            left,
            attempt: self.attempts(),
            current: Arc::clone(&self.current),
        });
        Ok(())
    }

    fn read_after_attempt(
        &self,
        _: &FinalizerInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        self.current.send_modify(|attempt| attempt.phase = Phase::Ended);
        Ok(())
    }
}

struct WatchedBody {
    inner: SdkBody,
    /// Bytes still to be read, when the request declares its length.
    left: Option<u64>,
    attempt: u32,
    current: Arc<watch::Sender<Attempt>>,
}

impl WatchedBody {
    fn sent(&self) {
        self.current.send_if_modified(|current| {
            // The connection of an abandoned attempt can go on reading its body.
            let ours = current.number == self.attempt && current.phase == Phase::Sending;
            if ours {
                current.phase = Phase::Sent;
                current.was_sent = true;
            }
            ours
        });
    }
}

impl Body for WatchedBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let frame = ready!(Pin::new(&mut self.inner).poll_frame(cx));
        match &frame {
            Some(Ok(frame)) => {
                if let (Some(data), Some(left)) = (frame.data_ref(), self.left) {
                    self.left = Some(left.saturating_sub(data.len() as u64));
                }
                // hyper doesn't ask for more once it has the declared length,
                // so the `None` below may never be seen.
                if self.left == Some(0) || frame.is_trailers() {
                    self.sent();
                }
            }
            Some(Err(_)) => {}
            None => self.sent(),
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
