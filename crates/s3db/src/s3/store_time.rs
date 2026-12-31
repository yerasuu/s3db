//! Tells the time of the store, which it says in the `Date` of each answer. The output of the SDK doesn't have it.

use super::clients::Clients;
use crate::store_clock::{Readings, StoreClock};
use aws_sdk_s3::config::ConfigBag;
use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::interceptors::context::{
    BeforeDeserializationInterceptorContextRef, BeforeTransmitInterceptorContextRef,
};
use aws_smithy_runtime_api::client::interceptors::{Intercept, dyn_dispatch_hint};
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use aws_smithy_types::config_bag::{Storable, StoreReplace};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

/// Nothing is ever stored there: that there is no such object is as good an answer as any, and the shortest.
const NO_OBJECT: &str = ".conf/clock";
/// Whoever waits for it has something to write, and goes on without it.
const MAX_ASKING: Duration = Duration::from_secs(5);

/// What asks the store for its time when no answer has said it yet.
pub(super) fn clock(readings: Arc<Readings>, clients: Arc<Clients>, bucket: String) -> StoreClock {
    StoreClock::new(readings, move || {
        // A `GET`: the answer to a `HEAD` doesn't say that it was turned down for its time, and the SDK gives up.
        let request = clients.here().get_object().bucket(&bucket).key(NO_OBJECT);
        Box::pin(async move {
            // The interceptor has seen it, and without an answer the caller finds that nothing is known.
            let _ = tokio::time::timeout(MAX_ASKING, request.send()).await;
        })
    })
}

/// The clock isn't looked at in an answer that took longer, as that of a large upload: its `Date` may be as old as that.
const MAX_WAIT: Duration = Duration::from_secs(60);

/// What is noted of an attempt until its answer comes, which no longer has the request.
#[derive(Debug)]
struct Sent {
    signed: Option<SystemTime>,
    at: Instant,
}

impl Storable for Sent {
    type Storer = StoreReplace<Self>;
}

/// An interceptor for all the requests of a client.
#[derive(Debug)]
pub(super) struct StoreTime(pub(super) Arc<Readings>);

#[dyn_dispatch_hint]
impl Intercept for StoreTime {
    fn name(&self) -> &'static str {
        "StoreTime"
    }

    /// It has been signed by now.
    fn read_before_transmit(
        &self,
        context: &BeforeTransmitInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        config: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let signed = context.request().headers().get("x-amz-date").and_then(signing_time);
        let at = Instant::now();
        config.interceptor_state().store_put(Sent { signed, at });
        Ok(())
    }

    /// Before the body is read, which may take long.
    fn read_before_deserialization(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        config: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let headers = context.response().headers();
        // Any other error may be of a proxy, with a clock of its own, and so may what comes from a cache be older.
        if !matches!(context.response().status().as_u16(), 200..=299 | 404 | 412) || headers.get("age").is_some() {
            return Ok(());
        }
        let Some(sent) = config.load::<Sent>().filter(|sent| sent.at.elapsed() <= MAX_WAIT) else {
            return Ok(());
        };
        let date = headers
            .get("date")
            .and_then(|date| to_time(date, DateTimeFormat::HttpDate));
        self.0.answered(date, sent.signed);
        Ok(())
    }
}

fn to_time(text: &str, format: DateTimeFormat) -> Option<SystemTime> {
    let time = DateTime::from_str(text, format).ok()?;
    SystemTime::try_from(time).ok()
}

/// `20260102T030405Z`, which no format of the SDK reads.
fn signing_time(text: &str) -> Option<SystemTime> {
    let (date, time) = text.strip_suffix('Z')?.split_once('T')?;
    let (year, month, day) = (date.get(..4)?, date.get(4..6)?, date.get(6..)?);
    let (hour, minute, second) = (time.get(..2)?, time.get(2..4)?, time.get(4..)?);
    let usual = format!("{year}-{month}-{day}T{hour}:{minute}:{second}Z");
    to_time(&usual, DateTimeFormat::DateTime)
}
