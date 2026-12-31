//! Tells the time of the store, which it says in the `Date` of each answer. The output of the SDK doesn't have it.

use crate::store_clock;
use aws_sdk_s3::config::ConfigBag;
use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::interceptors::context::BeforeDeserializationInterceptorContextRef;
use aws_smithy_runtime_api::client::interceptors::{Intercept, dyn_dispatch_hint};
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use std::time::SystemTime;

/// An interceptor of a listing.
#[derive(Debug)]
pub(super) struct StoreTime;

#[dyn_dispatch_hint]
impl Intercept for StoreTime {
    fn name(&self) -> &'static str {
        "StoreTime"
    }

    /// Before the body is read, which may take long.
    fn read_before_deserialization(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let response = context.response();
        // An error may be of a proxy, with a clock of its own.
        if !response.status().is_success() {
            return Ok(());
        }
        let store = response
            .headers()
            .get("date")
            .and_then(|date| DateTime::from_str(date, DateTimeFormat::HttpDate).ok())
            .and_then(|date| SystemTime::try_from(date).ok());
        if let Some(store) = store {
            store_clock::notice(store);
        }
        Ok(())
    }
}
