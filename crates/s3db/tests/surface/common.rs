//! Helpers shared by the public-surface tests.

use s3db::LocalBackend;
use s3db::config::{LocalEngine, LocalParams};
use s3db::metrics::MetricsRecorder;
use std::sync::Mutex;

/// Every test that just needs *a* working local backend uses this -- still on
/// the deprecated `Files` engine until a test has a real reason to run on
/// `Redb` instead. One `#[allow(deprecated)]` here instead of one per call.
#[allow(deprecated)]
pub fn files_backend(root: &std::path::Path) -> LocalBackend {
    LocalBackend::new(&LocalParams {
        bucket: root.to_string_lossy().to_string(),
        engine: LocalEngine::Files,
    })
}

/// In-memory recorder for asserting on what a decorator actually reported,
/// without a real metrics backend in the loop.
#[derive(Debug, Default)]
pub struct RecordingMetrics {
    pub counters: Mutex<Vec<(String, u64)>>,
    pub gauges: Mutex<Vec<(String, f64)>>,
}

impl MetricsRecorder for RecordingMetrics {
    fn counter(&self, name: &str, value: u64) {
        self.counters.lock().unwrap().push((name.to_string(), value));
    }
    fn gauge(&self, name: &str, value: f64) {
        self.gauges.lock().unwrap().push((name.to_string(), value));
    }
}

/// Wall clock in Unix milliseconds, the unit every stored timestamp uses.
pub fn now_ms() -> u64 {
    let since_epoch = std::time::UNIX_EPOCH.elapsed().expect("clock set after 1970");
    u64::try_from(since_epoch.as_millis()).expect("milliseconds fit u64 for millions of years")
}
