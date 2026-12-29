//! The HTTP statuses the server answered with. The driver folds `412` and `409`
//! into one `Cas::Conflict` and retries reads by itself, so only the SDK's trace
//! of each response tells them apart and shows a throttled attempt it got past.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Mutex;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

static SEEN: Mutex<BTreeMap<u16, u64>> = Mutex::new(BTreeMap::new());

pub type Statuses = BTreeMap<u16, u64>;

struct Responses;

impl Visit for Responses {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        // Nothing else is even formatted: the request events carry the access key.
        if field.name() != "response" {
            return;
        }
        let mut text = String::new();
        let _ = write!(text, "{value:?}");
        let status = text
            .split_once("StatusCode(")
            .and_then(|(_, rest)| rest.split_once(')'))
            .and_then(|(digits, _)| digits.parse().ok());
        if let Some(status) = status {
            *SEEN.lock().unwrap().entry(status).or_default() += 1;
        }
    }
}

struct Wire;

impl Subscriber for Wire {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == "aws_smithy_runtime::client::orchestrator"
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        event.record(&mut Responses);
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

pub fn listen() {
    tracing::subscriber::set_global_default(Wire).unwrap();
}

pub fn seen() -> Statuses {
    SEEN.lock().unwrap().clone()
}

/// What arrived after `before` was taken, as `status x count`.
pub fn since(before: &Statuses) -> String {
    let parts: Vec<String> = seen()
        .into_iter()
        .filter_map(|(status, count)| {
            let new = count - before.get(&status).copied().unwrap_or(0);
            (new > 0).then(|| format!("{status}x{new}"))
        })
        .collect();
    parts.join(" ")
}
