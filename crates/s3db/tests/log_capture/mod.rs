//! Capturing what one test logs, while the others of its binary log from their own threads.

use std::sync::Once;
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::{DefaultGuard, Interest};
use tracing::{Event, Metadata, Subscriber};

/// Takes nothing, but never says that nobody will want a callsite.
struct Undecided;

impl Subscriber for Undecided {
    fn register_callsite(&self, _: &'static Metadata<'static>) -> Interest {
        Interest::sometimes()
    }
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        false
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, _: &Event<'_>) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// [`tracing::subscriber::set_default`] that another test can't turn deaf.
///
/// `tracing` caches, per callsite and for the whole process, whether anyone wants it.
/// While only one subscriber exists, it asks the one of the thread that reaches the
/// callsite first: a test with none then answers "never" for the test that is
/// capturing. A global default that answers "sometimes" keeps every event asking the
/// subscriber of its own thread.
pub fn set_default(subscriber: impl Subscriber + Send + Sync + 'static) -> DefaultGuard {
    static GLOBAL: Once = Once::new();
    // Before the first capture, whose registration then revisits every cached answer.
    // A binary that mounts several test files has a copy of this module for each, and only the first of them gets to set
    // it. Theirs is the same, so there is nothing to do about the refusal.
    GLOBAL.call_once(|| {
        let _ = tracing::subscriber::set_global_default(Undecided);
    });
    tracing::subscriber::set_default(subscriber)
}
