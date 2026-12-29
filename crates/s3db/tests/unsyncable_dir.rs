//! `/proc` refuses to sync its directories, as an SMB share does, and has links to others. A
//! bucket or queue below one works, but nobody can say that its name is there to stay.
//!
//! Alone in its binary: the warning comes from a thread that only a global subscriber hears.
#![cfg(target_os = "linux")]
#![allow(deprecated)]

use s3db::{Backend, Cas, LocalBackend, LocalEngine, LocalParams};
use std::fmt::Write as _;
use std::os::fd::AsRawFd;
use std::sync::Mutex;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

static WARNINGS: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct Capture;

struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        write!(self.0, "{}={value:?} ", field.name()).unwrap();
    }
}

impl Subscriber for Capture {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= Level::WARN
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut line = Line(String::new());
        event.record(&mut line);
        WARNINGS.lock().unwrap().push(line.0);
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

fn unsyncable_warnings() -> usize {
    let warnings = std::mem::take(&mut *WARNINGS.lock().unwrap());
    let about_it = |line: &&String| line.contains("refuses to sync a directory");
    warnings.iter().filter(about_it).count()
}

#[tokio::test]
async fn a_file_system_that_syncs_no_directory_is_warned_about() {
    tracing::subscriber::set_global_default(Capture).unwrap();
    for engine in [LocalEngine::Files, LocalEngine::Redb] {
        let bucket = tempfile::tempdir().unwrap();
        let handle = std::fs::File::open(bucket.path()).unwrap();
        let through_proc = format!("/proc/self/fd/{}", handle.as_raw_fd());
        for (root, warned) in [
            (through_proc, true),
            (bucket.path().to_string_lossy().into_owned(), false),
        ] {
            let key = format!("k-{warned}");
            let db = LocalBackend::new(&LocalParams::new(root, engine));
            assert_eq!(db.put_cas(&key, b"v".to_vec(), None).await.unwrap(), Cas::Ok);
            // `redb` gives up the file for the next one to open.
            drop(db);
            assert_eq!(unsyncable_warnings() > 0, warned, "{engine:?}");
        }
    }
}
