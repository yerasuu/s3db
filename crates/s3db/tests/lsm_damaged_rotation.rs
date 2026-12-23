//! The log a flush sets aside was synced whole before it got its `.rotating`
//! name. One that ends in the middle of a record lost acknowledged writes to
//! damage, not to a crash, and somebody has to hear about it.

use s3db::lsm::Wal;
use s3db::{Backend, Cipher, LocalBackend, LocalEngine, LocalParams, Table, TableConfig};
use std::fmt::Write as _;
use std::path::Path;
use std::sync::{Arc, Mutex};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

/// Every warning, as its fields in one line.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        write!(self.0, "{}={value:?} ", field.name()).unwrap();
    }
}

impl Subscriber for Warnings {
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
        self.0.lock().unwrap().push(line.0);
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], Default::default())
}

/// Leaves a log of five rows set aside, and returns how long it is.
async fn interrupted_flush(wal: &Path) -> u64 {
    let mut log = Wal::open(wal.to_path_buf(), cipher(), "t\0lsm-wal".into())
        .await
        .unwrap();
    for i in 0..5 {
        log.append_put(&[i], &[i]).await.unwrap();
    }
    std::fs::metadata(log.rotate().await.unwrap()).unwrap().len()
}

async fn rows_and_warnings(dir: &Path) -> (usize, Vec<String>) {
    let backend: Arc<dyn Backend> = Arc::new(LocalBackend::new(&LocalParams {
        bucket: dir.join("bucket").to_string_lossy().into_owned(),
        engine: LocalEngine::Redb,
    }));
    let warnings = Warnings::default();
    let _guard = tracing::subscriber::set_default(warnings.clone());
    let table = Table::open(TableConfig::new(backend, cipher(), "t", dir.join("t.wal")))
        .await
        .unwrap();
    let rows = table.scan(None, None).await.unwrap().len();
    let warnings = warnings.0.lock().unwrap().clone();
    (rows, warnings)
}

#[tokio::test]
async fn a_damaged_end_of_a_log_set_aside_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("t.wal");
    let len = interrupted_flush(&wal).await;
    let rotating = dir.path().join("t.wal.rotating");
    let kept = len * 2 / 5 - 3; // the first record and part of the second
    let file = std::fs::OpenOptions::new().write(true).open(&rotating).unwrap();
    file.set_len(kept).unwrap();

    let (rows, warnings) = rows_and_warnings(dir.path()).await;
    assert_eq!(rows, 1);
    let dropped = format!("dropped_bytes={}", kept - len / 5);
    assert!(
        warnings
            .iter()
            .any(|line| line.contains("t.wal.rotating") && line.contains(&dropped)),
        "{warnings:?}"
    );
}

#[tokio::test]
async fn a_whole_log_set_aside_is_recovered_without_a_warning() {
    let dir = tempfile::tempdir().unwrap();
    interrupted_flush(&dir.path().join("t.wal")).await;
    assert_eq!(rows_and_warnings(dir.path()).await, (5, Vec::new()));
}
