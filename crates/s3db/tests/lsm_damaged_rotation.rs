//! The log a flush sets aside was synced whole before it got its `.rotating`
//! name. One that ends in the middle of a record lost acknowledged writes to
//! damage, not to a crash: somebody has to hear about it, and the file has to
//! stay for them to examine.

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

/// Cuts the log set aside inside its second record, and returns what is left.
fn damage(rotating: &Path, len: u64) -> Vec<u8> {
    let file = std::fs::OpenOptions::new().write(true).open(rotating).unwrap();
    file.set_len(len * 2 / 5 - 3).unwrap();
    std::fs::read(rotating).unwrap()
}

/// Every damaged log kept in `dir`, by name.
fn kept_logs(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut kept: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap())
        .map(|entry| (entry.file_name().into_string().unwrap(), entry.path()))
        .filter(|(name, _)| name.contains(".damaged-"))
        .map(|(name, path)| (name, std::fs::read(path).unwrap()))
        .collect();
    kept.sort();
    kept
}

#[tokio::test]
async fn a_damaged_log_set_aside_is_kept_and_never_replayed_or_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("t.wal");
    let rotating = dir.path().join("t.wal.rotating");
    let mut expected = Vec::new();
    for name in ["t.wal.damaged-1", "t.wal.damaged-2"] {
        // Sealed anew each time, so no two of these files are alike.
        let _ = std::fs::remove_file(&wal);
        let len = interrupted_flush(&wal).await;
        expected.push((name.to_string(), damage(&rotating, len)));

        let (rows, warnings) = rows_and_warnings(dir.path()).await;
        assert_eq!(rows, 1);
        assert!(warnings.iter().any(|line| line.contains(name)), "{name}: {warnings:?}");
        assert!(!rotating.exists());
        assert_eq!(kept_logs(dir.path()), expected);
    }

    assert_eq!(rows_and_warnings(dir.path()).await, (1, Vec::new()));
    assert_eq!(kept_logs(dir.path()), expected);
}

/// A running table folds the log of its last failed flush by itself, and the
/// rotation that follows takes the name the damaged one had.
#[tokio::test]
async fn a_log_damaged_while_the_table_is_open_is_kept_too() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = Wal::open(dir.path().join("t.wal"), cipher(), "t\0lsm-wal".into())
        .await
        .unwrap();
    for i in 0..5 {
        log.append_put(&[i], &[i]).await.unwrap();
    }
    let rotating = log.rotate().await.unwrap();
    let len = std::fs::metadata(&rotating).unwrap().len();
    let damaged = damage(&rotating, len);
    log.append_put(b"later", b"1").await.unwrap();

    log.rotate().await.unwrap();
    assert_eq!(kept_logs(dir.path()), [("t.wal.damaged-1".to_string(), damaged)]);
    log.append_put(b"last", b"1").await.unwrap();
    drop(log);
    assert_eq!(rows_and_warnings(dir.path()).await, (3, Vec::new()));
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
    assert_eq!(kept_logs(dir.path()), []);
}
