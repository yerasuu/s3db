//! An acknowledged write to an LSM `Table` stays readable and survives a
//! restart, whatever happens to the WAL append or the flush around it.

mod forged_log;

use anyhow::Result;
use s3db::lsm::tick;
use s3db::{
    Acknowledge, Backend, Cas, Cipher, ColumnDef, DeleteOutcome, ErrorKind, LocalBackend, LocalEngine, LocalParams,
    LsmMaintenanceConfig, Schema, SecondaryLsmIndex, Table, TableConfig, Value, ValueKind, WriterAccess, get_json,
    put_json,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

/// Derived once, to keep that out of what a test measures.
fn cipher() -> Cipher {
    static CIPHER: LazyLock<Cipher> =
        LazyLock::new(|| Cipher::derive("lsm durability passphrase", &[5u8; 16]).unwrap());
    CIPHER.clone()
}

#[allow(deprecated)]
fn bucket(dir: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        dir.join("bucket").to_string_lossy().into_owned(),
        LocalEngine::Files,
    )))
}

/// Longest key a `put` takes.
const KEY_LIMIT: usize = 4 * 1024;

fn wal_path(dir: &Path) -> PathBuf {
    dir.join("t.wal")
}

fn config(backend: Arc<dyn Backend>, dir: &Path) -> TableConfig {
    TableConfig::new(backend, cipher(), "t", wal_path(dir))
}

async fn open(dir: &Path) -> Table {
    Table::open(
        config(bucket(dir), dir),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap()
}

/// Holds chosen requests at the bucket until the test lets them go.
#[derive(Debug)]
struct Gated {
    inner: Arc<dyn Backend>,
    /// Writes to keys containing this wait before reaching the bucket.
    held_write: &'static str,
    /// The next manifest read waits with its answer already in hand.
    hold_next_manifest_read: AtomicBool,
    arrived: Semaphore,
    let_go: Semaphore,
}

impl Gated {
    fn new(dir: &Path, held_write: &'static str) -> Arc<Self> {
        Arc::new(Gated {
            inner: bucket(dir),
            held_write,
            hold_next_manifest_read: AtomicBool::new(false),
            arrived: Semaphore::new(0),
            let_go: Semaphore::new(0),
        })
    }

    async fn hold(&self) {
        self.arrived.add_permits(1);
        self.let_go.acquire().await.unwrap().forget();
    }

    async fn arrival(&self) {
        self.arrived.acquire().await.unwrap().forget();
    }

    /// Opening a table writes its manifest, which isn't one of the writes to hold.
    async fn open(&self, config: TableConfig) -> Table {
        let held = usize::from(self.held_write == "MANIFEST");
        self.let_go.add_permits(held);
        let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .unwrap();
        for _ in 0..held {
            self.arrival().await;
        }
        table
    }
}

#[async_trait::async_trait]
impl Backend for Gated {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        let answer = self.inner.get(key).await;
        if key.contains("MANIFEST") && self.hold_next_manifest_read.swap(false, Ordering::SeqCst) {
            self.hold().await;
        }
        answer
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if key.contains(self.held_write) {
            self.hold().await;
        }
        self.inner.put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }

    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, etag).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.inner.put_stream(key, source).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

/// Puts `key`, and returns the log as it was right before that write was
/// acknowledged, when it is all there and not counted yet. Also where it starts.
async fn put_unacknowledged(table: &Table, dir: &Path, key: &[u8], value: Vec<u8>) -> (Vec<u8>, usize) {
    let mut log = std::fs::read(wal_path(dir)).unwrap();
    let last_frame = log.len();
    table.put(key.to_vec(), value).await.unwrap();
    log.extend_from_slice(&std::fs::read(wal_path(dir)).unwrap()[last_frame..]);
    (log, last_frame)
}

/// A log holding `a` and an unacknowledged `b`, plus the offset `b`'s frame
/// starts at.
async fn log_with_two_rows(dir: &Path) -> (Vec<u8>, usize) {
    let table = open(dir).await;
    table.put(b"a".to_vec(), vec![1; 64]).await.unwrap();
    put_unacknowledged(&table, dir, b"b", vec![2; 64]).await
}

#[tokio::test]
async fn writes_after_a_torn_wal_tail_survive_the_next_open() {
    for name in ["cut short", "cut inside the length prefix", "sized but never written"] {
        let dir = tempfile::tempdir().unwrap();
        let (mut raw, second_frame) = log_with_two_rows(dir.path()).await;
        match name {
            "cut short" => raw.truncate(raw.len() - 10),
            "cut inside the length prefix" => raw.truncate(second_frame + 2),
            _ => raw[second_frame..].fill(0),
        }
        std::fs::write(wal_path(dir.path()), &raw).unwrap();

        let table = open(dir.path()).await;
        assert!(table.get(b"b").await.unwrap().is_none(), "{name}");
        table.put(b"c".to_vec(), vec![3; 64]).await.unwrap();
        table.put(b"d".to_vec(), vec![4; 64]).await.unwrap();
        drop(table);

        let table = Table::open(
            config(bucket(dir.path()), dir.path()),
            WriterAccess::SingleProcess,
            Acknowledge::InLocalLog,
        )
        .await
        .unwrap_or_else(|e| panic!("{name}: {e:#}"));
        assert_eq!(table.get(b"a").await.unwrap(), Some(vec![1; 64]), "{name}");
        assert_eq!(table.get(b"c").await.unwrap(), Some(vec![3; 64]), "{name}");
        assert_eq!(table.get(b"d").await.unwrap(), Some(vec![4; 64]), "{name}");
    }
}

#[tokio::test]
async fn a_damaged_length_before_acknowledged_rows_is_refused_and_the_log_left_alone() {
    for (name, length) in [
        ("zero", 0),
        ("over the frame ceiling", u32::MAX),
        ("past the end of the file", 1024 * 1024),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (mut raw, _) = log_with_two_rows(dir.path()).await;
        raw[..4].copy_from_slice(&u32::to_le_bytes(length));
        std::fs::write(wal_path(dir.path()), &raw).unwrap();

        let opened = Table::open(
            config(bucket(dir.path()), dir.path()),
            WriterAccess::SingleProcess,
            Acknowledge::InLocalLog,
        )
        .await;
        assert!(opened.is_err(), "{name}: opened without the row after the damage");
        assert_eq!(std::fs::read(wal_path(dir.path())).unwrap(), raw, "{name}");
    }
}

/// `a`, then an unacknowledged `b` with a value of `len`, long enough to span several
/// disk sectors, plus the offset `b`'s frame starts at.
async fn log_with_a_long_last_row(dir: &Path, len: usize) -> (Vec<u8>, usize) {
    let table = open(dir).await;
    table.put(b"a".to_vec(), vec![1; 64]).await.unwrap();
    put_unacknowledged(&table, dir, b"b", vec![2; len]).await
}

/// A power loss can persist the file's new size and only some of the pages of
/// the write that grew it, and the others read back as zeros.
#[tokio::test]
async fn a_last_write_only_partly_on_disk_does_not_keep_the_table_from_opening() {
    const SMALL: usize = 16 * 1024;
    // Looked into before it is read whole.
    const LARGE: usize = 3 * 1024 * 1024;
    let whole = |len: usize| 4 + 24 + 1 + (9 + 1 + 4 + 1 + 4 + len) + 16;
    for (name, len, missing) in [
        ("all but the length", SMALL, 4..whole(SMALL)),
        ("its end", SMALL, whole(SMALL) - 4096..whole(SMALL)),
        ("a page in the middle", SMALL, 8192..12288),
        ("all but the length", LARGE, 4..whole(LARGE)),
        // With some of it right, so that the zeros are all there is to go by.
        ("its lengths", LARGE, 4..4096),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (mut raw, last_frame) = log_with_a_long_last_row(dir.path(), len).await;
        assert_eq!(raw.len(), last_frame + whole(len));
        let missing = match name {
            // Pages are counted from the start of the file.
            "a page in the middle" => missing,
            _ => last_frame + missing.start..last_frame + missing.end,
        };
        raw[missing].fill(0);
        std::fs::write(wal_path(dir.path()), &raw).unwrap();

        let table = Table::open(
            config(bucket(dir.path()), dir.path()),
            WriterAccess::SingleProcess,
            Acknowledge::InLocalLog,
        )
        .await
        .unwrap_or_else(|e| panic!("{name}: {e:#}"));
        assert_eq!(table.get(b"b").await.unwrap(), None, "{name}");
        table.put(b"c".to_vec(), vec![3; 64]).await.unwrap();
        drop(table);
        let table = open(dir.path()).await;
        assert_eq!(table.get(b"a").await.unwrap(), Some(vec![1; 64]), "{name}");
        assert_eq!(table.get(b"c").await.unwrap(), Some(vec![3; 64]), "{name}");
    }
}

/// An interrupted write leaves whole sectors unwritten at the end of the log,
/// not wrong bytes and not a gap with other rows after it.
#[tokio::test]
async fn damage_no_interrupted_write_explains_is_refused_and_the_log_left_alone() {
    for name in ["a changed byte", "a few zeros", "zeros before another row"] {
        let dir = tempfile::tempdir().unwrap();
        let (mut raw, last_frame) = log_with_a_long_last_row(dir.path(), 16 * 1024).await;
        match name {
            "a changed byte" => raw[last_frame + 5000] ^= 1,
            "a few zeros" => raw[last_frame + 5000..last_frame + 5100].fill(0),
            _ => {
                let table = open(dir.path()).await;
                table.put(b"c".to_vec(), vec![3; 64]).await.unwrap();
                raw = std::fs::read(wal_path(dir.path())).unwrap();
                raw[8192..12288].fill(0);
            }
        }
        std::fs::write(wal_path(dir.path()), &raw).unwrap();

        let opened = Table::open(
            config(bucket(dir.path()), dir.path()),
            WriterAccess::SingleProcess,
            Acknowledge::InLocalLog,
        )
        .await;
        let error = opened.err().expect("opened without an acknowledged row");
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{name}: {error:#}");
        assert_eq!(std::fs::read(wal_path(dir.path())).unwrap(), raw, "{name}");
    }
}

/// Zeros in a row stored without encryption are its data, not a part of the
/// write that never reached the disk.
#[tokio::test]
async fn an_unencrypted_log_opened_with_a_key_is_refused_and_left_alone() {
    let zeros_inside = [vec![0; 2048], vec![1; 64]].concat();
    for (name, value) in [("zeros at its end", vec![0; 32]), ("a sector of zeros", zeros_inside)] {
        let dir = tempfile::tempdir().unwrap();
        let mut unencrypted = config(bucket(dir.path()), dir.path());
        unencrypted.cipher = Cipher::disabled();
        let table = Table::open(unencrypted, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .unwrap();
        table.put(b"a".to_vec(), value).await.unwrap();
        drop(table);
        let raw = std::fs::read(wal_path(dir.path())).unwrap();

        let opened = Table::open(
            config(bucket(dir.path()), dir.path()),
            WriterAccess::SingleProcess,
            Acknowledge::InLocalLog,
        )
        .await;
        let error = opened.err().expect("opened without an acknowledged row");
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{name}: {error:#}");
        assert_eq!(std::fs::read(wal_path(dir.path())).unwrap(), raw, "{name}");
    }
}

#[tokio::test]
async fn a_put_cancelled_halfway_does_not_corrupt_the_log_for_later_ones() {
    let dir = tempfile::tempdir().unwrap();
    let table = open(dir.path()).await;
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();

    // Several of tokio's 2 MiB write chunks, so the first poll leaves only
    // part of the frame on its way to the file.
    let big = vec![7u8; 9 * 1024 * 1024];
    let cancelled = tokio::time::timeout(Duration::ZERO, table.put(b"big".to_vec(), big)).await;
    assert!(cancelled.is_err(), "the put finished before it could be cancelled");
    table.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();
    drop(table);

    let table = open(dir.path()).await;
    assert_eq!(table.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    assert_eq!(table.get(b"b").await.unwrap(), Some(b"2".to_vec()));
}

/// The body of `a_put_the_disk_has_no_room_for_is_not_acknowledged`, which
/// runs it in a process of its own with a file size limit.
#[tokio::test]
#[ignore = "only meaningful under the file size limit its parent test sets"]
async fn put_past_the_file_size_limit() {
    let dir = PathBuf::from(std::env::var_os("S3DB_LSM_LIMITED_DIR").unwrap());
    let table = open(&dir).await;
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
    let too_big = table.put(b"big".to_vec(), vec![7u8; 256 * 1024]).await;
    assert!(too_big.is_err(), "acknowledged a row the file has no room for");
    table.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();
}

/// What runs the test `test` of this file alone: in `s3_semantics`, which mounts it, it has modules in front.
fn test_name(test: &str) -> String {
    match module_path!().split_once("::") {
        Some((_, module)) => format!("{module}::{test}"),
        None => test.to_string(),
    }
}

#[tokio::test]
async fn a_put_the_disk_has_no_room_for_is_not_acknowledged() {
    let dir = tempfile::tempdir().unwrap();
    // The limit makes the kernel cut the write short, like a full disk does.
    // SIGXFSZ has to be ignored for that to be an error and not a kill.
    // Made before the other process is there, so that where the bucket lasts as long as whoever made it, it is this one.
    let _bucket = bucket(dir.path());
    let child = std::process::Command::new("sh")
        .args(["-c", "trap '' XFSZ; ulimit -f 64; exec \"$0\" \"$@\""])
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", &test_name("put_past_the_file_size_limit"), "--ignored"])
        .env("S3DB_LSM_LIMITED_DIR", dir.path())
        .output()
        .unwrap();
    assert!(child.status.success(), "{}", String::from_utf8_lossy(&child.stdout));

    let table = open(dir.path()).await;
    assert_eq!(table.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    assert_eq!(table.get(b"b").await.unwrap(), Some(b"2".to_vec()));
    assert_eq!(table.get(b"big").await.unwrap(), None);
}

#[tokio::test]
async fn reads_during_a_flush_see_the_rows_it_is_publishing() {
    for held_write in ["/sst/", "MANIFEST"] {
        let dir = tempfile::tempdir().unwrap();
        let gate = Gated::new(dir.path(), held_write);
        let table = gate.open(config(gate.clone(), dir.path())).await;
        gate.let_go.add_permits(1);
        table.put(b"changed".to_vec(), b"old".to_vec()).await.unwrap();
        table.put(b"deleted".to_vec(), b"old".to_vec()).await.unwrap();
        table.flush().await.unwrap();
        gate.arrival().await;

        table.put(b"changed".to_vec(), b"new".to_vec()).await.unwrap();
        table.put(b"changed again".to_vec(), b"new".to_vec()).await.unwrap();
        table.delete(b"deleted".to_vec()).await.unwrap();
        let expected = vec![
            (b"changed".to_vec(), b"new".to_vec()),
            (b"changed again".to_vec(), b"newer".to_vec()),
        ];
        let reads = async {
            gate.arrival().await;
            table.put(b"changed again".to_vec(), b"newer".to_vec()).await.unwrap();
            let read = (
                table.get(b"changed").await.unwrap(),
                table.get(b"changed again").await.unwrap(),
                table.get(b"deleted").await.unwrap(),
                table.scan(None, None).await.unwrap(),
            );
            gate.let_go.add_permits(1);
            read
        };
        let (flushed, (changed, changed_again, deleted, scanned)) = tokio::join!(table.flush(), reads);
        flushed.unwrap();
        assert_eq!(changed, Some(b"new".to_vec()), "{held_write}");
        assert_eq!(changed_again, Some(b"newer".to_vec()), "{held_write}");
        assert_eq!(deleted, None, "{held_write}");
        assert_eq!(scanned, expected, "{held_write}");
        assert_eq!(table.scan(None, None).await.unwrap(), expected, "{held_write}");
    }
}

#[tokio::test]
async fn a_scan_overtaken_by_a_whole_flush_still_sees_its_rows() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Gated::new(dir.path(), "no write is held");
    let table = gate.open(config(gate.clone(), dir.path())).await;
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();

    gate.hold_next_manifest_read.store(true, Ordering::SeqCst);
    let flush = async {
        gate.arrival().await;
        table.flush().await.unwrap().unwrap();
        gate.let_go.add_permits(1);
    };
    let (scanned, ()) = tokio::join!(table.scan(None, None), flush);
    assert_eq!(scanned.unwrap(), vec![(b"a".to_vec(), b"1".to_vec())]);
}

/// Stops a flush of `table` at the write `gate` holds, by dropping it.
async fn cancel_flush(table: &Table, gate: &Gated) {
    tokio::select! {
        _ = table.flush() => panic!("the flush finished before it could be cancelled"),
        () = gate.arrival() => {}
    }
}

#[tokio::test]
async fn a_cancelled_flush_loses_nothing() {
    for held_write in ["/sst/", "MANIFEST"] {
        let dir = tempfile::tempdir().unwrap();
        let gate = Gated::new(dir.path(), held_write);
        let table = gate
            .open(config(gate.clone(), dir.path()).with_flush_threshold_bytes(1))
            .await;
        table.put(b"kept".to_vec(), b"1".to_vec()).await.unwrap();
        table.put(b"changed".to_vec(), b"old".to_vec()).await.unwrap();
        cancel_flush(&table, &gate).await;
        assert_eq!(table.get(b"kept").await.unwrap(), Some(b"1".to_vec()), "{held_write}");
        assert!(!table.is_empty().await, "{held_write}: nobody would retry the flush");
        assert!(table.should_flush().await, "{held_write}: nobody would retry the flush");

        // Twice, with a newer value in between: the second one has the first
        // one's rows to carry along.
        table.put(b"changed".to_vec(), b"new".to_vec()).await.unwrap();
        cancel_flush(&table, &gate).await;
        let expected = vec![
            (b"changed".to_vec(), b"new".to_vec()),
            (b"kept".to_vec(), b"1".to_vec()),
        ];
        assert_eq!(table.scan(None, None).await.unwrap(), expected, "{held_write}");

        // As if the process died here: its log alone has to bring them back.
        let crashed = tempfile::tempdir().unwrap();
        for file in ["t.wal", "t.wal.rotating"] {
            std::fs::copy(dir.path().join(file), crashed.path().join(file)).unwrap();
        }
        let recovered = open(crashed.path()).await;
        assert_eq!(recovered.scan(None, None).await.unwrap(), expected, "{held_write}");

        gate.let_go.add_permits(1);
        let flushed = table.flush().await.unwrap().unwrap();
        assert_eq!(flushed.row_count, 2, "{held_write}");
        assert!(table.is_empty().await, "{held_write}");
        drop(table);
        let reopened = open(dir.path()).await;
        assert!(reopened.is_empty().await, "{held_write}: the log outlived its flush");
        assert_eq!(reopened.scan(None, None).await.unwrap(), expected, "{held_write}");
    }
}

#[tokio::test]
async fn a_flush_that_cannot_rotate_the_log_loses_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let table = open(dir.path()).await;
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
    // Neither readable as a leftover log nor replaceable by a rename.
    let in_the_way = dir.path().join("t.wal.rotating");
    std::fs::create_dir(&in_the_way).unwrap();

    assert!(table.flush().await.is_err());
    assert_eq!(table.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    table.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();

    std::fs::remove_dir(&in_the_way).unwrap();
    assert_eq!(table.flush().await.unwrap().unwrap().row_count, 2);
    drop(table);
    let table = open(dir.path()).await;
    assert_eq!(table.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    assert_eq!(table.get(b"b").await.unwrap(), Some(b"2".to_vec()));
}

/// A handle that folded a leftover log back in keeps appending to the file at
/// its path, not to the one that file replaced.
#[tokio::test]
async fn writes_after_a_failed_flush_is_retried_reach_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Gated::new(dir.path(), "/sst/");
    let table = gate.open(config(gate.clone(), dir.path())).await;
    for key in [b"a", b"b", b"c"] {
        table.put(key.to_vec(), b"1".to_vec()).await.unwrap();
        cancel_flush(&table, &gate).await;
    }
    table.put(b"d".to_vec(), b"1".to_vec()).await.unwrap();
    drop(table);

    let table = open(dir.path()).await;
    assert_eq!(table.scan(None, None).await.unwrap().len(), 4);
}

/// The manifest records each SSTable's smallest and largest key, so keys at the
/// limit fill it in a few flushes instead of over a thousand.
fn longest_key(i: usize) -> Vec<u8> {
    let mut key = format!("{i:03}").into_bytes();
    key.resize(KEY_LIMIT, 0xC8); // takes two bytes in the manifest, like any above 0x7F
    key
}

#[tokio::test]
async fn a_full_manifest_is_reported_and_costs_no_row() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    let table = Table::open(
        config(backend.clone(), dir.path()),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    let mut written = 0;
    let error = loop {
        assert!(written < 20, "the manifest never filled up");
        table.put(longest_key(written), b"v".to_vec()).await.unwrap();
        written += 1;
        if let Err(error) = table.flush().await {
            break format!("{error:#}");
        }
    };
    assert!(error.contains("t/MANIFEST.json"), "{error}");
    assert!(error.contains("262144-byte"), "{error}");
    assert!(error.contains("compact"), "{error}");

    let stored = backend.list_prefix("t/sst/").await.unwrap().len();
    assert_eq!(stored, written - 1, "uploaded an SSTable nothing refers to");
    assert!(table.flush().await.is_err());
    assert_eq!(backend.list_prefix("t/sst/").await.unwrap().len(), stored);

    assert_eq!(table.scan(None, None).await.unwrap().len(), written);
    drop(table);
    let table = open(dir.path()).await;
    assert_eq!(table.scan(None, None).await.unwrap().len(), written);

    table.compact().await.unwrap();
    table.flush().await.unwrap().unwrap();
    drop(table);
    let table = open(dir.path()).await;
    assert!(table.is_empty().await);
    assert_eq!(table.scan(None, None).await.unwrap().len(), written);
}

/// The flush comes first in a tick and fails, so nothing but that failure can
/// ask for the compaction in time.
#[tokio::test]
async fn a_tick_makes_room_in_a_full_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let table = Table::open(
        config(bucket(dir.path()), dir.path()).with_flush_threshold_bytes(1),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    let no_compaction = {
        let mut built = LsmMaintenanceConfig::default();
        built.compact = false;
        built
    };
    let mut written = 0;
    loop {
        assert!(written < 20, "the manifest never filled up");
        table.put(longest_key(written), b"v".to_vec()).await.unwrap();
        written += 1;
        if tick(&table, &no_compaction).await.is_err() {
            break;
        }
    }

    let report = tick(&table, &LsmMaintenanceConfig::default()).await.unwrap();
    assert_eq!(report.compaction.unwrap().sstables_before, written - 1);
    assert_eq!(report.flushed.unwrap().row_count, 1);
    assert!(table.is_empty().await);
    assert_eq!(table.scan(None, None).await.unwrap().len(), written);
}

#[tokio::test]
async fn a_key_over_the_limit_is_refused_and_leaves_no_trace() {
    let dir = tempfile::tempdir().unwrap();
    let table = open(dir.path()).await;
    let error = table.put(vec![b'k'; KEY_LIMIT + 1], b"v".to_vec()).await.unwrap_err();
    assert!(error.to_string().contains("4097 bytes"), "{error}");
    assert!(table.is_empty().await);
    table.put(vec![b'k'; KEY_LIMIT], b"v".to_vec()).await.unwrap();
    table.flush().await.unwrap().unwrap();
    drop(table);

    let schema = Schema::new(vec![ColumnDef::new("at", ValueKind::Timestamp)]);
    let typed = TableConfig::new(bucket(dir.path()), cipher(), "typed", dir.path().join("typed.wal"));
    let typed = Table::open(
        typed.with_schema(schema),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    let row = vec![Value::Timestamp(1)];
    assert!(typed.put_typed(vec![b'k'; KEY_LIMIT + 1], row.clone()).await.is_err());
    typed.put_typed(vec![b'k'; KEY_LIMIT], row).await.unwrap();

    let index = TableConfig::new(bucket(dir.path()), cipher(), "by", dir.path().join("by.wal"));
    let index = SecondaryLsmIndex::open(index, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    // The separator between the two counts as well.
    let half = vec![b'k'; KEY_LIMIT / 2];
    assert!(index.put(&half, &half).await.is_err());
    index.put(&half, &half[1..]).await.unwrap();
}

/// What a version without the limit left in the log: `n` rows whose keys start
/// alike and are 200 KiB long, any of which is too much for the manifest.
fn log_long_keys(dir: &Path, n: u8) -> Vec<Vec<u8>> {
    let key = |i| [vec![b'k'; 200 * 1024], vec![i]].concat();
    let rows: Vec<_> = (0..n).map(|i| (key(i), vec![i])).collect();
    std::fs::write(wal_path(dir), forged_log::log_of(&cipher(), "t", &rows)).unwrap();
    rows.into_iter().map(|(key, _)| key).collect()
}

#[tokio::test]
async fn keys_over_the_limit_from_an_older_version_do_not_block_a_flush() {
    let dir = tempfile::tempdir().unwrap();
    let keys = log_long_keys(dir.path(), 3);
    let table = open(dir.path()).await;
    table.put(b"a".to_vec(), b"short".to_vec()).await.unwrap();
    let flushed = table.flush().await.unwrap().unwrap();
    assert_eq!((flushed.row_count, &flushed.max_key), (4, &keys[2]));
    assert!(table.is_empty().await);

    for (i, key) in keys.iter().enumerate() {
        assert_eq!(table.get(key).await.unwrap(), Some(vec![i as u8]));
    }
    let past_the_last = [&keys[2][..], b"z"].concat();
    assert_eq!(table.get(&past_the_last).await.unwrap(), None);
    assert_eq!(table.scan(Some(&keys[1]), None).await.unwrap().len(), 2);
    assert_eq!(table.scan(None, Some(&keys[1])).await.unwrap().len(), 2);

    table.delete(keys[2].clone()).await.unwrap();
    table.flush().await.unwrap().unwrap();
    assert_eq!(table.get(&keys[2]).await.unwrap(), None);
    assert_eq!(table.compact().await.unwrap().rows_after, 3);
    assert_eq!(table.get(&keys[1]).await.unwrap(), Some(vec![1]));
    assert_eq!(table.scan(None, None).await.unwrap().len(), 3);
}

/// An older version listed one SSTable with its keys whole. There is nothing to
/// compact it with, so the next flush has to fit in what that leaves.
#[tokio::test]
async fn a_manifest_an_older_version_filled_with_one_entry_takes_another() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    let long = [vec![b'j'; 130 * 1024], vec![b'k'; 120 * 1024]];
    let rows = long.each_ref().map(|key| (key.clone(), b"v".to_vec()));
    std::fs::write(wal_path(dir.path()), forged_log::log_of(&cipher(), "t", &rows)).unwrap();
    let table = open(dir.path()).await;
    table.flush().await.unwrap().unwrap();
    drop(table);
    std::fs::remove_file(wal_path(dir.path())).unwrap();

    // This version lists the keys shortened, and says which flush it was.
    #[derive(Default, serde::Serialize, serde::Deserialize)]
    struct OldManifest {
        sstables: Vec<OldEntry>,
    }
    #[derive(serde::Serialize, serde::Deserialize)]
    struct OldEntry {
        key: String,
        min_key: Vec<u8>,
        max_key: Vec<u8>,
        byte_len: u64,
        footer_len: u64,
        level: u32,
        flushed_at_ms: u64,
    }
    let name = "t/MANIFEST.json";
    let (mut manifest, etag) = get_json::<OldManifest>(backend.as_ref(), name, &cipher())
        .await
        .unwrap();
    manifest.sstables[0].min_key = long[0].clone();
    manifest.sstables[0].max_key = long[1].clone();
    let stored = put_json(backend.as_ref(), name, &manifest, etag.as_deref(), &cipher()).await;
    assert_eq!(stored.unwrap(), Cas::Ok);

    let table = open(dir.path()).await;
    table.put(longest_key(0), b"v".to_vec()).await.unwrap();
    table.flush().await.unwrap().unwrap();
    for key in &long {
        assert_eq!(table.get(key).await.unwrap(), Some(b"v".to_vec()));
    }
    assert_eq!(table.scan(None, None).await.unwrap().len(), 3);
}

#[tokio::test]
async fn a_table_with_no_rows_per_block_is_refused_before_it_takes_any() {
    let dir = tempfile::tempdir().unwrap();
    let opened = Table::open(
        config(bucket(dir.path()), dir.path()).with_rows_per_block(0),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await;
    let error = opened.err().expect("opened a table that can never flush");
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
    let error = error.to_string();
    assert!(error.contains("rows_per_block"), "{error}");
    assert!(!wal_path(dir.path()).exists());
}

#[tokio::test]
async fn compacting_into_empty_blocks_is_an_error_not_a_panic() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    let table = Table::open(
        config(backend.clone(), dir.path()),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    for key in [b"a", b"b"] {
        table.put(key.to_vec(), b"1".to_vec()).await.unwrap();
        table.flush().await.unwrap();
    }
    assert!(s3db::compact(backend.as_ref(), &cipher(), "t", None, 0).await.is_err());
    assert_eq!(table.scan(None, None).await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_second_handle_on_the_same_log_is_refused_until_the_first_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let first = open(dir.path()).await;
    first.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();

    // The lock is per open file, so another process gets the same answer.
    let second = Table::open(
        config(bucket(dir.path()), dir.path()),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await;
    let error = second.err().expect("two handles on one log").to_string();
    assert!(error.contains("t.wal"), "{error}");
    assert!(error.contains("already open"), "{error}");

    // Neither reading the table nor writing another one takes this log.
    Table::open_read_only(config(bucket(dir.path()), dir.path()))
        .await
        .unwrap();
    let mut other = config(bucket(dir.path()), dir.path());
    other.root = "other".to_string();
    other.wal_path = dir.path().join("other.wal");
    Table::open(other, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();

    // Refusing the second one took nothing from the first, before or after it
    // swaps its log for a new file.
    first.flush().await.unwrap().unwrap();
    first.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();
    assert!(
        Table::open(
            config(bucket(dir.path()), dir.path()),
            WriterAccess::SingleProcess,
            Acknowledge::InLocalLog
        )
        .await
        .is_err()
    );
    drop(first);
    let reopened = open(dir.path()).await;
    assert_eq!(reopened.scan(None, None).await.unwrap().len(), 2);
}

/// Write and search but not read: everything in the directory works except
/// opening it to sync it, the one part of that a test can see.
#[tokio::test]
async fn nothing_is_acknowledged_while_the_name_of_its_log_is_not_durable() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let log_dir = dir.path().join("new").join("log");
    let allow = |mode| std::fs::set_permissions(&log_dir, std::fs::Permissions::from_mode(mode)).unwrap();
    let config = || {
        let mut config = config(bucket(dir.path()), dir.path());
        config.wal_path = log_dir.join("t.wal");
        config
    };
    let table = Table::open(config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();

    allow(0o300);
    if std::fs::read_dir(&log_dir).is_ok() {
        return; // root: no permission stops it
    }
    // Twice: the second one finds the log the first one rotated away.
    for _ in 0..2 {
        assert!(table.flush().await.is_err(), "rotated without syncing");
        assert!(table.put(b"b".to_vec(), b"2".to_vec()).await.is_err(), "acknowledged");
    }
    assert_eq!(table.scan(None, None).await.unwrap().len(), 1);
    drop(table);
    assert!(
        Table::open(config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .is_err(),
        "opened without syncing"
    );

    allow(0o700);
    let table = Table::open(config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    assert_eq!(table.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    allow(0o300);
    assert!(table.flush().await.is_err());
    allow(0o700);
    table.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();
    assert_eq!(table.flush().await.unwrap().unwrap().row_count, 2);
    drop(table);
    let table = Table::open(config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    assert!(table.is_empty().await);
    assert_eq!(table.scan(None, None).await.unwrap().len(), 2);
}

/// A path with no directory in it, which there is nothing to sync by name.
/// In a process of its own because the current directory is everyone's.
#[tokio::test]
async fn a_log_in_the_current_directory_works() {
    let Some(dir) = std::env::var_os("S3DB_LSM_CURRENT_DIR").map(PathBuf::from) else {
        let dir = tempfile::tempdir().unwrap();
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &test_name("a_log_in_the_current_directory_works")])
            .env("S3DB_LSM_CURRENT_DIR", dir.path())
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert!(child.status.success(), "{}", String::from_utf8_lossy(&child.stdout));
        assert!(dir.path().join("t.wal").exists());
        return;
    };
    let gate = Gated::new(&dir, "/sst/");
    let mut config = config(gate.clone(), &dir);
    config.wal_path = PathBuf::from("t.wal");
    let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
    cancel_flush(&table, &gate).await;
    gate.let_go.add_permits(1);
    assert_eq!(table.flush().await.unwrap().unwrap().row_count, 1);
}

/// The log says when and how much this table writes, which is no other
/// account's business.
#[tokio::test]
async fn every_file_of_the_log_is_only_for_its_owner() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let mode = |name| std::fs::metadata(dir.path().join(name)).unwrap().permissions().mode() & 0o777;
    let gate = Gated::new(dir.path(), "/sst/");
    let table = gate.open(config(gate.clone(), dir.path())).await;
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
    assert_eq!(mode("t.wal"), 0o600, "as created");

    // The second time round, the rotated file is one a rotation created or
    // healed rather than the one `open` did.
    for _ in 0..2 {
        cancel_flush(&table, &gate).await;
        assert_eq!(mode("t.wal"), 0o600, "after a rotation");
        assert_eq!(mode("t.wal.rotating"), 0o600, "rotated away");
        assert_eq!(mode("t.wal.lock"), 0o600, "its lock");
        table.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();
    }
    drop(table);
    let _reopened = open(dir.path()).await;
    assert_eq!(mode("t.wal"), 0o600, "healed on open");
}

/// Telling a torn tail from damage means looking for whole frames in it, at
/// every offset. Compared with opening the same log undamaged, so that neither
/// the machine nor the build profile matters.
#[tokio::test]
async fn a_large_torn_tail_does_not_make_opening_slow() {
    let _ = cipher();
    let dir = tempfile::tempdir().unwrap();
    let table = open(dir.path()).await;
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
    let (log, _) = put_unacknowledged(&table, dir.path(), b"big", vec![7; 8 * 1024 * 1024]).await;
    drop(table);

    let start = Instant::now();
    drop(open(dir.path()).await);
    let undamaged = start.elapsed();

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(wal_path(dir.path()), &log[..log.len() - 10]).unwrap();
    let start = Instant::now();
    let table = open(dir.path()).await;
    let torn = start.elapsed();
    assert_eq!(table.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    assert_eq!(table.get(b"big").await.unwrap(), None);
    assert!(torn < undamaged * 10, "{torn:?}, against {undamaged:?} undamaged");
}

/// Rows of more than 1 MiB are only looked for where something that can follow
/// them does, which a damaged log still has.
#[tokio::test]
async fn a_large_row_after_damage_is_not_taken_for_part_of_a_torn_tail() {
    for last in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let table = open(dir.path()).await;
        table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
        table.put(b"big".to_vec(), vec![7; 2 * 1024 * 1024]).await.unwrap();
        let after_big = std::fs::read(wal_path(dir.path())).unwrap().len();
        if !last {
            table.put(b"b".to_vec(), vec![2; 64]).await.unwrap();
        }
        drop(table);
        let mut raw = std::fs::read(wal_path(dir.path())).unwrap();
        // The first frame claims to reach past the end of the file.
        raw[..4].copy_from_slice(&u32::to_le_bytes(32 * 1024 * 1024));
        if !last {
            // And the one after the large row has no usable length either.
            raw[after_big..after_big + 4].fill(0xff);
        }
        std::fs::write(wal_path(dir.path()), &raw).unwrap();

        let opened = Table::open(
            config(bucket(dir.path()), dir.path()),
            WriterAccess::SingleProcess,
            Acknowledge::InLocalLog,
        )
        .await;
        assert!(opened.is_err(), "last: {last}: opened without acknowledged rows");
        assert_eq!(std::fs::read(wal_path(dir.path())).unwrap(), raw, "last: {last}");
    }
}

/// Its rows would be acknowledged and then never leave the log.
#[tokio::test]
async fn a_root_no_flush_can_store_under_is_refused_before_it_takes_rows() {
    let dir = tempfile::tempdir().unwrap();
    let at = |root: &str| TableConfig::new(bucket(dir.path()), cipher(), root, wal_path(dir.path()));
    for root in [
        "",
        "/",
        "/abs",
        "t/",
        "a//b",
        ".",
        "a/./b",
        "..",
        "../esc",
        "a/../../esc",
    ] {
        let error = Table::open(at(root), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .err();
        let error = error.unwrap_or_else(|| panic!("opened at {root:?}"));
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
        let error = error.to_string();
        assert!(error.contains("table root"), "{root:?}: {error}");
        assert!(!wal_path(dir.path()).exists(), "{root:?}");
    }
    for root in ["t", "a/b", ".tables/t", "a..b"] {
        let table = Table::open(at(root), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .unwrap();
        table.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
        table.flush().await.unwrap().unwrap();
        drop(table);
        std::fs::remove_file(wal_path(dir.path())).unwrap();
    }
}

/// A directory whose name couldn't be synced can be gone after a power loss with every
/// record acknowledged in it, so trying again mustn't pass for having synced it.
#[tokio::test]
async fn a_log_directory_that_cant_be_synced_is_refused_every_time() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let locked = dir.path().join("locked");
    std::fs::create_dir(&locked).unwrap();
    // Takes new entries, but can't be opened to sync them.
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o300)).unwrap();
    // Root opens it all the same.
    if std::fs::File::open(&locked).is_ok() {
        return;
    }
    let wal = locked.join("a/b/t.wal");
    let mut taken = Vec::new();
    for _ in 0..2 {
        let config = TableConfig::new(bucket(dir.path()), cipher(), "t", wal.clone());
        let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog).await;
        taken.push(table.is_ok());
    }
    // Before anything can fail: the temporary directory can't be removed like this.
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(taken, [false, false], "a directory that nothing synced was taken");
}
