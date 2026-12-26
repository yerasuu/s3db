//! `Table::read_log` returns what a writer left in a log that no longer opens,
//! says so when some of it can't be read, and never changes it.

mod forged_log;

use anyhow::Result;
use s3db::key_rotation::{get_or_create_keyring, rotate};
use s3db::{
    Acknowledge, Backend, Cipher, ColumnDef, ErrorKind, LocalBackend, LocalEngine, LocalParams, LogContents, MemValue,
    Schema, Table, TableConfig, Value, ValueKind, WriterAccess, WriterLease,
};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], Default::default())
}

fn bucket(dir: &Path) -> Arc<dyn Backend> {
    let root = dir.join("bucket").to_string_lossy().into_owned();
    Arc::new(LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb)))
}

/// The table `t`, from the host whose log is at `dir/<host>.wal`.
fn config(bucket: &Arc<dyn Backend>, dir: &Path, host: &str) -> TableConfig {
    TableConfig::new(bucket.clone(), cipher(), "t", dir.join(format!("{host}.wal")))
}

async fn open(config: TableConfig) -> Table {
    Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap()
}

async fn put(table: &Table, key: &str, value: &str) {
    table.put(key.into(), value.into()).await.unwrap();
}

fn rows(rows: &[(&str, Option<&str>)]) -> BTreeMap<Vec<u8>, MemValue> {
    let value = |value: Option<&str>| value.map_or(MemValue::Tombstone, |value| MemValue::Put(value.into()));
    rows.iter()
        .map(|(key, v)| (key.as_bytes().to_vec(), value(*v)))
        .collect()
}

/// Every file in `dir` that is part of a log, with its bytes. Not the lock,
/// which holds nothing.
fn log_files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_type().unwrap().is_file())
        .map(|entry| (entry.file_name().into_string().unwrap(), entry.path()))
        .filter(|(name, _)| !name.ends_with(".lock"))
        .map(|(name, path)| (name, std::fs::read(path).unwrap()))
        .collect()
}

fn assert_kind(answer: Result<LogContents>, kind: ErrorKind) {
    let error = answer.expect_err("read the log");
    assert_eq!(ErrorKind::of(&error), kind, "{error:#}");
    assert!(format!("{error:#}").contains(".wal"), "{error:#}");
}

#[tokio::test]
async fn the_rows_of_a_replaced_writer_can_be_written_again() {
    for leased in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let bucket = bucket(dir.path());
        let (a, b) = (|| config(&bucket, dir.path(), "a"), || config(&bucket, dir.path(), "b"));
        let earlier = open(a()).await;
        put(&earlier, "deleted", "published").await;
        put(&earlier, "published", "v").await;
        earlier.flush().await.unwrap().unwrap();
        put(&earlier, "k", "first").await;
        put(&earlier, "k", "last").await;
        put(&earlier, "taken", "older").await;
        earlier.delete(b"deleted".to_vec()).await.unwrap();

        let access = match leased {
            true => WriterAccess::Leased(
                WriterLease::acquire(bucket.as_ref(), &cipher(), "t", "b", Duration::from_secs(60))
                    .await
                    .unwrap(),
            ),
            false => WriterAccess::SingleProcess,
        };
        let later = Table::open(b(), access, Acknowledge::InLocalLog).await.unwrap();
        put(&later, "taken", "newer").await;
        let refused = earlier.flush().await.unwrap_err();
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{refused:#}");

        assert_kind(Table::read_log(&a()).await, ErrorKind::Conflict);
        drop(earlier);
        // The failed flush had set the rows aside.
        let files = log_files(dir.path());
        assert!(files.contains_key("a.wal.rotating"), "{:?}", files.keys());

        let expected = rows(&[("deleted", None), ("k", Some("last")), ("taken", Some("older"))]);
        for _ in 0..2 {
            let log = Table::read_log(&a()).await.unwrap();
            assert_eq!((&log.rows, log.unreadable_bytes), (&expected, 0));
        }
        assert_eq!(log_files(dir.path()), files);

        // The refusal puts both files together, and says what to call.
        let refusal = Table::open(a(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .err()
            .unwrap();
        if !leased {
            assert!(format!("{refusal:#}").contains("Table::read_log"), "{refusal:#}");
        }
        let log = Table::read_log(&a()).await.unwrap();
        assert_eq!((&log.rows, log.unreadable_bytes), (&expected, 0));

        for (key, value) in log.rows {
            if later.get_unflushed(&key).await.is_some() {
                continue;
            }
            match value {
                MemValue::Put(bytes) => later.put(key, bytes).await.unwrap(),
                _ => later.delete(key).await.unwrap(),
            }
        }
        later.flush().await.unwrap().unwrap();
        let stored = Table::open_read_only(b())
            .await
            .unwrap()
            .scan(None, None)
            .await
            .unwrap();
        let expected = [("k", "last"), ("published", "v"), ("taken", "newer")];
        assert_eq!(stored, expected.map(|(k, v)| (k.into(), v.into())));
    }
}

/// Nothing the bucket's own maintenance does reaches the log.
#[tokio::test]
async fn a_refused_log_outlives_the_maintenance_of_the_table() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = bucket(dir.path());
    let earlier = open(config(&bucket, dir.path(), "a")).await;
    put(&earlier, "k", "v").await;
    let later = open(config(&bucket, dir.path(), "b")).await;
    earlier.flush().await.unwrap_err();
    drop(earlier);
    for key in ["x", "y"] {
        put(&later, key, "v").await;
        later.flush().await.unwrap().unwrap();
    }
    assert_eq!(later.compact().await.unwrap().sstables_after, 1);

    let log = Table::read_log(&config(&bucket, dir.path(), "a")).await.unwrap();
    assert_eq!(log.rows, rows(&[("k", Some("v"))]));
}

/// The log of `rows` as an older version wrote it, and where each record ends.
fn log_of(rows: &[(&str, &str)]) -> (Vec<u8>, Vec<usize>) {
    let mut log = Vec::new();
    let mut ends = Vec::new();
    for (key, value) in rows {
        log.extend(forged_log::log_of(&cipher(), "t", &[((*key).into(), (*value).into())]));
        ends.push(log.len());
    }
    (log, ends)
}

#[tokio::test]
async fn rows_a_flush_set_aside_are_older_than_the_ones_after() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(&bucket(dir.path()), dir.path(), "a");
    std::fs::write(
        dir.path().join("a.wal.rotating"),
        log_of(&[("k", "old"), ("only", "old")]).0,
    )
    .unwrap();
    // As dying between the two steps of a rotation leaves it.
    let log = Table::read_log(&config).await.unwrap();
    assert_eq!(log.rows, rows(&[("k", Some("old")), ("only", Some("old"))]));

    std::fs::write(&config.wal_path, log_of(&[("k", "new")]).0).unwrap();
    let log = Table::read_log(&config).await.unwrap();
    assert_eq!(log.rows, rows(&[("k", Some("new")), ("only", Some("old"))]));
}

#[tokio::test]
async fn a_log_cut_anywhere_says_how_much_is_unreadable() {
    let all = [("a", Some("1")), ("b", Some("2")), ("c", Some("3"))];
    let (whole, ends) = log_of(&[("a", "1"), ("b", "2"), ("c", "3")]);
    for name in ["a.wal", "a.wal.rotating"] {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&bucket(dir.path()), dir.path(), "a");
        for len in 0..=whole.len() {
            std::fs::write(dir.path().join(name), &whole[..len]).unwrap();
            let log = Table::read_log(&config).await.unwrap();
            let intact = ends.iter().filter(|end| **end <= len).count();
            let intact_len = ends[..intact].last().copied().unwrap_or(0);
            assert_eq!(log.rows, rows(&all[..intact]), "{name}, {len} bytes");
            assert_eq!(log.unreadable_bytes, (len - intact_len) as u64, "{name}, {len} bytes");
        }
        assert_eq!(
            log_files(dir.path()),
            BTreeMap::from([(name.to_string(), whole.clone())])
        );
    }
}

#[tokio::test]
async fn damage_anywhere_in_a_log_is_never_silent() {
    let (whole, ends) = log_of(&[("a", "1"), ("b", "2"), ("c", "3")]);
    let dir = tempfile::tempdir().unwrap();
    let config = config(&bucket(dir.path()), dir.path(), "a");
    for at in 0..whole.len() {
        let mut damaged = whole.clone();
        damaged[at] ^= 0xFF;
        std::fs::write(&config.wal_path, &damaged).unwrap();
        match Table::read_log(&config).await {
            // Only the last record can look like a write that was interrupted.
            Ok(log) => assert!(at >= ends[1] && log.unreadable_bytes > 0, "byte {at}: {log:?}"),
            answer => assert_kind(answer, ErrorKind::Corrupt),
        }
        assert_eq!(std::fs::read(&config.wal_path).unwrap(), damaged);
    }
}

#[tokio::test]
async fn the_log_of_another_table_or_key_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = bucket(dir.path());
    let ours = config(&bucket, dir.path(), "a");
    std::fs::write(&ours.wal_path, log_of(&[("k", "v")]).0).unwrap();
    let wal = || ours.wal_path.clone();
    let other_table = TableConfig::new(bucket.clone(), cipher(), "other", wal());
    let other_key = TableConfig::new(
        bucket.clone(),
        Cipher::from_key(&[8; 32], Default::default()),
        "t",
        wal(),
    );
    assert_kind(Table::read_log(&other_table).await, ErrorKind::Corrupt);
    assert_kind(Table::read_log(&other_key).await, ErrorKind::Corrupt);
    assert_eq!(Table::read_log(&ours).await.unwrap().rows, rows(&[("k", Some("v"))]));
}

/// It would pass for a log with nothing to recover.
#[tokio::test]
async fn a_log_that_is_not_there_is_an_error_and_creates_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = bucket(dir.path());
    assert_kind(
        Table::read_log(&config(&bucket, dir.path(), "a")).await,
        ErrorKind::NotFound,
    );
    let missing = dir.path().join("missing");
    assert_kind(
        Table::read_log(&config(&bucket, &missing, "a")).await,
        ErrorKind::NotFound,
    );
    assert!(!missing.exists());
    assert!(!dir.path().join("a.wal.lock").exists());
}

#[tokio::test]
async fn a_log_from_before_a_key_rotation_is_read_until_the_key_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = bucket(dir.path());
    let mut ring = get_or_create_keyring(bucket.as_ref(), "p1", &HashMap::new())
        .await
        .unwrap();
    let config = |cipher| TableConfig::new(bucket.clone(), cipher, "t", dir.path().join("a.wal"));
    let retired = ring.active_key_id().to_string();
    let table = open(config(ring.cipher().unwrap())).await;
    put(&table, "k", "v").await;
    drop(table);

    rotate(bucket.as_ref(), &mut ring, "p2").await.unwrap();
    let log = Table::read_log(&config(ring.cipher().unwrap())).await.unwrap();
    assert_eq!(log.rows, rows(&[("k", Some("v"))]));

    ring.forget_retired(&retired);
    assert_kind(
        Table::read_log(&config(ring.cipher().unwrap())).await,
        ErrorKind::Corrupt,
    );
}

#[tokio::test]
async fn typed_rows_go_back_through_put() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = bucket(dir.path());
    let schema = || {
        Schema::new(vec![
            ColumnDef::new("n", ValueKind::Int64),
            ColumnDef::new("s", ValueKind::Text),
        ])
    };
    let row = vec![Value::Int64(-3), Value::Text("x".into())];
    let a = || config(&bucket, dir.path(), "a").with_schema(schema());
    open(a()).await.put_typed(b"k".to_vec(), row.clone()).await.unwrap();

    let later = open(config(&bucket, dir.path(), "b").with_schema(schema())).await;
    for (key, value) in Table::read_log(&a()).await.unwrap().rows {
        let MemValue::Put(bytes) = value else {
            panic!("{value:?}")
        };
        later.put(key, bytes).await.unwrap();
    }
    later.flush().await.unwrap().unwrap();
    assert_eq!(later.get_typed(b"k").await.unwrap(), Some(row));
}
