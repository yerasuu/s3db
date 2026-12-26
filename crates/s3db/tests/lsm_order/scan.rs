//! A scan is one point in time, whatever is written and flushed while it reads.

use crate::store::{Op, Store};
use s3db::{
    Acknowledge, Cipher, ColumnDef, ErrorKind, Predicate, Schema, SecondaryLsmIndex, Table, TableConfig, Value,
    ValueKind, WriterAccess,
};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

fn config(store: &Arc<Store>, dir: &Path) -> TableConfig {
    TableConfig::new(store.clone(), Cipher::disabled(), "t", dir.join("wal"))
}

/// With one row in the bucket, so that there is a manifest to read.
async fn seeded(store: &Arc<Store>, dir: &Path) -> Table {
    let table = Table::open(config(store, dir), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    put(&table, "seed", "1").await;
    table.flush().await.unwrap();
    table
}

async fn put(table: &Table, key: &str, value: &str) {
    table.put(key.into(), value.into()).await.unwrap();
}

async fn scan(table: &Table) -> Vec<(String, String)> {
    let text = |bytes| String::from_utf8(bytes).unwrap();
    let rows = table.scan(None, None).await.unwrap();
    rows.into_iter().map(|(key, value)| (text(key), text(value))).collect()
}

fn value<'a>(rows: &'a [(String, String)], key: &str) -> Option<&'a str> {
    rows.iter().find(|row| row.0 == key).map(|row| row.1.as_str())
}

/// `k=v2` is written before `j=new`, so no moment has `j=new` next to `k=v1`.
#[tokio::test]
async fn a_scan_never_shows_a_later_write_without_an_earlier_one() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::default());
    let table = seeded(&store, dir.path()).await;
    put(&table, "k", "v1").await;

    store.hold_next(Op::Get, "MANIFEST.json");
    let meanwhile = async {
        store.wait_held().await;
        put(&table, "k", "v2").await;
        put(&table, "j", "new").await;
        table.flush().await.unwrap();
        store.let_go();
    };
    let (rows, ()) = tokio::join!(scan(&table), meanwhile);
    assert!(
        value(&rows, "j").is_none() || value(&rows, "k") == Some("v2"),
        "{rows:?}"
    );
}

/// A row that changes key by a delete and a put in that order is never at both.
#[tokio::test]
async fn a_scan_never_shows_a_moved_row_twice() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::default());
    let table = seeded(&store, dir.path()).await;
    put(&table, "open/job", "").await;

    store.hold_next(Op::Get, "MANIFEST.json");
    let meanwhile = async {
        store.wait_held().await;
        table.delete(b"open/job".to_vec()).await.unwrap();
        put(&table, "done/job", "").await;
        table.flush().await.unwrap();
        store.let_go();
    };
    let (rows, ()) = tokio::join!(scan(&table), meanwhile);
    let jobs = rows.iter().filter(|row| row.0.ends_with("/job")).count();
    assert_eq!(jobs, 1, "{rows:?}");
}

#[tokio::test]
async fn an_index_scan_never_shows_a_moved_entry_twice() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::default());
    let index = SecondaryLsmIndex::open(
        config(&store, dir.path()),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    index.put(b"seed", b"0").await.unwrap();
    index.table().flush().await.unwrap();
    index.put(b"open", b"job").await.unwrap();

    store.hold_next(Op::Get, "MANIFEST.json");
    let meanwhile = async {
        store.wait_held().await;
        index.delete(b"open", b"job").await.unwrap();
        index.put(b"done", b"job").await.unwrap();
        index.table().flush().await.unwrap();
        store.let_go();
    };
    let (found, ()) = tokio::join!(index.scan(None, None), meanwhile);
    let found = found.unwrap();
    let jobs = found.iter().filter(|(_, primary)| primary == b"job").count();
    assert_eq!(jobs, 1, "{found:?}");
}

#[tokio::test]
async fn typed_scans_are_one_point_in_time_too() {
    let row = |n| vec![Value::Int64(n)];
    for filtered in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::default());
        let schema = Schema::new(vec![ColumnDef::new("n", ValueKind::Int64)]);
        let config = config(&store, dir.path()).with_schema(schema);
        let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .unwrap();
        table.put_typed(b"seed".to_vec(), row(0)).await.unwrap();
        table.flush().await.unwrap();
        table.put_typed(b"k".to_vec(), row(1)).await.unwrap();

        store.hold_next(Op::Get, "MANIFEST.json");
        let meanwhile = async {
            store.wait_held().await;
            table.put_typed(b"k".to_vec(), row(2)).await.unwrap();
            table.put_typed(b"j".to_vec(), row(2)).await.unwrap();
            table.flush().await.unwrap();
            store.let_go();
        };
        let scan = async {
            match filtered {
                true => {
                    let predicate = Predicate::Gte(0, Value::Int64(1));
                    table.scan_typed_where(None, None, &[predicate]).await
                }
                false => table.scan_typed(None, None).await,
            }
        };
        let (rows, ()) = tokio::join!(scan, meanwhile);
        let rows = rows.unwrap();
        let has = |key: &[u8], n| rows.contains(&(key.to_vec(), row(n)));
        assert!(!has(b"j", 2) || has(b"k", 2), "filtered: {filtered}, {rows:?}");
    }
}

/// The scan starts over because the SSTable it was about to read is gone, and what it
/// read first is older than the manifest that replaced it.
#[tokio::test]
async fn a_scan_that_starts_over_after_a_compaction_starts_over_whole() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::default());
    let table = seeded(&store, dir.path()).await;
    put(&table, "k", "v1").await;

    store.hold_next(Op::Range, ".sst");
    let meanwhile = async {
        store.wait_held().await;
        put(&table, "k", "v2").await;
        put(&table, "j", "new").await;
        table.flush().await.unwrap();
        assert_eq!(table.compact().await.unwrap().sstables_before, 2);
        store.let_go();
    };
    let (rows, ()) = tokio::join!(scan(&table), meanwhile);
    assert_eq!(value(&rows, "seed"), Some("1"), "{rows:?}");
    assert!(
        value(&rows, "j").is_none() || value(&rows, "k") == Some("v2"),
        "{rows:?}"
    );
}

/// Every manifest a scan asks for comes back after another flush. It ends all the same,
/// with a flush that has to wait for it.
#[tokio::test]
async fn flushes_that_never_stop_do_not_keep_a_scan_from_ending() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::default());
    let table = seeded(&store, dir.path()).await;
    put(&table, "k", "0").await;

    store.hold_next(Op::Get, "MANIFEST.json");
    let flushes = async {
        for round in 1..100 {
            store.wait_held().await;
            put(&table, "k", &round.to_string()).await;
            put(&table, "j", &round.to_string()).await;
            let flush = table.flush();
            tokio::pin!(flush);
            match tokio::time::timeout(Duration::from_millis(500), &mut flush).await {
                Ok(flushed) => {
                    flushed.unwrap();
                    store.hold_next(Op::Get, "MANIFEST.json");
                    store.let_go();
                }
                Err(_) => {
                    store.let_go();
                    flush.await.unwrap();
                    return round;
                }
            }
        }
        panic!("the scan never got a manifest it could use");
    };
    let (rows, rounds) = tokio::join!(scan(&table), flushes);
    assert!(rounds > 1, "it had the first flush wait already");
    let number = |key| value(&rows, key).map_or(0, |n| n.parse::<u32>().unwrap());
    assert!(number("j") <= number("k"), "{rows:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scans_next_to_a_busy_writer_are_all_consistent() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::default());
    let table = Arc::new(seeded(&store, dir.path()).await);
    put(&table, "once/0", "").await;
    put(&table, "always/0", "").await;
    store.uneven_reads.store(true, Ordering::Relaxed);
    let done = Arc::new(AtomicBool::new(false));

    let flushes = tokio::spawn({
        let (table, done) = (table.clone(), done.clone());
        async move {
            while !done.load(Ordering::Relaxed) {
                table.flush().await.unwrap();
            }
        }
    });
    let mut scans = Vec::new();
    for _ in 0..2 {
        let (table, done) = (table.clone(), done.clone());
        scans.push(tokio::spawn(async move {
            let mut seen = 0;
            while !done.load(Ordering::Relaxed) {
                let rows = scan(&table).await;
                let count = |prefix: &str| rows.iter().filter(|row| row.0.starts_with(prefix)).count();
                assert!(count("once/") <= 1, "{rows:?}");
                assert!(count("always/") >= 1, "{rows:?}");
                seen += 1;
            }
            seen
        }));
    }
    for step in 0..300 {
        table.delete(format!("once/{step}").into_bytes()).await.unwrap();
        put(&table, &format!("once/{}", step + 1), "").await;
        put(&table, &format!("always/{}", step + 1), "").await;
        table.delete(format!("always/{step}").into_bytes()).await.unwrap();
    }
    done.store(true, Ordering::Relaxed);
    flushes.await.unwrap();
    for scan in scans {
        assert!(scan.await.unwrap() > 0);
    }
}

/// Its own rows never got into the table, where a later writer's may be newer.
#[tokio::test]
async fn a_replaced_writer_does_not_mix_its_rows_with_the_next_ones() {
    let (dir, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let store = Arc::new(Store::default());
    let replaced = seeded(&store, dir.path()).await;
    put(&replaced, "k", "old").await;
    let next = Table::open(
        config(&store, other.path()),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    put(&next, "k", "new").await;
    next.flush().await.unwrap();

    let error = replaced.scan(None, None).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
    // It has nothing of its own there.
    let rows = replaced.scan(Some(b"s"), None).await.unwrap();
    assert_eq!(rows, vec![(b"seed".to_vec(), b"1".to_vec())]);
    let error = replaced.put(b"k".to_vec(), b"older".to_vec()).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
}
