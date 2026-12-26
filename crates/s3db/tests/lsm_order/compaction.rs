//! A compaction of a table that is being written.

use crate::store::{Op, Store};
use s3db::lsm::{CompactionReport, tick};
use s3db::{Acknowledge, Cipher, ErrorKind, LsmMaintenanceConfig, Table, TableConfig, WriterAccess};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

fn config(store: &Arc<Store>, dir: &Path) -> TableConfig {
    TableConfig::new(store.clone(), Cipher::disabled(), "t", dir.join("t.wal"))
}

/// Open to write, with an SSTable for each of `keys`.
async fn table_of(store: &Arc<Store>, dir: &Path, keys: &[&str]) -> Arc<Table> {
    let table = Table::open(config(store, dir), WriterAccess::SingleProcess, Acknowledge::InBucket);
    let table = Arc::new(table.await.unwrap());
    for key in keys {
        table.put(key.as_bytes().to_vec(), b"old".to_vec()).await.unwrap();
    }
    table
}

fn spawn_compact(table: &Arc<Table>) -> tokio::task::JoinHandle<anyhow::Result<CompactionReport>> {
    let table = table.clone();
    tokio::spawn(async move { table.compact().await })
}

#[tokio::test]
async fn it_keeps_the_rows_flushed_while_it_ran() {
    let (store, dir) = (Arc::new(Store::default()), tempfile::tempdir().unwrap());
    let table = table_of(&store, dir.path(), &["a", "b", "c"]).await;
    store.hold_next(Op::Put, "MANIFEST.json");
    let compacting = spawn_compact(&table);
    store.wait_held().await;
    table.put(b"a".to_vec(), b"new".to_vec()).await.unwrap();
    table.delete(b"b".to_vec()).await.unwrap();
    store.let_go();
    let report = compacting.await.unwrap().unwrap();
    assert_eq!((report.sstables_before, report.sstables_after), (3, 1));

    let reader = Table::open_read_only(config(&store, dir.path())).await.unwrap();
    let rows = vec![(b"a".to_vec(), b"new".to_vec()), (b"c".to_vec(), b"old".to_vec())];
    assert_eq!(reader.scan(None, None).await.unwrap(), rows);
    // The merged one and the two flushed since, whose rows it has to find under theirs.
    assert_eq!(table.compact().await.unwrap().sstables_before, 3);
    assert_eq!(reader.scan(None, None).await.unwrap(), rows);
}

#[tokio::test]
async fn it_gives_up_if_another_one_got_there_first() {
    let (store, dir) = (Arc::new(Store::default()), tempfile::tempdir().unwrap());
    let table = table_of(&store, dir.path(), &["a", "b"]).await;
    store.hold_next(Op::Put, "MANIFEST.json");
    let compacting = spawn_compact(&table);
    store.wait_held().await;
    table.compact().await.unwrap();
    table.put(b"c".to_vec(), b"old".to_vec()).await.unwrap();
    store.let_go();
    let error = compacting.await.unwrap().unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
    assert_eq!(table.scan(None, None).await.unwrap().len(), 3);
}

/// A writer that never pauses mustn't keep the table from being compacted: its manifest
/// would fill up.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_written_all_the_time_stays_compacted() {
    let (store, dir) = (Arc::new(Store::default()), tempfile::tempdir().unwrap());
    store.uneven_reads.store(true, Ordering::Relaxed);
    let table = table_of(&store, dir.path(), &[]).await;
    let done = Arc::new(AtomicBool::new(false));
    let writer = tokio::spawn({
        let (table, done) = (table.clone(), done.clone());
        async move {
            let mut written = 0_u32;
            while !done.load(Ordering::Relaxed) {
                let row = written.to_be_bytes().to_vec();
                table.put(row.clone(), row).await.unwrap();
                written += 1;
            }
            written
        }
    });
    let mut compactions = 0;
    while compactions < 20 {
        let report = tick(&table, &LsmMaintenanceConfig::default()).await.unwrap();
        compactions += u32::from(report.compaction.is_some());
        tokio::task::yield_now().await;
    }
    done.store(true, Ordering::Relaxed);
    let written = writer.await.unwrap();
    let reader = Table::open_read_only(config(&store, dir.path())).await.unwrap();
    let rows = reader.scan(None, None).await.unwrap();
    assert_eq!(rows.len(), written as usize);
}
