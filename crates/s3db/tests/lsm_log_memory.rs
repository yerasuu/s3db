//! How much memory reading the local log of a table takes: that of its rows, however much was written since the last
//! flush. In one test, as what is measured is of the whole process.

use anyhow::Result;
use s3db::{
    Acknowledge, Backend, Cipher, LocalBackend, LocalEngine, LocalParams, MemValue, Table, TableConfig, WriterAccess,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const MIB: usize = 1 << 20;
const WRITES: u8 = 48;

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], Default::default())
}

fn config(dir: &Path) -> TableConfig {
    let params = LocalParams::new(dir.join("data").to_string_lossy().into_owned(), LocalEngine::Redb);
    let backend: Arc<dyn Backend> = Arc::new(LocalBackend::new(&params));
    TableConfig::new(backend, cipher(), "tables/t", dir.join("t.wal"))
}

async fn open(dir: &Path) -> Result<Table> {
    Table::open(config(dir), WriterAccess::SingleProcess, Acknowledge::InLocalLog).await
}

fn rotating(dir: &Path) -> PathBuf {
    dir.join("t.wal.rotating")
}

/// The most memory the process has had since this was asked to start again, in MiB.
fn peak() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find_map(|line| line.strip_prefix("VmHWM:")).unwrap();
    line.trim().trim_end_matches(" kB").parse::<usize>().unwrap() / 1024
}

/// Runs `work`, which must take little memory.
async fn frugal<T>(what: &str, work: impl Future<Output = T>) -> T {
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    let before = peak();
    let done = work.await;
    let taken = peak().saturating_sub(before);
    assert!(taken < 32, "{what}: {taken} MiB");
    done
}

#[tokio::test]
async fn a_log_takes_the_memory_of_its_rows() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let (table, log) = (open(dir).await.unwrap(), dir.join("t.wal"));
    for i in 0..WRITES {
        table.put(b"k".to_vec(), vec![i; MIB]).await.unwrap();
    }
    drop(table);
    assert!(std::fs::metadata(&log).unwrap().len() > u64::from(WRITES) * MIB as u64);
    let last = MemValue::Put(vec![WRITES - 1; MIB]);

    let read = frugal("read_log", Table::read_log(&config(dir))).await.unwrap();
    assert!(read.rows.len() == 1 && read.rows[b"k".as_slice()] == last);
    let read = frugal("salvage_log", Table::salvage_log(&config(dir))).await.unwrap();
    assert!(read.rows.len() == 1 && read.rows[b"k".as_slice()] == last);
    assert_eq!(read.gaps, []);

    // What a flush that didn't end leaves is put together with what came after it.
    std::fs::rename(&log, rotating(dir)).unwrap();
    let table = frugal("open", open(dir)).await.unwrap();
    assert!(table.get(b"k").await.unwrap() == Some(vec![WRITES - 1; MIB]));
    assert!(!rotating(dir).exists());
    frugal("flush", table.flush()).await.unwrap().unwrap();
    assert!(table.get(b"k").await.unwrap() == Some(vec![WRITES - 1; MIB]));
}
