//! What searching a damaged log for the next frame costs with large rows: little over reading them. In one test, as
//! what is measured is of the whole process.

use s3db::{
    Acknowledge, Backend, Cipher, CompressionStrategy, ErrorKind, LocalBackend, LocalEngine, LocalParams, Table,
    TableConfig, WriterAccess,
};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const MIB: usize = 1 << 20;
const ROW: usize = 24 * MIB;

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], Default::default())
}

fn config(dir: &Path) -> TableConfig {
    let params = LocalParams::new(dir.join("bucket").to_string_lossy().into_owned(), LocalEngine::Redb);
    let backend: Arc<dyn Backend> = Arc::new(LocalBackend::new(&params));
    TableConfig::new(backend, cipher(), "t", dir.join("t.wal"))
}

async fn log_of(dir: &Path, rows: &[(&str, usize)]) {
    let table = Table::open(config(dir), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    for (key, len) in rows {
        table.put(key.as_bytes().to_vec(), vec![5; *len]).await.unwrap();
    }
}

fn flip(log: &Path, at: usize) {
    let mut bytes = std::fs::read(log).unwrap();
    bytes[at] ^= 0xFF;
    std::fs::write(log, bytes).unwrap();
}

/// The start of a frame of `len` bytes that can't be told from a put's by it: the key's length is one that fits, and
/// where the value's would be is past what is here.
fn start_of_a_put(len: usize) -> Vec<u8> {
    let key_len = u32::try_from(len / 2).unwrap().to_le_bytes();
    let record = [&[0][..], &key_len, &[b'k'; 8 << 10]].concat();
    let sealed = cipher().seal("", &record, CompressionStrategy::None).unwrap();
    [&u32::try_from(len).unwrap().to_le_bytes()[..], &sealed].concat()
}

/// The most memory the process has had since this was asked to start again.
fn peak() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find_map(|line| line.strip_prefix("VmHWM:")).unwrap();
    line.trim().trim_end_matches(" kB").parse::<usize>().unwrap() * 1024
}

/// What `work` gives, how long it takes and how much memory.
async fn measured<T>(work: impl Future<Output = T>) -> (T, Duration, usize) {
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    let before = peak();
    let started = Instant::now();
    let done = work.await;
    let taken = started.elapsed();
    (done, taken, peak().saturating_sub(before))
}

/// How many rows are found, how long it takes and how much memory.
async fn salvage(dir: &Path) -> (usize, Duration, usize) {
    let (salvaged, taken, memory) = measured(Table::salvage_log(&config(dir))).await;
    (salvaged.unwrap().rows.len(), taken, memory)
}

/// Each of the thousands of places in a large row that look like a large frame used to be read and decrypted.
#[tokio::test]
async fn searching_past_a_damaged_large_row_costs_little() {
    // The memory first, before anything large has been freed and kept by the allocator. The row is over what the
    // allocator ever keeps.
    let dir = tempfile::tempdir().unwrap();
    log_of(dir.path(), &[("large", 2 * ROW), ("small", 1)]).await;
    let log = dir.path().join("t.wal");
    let bytes = std::fs::read(&log).unwrap();
    // The length of the large row's frame, so that it isn't read as the frame it was. It follows the header's and
    // the mark's.
    let mut at = 0;
    for _ in 0..2 {
        at += 4 + u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    }
    drop(bytes);
    flip(&log, at + 3);
    // Sealed data is random, so one of these is in one of twenty such rows by itself. That one was read whole.
    let file = std::fs::OpenOptions::new().write(true).open(&log).unwrap();
    file.write_all_at(&start_of_a_put(ROW), (at + MIB) as u64).unwrap();
    let (rows, _, memory) = salvage(dir.path()).await;
    assert_eq!(rows, 1);
    assert!(memory < 16 * MIB, "{memory} bytes to find a row of one byte");
    // A damaged length may also be one that fits in the log. What it covers was read whole, by all that read logs.
    file.write_all_at(&u32::try_from(ROW).unwrap().to_le_bytes(), at as u64)
        .unwrap();
    let (rows, _, memory) = salvage(dir.path()).await;
    assert_eq!(rows, 1);
    assert!(memory < 16 * MIB, "{memory} bytes for a length that isn't a row's");
    let (read, _, memory) = measured(Table::read_log(&config(dir.path()))).await;
    assert_eq!(ErrorKind::of(&read.unwrap_err()), ErrorKind::Corrupt);
    assert!(memory < 16 * MIB, "{memory} bytes to refuse a damaged log");

    let dir = tempfile::tempdir().unwrap();
    log_of(dir.path(), &[("a", ROW), ("b", ROW), ("c", ROW)]).await;
    let (rows, whole, _) = salvage(dir.path()).await;
    assert_eq!(rows, 3);
    // In the first row, so that all of it has to be searched.
    flip(&dir.path().join("t.wal"), ROW / 8);
    let (rows, damaged, _) = salvage(dir.path()).await;
    assert_eq!(rows, 2);
    assert!(damaged < whole * 4 + Duration::from_secs(2), "{damaged:?} vs {whole:?}");
}
