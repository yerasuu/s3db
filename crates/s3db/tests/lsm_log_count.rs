//! A log knows how many of its records were acknowledged, so losing any is
//! noticed, also where nothing is left cut in half. Logs of older versions,
//! which don't, are still read.

mod forged_log;

use s3db::{
    Acknowledge, Backend, Cipher, CipherAlgorithm, CompressionStrategy, ErrorKind, LocalBackend, LocalEngine,
    LocalParams, Table, TableConfig, WriterAccess,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], Default::default())
}

/// The table `t` of a directory that holds its bucket and its log.
struct Host(tempfile::TempDir);

impl Host {
    fn new() -> Self {
        Host(tempfile::tempdir().unwrap())
    }

    fn wal(&self) -> PathBuf {
        self.0.path().join("t.wal")
    }

    fn rotating(&self) -> PathBuf {
        self.0.path().join("t.wal.rotating")
    }

    fn config(&self) -> TableConfig {
        let root = self.0.path().join("bucket").to_string_lossy().into_owned();
        let bucket: Arc<dyn Backend> = Arc::new(LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb)));
        TableConfig::new(bucket, cipher(), "t", self.wal())
    }

    async fn try_open(&self) -> anyhow::Result<Table> {
        Table::open(self.config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog).await
    }

    async fn open(&self) -> Table {
        self.try_open().await.unwrap()
    }

    fn log(&self) -> Vec<u8> {
        std::fs::read(self.wal()).unwrap()
    }

    fn set_log(&self, log: &[u8]) {
        std::fs::write(self.wal(), log).unwrap();
    }

    async fn refuses(&self, log: &[u8], what: &str) {
        self.set_log(log);
        let error = self.try_open().await.err().unwrap_or_else(|| panic!("opened: {what}"));
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}: {error:#}");
        assert!(format!("{error:#}").contains("t.wal"), "{what}: {error:#}");
        assert_eq!(self.log(), log, "{what}");
    }

    /// The keys in the log, and how many records it says it lost.
    async fn read(&self) -> (Vec<String>, u64) {
        let log = Table::read_log(&self.config()).await.unwrap();
        let keys = log.rows.into_keys().map(|key| String::from_utf8(key).unwrap());
        (keys.collect(), log.missing_records)
    }
}

async fn put(table: &Table, key: &str) {
    table.put(key.into(), key.into()).await.unwrap();
}

/// Where each frame of `log` ends.
fn ends(log: &[u8]) -> Vec<usize> {
    let mut ends = Vec::new();
    let mut at = 0;
    while at < log.len() {
        at += 4 + u32::from_le_bytes(log[at..at + 4].try_into().unwrap()) as usize;
        ends.push(at);
    }
    ends
}

/// The frames of `log`, the first of which is its header.
fn frames(log: &[u8]) -> Vec<&[u8]> {
    let mut start = 0;
    ends(log)
        .into_iter()
        .map(|end| &log[std::mem::replace(&mut start, end)..end])
        .collect()
}

/// What kind of record each frame of `log` holds.
fn tags(log: &[u8]) -> Vec<u8> {
    let open = |frame: &[u8]| cipher().open("t\0lsm-wal", &frame[4..]).unwrap();
    frames(log).into_iter().map(|frame| open(frame)[0]).collect()
}

/// The mark v0.7.x wrote ahead of rows that follow no flush.
fn old_mark() -> Vec<u8> {
    let mut record = vec![2];
    record.extend_from_slice(&[0; 8 + 16 + 8]);
    let sealed = cipher().seal("t\0lsm-wal", &record, CompressionStrategy::None).unwrap();
    [&u32::try_from(sealed.len()).unwrap().to_le_bytes()[..], &sealed].concat()
}

/// A log of one mark and the rows `a`, `b` and `c`.
async fn three_rows(host: &Host) -> Vec<u8> {
    let table = host.open().await;
    for key in ["a", "b", "c"] {
        put(&table, key).await;
    }
    host.log()
}

#[tokio::test]
async fn a_log_cut_anywhere_says_how_many_records_it_lost() {
    let host = Host::new();
    let whole = three_rows(&host).await;
    let ends = ends(&whole);
    assert_eq!(ends.len(), 5);
    // Within the header it looks like the first write to a log, interrupted.
    for len in ends[0]..=whole.len() {
        host.set_log(&whole[..len]);
        let intact = ends[1..].iter().filter(|end| **end <= len).count();
        let log = Table::read_log(&host.config()).await.unwrap();
        assert_eq!(log.rows.len(), intact.saturating_sub(1), "{len} bytes");
        assert_eq!(log.missing_records, 4 - intact as u64, "{len} bytes");
        assert_eq!(log.unreadable_bytes, (len - ends[intact]) as u64, "{len} bytes");
    }
    for end in &ends[..4] {
        for len in [*end, end + 7] {
            host.refuses(&whole[..len], &format!("{len} of {} bytes", whole.len()))
                .await;
        }
    }
    host.set_log(&whole);
    assert_eq!(host.open().await.scan(None, None).await.unwrap().len(), 3);
}

#[tokio::test]
async fn records_missing_or_out_of_place_before_the_end_are_refused() {
    let host = Host::new();
    let whole = three_rows(&host).await;
    let f = frames(&whole);
    for (what, frames) in [
        ("without one", vec![f[0], f[1], f[2], f[4]]),
        ("two swapped", vec![f[0], f[1], f[3], f[2], f[4]]),
        ("one twice", vec![f[0], f[1], f[2], f[2], f[3], f[4]]),
        ("without its header", f[1..].to_vec()),
        ("two headers", vec![f[0], f[0], f[1], f[2], f[3], f[4]]),
    ] {
        let log = frames.concat();
        host.refuses(&log, what).await;
        let error = Table::read_log(&host.config()).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}: {error:#}");
    }
}

/// The count goes to disk after the record, so a crash leaves it behind: by the
/// write under way, and by one more if the power went.
#[tokio::test]
async fn a_count_behind_the_records_is_no_damage() {
    // Which frame the file ends with, and how much of it is missing.
    for (last, cut, expected) in [
        (4, 0, ["a", "b", "c"].as_slice()),
        (4, 5, &["a", "b"]),
        (3, 0, &["a", "b"]),
        (3, 5, &["a"]),
    ] {
        let host = Host::new();
        let table = host.open().await;
        put(&table, "a").await;
        let before = host.log();
        put(&table, "b").await;
        put(&table, "c").await;
        drop(table);
        let after = host.log();
        let len = ends(&after)[last] - cut;
        host.set_log(&[&before, &after[before.len()..len]].concat());
        assert_eq!(host.read().await, (expected.iter().map(|k| k.to_string()).collect(), 0));
        let table = host.open().await;
        put(&table, "z").await;
        drop(table);
        let table = host.open().await;
        assert_eq!(table.scan(None, None).await.unwrap().len(), expected.len() + 1);
        drop(table);
        let log = host.log();
        host.refuses(&log[..log.len() - frames(&log).last().unwrap().len()], "cut later")
            .await;
    }
}

/// As dying before or right after publishing the older file leaves them.
#[tokio::test]
async fn a_log_put_together_from_two_files_still_counts() {
    let old = [
        old_mark(),
        forged_log::log_of(&cipher(), "t", &[(b"old".to_vec(), b"v".to_vec())]),
    ]
    .concat();
    for (what, older_version, expected) in [
        ("of this version", false, ["a", "b", "c"].as_slice()),
        ("of an older one", true, &["c", "old"]),
    ] {
        let host = Host::new();
        let table = host.open().await;
        put(&table, "a").await;
        put(&table, "b").await;
        let rotated = if older_version { old.clone() } else { host.log() };
        table.flush().await.unwrap().unwrap();
        put(&table, "c").await;
        drop(table);
        std::fs::write(host.rotating(), &rotated).unwrap();
        assert_eq!(
            host.read().await,
            (expected.iter().map(|k| k.to_string()).collect(), 0),
            "{what}"
        );
        // Twice over, the second time with what the first one put together.
        for _ in 0..2 {
            std::fs::write(host.rotating(), &rotated).unwrap();
            drop(host.open().await);
            assert!(!host.rotating().exists());
            let table = host.open().await;
            put(&table, "z").await;
            for key in expected {
                assert!(table.get_unflushed(key.as_bytes()).await.is_some(), "{what}: {key}");
            }
            drop(table);
            let log = host.log();
            let last = frames(&log).last().unwrap().len();
            host.refuses(&log[..log.len() - last], what).await;
            host.set_log(&log);
        }
    }
}

/// What a flush sets aside was all acknowledged. Its rows are used as far as they
/// go, as when it ends in half a record, but not without a trace.
#[tokio::test]
async fn a_log_set_aside_that_lost_whole_records_is_kept() {
    let host = Host::new();
    let whole = three_rows(&host).await;
    let cut = &whole[..ends(&whole)[2]];
    std::fs::write(host.rotating(), cut).unwrap();
    std::fs::remove_file(host.wal()).unwrap();
    assert_eq!(host.read().await, (vec!["a".to_string()], 2));

    let table = host.open().await;
    assert_eq!(table.scan(None, None).await.unwrap().len(), 1);
    assert!(!host.rotating().exists());
    let kept = host.0.path().join("t.wal.damaged-1");
    assert_eq!(std::fs::read(kept).unwrap(), cut);
    // The rest of the log is whole.
    put(&table, "z").await;
    drop(table);
    assert_eq!(host.open().await.scan(None, None).await.unwrap().len(), 2);
}

/// The log of v0.7.x with a mark, which is what follows a flush, and without.
#[tokio::test]
async fn a_log_of_an_older_version_opens_and_counts_from_the_next_flush_on() {
    let rows = forged_log::log_of(
        &cipher(),
        "t",
        &[(b"a".to_vec(), b"1".to_vec()), (b"b".to_vec(), b"2".to_vec())],
    );
    for (old, marks) in [(rows.clone(), 0), ([old_mark(), rows].concat(), 1)] {
        let host = Host::new();
        host.set_log(&old);
        assert_eq!(host.read().await, (vec!["a".to_string(), "b".to_string()], 0));
        let table = host.open().await;
        assert_eq!(table.scan(None, None).await.unwrap().len(), 2);
        put(&table, "c").await;
        drop(table);
        // Nothing yet that the older version couldn't read.
        let log = host.log();
        assert!(log.starts_with(&old));
        assert_eq!(tags(&log)[marks..], [0, 0, 2, 0]);
        assert_eq!(host.read().await.0.len(), 3);

        let table = host.open().await;
        table.flush().await.unwrap().unwrap();
        put(&table, "d").await;
        drop(table);
        let log = host.log();
        assert_eq!(tags(&log), [4, 3, 3]);
        host.refuses(&log[..ends(&log)[1]], "cut after a flush").await;
        host.set_log(&log);
        assert_eq!(host.open().await.scan(None, None).await.unwrap().len(), 4);
    }
}

/// The header is rewritten where it is, so it can't take more room under
/// another algorithm.
#[tokio::test]
async fn the_count_goes_on_under_another_algorithm() {
    let host = Host::new();
    let mut rows = 0;
    for _ in 0..2 {
        for algorithm in [CipherAlgorithm::XChaCha20Poly1305, CipherAlgorithm::Aes256Gcm] {
            let mut config = host.config();
            config.cipher = Cipher::from_key(&[7; 32], algorithm);
            let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
                .await
                .unwrap();
            assert_eq!(table.scan(None, None).await.unwrap().len(), rows);
            put(&table, &format!("k{rows}")).await;
            rows += 1;
        }
    }
    let log = host.log();
    host.refuses(&log[..log.len() - frames(&log).last().unwrap().len()], "cut")
        .await;
}

#[tokio::test]
async fn a_log_without_encryption_counts_too() {
    let host = Host::new();
    let config = || {
        let mut config = host.config();
        config.cipher = Cipher::disabled();
        config
    };
    let table = Table::open(config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    put(&table, "a").await;
    put(&table, "b").await;
    drop(table);
    let log = host.log();
    let ends = ends(&log);
    host.set_log(&log[..ends[ends.len() - 2]]);
    assert_eq!(Table::read_log(&config()).await.unwrap().missing_records, 1);
    let refused = Table::open(config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog).await;
    assert_eq!(ErrorKind::of(&refused.err().unwrap()), ErrorKind::Corrupt);

    // Nothing vouches for the header either, and a count of anything at all is
    // still only a damaged log.
    for from in [ends[0] - 16, ends[0] - 8] {
        let mut damaged = log.clone();
        damaged[from..ends[0]].fill(0xFF);
        host.set_log(&damaged);
        assert!(
            Table::open(config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
                .await
                .is_err()
        );
        std::fs::write(host.rotating(), &damaged).unwrap();
        assert!(Table::read_log(&config()).await.unwrap().missing_records > 0);
        assert!(
            Table::open(config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
                .await
                .is_err()
        );
        let _ = std::fs::remove_file(host.rotating());
    }
}

/// Writes nothing in a directory it is only asked to look at.
#[tokio::test]
async fn reading_a_cut_log_changes_nothing() {
    let host = Host::new();
    let whole = three_rows(&host).await;
    let cut = &whole[..ends(&whole)[3]];
    host.set_log(cut);
    let names = |dir: &Path| {
        let mut names: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let before = names(host.0.path());
    assert_eq!(host.read().await.1, 1);
    assert_eq!(host.log(), cut);
    assert_eq!(names(host.0.path()), before);
}

/// Asked to, a table opens without what its log has lost, and what it then
/// writes counts from there.
#[tokio::test]
async fn a_table_told_to_accept_the_loss_opens_and_goes_on() {
    for mid_record in [false, true] {
        // A host each: the second open of the first would leave this log stale.
        let host = Host::new();
        let table = host.open().await;
        put(&table, "a").await;
        put(&table, "b").await;
        drop(table);
        let whole = host.log();
        let ends = ends(&whole);
        let cut = if mid_record {
            whole.len() - 1
        } else {
            ends[ends.len() - 2]
        };

        host.refuses(&whole[..cut], "a lost record").await;

        let config = host.config().accepting_lost_records();
        let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .unwrap();
        assert_eq!(table.get(b"a").await.unwrap(), Some(b"a".to_vec()), "{cut}");
        assert_eq!(table.get(b"b").await.unwrap(), None, "{cut}");
        put(&table, "c").await;
        drop(table);

        // Once written over, there is nothing left to refuse.
        let table = host.open().await;
        assert_eq!(table.get(b"c").await.unwrap(), Some(b"c".to_vec()), "{cut}");
        drop(table);
        assert_eq!(host.read().await, (vec!["a".to_string(), "c".to_string()], 0), "{cut}");
    }
}
