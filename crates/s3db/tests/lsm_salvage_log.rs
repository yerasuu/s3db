//! `Table::salvage_log` returns the rows around damage in a log that nothing
//! else reads, and names every place where something is missing.

mod forged_log;

use anyhow::Result;
use s3db::{
    Acknowledge, Backend, Cipher, CipherAlgorithm, CompressionStrategy, ErrorKind, LocalBackend, LocalEngine,
    LocalParams, LogGap, MemValue, SalvagedLog, Table, TableConfig, WriterAccess,
};
use std::collections::BTreeMap;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// `crate::not_over_ballots!(why, test)`: a test that `s3_semantics`, which mounts this file over ballots, ignores. By
/// the path it is the one of that binary there, and this one where this file is the binary.
#[allow(unused_macros)]
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}
#[allow(unused_imports)]
pub(crate) use not_over_ballots;

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], Default::default())
}

fn config(dir: &Path) -> TableConfig {
    let root = dir.join("bucket").to_string_lossy().into_owned();
    let bucket: Arc<dyn Backend> = Arc::new(LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb)));
    TableConfig::new(bucket, cipher(), "t", dir.join("t.wal"))
}

fn rotating(dir: &Path) -> PathBuf {
    dir.join("t.wal.rotating")
}

async fn open(dir: &Path) -> Table {
    Table::open(config(dir), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap()
}

async fn put(table: &Table, key: &str, value: &str) {
    table.put(key.into(), value.into()).await.unwrap();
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

/// A whole log, whose frames are its header, a mark, and then one for each of
/// `writes`, `None` being a delete.
async fn log_of(writes: &[(&str, Option<&str>)]) -> (Vec<u8>, Vec<usize>) {
    let dir = tempfile::tempdir().unwrap();
    let table = open(dir.path()).await;
    for (key, value) in writes {
        match value {
            Some(value) => put(&table, key, value).await,
            None => table.delete((*key).into()).await.unwrap(),
        }
    }
    let log = std::fs::read(dir.path().join("t.wal")).unwrap();
    let ends = ends(&log);
    assert_eq!(ends.len(), writes.len() + 2);
    (log, ends)
}

fn rows(rows: &[(&str, Option<&str>)]) -> BTreeMap<Vec<u8>, MemValue> {
    let value = |value: Option<&str>| value.map_or(MemValue::Tombstone, |value| MemValue::Put(value.into()));
    rows.iter()
        .map(|(key, v)| (key.as_bytes().to_vec(), value(*v)))
        .collect()
}

/// What matters of `gaps`: the bytes and records of each.
fn places(gaps: &[LogGap]) -> Vec<(Range<u64>, Option<u64>)> {
    gaps.iter()
        .map(|gap| (gap.bytes.clone(), gap.missing_records))
        .collect()
}

fn range(from: usize, to: usize) -> Range<u64> {
    from as u64..to as u64
}

/// Salvages a log of these files, and checks that they are left as they were.
async fn salvage(live: Option<&[u8]>, set_aside: Option<&[u8]>) -> Result<SalvagedLog> {
    let dir = tempfile::tempdir().unwrap();
    let files = [(dir.path().join("t.wal"), live), (rotating(dir.path()), set_aside)];
    for (path, bytes) in &files {
        if let Some(bytes) = bytes {
            std::fs::write(path, bytes).unwrap();
        }
    }
    let salvaged = Table::salvage_log(&config(dir.path())).await;
    for (path, bytes) in &files {
        assert_eq!(std::fs::read(path).ok().as_deref(), *bytes);
    }
    let left = std::fs::read_dir(dir.path()).unwrap().map(|entry| entry.unwrap());
    let left = left.filter(|entry| !entry.path().to_string_lossy().ends_with(".lock"));
    let names: Vec<_> = left.map(|entry| entry.file_name()).collect();
    let logs = files.iter().filter(|(_, bytes)| bytes.is_some()).count();
    assert!(
        names.iter().filter(|name| *name != "bucket").count() == logs,
        "{names:?}"
    );
    salvaged
}

async fn assert_refused_elsewhere(log: &[u8], what: &str) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("t.wal"), log).unwrap();
    let read = Table::read_log(&config(dir.path())).await.unwrap_err();
    assert_eq!(ErrorKind::of(&read), ErrorKind::Corrupt, "{what}: {read:#}");
    let opened = Table::open(config(dir.path()), WriterAccess::SingleProcess, Acknowledge::InLocalLog).await;
    let opened = opened.err().unwrap_or_else(|| panic!("opened: {what}"));
    assert_eq!(ErrorKind::of(&opened), ErrorKind::Corrupt, "{what}: {opened:#}");
    assert!(
        format!("{opened:#}").contains("Table::salvage_log"),
        "{what}: {opened:#}"
    );
    assert_eq!(std::fs::read(dir.path().join("t.wal")).unwrap(), log, "{what}");
}

const WRITES: [(&str, Option<&str>); 5] = [
    ("a", Some("1")),
    ("b", Some("2")),
    ("a", Some("3")),
    ("b", None),
    ("c", Some("4")),
];

#[tokio::test]
async fn a_whole_log_has_no_gaps_and_the_same_rows_as_reading_it() {
    let dir = tempfile::tempdir().unwrap();
    let table = open(dir.path()).await;
    for (key, value) in [("a", "1"), ("b", "2"), ("a", "3")] {
        put(&table, key, value).await;
    }
    let busy = Table::salvage_log(&config(dir.path())).await.unwrap_err();
    assert_eq!(ErrorKind::of(&busy), ErrorKind::Conflict, "{busy:#}");
    drop(table);
    let salvaged = Table::salvage_log(&config(dir.path())).await.unwrap();
    assert_eq!(salvaged.gaps, []);
    let read = Table::read_log(&config(dir.path())).await.unwrap();
    assert_eq!(salvaged.rows, read.rows);
    assert_eq!(salvaged.rows, rows(&[("a", Some("3")), ("b", Some("2"))]));
}

/// One changed byte costs the record it is in, and nothing else.
#[tokio::test]
async fn damage_anywhere_costs_one_record_and_is_a_gap() {
    let (whole, ends) = log_of(&WRITES).await;
    for at in 0..whole.len() {
        let mut damaged = whole.clone();
        damaged[at] ^= 0xFF;
        let frame = ends.iter().filter(|end| **end <= at).count();
        let from = frame.checked_sub(1).map_or(0, |before| ends[before]);
        // What was in the frames of the rows, without the one that is damaged.
        let mut left = WRITES.to_vec();
        if let Some(row) = frame.checked_sub(2) {
            left.remove(row);
        }

        let salvaged = salvage(Some(&damaged), None).await.unwrap();
        assert_eq!(salvaged.rows, rows(&left), "byte {at}");
        // Without the header, nothing says how many there were.
        let missing = (frame > 0).then_some(1);
        assert_eq!(
            places(&salvaged.gaps),
            [(range(from, ends[frame]), missing)],
            "byte {at}"
        );
        assert!(salvaged.gaps[0].file.ends_with("t.wal"));
    }
}

#[tokio::test]
async fn every_gap_is_listed_and_the_rest_is_read() {
    let (whole, ends) = log_of(&WRITES).await;
    let zeroed = |ranges: &[(usize, usize)]| {
        let mut log = whole.clone();
        for (from, to) in ranges {
            log[*from..*to].fill(0);
        }
        log
    };
    // Frames: header, mark, a=1, b=2, a=3, delete b, c=4.
    let end = whole.len();
    let two_apart = zeroed(&[(ends[1], ends[2]), (ends[4], ends[5])]);
    let two_together = zeroed(&[(ends[2] + 5, ends[4] - 5)]);
    let start = zeroed(&[(0, ends[1])]);
    let cut_out = [&whole[..ends[2]], &whole[ends[4]..]].concat();
    let cut_at_the_end = whole[..ends[4]].to_vec();
    let damaged_and_cut = [&two_apart[..ends[5]]].concat();
    let extra = [&whole[..ends[3]], b"not a record", &whole[ends[3]..]].concat();
    let twice = [&whole[..ends[4]], &whole[ends[1]..]].concat();
    for (what, log, left, gaps) in [
        (
            "two apart",
            two_apart,
            rows(&[("a", Some("3")), ("b", Some("2")), ("c", Some("4"))]),
            vec![(range(ends[1], ends[2]), Some(1)), (range(ends[4], ends[5]), Some(1))],
        ),
        (
            "two together",
            two_together,
            rows(&[("a", Some("1")), ("b", None), ("c", Some("4"))]),
            vec![(range(ends[2], ends[4]), Some(2))],
        ),
        (
            "the start",
            start,
            rows(&[("a", Some("3")), ("b", None), ("c", Some("4"))]),
            vec![(range(0, ends[1]), None)],
        ),
        (
            "two cut out",
            cut_out,
            rows(&[("a", Some("1")), ("b", None), ("c", Some("4"))]),
            vec![(range(ends[2], ends[2]), Some(2))],
        ),
        (
            "damaged and cut",
            damaged_and_cut,
            rows(&[("a", Some("3")), ("b", Some("2"))]),
            vec![(range(ends[1], ends[2]), Some(1)), (range(ends[4], ends[5]), Some(2))],
        ),
        (
            "bytes that were never there",
            extra,
            rows(&[("a", Some("3")), ("b", None), ("c", Some("4"))]),
            vec![(range(ends[3], ends[3] + 12), Some(0))],
        ),
        // The older ones don't come back over the newer ones.
        (
            "some twice",
            twice,
            rows(&[("a", Some("3")), ("b", None), ("c", Some("4"))]),
            vec![],
        ),
    ] {
        assert_refused_elsewhere(&log, what).await;
        let salvaged = salvage(Some(&log), None).await.unwrap();
        assert_eq!(salvaged.rows, left, "{what}");
        assert_eq!(places(&salvaged.gaps), gaps, "{what}");
    }

    // Not refused by `read_log`, which reports the end the same.
    let salvaged = salvage(Some(&cut_at_the_end), None).await.unwrap();
    assert_eq!(salvaged.rows, rows(&[("a", Some("3")), ("b", Some("2"))]));
    assert_eq!(places(&salvaged.gaps), [(range(ends[4], ends[4]), Some(2))]);
    let salvaged = salvage(Some(&whole[..end - 3]), None).await.unwrap();
    assert_eq!(places(&salvaged.gaps), [(range(ends[5], end - 3), Some(1))]);
}

#[tokio::test]
async fn a_write_a_crash_interrupted_is_a_gap_that_cost_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let table = open(dir.path()).await;
    put(&table, "a", "1").await;
    let before = std::fs::read(dir.path().join("t.wal")).unwrap();
    put(&table, "b", "2").await;
    let after = std::fs::read(dir.path().join("t.wal")).unwrap();
    let crashed = [&before, &after[before.len()..after.len() - 3]].concat();
    let salvaged = salvage(Some(&crashed), None).await.unwrap();
    assert_eq!(salvaged.rows, rows(&[("a", Some("1"))]));
    assert_eq!(places(&salvaged.gaps), [(range(before.len(), crashed.len()), Some(0))]);
}

#[tokio::test]
async fn both_files_are_salvaged_oldest_first() {
    let (older, older_ends) = log_of(&[("a", Some("old")), ("b", Some("old")), ("c", Some("old"))]).await;
    let (newer, newer_ends) = log_of(&[("a", Some("new")), ("d", Some("new"))]).await;
    let mut damaged_older = older.clone();
    damaged_older[older_ends[2] + 20] ^= 1;
    let mut damaged_newer = newer.clone();
    damaged_newer[newer_ends[2] + 20] ^= 1;

    let salvaged = salvage(Some(&damaged_newer), Some(&damaged_older)).await.unwrap();
    assert_eq!(salvaged.rows, rows(&[("a", Some("new")), ("c", Some("old"))]));
    let gaps: Vec<_> = salvaged
        .gaps
        .iter()
        .map(|gap| (gap.file.file_name().unwrap().to_str().unwrap(), gap.missing_records))
        .collect();
    assert_eq!(gaps, [("t.wal.rotating", Some(1)), ("t.wal", Some(1))]);

    let salvaged = salvage(None, Some(&damaged_older)).await.unwrap();
    assert_eq!(salvaged.rows, rows(&[("a", Some("old")), ("c", Some("old"))]));
}

/// The part that comes from the older file has numbers of its own.
#[tokio::test]
async fn a_log_put_together_from_two_files_is_salvaged() {
    let dir = tempfile::tempdir().unwrap();
    let table = open(dir.path()).await;
    put(&table, "a", "old").await;
    put(&table, "b", "old").await;
    let older = std::fs::read(dir.path().join("t.wal")).unwrap();
    table.flush().await.unwrap().unwrap();
    put(&table, "a", "new").await;
    put(&table, "c", "new").await;
    drop(table);
    std::fs::write(rotating(dir.path()), older).unwrap();
    drop(open(dir.path()).await);
    let whole = std::fs::read(dir.path().join("t.wal")).unwrap();
    let ends = ends(&whole);
    // Header, mark, a, b, mark, a, c, and the mark of opening it.
    assert_eq!(ends.len(), 8);

    let all = [("a", Some("new")), ("b", Some("old")), ("c", Some("new"))];
    let salvaged = salvage(Some(&whole), None).await.unwrap();
    assert_eq!((salvaged.rows, salvaged.gaps), (rows(&all), vec![]));
    for (frame, left, missing) in [
        (3, rows(&[("a", Some("new")), ("c", Some("new"))]), None),
        (
            5,
            rows(&[("a", Some("old")), ("b", Some("old")), ("c", Some("new"))]),
            Some(1),
        ),
    ] {
        let mut damaged = whole.clone();
        damaged[ends[frame] - 1] ^= 1;
        assert_refused_elsewhere(&damaged, "put together").await;
        let salvaged = salvage(Some(&damaged), None).await.unwrap();
        assert_eq!(salvaged.rows, left);
        let gap = range(ends[frame - 1], ends[frame]);
        assert_eq!(places(&salvaged.gaps), [(gap, missing)]);
        // Nor does that hide what is missing at the end.
        let cut = &damaged[..ends[6]];
        let salvaged = salvage(Some(cut), None).await.unwrap();
        assert_eq!(salvaged.gaps.len(), 2, "{:?}", salvaged.gaps);
        assert_eq!(salvaged.gaps[1].bytes, range(cut.len(), cut.len()));
    }
}

#[tokio::test]
async fn the_log_of_an_older_version_is_salvaged_without_counts() {
    let all = ["a", "b", "c"].map(|key| (key.as_bytes().to_vec(), b"v".to_vec()));
    let mut log = forged_log::log_of(&cipher(), "t", &all);
    let ends = ends(&log);
    log[ends[0] + 30] ^= 1;
    assert_refused_elsewhere(&log, "an older version's").await;
    let salvaged = salvage(Some(&log), None).await.unwrap();
    assert_eq!(salvaged.rows, rows(&[("a", Some("v")), ("c", Some("v"))]));
    assert_eq!(places(&salvaged.gaps), [(range(ends[0], ends[1]), None)]);
}

crate::not_over_ballots! {
    "it counts the files of a directory, where the fake of the bucket keeps its address",
#[tokio::test]
async fn a_log_nothing_of_which_opens_is_an_error() {
    let (whole, _) = log_of(&WRITES).await;
    let dir = tempfile::tempdir().unwrap();
    let missing = Table::salvage_log(&config(dir.path())).await.unwrap_err();
    assert_eq!(ErrorKind::of(&missing), ErrorKind::NotFound, "{missing:#}");
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);

    std::fs::write(dir.path().join("t.wal"), &whole).unwrap();
    let mut other_key = config(dir.path());
    other_key.cipher = Cipher::from_key(&[8; 32], Default::default());
    let mut other_table = config(dir.path());
    other_table.root = "other".into();
    for config in [other_key, other_table] {
        let error = Table::salvage_log(&config).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    }
    let error = salvage(Some(&[0; 5000]), None).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");

    let empty = salvage(Some(&[]), None).await.unwrap();
    assert_eq!((empty.rows, empty.gaps), (BTreeMap::new(), vec![]));
}
}

/// What `Table::open` keeps as `<wal_path>.damaged-<n>` is a log like any other.
#[tokio::test]
async fn a_log_kept_aside_as_damaged_can_be_salvaged() {
    let (whole, ends) = log_of(&WRITES).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(rotating(dir.path()), &whole[..ends[4] + 9]).unwrap();
    drop(open(dir.path()).await);
    let mut kept = config(dir.path());
    kept.wal_path = dir.path().join("t.wal.damaged-1");
    let salvaged = Table::salvage_log(&kept).await.unwrap();
    assert_eq!(salvaged.rows, rows(&[("a", Some("3")), ("b", Some("2"))]));
    assert_eq!(places(&salvaged.gaps), [(range(ends[4], ends[4] + 9), Some(2))]);
}

/// Without encryption nothing vouches for a frame, so what a damaged one says is
/// only as good as its bytes. It must still end, and not with a panic.
#[tokio::test]
async fn a_damaged_log_without_encryption_is_salvaged() {
    let forge = |record: &[u8]| {
        let sealed = Cipher::disabled()
            .seal("t\0lsm-wal", record, CompressionStrategy::None)
            .unwrap();
        [&u32::try_from(sealed.len()).unwrap().to_le_bytes()[..], &sealed].concat()
    };
    let max = [0xFF; 8];
    let row = |number: [u8; 8]| [&[3][..], &number, &[1, 1, 0, 0, 0, b'k']].concat();
    let header = |carried: [u8; 8], numbered: [u8; 8]| [&[4][..], &carried, &numbered].concat();
    for records in [
        vec![header(max, max), row(max), row([0; 8])],
        vec![header([0; 8], max), row(max), row(max), row([0; 8])],
        vec![header(max, [0; 8]), row([0; 8]), row(max), row([0; 8])],
        vec![row(max), row([0; 8]), header(max, max)],
        vec![vec![3; 9], vec![4; 3], vec![], row([0; 8])],
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(dir.path());
        config.cipher = Cipher::disabled();
        let log: Vec<u8> = records.iter().flat_map(|record| forge(record)).collect();
        for name in ["t.wal", "t.wal.rotating"] {
            std::fs::write(dir.path().join(name), &log).unwrap();
        }
        let salvaged = Table::salvage_log(&config).await.unwrap();
        assert_eq!(salvaged.rows, rows(&[("k", None)]), "{records:?}");
        assert!(!salvaged.gaps.is_empty(), "{records:?}");
        assert!(
            Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
                .await
                .is_err()
        );
    }
}

/// Only the start of what looks like a frame is looked at before it is read whole. None that is one may be turned
/// down by that, whatever sealed it and however far its lengths are.
#[tokio::test]
async fn every_kind_of_record_is_found_after_damage() {
    let long = [b'k'; 3000];
    let aes = Cipher::from_key(&[7; 32], CipherAlgorithm::Aes256Gcm);
    // What sealed the log is no longer the key that seals.
    let rotated = Cipher::from_key(&[9; 32], Default::default())
        .with_retired_keys([&cipher()])
        .unwrap();
    let writers_and_readers = [
        (cipher(), cipher()),
        (aes.clone(), aes),
        (cipher(), rotated),
        (Cipher::disabled(), Cipher::disabled()),
    ];
    for (writer, reader) in writers_and_readers {
        let dir = tempfile::tempdir().unwrap();
        let with = |cipher: &Cipher| {
            let mut config = config(dir.path());
            config.cipher = cipher.clone();
            config
        };
        let table = Table::open(with(&writer), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .unwrap();
        put(&table, "a", "1").await;
        table.put(long.to_vec(), vec![5; 700]).await.unwrap();
        table.delete(long[..2000].to_vec()).await.unwrap();
        drop(table);
        let log = std::fs::read(dir.path().join("t.wal")).unwrap();
        let ends = ends(&log);
        let config = with(&reader);
        // Header, mark, a, the long row, the delete.
        for damaged in [2, 3] {
            let mut log = log.clone();
            // Where the record starts, after the length, the nonce and the header.
            log[ends[damaged - 1] + 4 + 25] ^= 0xFF;
            std::fs::write(dir.path().join("t.wal"), log).unwrap();
            let salvaged = Table::salvage_log(&config).await.unwrap();
            assert_eq!(salvaged.rows.len(), 2, "{:?}, {damaged}", reader.mode());
            assert!(salvaged.rows.contains_key(&long[..2000]));
        }
    }
}

/// A large row used to be passed over if the frame after it was damaged too, as well as the one before.
#[tokio::test]
async fn a_large_row_between_two_damaged_frames_is_found() {
    let dir = tempfile::tempdir().unwrap();
    let table = open(dir.path()).await;
    put(&table, "a", "1").await;
    table.put(b"large".to_vec(), vec![5; 2 << 20]).await.unwrap();
    put(&table, "b", "2").await;
    drop(table);
    let mut log = std::fs::read(dir.path().join("t.wal")).unwrap();
    let ends = ends(&log);
    log[ends[2] - 1] ^= 1;
    // Its length and its header.
    log[ends[3] + 3] = 0xFF;
    log[ends[3] + 4 + 24] = 0xFF;
    std::fs::write(dir.path().join("t.wal"), log).unwrap();
    let salvaged = Table::salvage_log(&config(dir.path())).await.unwrap();
    assert_eq!(salvaged.rows.keys().collect::<Vec<_>>(), [b"large".as_slice()]);
}

/// Older versions took keys of any length, and what tells a row from noise comes after the key.
#[tokio::test]
async fn a_row_with_a_key_of_an_older_version_is_found_after_damage() {
    let long = vec![b'k'; 1 << 20];
    let aes = Cipher::from_key(&[7; 32], CipherAlgorithm::Aes256Gcm);
    let rotated = Cipher::from_key(&[9; 32], Default::default())
        .with_retired_keys([&aes])
        .unwrap();
    let clear = Cipher::disabled();
    for (writer, reader) in [(&cipher(), &cipher()), (&aes, &aes), (&aes, &rotated), (&clear, &clear)] {
        let dir = tempfile::tempdir().unwrap();
        let written = [(b"a".to_vec(), b"1".to_vec()), (long.clone(), vec![5; 700])];
        let mut log = forged_log::log_of(writer, "t", &written);
        // The tag of the row, after the length, the nonce and the header.
        log[4 + 25] ^= 0xFF;
        std::fs::write(dir.path().join("t.wal"), log).unwrap();
        let mut config = config(dir.path());
        config.cipher = reader.clone();
        let salvaged = Table::salvage_log(&config).await.unwrap();
        assert_eq!(salvaged.rows.keys().collect::<Vec<_>>(), [&long], "{:?}", reader.mode());
    }
}

/// A large row is looked into before it is read whole, also where nothing is damaged.
#[tokio::test]
async fn large_rows_of_every_version_and_cipher_are_read() {
    let long = vec![b'k'; 3 << 19];
    let written = [
        (long.clone(), vec![5; 700]),
        (b"large".to_vec(), vec![5; 3 << 19]),
        (long.clone(), Vec::new()),
        (b"small".to_vec(), vec![5; 1]),
    ];
    let aes = Cipher::from_key(&[7; 32], CipherAlgorithm::Aes256Gcm);
    let rotated = Cipher::from_key(&[9; 32], Default::default())
        .with_retired_keys([&aes])
        .unwrap();
    let clear = Cipher::disabled();
    for (writer, reader) in [(&cipher(), &cipher()), (&aes, &aes), (&aes, &rotated), (&clear, &clear)] {
        let log = forged_log::log_of(writer, "t", &written);
        let expected: BTreeMap<_, _> = written.iter().cloned().map(|(k, v)| (k, MemValue::Put(v))).collect();
        for name in ["t.wal", "t.wal.rotating"] {
            let what = format!("{name}, {:?}", reader.mode());
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join(name), &log).unwrap();
            let mut config = config(dir.path());
            config.cipher = reader.clone();
            let read = Table::read_log(&config).await.unwrap();
            assert!(read.rows == expected && read.unreadable_bytes == 0, "{what}");
            let salvaged = Table::salvage_log(&config).await.unwrap();
            assert!(salvaged.rows == expected && salvaged.gaps.is_empty(), "{what}");
            // Which puts a log set aside back.
            let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
                .await
                .unwrap();
            assert_eq!(table.get(b"small").await.unwrap(), Some(vec![5]), "{what}");
            assert!(table.get(b"large").await.unwrap() == Some(vec![5; 3 << 19]), "{what}");
        }
    }
}
