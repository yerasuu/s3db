//! Local logs of LSM tables written by released tags are recovered row by row.
//!
//! `tests/fixtures/wal/<tag>/<mode>/` was written by the code of each tag, see
//! `fixtures/wal/generate/`: `unflushed` is a log no flush has touched,
//! `interrupted` is what a process that died waiting for the store during a flush
//! leaves (the log set aside and a newer one), and `after_flush` is a log that
//! goes on from a flush, next to the bucket it flushed to. Each test works on a
//! copy.

use s3db::{
    Acknowledge, BackendConfig, Cipher, CipherAlgorithm, ErrorKind, LocalEngine, LocalParams, MemValue, Table,
    TableConfig, WriterAccess, build_backend,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

/// The tags that sealed their logs, one of each format and both ends of the
/// longest one.
const SEALED: [&str; 3] = ["v0.4.1", "v0.6.3", "v0.7.1"];
const MODES: [&str; 3] = ["xchacha", "aes", "plain"];

const UNFLUSHED: [(&str, &str); 5] = [
    ("row-00", "value-00-new"),
    ("row-01", "value-01"),
    ("row-03", "value-03"),
    ("row-04", "value-04"),
    ("row-05", "value-05"),
];
const INTERRUPTED: [(&str, &str); 5] = [
    ("row-00", "value-00-new"),
    ("row-01", "value-01-new"),
    ("row-04", "value-04"),
    ("row-05", "value-05"),
    ("row-06", "value-06"),
];
const AFTER_FLUSH: [(&str, &str); 5] = [
    ("row-01", "value-01-new"),
    ("row-04", "value-04"),
    ("row-05", "value-05"),
    ("row-06", "value-06"),
    ("row-07", "value-07"),
];

fn cipher(mode: &str) -> Cipher {
    let key = [0x42; 32];
    match mode {
        "xchacha" => Cipher::from_key(&key, CipherAlgorithm::XChaCha20Poly1305),
        "aes" => Cipher::from_key(&key, CipherAlgorithm::Aes256Gcm),
        "plain" => Cipher::disabled(),
        other => panic!("unknown mode {other}"),
    }
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/wal")
        .join(name)
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// A copy of a fixture, with an empty bucket where it has none: nothing of the
/// table had reached one.
fn copy_of(name: &str) -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    copy_dir(&fixture(name), dir.path());
    std::fs::create_dir_all(dir.path().join("bucket")).unwrap();
    dir
}

// The engine whose files a fixture can hold as they are.
#[allow(deprecated)]
fn config(dir: &Path, mode: &str) -> TableConfig {
    let params = LocalParams::new(dir.join("bucket").to_str().unwrap(), LocalEngine::Files);
    let backend = build_backend(&BackendConfig::Local(params)).unwrap();
    TableConfig::new(backend, cipher(mode), "tables/events", dir.join("events.wal"))
}

async fn open(dir: &Path, mode: &str) -> anyhow::Result<Table> {
    Table::open(config(dir, mode), WriterAccess::SingleProcess, Acknowledge::InLocalLog).await
}

fn owned(rows: &[(&str, &str)]) -> Vec<(Vec<u8>, Vec<u8>)> {
    rows.iter().map(|&(key, value)| (key.into(), value.into())).collect()
}

/// The table holds `rows` and nothing else, so that no delete was lost either,
/// and keeps them through a flush of this release.
async fn assert_recovered(name: &str, mode: &str, rows: &[(&str, &str)]) {
    let dir = copy_of(name);
    let table = open(dir.path(), mode).await.expect(name);
    assert_eq!(table.scan(None, None).await.unwrap(), owned(rows), "{name}");
    for &(key, value) in rows {
        let found = table.get(key.as_bytes()).await.unwrap();
        assert_eq!(found, Some(value.into()), "{name}: {key}");
    }
    table.flush().await.expect(name);
    drop(table);
    let again = open(dir.path(), mode).await.expect(name);
    assert_eq!(again.scan(None, None).await.unwrap(), owned(rows), "{name}");
}

/// What reading the log alone tells, which neither writes nor needs the bucket.
async fn logged(name: &str, mode: &str) -> BTreeMap<Vec<u8>, MemValue> {
    let dir = copy_of(name);
    let contents = Table::read_log(&config(dir.path(), mode)).await.expect(name);
    assert_eq!((contents.unreadable_bytes, contents.missing_records), (0, 0), "{name}");
    contents.rows
}

#[tokio::test]
async fn a_log_no_flush_touched_gives_every_row_back() {
    for tag in SEALED {
        for mode in MODES {
            let name = format!("{tag}/{mode}/unflushed");
            let mut rows = logged(&name, mode).await;
            assert_eq!(rows.remove(b"row-02".as_slice()), Some(MemValue::Tombstone), "{name}");
            let rows: Vec<_> = rows.into_iter().collect();
            let expected: Vec<_> = owned(&UNFLUSHED)
                .into_iter()
                .map(|(key, value)| (key, MemValue::Put(value)))
                .collect();
            assert_eq!(rows, expected, "{name}");
            assert_recovered(&name, mode, &UNFLUSHED).await;
        }
    }
}

#[tokio::test]
async fn the_log_an_interrupted_flush_set_aside_is_recovered_under_the_newer_one() {
    for tag in SEALED {
        for mode in MODES {
            let name = format!("{tag}/{mode}/interrupted");
            assert!(fixture(&name).join("events.wal.rotating").exists(), "{name}");
            assert_recovered(&name, mode, &INTERRUPTED).await;
        }
    }
}

#[tokio::test]
async fn a_log_that_goes_on_from_a_flush_is_recovered_over_the_bucket() {
    for tag in SEALED {
        for mode in MODES {
            let name = format!("{tag}/{mode}/after_flush");
            let rows = logged(&name, mode).await;
            assert_eq!(rows.len(), 2, "{name}: {rows:?}");
            assert_recovered(&name, mode, &AFTER_FLUSH).await;
        }
    }
}

/// v0.3.0 wrote its log in the clear whatever the bucket's encryption, so it is
/// refused and kept, as `compat.rs` says of v0.4.0: nothing vouches for its rows.
#[tokio::test]
async fn a_log_v0_3_0_left_is_refused_and_kept() {
    let name = "v0.3.0/plain/unflushed";
    let left = std::fs::read(fixture(name).join("events.wal")).unwrap();
    for mode in MODES {
        let dir = copy_of(name);
        let refused = [
            open(dir.path(), mode).await.map(drop),
            Table::read_log(&config(dir.path(), mode)).await.map(drop),
        ];
        for result in refused {
            let error = result.expect_err(mode);
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{mode}: {error:#}");
            assert!(format!("{error:#}").contains("in the clear"), "{mode}: {error:#}");
        }
        assert_eq!(std::fs::read(dir.path().join("events.wal")).unwrap(), left, "{mode}");
    }
}

/// Past about 1.5 KB the first bytes of a clear log are a length that fits in it,
/// so it can't be told from a sealed one by being cut short. With encryption
/// disabled nothing is authenticated either.
#[tokio::test]
async fn a_long_log_v0_3_0_left_is_refused_and_kept() {
    for case in ["long", "delete_first", "lookalike"] {
        let name = format!("v0.3.0/plain/{case}");
        let whole = std::fs::read(fixture(&name).join("events.wal")).unwrap();
        // Where the frame such a log seems to start with ends.
        let boundary = 4 + u32::from_le_bytes(whole[..4].try_into().unwrap()) as usize;
        assert!(whole.len() > boundary, "{case}");
        // v0.3.0 only ever appended, so each of these is a log it left, or one a
        // crash left of it. The one row of `lookalike` is not cut: a log without
        // a single whole record holds nothing that was acknowledged.
        let cuts = if case == "lookalike" {
            0..0
        } else {
            boundary - 30..boundary + 31
        };
        let lengths = cuts.chain([whole.len()]);
        for len in lengths {
            for mode in MODES {
                let dir = copy_of(&name);
                let wal = dir.path().join("events.wal");
                std::fs::write(&wal, &whole[..len]).unwrap();
                let context = format!("{case}, {len} bytes, {mode}");
                let refused = [
                    open(dir.path(), mode).await.map(drop),
                    Table::read_log(&config(dir.path(), mode)).await.map(drop),
                ];
                for result in refused {
                    let error = result.expect_err(&context);
                    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{context}: {error:#}");
                    assert!(format!("{error:#}").contains("in the clear"), "{context}: {error:#}");
                }
                assert_eq!(std::fs::read(&wal).unwrap(), whole[..len], "{context}");
            }
        }
    }
}
