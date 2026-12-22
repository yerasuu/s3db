//! An acknowledged write to an LSM `Table` stays readable and survives a
//! restart, whatever happens to the WAL append or the flush around it.

use s3db::{Backend, Cipher, LocalBackend, LocalEngine, LocalParams, Table, TableConfig};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

fn cipher() -> Cipher {
    Cipher::derive("lsm durability passphrase", &[5u8; 16]).unwrap()
}

#[allow(deprecated)]
fn bucket(dir: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams {
        bucket: dir.join("bucket").to_string_lossy().into_owned(),
        engine: LocalEngine::Files,
    }))
}

fn wal_path(dir: &Path) -> PathBuf {
    dir.join("t.wal")
}

fn config(backend: Arc<dyn Backend>, dir: &Path) -> TableConfig {
    TableConfig::new(backend, cipher(), "t", wal_path(dir))
}

async fn open(dir: &Path) -> Table {
    Table::open(config(bucket(dir), dir)).await.unwrap()
}

/// A log holding `a` and `b`, plus the offset `b`'s frame starts at.
async fn log_with_two_rows(dir: &Path) -> (Vec<u8>, usize) {
    let table = open(dir).await;
    table.put(b"a".to_vec(), vec![1; 64]).await.unwrap();
    let second_frame = std::fs::read(wal_path(dir)).unwrap().len();
    table.put(b"b".to_vec(), vec![2; 64]).await.unwrap();
    (std::fs::read(wal_path(dir)).unwrap(), second_frame)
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

        let table = Table::open(config(bucket(dir.path()), dir.path()))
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

        let opened = Table::open(config(bucket(dir.path()), dir.path())).await;
        assert!(opened.is_err(), "{name}: opened without the row after the damage");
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
#[cfg(unix)]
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

#[cfg(unix)]
#[tokio::test]
async fn a_put_the_disk_has_no_room_for_is_not_acknowledged() {
    let dir = tempfile::tempdir().unwrap();
    // The limit makes the kernel cut the write short, like a full disk does.
    // SIGXFSZ has to be ignored for that to be an error and not a kill.
    let child = std::process::Command::new("sh")
        .args(["-c", "trap '' XFSZ; ulimit -f 64; exec \"$0\" \"$@\""])
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", "put_past_the_file_size_limit", "--ignored"])
        .env("S3DB_LSM_LIMITED_DIR", dir.path())
        .output()
        .unwrap();
    assert!(child.status.success(), "{}", String::from_utf8_lossy(&child.stdout));

    let table = open(dir.path()).await;
    assert_eq!(table.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    assert_eq!(table.get(b"b").await.unwrap(), Some(b"2".to_vec()));
    assert_eq!(table.get(b"big").await.unwrap(), None);
}
