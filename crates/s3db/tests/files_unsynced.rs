//! With the `files` engine, a write that changed the files and then couldn't sync their
//! directory, or died before it, leaves something that the next power loss can take back.
//! Nobody may be given that before it is synced.
//!
//! A directory that takes new names and can't be opened stands in for the lost sync.
#![cfg(unix)]
#![allow(deprecated)]

use s3db::{Backend, Cas, LocalBackend, LocalEngine, LocalParams};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

fn files(root: &Path) -> LocalBackend {
    let root = root.to_string_lossy().into_owned();
    LocalBackend::new(&LocalParams::new(root, LocalEngine::Files))
}

async fn create(db: &LocalBackend, key: &str) {
    assert_eq!(db.put_cas(key, b"v".to_vec(), None).await.unwrap(), Cas::Ok);
}

fn set_mode(dir: &Path, mode: u32) {
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// Makes `dir` impossible to sync. `false` for root, whom no mode stops.
fn stop_syncs(dir: &Path) -> bool {
    set_mode(dir, 0o300);
    std::fs::read_dir(dir).is_err()
}

/// What the lock file of `key` has in it: nothing, unless a write didn't get to its end.
fn lock_of(root: &Path, key: &str) -> Vec<u8> {
    std::fs::read(root.join(format!("{key}.s3dblock"))).unwrap()
}

#[tokio::test]
async fn what_a_write_left_unsynced_is_not_read_until_it_is() {
    let bucket = tempfile::tempdir().unwrap();
    let dir = bucket.path().join("a");
    let writer = files(bucket.path());
    assert_eq!(writer.put_cas("a/k", b"old".to_vec(), None).await.unwrap(), Cas::Ok);
    let etag = writer.get("a/k").await.unwrap().1.unwrap();
    if !stop_syncs(&dir) {
        return;
    }
    let written = writer.put_cas("a/k", b"new".to_vec(), Some(&etag)).await;

    // The writer itself, and a process that knows nothing of it.
    let other = files(bucket.path());
    for db in [&writer, &other] {
        let read = db.get("a/k").await;
        assert!(read.is_err(), "{read:?}");
        assert!(db.get_range("a/k", 0, 1).await.is_err());
        // Would say that somebody else has written.
        let conflict = db.put_cas("a/k", b"x".to_vec(), Some("1")).await;
        assert!(conflict.is_err(), "{conflict:?}");
    }
    set_mode(&dir, 0o700);
    assert!(written.is_err());

    let (body, now) = other.get("a/k").await.unwrap();
    assert_eq!(body, b"old");
    assert_ne!(now.as_deref(), Some(etag.as_str()));
    assert_eq!(lock_of(bucket.path(), "a/k"), b"");
    // Made up for once, so that later reads don't sync again.
    assert!(stop_syncs(&dir));
    let again = other.get("a/k").await;
    set_mode(&dir, 0o700);
    assert_eq!(again.unwrap(), (body, now));
}

#[tokio::test]
async fn a_delete_left_unsynced_does_not_read_as_done() {
    let bucket = tempfile::tempdir().unwrap();
    let dir = bucket.path().join("a");
    let db = files(bucket.path());
    create(&db, "a/k").await;
    if !stop_syncs(&dir) {
        return;
    }
    let deleted = db.delete("a/k").await.unwrap();
    let read = files(bucket.path()).get("a/k").await;
    set_mode(&dir, 0o700);
    assert_eq!(deleted.confirmed, 0);
    assert!(read.is_err(), "{read:?}");
    assert_eq!(files(bucket.path()).get("a/k").await.unwrap(), (Vec::new(), None));
}

/// What it finds in the lock file and what it puts there itself don't add up.
#[tokio::test]
async fn a_write_after_one_left_unsynced_leaves_nothing_behind() {
    let bucket = tempfile::tempdir().unwrap();
    let dir = bucket.path().join("a");
    let db = files(bucket.path());
    create(&db, "a/k").await;
    let lock = dir.join("k.s3dblock");
    std::fs::write(&lock, [0]).unwrap();
    // Not from `get`, which would leave the write nothing to find.
    let etag = std::fs::read_to_string(dir.join("k.s3dbrev")).unwrap();
    assert_eq!(db.put_cas("a/k", b"w".to_vec(), Some(&etag)).await.unwrap(), Cas::Ok);
    assert_eq!(lock_of(bucket.path(), "a/k"), b"");
}

/// Whoever could sync the directory wouldn't notice that a read of this did it.
#[tokio::test]
async fn reading_what_was_written_whole_syncs_nothing() {
    let bucket = tempfile::tempdir().unwrap();
    let db = files(bucket.path());
    create(&db, "a/k").await;
    create(&db, "a/gone").await;
    assert_eq!(db.delete("a/gone").await.unwrap().confirmed, 1);
    for key in ["a/k", "a/gone"] {
        assert_eq!(lock_of(bucket.path(), key), b"", "{key}");
    }
    let dir = bucket.path().join("a");
    if !stop_syncs(&dir) {
        return;
    }
    let read = files(bucket.path()).get("a/k").await;
    set_mode(&dir, 0o700);
    assert_eq!(read.unwrap().0, b"v");
}

/// A bucket that was made read-only after a crash can still be read, by syncing each time.
#[tokio::test]
async fn a_reader_that_cannot_write_reads_what_was_left() {
    let bucket = tempfile::tempdir().unwrap();
    let db = files(bucket.path());
    create(&db, "a/k").await;
    let lock = bucket.path().join("a/k.s3dblock");
    // As a process that died before its sync leaves it.
    std::fs::write(&lock, [0]).unwrap();
    set_mode(&lock, 0o400);
    for _ in 0..2 {
        assert_eq!(db.get("a/k").await.unwrap().0, b"v");
    }
    assert_eq!(db.list_prefix("a/").await.unwrap(), [("a/k".to_string(), 1)]);
}

/// Releases up to 0.6.3 took such names, and the lock of `k` is then the object.
#[tokio::test]
async fn an_object_in_the_place_of_a_lock_file_is_left_alone() {
    let bucket = tempfile::tempdir().unwrap();
    std::fs::write(bucket.path().join("k.s3dblock"), b"1").unwrap();
    std::fs::write(bucket.path().join("k.s3dblock.s3dbrev"), b"7").unwrap();
    let db = files(bucket.path());
    create(&db, "k").await;
    assert_eq!(db.get("k").await.unwrap().0, b"v");
    assert_eq!(db.get("k.s3dblock").await.unwrap(), (b"1".to_vec(), Some("7".into())));
}
