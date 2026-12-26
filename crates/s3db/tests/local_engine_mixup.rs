//! A `local` directory belongs to one engine: the other one has to refuse it
//! instead of showing an empty or stale bucket.
#![allow(deprecated)]

use s3db::backend::is_permanent;
use s3db::{Backend, Cas, ErrorKind, FilesBackend, LocalEngine, LocalParams, RedbBackend};
use std::path::Path;

fn params(root: &Path, engine: LocalEngine) -> LocalParams {
    LocalParams::new(root.to_string_lossy().into_owned(), engine)
}

fn files(root: &Path) -> FilesBackend {
    FilesBackend::new(&params(root, LocalEngine::Files))
}

fn redb(root: &Path) -> RedbBackend {
    RedbBackend::new(&params(root, LocalEngine::Redb))
}

#[tokio::test]
async fn redb_refuses_a_files_directory_and_creates_nothing_in_it() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        files(dir.path())
            .put_cas("nested/a", b"one".to_vec(), None)
            .await
            .unwrap(),
        Cas::Ok
    );

    let err = redb(dir.path()).list_prefix("").await.unwrap_err();
    assert!(err.to_string().contains("s3db-local-migrate"), "{err:#}");
    redb(dir.path()).put_cas("b", b"two".to_vec(), None).await.unwrap_err();
    assert!(!dir.path().join("s3db.redb").exists());

    assert_eq!(files(dir.path()).get("nested/a").await.unwrap().0, b"one");
}

/// What a migration that died before committing leaves behind.
#[tokio::test]
async fn a_database_with_nothing_committed_counts_for_neither_engine() {
    let dir = tempfile::tempdir().unwrap();
    let store = files(dir.path());
    assert_eq!(store.put_cas("a", b"one".to_vec(), None).await.unwrap(), Cas::Ok);
    drop(redb::Database::create(dir.path().join("s3db.redb")).unwrap());

    assert_eq!(store.get("a").await.unwrap().0, b"one");
    assert_eq!(store.list_prefix("").await.unwrap(), [("a".to_string(), 3)]);
    redb(dir.path()).get("a").await.unwrap_err();
}

#[tokio::test]
async fn files_refuses_a_redb_directory() {
    let dir = tempfile::tempdir().unwrap();
    let store = files(dir.path());
    assert!(store.list_prefix("").await.unwrap().is_empty());

    let database = redb(dir.path());
    assert_eq!(database.put_cas("a", b"one".to_vec(), None).await.unwrap(), Cas::Ok);
    // Open by its owner, then closed, and by a `files` backend built before
    // the database existed, like a process still running during a migration.
    store.list_prefix("").await.unwrap_err();
    drop(database);
    store.get("a").await.unwrap_err();
    store.put_cas("b", b"two".to_vec(), None).await.unwrap_err();
    store.delete("a").await.unwrap_err();
    store.list_page("", None, 10).await.unwrap_err();

    assert_eq!(redb(dir.path()).get("a").await.unwrap().0, b"one");
}

#[tokio::test]
async fn the_database_name_is_not_an_object_of_the_files_engine() {
    let dir = tempfile::tempdir().unwrap();
    let store = files(dir.path());
    std::fs::write(dir.path().join("s3db.redb"), b"").unwrap();

    assert!(store.list_prefix("").await.unwrap().is_empty());
    assert_eq!(store.get("s3db.redb").await.unwrap(), (Vec::new(), None));
    store.put_cas("s3db.redb", b"x".to_vec(), None).await.unwrap_err();
    store.delete("s3db.redb").await.unwrap().ensure_complete().unwrap();
    assert!(dir.path().join("s3db.redb").exists());
}

/// Releases up to 0.6.3 accepted the name, and such an object has a counter.
#[tokio::test]
async fn an_object_stored_under_the_database_name_stays_readable() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("s3db.redb"), b"mine").unwrap();
    std::fs::write(dir.path().join("s3db.redb.s3dbrev"), b"1").unwrap();
    let store = files(dir.path());

    assert_eq!(store.get("s3db.redb").await.unwrap().0, b"mine");
    assert_eq!(store.list_prefix("").await.unwrap(), [("s3db.redb".to_string(), 4)]);
}

fn remove_all(dir: &Path, suffix: &str) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            remove_all(&path, suffix);
        } else if path.to_string_lossy().ends_with(suffix) {
            std::fs::remove_file(path).unwrap();
        }
    }
}

/// As in a directory copied without them. It opened as an empty bucket.
#[tokio::test]
async fn redb_refuses_a_files_directory_that_lost_its_counters() {
    for is_without_locks in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = files(dir.path());
        let key = if is_without_locks {
            ".conf/encryption.json"
        } else {
            "nested/a"
        };
        assert_eq!(store.put_cas(key, b"one".to_vec(), None).await.unwrap(), Cas::Ok);
        remove_all(dir.path(), ".s3dbrev");
        if is_without_locks {
            remove_all(dir.path(), ".s3dblock");
        }

        let err = redb(dir.path()).list_prefix("").await.unwrap_err();
        assert!(err.to_string().contains("s3db-local-migrate"), "{err:#}");
        assert!(!dir.path().join("s3db.redb").exists());
        assert_eq!(store.get(key).await.unwrap().0, b"one");
    }
}

/// Nothing is left to miss there, and no release of this crate wrote the stray file.
#[tokio::test]
async fn redb_opens_a_directory_with_nothing_of_the_files_engine() {
    let dir = tempfile::tempdir().unwrap();
    let store = files(dir.path());
    assert_eq!(store.put_cas("nested/a", b"one".to_vec(), None).await.unwrap(), Cas::Ok);
    store.delete("nested/a").await.unwrap().ensure_complete().unwrap();
    std::fs::write(dir.path().join(".gitkeep"), b"").unwrap();
    std::fs::write(dir.path().join("README"), b"the data of the server").unwrap();

    let database = redb(dir.path());
    assert!(database.list_prefix("").await.unwrap().is_empty());
}

/// The directory and the configured engine don't match: the caller's setting is
/// what has to change, and the store turned nothing down.
#[tokio::test]
async fn the_wrong_engine_is_a_configuration_error() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        files(dir.path()).put_cas("a", b"one".to_vec(), None).await.unwrap(),
        Cas::Ok
    );
    let error = redb(dir.path()).get("a").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
    assert!(is_permanent(&error), "{error:#}");

    let dir = tempfile::tempdir().unwrap();
    let database = redb(dir.path());
    assert_eq!(database.put_cas("a", b"one".to_vec(), None).await.unwrap(), Cas::Ok);
    // Open by its owner, then closed.
    let open = files(dir.path()).get("a").await.unwrap_err();
    drop(database);
    let closed = files(dir.path()).get("a").await.unwrap_err();
    for error in [open, closed] {
        assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
        assert!(is_permanent(&error), "{error:#}");
    }
}
