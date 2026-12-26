//! A file or directory just created is only there after a power loss if the directory above
//! it has been synced. That can't be seen from here, except where it can't be done: in a
//! directory that takes new names and can't be opened. No write may be confirmed there.
#![cfg(unix)]
#![allow(deprecated)]

use s3db::{Backend, Cas, LocalBackend, LocalEngine, LocalParams, SpooledBackend};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

fn local(root: &Path, engine: LocalEngine) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(root.to_string_lossy().into_owned(), engine))
}

fn set_mode(dir: &Path, mode: u32) {
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// A directory of the given mode, or `None` for root, whom no mode stops.
fn dir_with(mode: u32) -> Option<tempfile::TempDir> {
    let dir = tempfile::tempdir().unwrap();
    set_mode(dir.path(), mode);
    std::fs::read_dir(dir.path()).is_err().then_some(dir)
}

#[tokio::test]
async fn a_bucket_whose_name_cannot_be_synced_takes_no_write() {
    for engine in [LocalEngine::Files, LocalEngine::Redb] {
        let Some(above) = dir_with(0o300) else { return };
        // Nor once the first attempt has been there.
        for attempt in 0..2 {
            let db = local(&above.path().join("one/bucket"), engine);
            let stored = db.put_cas("a/k", b"v".to_vec(), None).await;
            assert!(stored.is_err(), "{engine:?}, attempt {attempt}: {stored:?}");
        }
        set_mode(above.path(), 0o700);
    }
}

#[tokio::test]
async fn a_key_whose_directory_cannot_be_synced_is_not_stored() {
    let bucket = tempfile::tempdir().unwrap();
    let db = local(bucket.path(), LocalEngine::Files);
    assert_eq!(db.put_cas("a/first", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    set_mode(&bucket.path().join("a"), 0o300);
    if std::fs::read_dir(bucket.path().join("a")).is_ok() {
        return;
    }
    let stored = db.put_cas("a/b/k", b"v".to_vec(), None).await;
    set_mode(&bucket.path().join("a"), 0o700);
    assert!(stored.is_err());
}

/// The bucket was made by somebody else, in a directory that is none of its user's business.
#[tokio::test]
async fn a_bucket_that_was_there_works_below_an_unreadable_directory() {
    for engine in [LocalEngine::Files, LocalEngine::Redb] {
        let above = tempfile::tempdir().unwrap();
        std::fs::create_dir(above.path().join("bucket")).unwrap();
        set_mode(above.path(), 0o100);
        let db = local(&above.path().join("bucket"), engine);
        let stored = db.put_cas("a/k", b"v".to_vec(), None).await;
        set_mode(above.path(), 0o700);
        assert_eq!(stored.unwrap(), Cas::Ok, "{engine:?}");
    }
}

/// The store would take the write, but the spool has to have it first.
#[tokio::test]
async fn a_spool_whose_name_cannot_be_synced_confirms_nothing() {
    let Some(above) = dir_with(0o300) else { return };
    let bucket = tempfile::tempdir().unwrap();
    let store = Arc::new(local(bucket.path(), LocalEngine::Redb));
    for attempt in 0..2 {
        let spooled = SpooledBackend::new(store.clone(), above.path().join("spool"));
        let stored = spooled.put_cas("k", b"v".to_vec(), None).await;
        assert!(stored.is_err(), "attempt {attempt}: {stored:?}");
    }
    set_mode(above.path(), 0o700);
}
