//! `Backend::get_stream` must not destroy the file it reads from, when the destination is that file.
#![cfg(feature = "streaming")]
#![allow(deprecated)]

use s3db::{Backend, ErrorKind, FilesBackend, LocalEngine, LocalParams, RedbBackend};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};

fn params(root: &Path, engine: LocalEngine) -> LocalParams {
    LocalParams::new(root.to_string_lossy().into_owned(), engine)
}

async fn refused(backend: &dyn Backend, dest: &Path) {
    let error = backend.get_stream("k", dest).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
    assert_eq!(
        backend.get("k").await.unwrap().0,
        b"the only copy",
        "{}",
        dest.display()
    );
}

#[tokio::test]
async fn files_does_not_write_over_the_object_it_reads() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    let backend = FilesBackend::new(&params(&root, LocalEngine::Files));
    let _ = backend.put_cas("k", b"the only copy".to_vec(), None).await.unwrap();
    let data = root.join("k");
    let (symlink, hard_link) = (dir.path().join("symlink"), dir.path().join("hard_link"));
    std::os::unix::fs::symlink(&data, &symlink).unwrap();
    std::fs::hard_link(&data, &hard_link).unwrap();
    // Written in place, not renamed over.
    let held = std::fs::File::open(&data).unwrap();
    let descriptor = PathBuf::from(format!("/proc/self/fd/{}", held.as_raw_fd()));
    for dest in [&descriptor, &data, &symlink, &hard_link] {
        refused(&backend, dest).await;
    }
}

/// Every object is in the one file there.
#[tokio::test]
async fn redb_does_not_write_over_its_database() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    let backend = RedbBackend::new(&params(&root, LocalEngine::Redb));
    let _ = backend.put_cas("k", b"the only copy".to_vec(), None).await.unwrap();
    let database = root.join("s3db.redb");
    let symlink = dir.path().join("symlink");
    std::os::unix::fs::symlink(&database, &symlink).unwrap();
    let held = std::fs::File::open(&database).unwrap();
    let descriptor = PathBuf::from(format!("/proc/self/fd/{}", held.as_raw_fd()));
    for dest in [&descriptor, &database, &symlink] {
        let before = std::fs::metadata(&database).unwrap().len();
        refused(&backend, dest).await;
        assert_eq!(std::fs::metadata(&database).unwrap().len(), before);
    }
}

/// What is written in place and isn't the source is still emptied first.
#[tokio::test]
async fn another_file_named_by_its_descriptor_gets_the_object_and_no_more() {
    let dir = tempfile::tempdir().unwrap();
    let backend = FilesBackend::new(&params(&dir.path().join("root"), LocalEngine::Files));
    let _ = backend.put_cas("k", b"short".to_vec(), None).await.unwrap();
    let other = dir.path().join("other");
    std::fs::write(&other, b"something much longer").unwrap();
    let held = std::fs::File::open(&other).unwrap();
    let descriptor = PathBuf::from(format!("/proc/self/fd/{}", held.as_raw_fd()));
    backend.get_stream("k", &descriptor).await.unwrap();
    assert_eq!(std::fs::read(&other).unwrap(), b"short");
}
