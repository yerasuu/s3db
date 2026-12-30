//! The `files` engine follows no symbolic link inside its bucket: whatever comes to one fails, and no listing leaves
//! out what is behind it without a sign.
#![allow(deprecated)]

use s3db::{Backend, ErrorKind, FilesBackend, LocalEngine, LocalParams};
use std::os::unix::fs::symlink;
use std::path::Path;

fn files(root: &Path) -> FilesBackend {
    FilesBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Files,
    ))
}

fn assert_link_error<T: std::fmt::Debug>(result: anyhow::Result<T>, what: &str) {
    let error = result.expect_err(what);
    assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{what}: {error:#}");
    assert!(format!("{error:#}").contains("symbolic link"), "{what}: {error:#}");
}

/// What is in `dir`, by name.
fn contents(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut found: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            (name, std::fs::read(entry.path()).unwrap())
        })
        .collect();
    found.sort();
    found
}

/// Every call that comes to the link `name` of the bucket fails, and leaves what is behind it as it was.
async fn nothing_goes_through(backend: &FilesBackend, name: &str) {
    let inside = format!("{name}/k");
    assert_link_error(backend.get(&inside).await, "get");
    assert_link_error(backend.get_range(&inside, 0, 1).await, "get_range");
    assert_link_error(backend.put_cas(&inside, b"new".to_vec(), None).await, "create");
    assert_link_error(backend.put_cas(&inside, b"new".to_vec(), Some("1")).await, "update");
    assert_link_error(
        backend
            .put_cas(&format!("{name}/deeper/k"), b"new".to_vec(), None)
            .await,
        "create further down",
    );
    assert_link_error(backend.delete(&inside).await, "delete");
    assert_link_error(backend.delete_cas(&inside, "1").await, "delete_cas");
    assert_link_error(backend.list_prefix("").await, "list all");
    assert_link_error(backend.list_prefix(&format!("{name}/")).await, "list below");
    assert_link_error(backend.list_page(name, None, 10).await, "list a page");
    assert_link_error(backend.check_counters().await, "check counters");
    assert_link_error(backend.etag_floor().await, "etag floor");
}

#[tokio::test]
async fn a_linked_directory_is_not_followed() {
    let dir = tempfile::tempdir().unwrap();
    let (root, outside) = (dir.path().join("root"), dir.path().join("outside"));
    let backend = files(&root);
    // Written as a directory of the bucket, then moved away and linked back.
    let _ = backend.put_cas("moved/k", b"value".to_vec(), None).await.unwrap();
    let _ = backend.put_cas("kept/k", b"value".to_vec(), None).await.unwrap();
    std::fs::rename(root.join("moved"), &outside).unwrap();
    symlink(&outside, root.join("moved")).unwrap();
    let before = contents(&outside);

    nothing_goes_through(&backend, "moved").await;
    assert_eq!(contents(&outside), before);
    // What has no link on the way is as it was.
    assert_eq!(backend.get("kept/k").await.unwrap().0, b"value");
    assert_eq!(backend.list_prefix("kept/").await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_link_that_leads_nowhere_is_not_an_empty_directory() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    let backend = files(&root);
    let _ = backend.put_cas("kept", b"value".to_vec(), None).await.unwrap();
    symlink(dir.path().join("not there"), root.join("away")).unwrap();
    nothing_goes_through(&backend, "away").await;
    assert!(!dir.path().join("not there").exists());
}

#[tokio::test]
async fn a_linked_object_counter_or_lock_is_not_followed() {
    for suffix in ["", ".s3dbrev", ".s3dblock"] {
        let dir = tempfile::tempdir().unwrap();
        let (root, outside) = (dir.path().join("root"), dir.path().join("outside"));
        let backend = files(&root);
        let _ = backend.put_cas("k", b"value".to_vec(), None).await.unwrap();
        let file = root.join(format!("k{suffix}"));
        std::fs::rename(&file, &outside).unwrap();
        symlink(&outside, &file).unwrap();
        let before = std::fs::read(&outside).unwrap();

        assert_link_error(backend.get("k").await, suffix);
        assert_link_error(backend.put_cas("k", b"new".to_vec(), Some("1")).await, suffix);
        assert_link_error(backend.delete("k").await, suffix);
        assert_link_error(backend.list_prefix("").await, suffix);
        assert_eq!(std::fs::read(&outside).unwrap(), before);
        assert!(file.is_symlink());
    }
}

#[tokio::test]
async fn the_bucket_itself_may_be_a_link() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("real")).unwrap();
    symlink(dir.path().join("real"), dir.path().join("root")).unwrap();
    let backend = files(&dir.path().join("root"));
    let _ = backend.put_cas("dir/k", b"value".to_vec(), None).await.unwrap();
    assert_eq!(backend.get("dir/k").await.unwrap().0, b"value");
    assert_eq!(backend.list_prefix("").await.unwrap().len(), 1);
}
