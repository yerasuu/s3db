use crate::common;
use s3db::backend::{Backend, Cas};
use s3db::spool::*;
use std::sync::Arc;

fn local(root: &std::path::Path) -> Arc<dyn Backend> {
    Arc::new(common::files_backend(root))
}

fn spool_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    match std::fs::read_dir(root) {
        Ok(entries) => entries
            .map(|e| e.unwrap().path())
            .filter(|path| path.is_file())
            .collect(),
        Err(_) => Vec::new(),
    }
}

/// The bug that made this a file per instance: `redb` locks its file, so two
/// backends on one spool directory used to fail every write of the second.
#[tokio::test]
async fn two_instances_on_one_spool_root_both_write() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(&dir.path().join("data"));
    let first = SpooledBackend::new(Arc::clone(&inner), dir.path().join("spool"));
    let second = SpooledBackend::new(inner, dir.path().join("spool"));

    assert_eq!(first.put_cas("a", b"1".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!(second.put_cas("b", b"2".to_vec(), None).await.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn dropping_an_instance_with_nothing_pending_removes_its_file() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let spooled = SpooledBackend::new(local(&dir.path().join("data")), &root);

    assert_eq!(spooled.put_cas("k", b"value".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!(spool_files(&root).len(), 1);
    drop(spooled);

    assert!(spool_files(&root).is_empty());
}
