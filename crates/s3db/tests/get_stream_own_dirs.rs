//! Neither a download of any backend nor `Cipher` writes into what the library keeps data in: a spool, a
//! disk cache, the files of an LSM log or a local bucket, whoever writes.
#![cfg(feature = "streaming")]
#![allow(deprecated)]

use s3db::{
    Acknowledge, Backend, CacheBacking, CacheConfig, CachedBackend, Cipher, ErrorKind, FilesBackend, LocalEngine,
    LocalParams, RedbBackend, SpooledBackend, Table, TableConfig, WriterAccess,
};
use std::collections::BTreeMap;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn params(root: &Path, engine: LocalEngine) -> LocalParams {
    LocalParams::new(root.to_string_lossy().into_owned(), engine)
}

/// The store to download from, which has nothing to do with the directories under test.
async fn source(dir: &Path) -> Arc<dyn Backend> {
    let backend = FilesBackend::new(&params(&dir.join("source"), LocalEngine::Files));
    let _ = backend.put_cas("k", b"object".to_vec(), None).await.unwrap();
    Arc::new(backend)
}

/// Every file below `dir`, with what is in it.
fn files_below(dir: &Path, found: &mut BTreeMap<PathBuf, Vec<u8>>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            files_below(&entry.path(), found);
        } else {
            found.insert(entry.path(), std::fs::read(entry.path()).unwrap());
        }
    }
}

fn snapshot(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    files_below(dir, &mut found);
    found
}

async fn refused(backend: &dyn Backend, kept: &Path, dest: &Path) {
    let before = snapshot(kept);
    let error = backend
        .get_stream("k", dest)
        .await
        .expect_err(&format!("{} was written", dest.display()));
    assert_eq!(
        ErrorKind::of(&error),
        ErrorKind::InvalidInput,
        "{}: {error:#}",
        dest.display()
    );
    assert_eq!(before, snapshot(kept), "{}", dest.display());
}

async fn written(backend: &dyn Backend, dest: &Path) {
    backend.get_stream("k", dest).await.unwrap();
    assert_eq!(std::fs::read(dest).unwrap(), b"object");
}

/// Refused: every file below `kept`, new ones, and the names that lead there.
async fn nothing_below_is_written(backend: &dyn Backend, outer: &Path, kept: &Path) {
    let alias = outer.join(format!("to_{}", kept.file_name().unwrap().to_string_lossy()));
    symlink(kept, &alias).unwrap();
    let mut inside: Vec<PathBuf> = snapshot(kept).into_keys().collect();
    inside.extend([kept.join("new"), alias.join("new")]);
    for dest in inside {
        refused(backend, kept, &dest).await;
    }
    written(backend, &outer.join("outside")).await;
}

#[tokio::test]
async fn a_spool_is_not_written_by_any_backend() {
    let dir = tempfile::tempdir().unwrap();
    let source = source(dir.path()).await;
    let root = dir.path().join("spool");
    // What a process before this one left there, not looked at yet.
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("left"), b"unsent").unwrap();
    let spooled = SpooledBackend::new(Arc::clone(&source), &root);
    refused(&*source, &root, &root.join("left")).await;

    spooled.enqueue("queued", b"unsent".to_vec(), None).await.unwrap();
    nothing_below_is_written(&*source, dir.path(), &root).await;
    refused(&spooled, &root, &root.join("new")).await;

    // What is queued stays data after whoever queued it is gone.
    drop(spooled);
    refused(&*source, &root, &root.join("left")).await;
}

#[tokio::test]
async fn a_disk_cache_is_not_written_by_any_backend() {
    let dir = tempfile::tempdir().unwrap();
    let source = source(dir.path()).await;
    let (disk, redb) = (dir.path().join("disk"), dir.path().join("redb"));
    let cached = [CacheBacking::disk(&disk), CacheBacking::redb(&redb)]
        .map(|backing| CachedBackend::new(Arc::clone(&source), CacheConfig::default().with_backing(backing)));
    for backend in &cached {
        backend.get("k").await.unwrap();
    }
    for (backend, root) in cached.iter().zip([&disk, &redb]) {
        nothing_below_is_written(&*source, dir.path(), root).await;
        refused(backend, root, &root.join("new")).await;
        std::fs::remove_file(dir.path().join("outside")).unwrap();
    }
}

#[tokio::test]
async fn a_local_bucket_is_not_written_by_another_backend() {
    let dir = tempfile::tempdir().unwrap();
    let source = source(dir.path()).await;
    let (files, redb) = (dir.path().join("files"), dir.path().join("redb"));
    let kept = FilesBackend::new(&params(&files, LocalEngine::Files));
    let _ = kept.put_cas("k", b"kept".to_vec(), None).await.unwrap();
    let database = RedbBackend::new(&params(&redb, LocalEngine::Redb));
    let _ = database.put_cas("k", b"kept".to_vec(), None).await.unwrap();

    refused(&*source, &files, &files.join("k")).await;
    refused(&*source, &files, &files.join("new")).await;
    // The database says by itself that it was closed properly, so only new names are compared.
    let error = source.get_stream("k", &redb.join("s3db.redb")).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
    assert_eq!(database.get("k").await.unwrap().0, b"kept");
}

#[tokio::test]
async fn the_files_of_a_log_are_not_written_by_any_backend() {
    let dir = tempfile::tempdir().unwrap();
    let source = source(dir.path()).await;
    let logs = dir.path().join("logs");
    std::fs::create_dir_all(logs.join("downloads")).unwrap();
    let cipher = Cipher::derive("own directories passphrase", &[7u8; 16]).unwrap();
    let config = TableConfig::new(Arc::clone(&source), cipher, "t", logs.join("t.wal"));
    let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    table.put(b"row".to_vec(), b"only in the log".to_vec()).await.unwrap();

    let alias = dir.path().join("to_logs");
    symlink(&logs, &alias).unwrap();
    let to_log = dir.path().join("to_log");
    symlink(logs.join("t.wal"), &to_log).unwrap();
    let mut inside = ["t.wal", "t.wal.lock", "t.wal.rotating", "t.wal.damaged-1"]
        .map(|name| logs.join(name))
        .to_vec();
    inside.extend([alias.join("t.wal"), to_log]);
    for dest in inside {
        refused(&*source, &logs, &dest).await;
    }
    // The directory is the caller's: only the log's own names are kept.
    for dest in [logs.join("new"), logs.join("t.walnut"), logs.join("downloads/t.wal")] {
        written(&*source, &dest).await;
    }
}

/// `Cipher` knows of no store, and still writes into none of their directories.
#[tokio::test]
async fn a_cipher_writes_into_none_of_those_directories() {
    let dir = tempfile::tempdir().unwrap();
    let source = source(dir.path()).await;
    let (bucket, root) = (dir.path().join("bucket"), dir.path().join("spool"));
    let kept = FilesBackend::new(&params(&bucket, LocalEngine::Files));
    let _ = kept.put_cas("k", b"kept".to_vec(), None).await.unwrap();
    let spooled = SpooledBackend::new(Arc::clone(&source), &root);
    spooled.enqueue("queued", b"unsent".to_vec(), None).await.unwrap();

    let cipher = Cipher::derive("own directories passphrase", &[7u8; 16]).unwrap();
    let (plain, sealed) = (dir.path().join("plain"), dir.path().join("sealed"));
    std::fs::write(&plain, b"plaintext").unwrap();
    cipher.seal_stream("aad", &plain, &sealed).await.unwrap();
    let alias = dir.path().join("alias");
    symlink(&bucket, &alias).unwrap();

    for (kept, dest) in [
        (&bucket, bucket.join("k")),
        (&bucket, alias.join("new")),
        (&root, root.join("new")),
    ] {
        let before = snapshot(kept);
        for result in [
            cipher.seal_stream("aad", &plain, &dest).await,
            cipher.open_stream("aad", &sealed, &dest).await,
        ] {
            let error = result.expect_err(&format!("{} was written", dest.display()));
            let io = error.downcast_ref::<std::io::Error>().map(std::io::Error::kind);
            assert_eq!(io, Some(std::io::ErrorKind::InvalidInput), "{error:#}");
        }
        assert_eq!(before, snapshot(kept), "{}", dest.display());
    }
}
