//! Where the file system refuses to sync a directory, as an SMB share does, a power loss can
//! take away a file that was written: nothing may be confirmed there, nor left half done.
//!
//! No such file system can be mounted from a test, so each one runs itself again under a
//! library that has `fsync` refuse directories, after setting up what is to be there.
#![cfg(all(target_os = "linux", target_env = "gnu"))]
#![allow(deprecated)]

use s3db::backend::is_permanent;
use s3db::{
    Acknowledge, Backend, Cas, Cipher, ErrorKind, FilesBackend, LocalBackend, LocalEngine, LocalParams, SpooledBackend,
    Table, TableConfig, WriterAccess,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

const ROOT_VAR: &str = "S3DB_TEST_UNSYNCABLE_ROOT";
const SHIM: &str = r#"
#define _GNU_SOURCE
#include <errno.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>
int fsync(int fd) {
    struct stat found;
    if (fstat(fd, &found) == 0 && S_ISDIR(found.st_mode)) {
        errno = EINVAL;
        return -1;
    }
    return (int)syscall(SYS_fsync, fd);
}
"#;

/// Runs the ignored test `name` of this binary over `root`, with no directory to be synced.
fn run_unsyncable(name: &str, root: &Path) {
    let scratch = tempfile::tempdir().unwrap();
    let (source, library) = (scratch.path().join("shim.c"), scratch.path().join("shim.so"));
    std::fs::write(&source, SHIM).unwrap();
    // The one that Rust links with, so it is there.
    let built = Command::new("cc")
        .args(["-shared", "-fPIC", "-o"])
        .args([&library, &source])
        .status()
        .unwrap();
    assert!(built.success());
    let ran = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--ignored", "--nocapture"])
        .env("LD_PRELOAD", &library)
        .env(ROOT_VAR, root)
        .output()
        .unwrap();
    let out = String::from_utf8_lossy(&ran.stdout);
    let err = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success() && out.contains("1 passed"), "{out}\n{err}");
}

/// The root given by [`run_unsyncable`], `None` if somebody runs the ignored tests by hand.
fn unsyncable_root() -> Option<PathBuf> {
    let root = PathBuf::from(std::env::var_os(ROOT_VAR)?);
    let synced = std::fs::File::open(&root).unwrap().sync_all();
    assert!(synced.is_err(), "the library isn't in use");
    Some(root)
}

fn params(root: &Path, engine: LocalEngine) -> LocalParams {
    LocalParams::new(root.to_string_lossy().into_owned(), engine)
}

fn local(root: &Path, engine: LocalEngine) -> LocalBackend {
    LocalBackend::new(&params(root, engine))
}

fn table_config(root: &Path) -> TableConfig {
    let bucket = Arc::new(local(&root.join("bucket"), LocalEngine::Redb));
    let cipher = Cipher::from_key(&[7; 32], Default::default());
    TableConfig::new(bucket, cipher, "t", root.join("logs/t.wal"))
}

/// Every file and directory below `dir`, with what is in the files.
fn tree(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.append(&mut tree(&path));
            found.insert(path, None);
        } else {
            let contents = std::fs::read(&path).unwrap();
            found.insert(path, Some(contents));
        }
    }
    found
}

#[track_caller]
fn assert_refused<T: std::fmt::Debug>(result: anyhow::Result<T>) {
    let error = result.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
    assert!(is_permanent(&error), "{error:#}");
    assert!(
        format!("{error:#}").contains("refuses to sync a directory"),
        "{error:#}"
    );
}

/// Every write there is, over a bucket that holds `v` at `a/k`.
async fn assert_reads_and_takes_no_write(db: &LocalBackend, source: &Path) {
    let (body, etag) = db.get("a/k").await.unwrap();
    assert_eq!(body, b"v");
    let etag = etag.unwrap();
    assert_eq!(db.get_range("a/k", 0, 1).await.unwrap(), b"v");
    assert_eq!(db.list_prefix("a/k").await.unwrap(), [("a/k".to_string(), 1)]);

    for key in ["a/new", "new", "b/c/new"] {
        assert_refused(db.put_cas(key, b"w".to_vec(), None).await);
    }
    assert_refused(db.put_cas("a/k", b"w".to_vec(), Some(&etag)).await);
    assert_refused(db.delete("a/k").await);
    assert_refused(db.delete_many(&["a/k".to_string()]).await);
    assert_refused(db.delete_cas("a/k", &etag).await);
    #[cfg(feature = "streaming")]
    assert_refused(db.put_stream("a/k", source).await);
    #[cfg(not(feature = "streaming"))]
    let _ = source;

    assert_eq!(db.get("a/k").await.unwrap(), (b"v".to_vec(), Some(etag)));
}

async fn bucket_with_a_value(engine: LocalEngine) -> tempfile::TempDir {
    let bucket = tempfile::tempdir().unwrap();
    let db = local(bucket.path(), engine);
    assert_eq!(db.put_cas("a/k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    bucket
}

#[tokio::test]
async fn files_takes_no_write_and_still_reads() {
    let bucket = bucket_with_a_value(LocalEngine::Files).await;
    // One that lost its counter, for the repair, and one copied here without its lock, which
    // a read makes.
    std::fs::write(bucket.path().join("a/uncounted"), b"u").unwrap();
    std::fs::write(bucket.path().join("a/uncounted.s3dblock"), b"").unwrap();
    std::fs::write(bucket.path().join("a/unlocked"), b"u").unwrap();
    std::fs::write(bucket.path().join("a/unlocked.s3dbrev"), b"7").unwrap();
    let mut before = tree(bucket.path());
    run_unsyncable("files_child", bucket.path());
    before.insert(bucket.path().join("a/unlocked.s3dblock"), Some(Vec::new()));
    assert_eq!(tree(bucket.path()), before);
}

#[tokio::test]
#[ignore = "run by files_takes_no_write_and_still_reads"]
async fn files_child() {
    let Some(root) = unsyncable_root() else { return };
    let source = root.join("a/k");
    assert_reads_and_takes_no_write(&local(&root, LocalEngine::Files), &source).await;

    let files = FilesBackend::new(&params(&root, LocalEngine::Files));
    assert_eq!(
        files.get("a/unlocked").await.unwrap(),
        (b"u".to_vec(), Some("7".into()))
    );
    assert_eq!(files.check_counters().await.unwrap().missing, ["a/uncounted"]);
    assert_refused(files.repair_counters().await);
}

#[tokio::test]
async fn redb_takes_no_write_and_still_reads() {
    let bucket = bucket_with_a_value(LocalEngine::Redb).await;
    run_unsyncable("redb_child", bucket.path());
}

#[tokio::test]
#[ignore = "run by redb_takes_no_write_and_still_reads"]
async fn redb_child() {
    let Some(root) = unsyncable_root() else { return };
    let source = root.join("s3db.redb");
    assert_reads_and_takes_no_write(&local(&root, LocalEngine::Redb), &source).await;
}

/// Nor the second time, when what the first left could pass for a bucket that was there.
#[tokio::test]
async fn nothing_is_created() {
    let above = tempfile::tempdir().unwrap();
    std::fs::create_dir(above.path().join("empty")).unwrap();
    let before = tree(above.path());
    run_unsyncable("nothing_is_created_child", above.path());
    assert_eq!(tree(above.path()), before);
}

#[tokio::test]
#[ignore = "run by nothing_is_created"]
async fn nothing_is_created_child() {
    let Some(above) = unsyncable_root() else { return };
    for dir in ["empty", "missing/bucket"].map(|dir| above.join(dir)) {
        for _ in 0..2 {
            for engine in [LocalEngine::Files, LocalEngine::Redb] {
                assert_refused(local(&dir, engine).put_cas("a/k", b"v".to_vec(), None).await);
            }
            let store = Arc::new(local(&above, LocalEngine::Files));
            let spooled = SpooledBackend::new(store, dir.clone());
            assert_refused(spooled.enqueue("k", b"v".to_vec(), None).await);
        }
    }
}

#[tokio::test]
async fn the_log_of_a_table_takes_no_writer_and_still_reads() {
    let dir = tempfile::tempdir().unwrap();
    let table = Table::open(
        table_config(dir.path()),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    table.put("k".into(), "v".into()).await.unwrap();
    drop(table);
    let before = tree(&dir.path().join("logs"));
    run_unsyncable("log_child", dir.path());
    assert_eq!(tree(&dir.path().join("logs")), before);
}

#[tokio::test]
#[ignore = "run by the_log_of_a_table_takes_no_writer_and_still_reads"]
async fn log_child() {
    let Some(root) = unsyncable_root() else { return };
    let opened = Table::open(
        table_config(&root),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await;
    let error = opened.map(|_| ()).unwrap_err();
    // Of the log, before the bucket is asked for anything.
    assert!(format!("{error:#}").contains("/logs"), "{error:#}");
    assert_refused::<()>(Err(error));
    let log = Table::read_log(&table_config(&root)).await.unwrap();
    assert_eq!(log.rows.len(), 1);
}
