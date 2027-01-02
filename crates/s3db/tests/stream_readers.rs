//! `Backend::get_stream_to`: an object handed to a writer, in every local
//! engine, through a wrapper that forwards it and through one that doesn't.
#![cfg(feature = "streaming")]
#![allow(deprecated)] // the `files` engine still has to work until it is removed

use anyhow::Result;
use s3db::ErrorKind;
use s3db::{Backend, Cas, Cipher, DeleteOutcome, LocalBackend, LocalEngine, LocalParams, RequestCache};
use std::path::Path;
use std::sync::Arc;

/// `crate::not_over_ballots!(why, test)`: a test that `s3_semantics`, which mounts this file over ballots, ignores. By
/// the path it is the one of that binary there, and this one where this file is the binary.
#[allow(unused_macros)]
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}
#[allow(unused_imports)]
pub(crate) use not_over_ballots;

/// Two chunks of a sealed stream.
const PLAIN_LEN: usize = 4 * 1024 * 1024 + 1;

fn local(root: &Path, engine: LocalEngine) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        engine,
    )))
}

/// A backend written before `get_stream_to` existed: only the required
/// methods, so it answers with the trait's provided body.
#[derive(Debug)]
struct RequiredOnly(Arc<dyn Backend>);

#[async_trait::async_trait]
impl Backend for RequiredOnly {
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.0.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        self.0.delete_cas(key, etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.0.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.0.put_stream(key, source).await
    }
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.0.get_stream(key, dest).await
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

fn backends(root: &Path) -> Vec<(&'static str, Arc<dyn Backend>)> {
    let redb = local(&root.join("redb"), LocalEngine::Redb);
    vec![
        ("files", local(&root.join("files"), LocalEngine::Files)),
        ("request cache", Arc::new(RequestCache::new(Arc::clone(&redb)))),
        ("provided body", Arc::new(RequiredOnly(Arc::clone(&redb)))),
        ("redb", redb),
    ]
}

#[tokio::test]
async fn a_writer_receives_the_stored_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let body: Vec<u8> = (0..1u32 << 18).flat_map(u32::to_le_bytes).collect();
    for (name, backend) in backends(dir.path()) {
        for (kind, body) in [("large", body.as_slice()), ("empty", b"")] {
            let key = format!("{name}/{kind}");
            assert_eq!(backend.put_cas(&key, body.to_vec(), None).await.unwrap(), Cas::Ok);
            let mut received = Vec::new();
            backend.get_stream_to(&key, &mut received).await.unwrap();
            assert!(received == body, "{key}");
        }

        let mut received = Vec::new();
        let missing = backend.get_stream_to("missing", &mut received).await;
        let error = missing.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::NotFound, "{name}: {error:#}");
        assert!(received.is_empty(), "{name}");
    }
}

/// What a download to a destination whose directory is missing ends in, which callers may branch on.
async fn kind_without_a_destination_directory(engine: LocalEngine) -> ErrorKind {
    let dir = tempfile::tempdir().unwrap();
    let backend = local(&dir.path().join("bucket"), engine);
    assert_eq!(backend.put_cas("k", b"body".to_vec(), None).await.unwrap(), Cas::Ok);
    let dest = dir.path().join("missing").join("dest");
    let error = backend.get_stream("k", &dest).await.unwrap_err();
    assert!(error.to_string().contains("dest"), "{engine:?}: {error:#}");
    ErrorKind::of(&error)
}

/// `NotFound` is for a key that is missing. The S3 driver agrees, with ballots and without.
#[tokio::test]
async fn a_missing_destination_directory_is_not_a_missing_key() {
    let kind = kind_without_a_destination_directory(LocalEngine::Redb).await;
    assert_eq!(kind, ErrorKind::Other);
}

crate::not_over_ballots! {
    "only the files engine answers NotFound, which it keeps because it always has; the others, S3 included, say Other",
#[tokio::test]
async fn a_missing_destination_directory_keeps_its_error_kind_in_the_files_engine() {
    let kind = kind_without_a_destination_directory(LocalEngine::Files).await;
    assert_eq!(kind, ErrorKind::NotFound);
}
}

/// The two halves of a download that stores nothing: what the backend writes
/// is what the cipher reads.
#[tokio::test]
async fn a_download_decrypts_through_a_pipe() {
    let dir = tempfile::tempdir().unwrap();
    let cipher = Cipher::from_key(&[1; 32], Default::default());
    let plain = vec![7; PLAIN_LEN];
    let (plain_path, sealed_path) = (dir.path().join("plain"), dir.path().join("sealed"));
    tokio::fs::write(&plain_path, &plain).await.unwrap();
    cipher.seal_stream("k", &plain_path, &sealed_path).await.unwrap();
    let sealed = tokio::fs::read(&sealed_path).await.unwrap();
    let mut tampered = sealed.clone();
    *tampered.last_mut().unwrap() ^= 1;

    for (name, backend) in backends(dir.path()) {
        for (body, intact) in [(&sealed, true), (&tampered, false)] {
            let key = format!("{name}/{intact}");
            assert_eq!(backend.put_cas(&key, body.clone(), None).await.unwrap(), Cas::Ok);

            let (mut writer, mut reader) = tokio::io::duplex(64 * 1024);
            let source = Arc::clone(&backend);
            // Owns `writer`, so that the cipher sees the end of the object.
            let download = async move { source.get_stream_to(&key, &mut writer).await };
            let mut opened = Vec::new();
            let (sent, result) = tokio::join!(download, cipher.open_stream_to("k", &mut reader, &mut opened));
            sent.unwrap();
            assert_eq!(result.is_ok(), intact, "{name}: {result:?}");
            assert_eq!(opened == plain, intact, "{name}");
        }
    }
}

/// The lock on a key is not held at the consumer's pace, and an overwrite
/// halfway doesn't mix two versions.
#[tokio::test]
async fn a_slow_consumer_neither_blocks_writers_nor_sees_their_write() {
    use tokio::io::AsyncReadExt;
    let dir = tempfile::tempdir().unwrap();
    let backend = local(dir.path(), LocalEngine::Files);
    let old = vec![1; 8 << 20];
    assert_eq!(backend.put_cas("k", old.clone(), None).await.unwrap(), Cas::Ok);
    let (_, etag) = backend.get("k").await.unwrap();

    let (mut writer, mut reader) = tokio::io::duplex(1024);
    let downloading = Arc::clone(&backend);
    let download = tokio::spawn(async move { downloading.get_stream_to("k", &mut writer).await });
    let mut received = vec![0; 1];
    reader.read_exact(&mut received).await.unwrap();
    let write = backend.put_cas("k", vec![2; 8 << 20], etag.as_deref());
    let written = tokio::time::timeout(std::time::Duration::from_secs(60), write).await;
    assert_eq!(written.expect("blocked by the download").unwrap(), Cas::Ok);
    reader.read_to_end(&mut received).await.unwrap();
    download.await.unwrap().unwrap();
    assert!(received == old);
}

/// The download replaces the destination instead of writing into it, which mustn't show:
/// a link stays a link, a mode its owner set stays, and a read-only file is refused.
#[tokio::test]
#[allow(deprecated)]
async fn a_download_keeps_what_the_destination_was() {
    use s3db::{Backend, LocalBackend, LocalEngine, LocalParams};
    use std::os::unix::fs::PermissionsExt;
    let mode = |path: &std::path::Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("bucket").to_string_lossy().into_owned();
    let db = LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb));
    assert_eq!(db.put_cas("k", b"body".to_vec(), None).await.unwrap(), Cas::Ok);

    let (target, link) = (dir.path().join("target"), dir.path().join("link"));
    std::os::unix::fs::symlink("target", &link).unwrap();
    db.get_stream("k", &link).await.unwrap();
    assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
    assert_eq!(std::fs::read(&target).unwrap(), b"body");

    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o640)).unwrap();
    db.get_stream("k", &link).await.unwrap();
    assert_eq!(mode(&target), 0o640);

    db.get_stream("k", std::path::Path::new("/dev/null")).await.unwrap();

    std::fs::write(&target, b"mine").unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o400)).unwrap();
    // Root writes to it all the same.
    if std::fs::OpenOptions::new().write(true).open(&target).is_err() {
        assert!(db.get_stream("k", &target).await.is_err());
        assert_eq!(std::fs::read(&target).unwrap(), b"mine");
    }
}

/// A `/proc` link to a descriptor leads to what is open and not to what its text says. The
/// text was taken for a path: a pipe failed, and an unlinked file got `Ok` with the object in
/// a new file called `... (deleted)`.
#[tokio::test]
async fn a_download_into_an_open_descriptor_reaches_whoever_has_it() {
    use std::io::Read;
    use std::os::fd::AsRawFd;
    let dir = tempfile::tempdir().unwrap();
    let mut wrong = Vec::new();
    for engine in [LocalEngine::Files, LocalEngine::Redb] {
        let backend = local(&dir.path().join(format!("{engine:?}")), engine);
        assert_eq!(backend.put_cas("k", b"body".to_vec(), None).await.unwrap(), Cas::Ok);
        let files = tempfile::tempdir().unwrap();
        for name in ["/proc/self/fd", "/dev/fd", "link"] {
            let path_of = |fd: i32| match name {
                // As `/dev/stdout` is one.
                "link" => {
                    let link = files.path().join(format!("link-{fd}"));
                    let _ = std::fs::remove_file(&link);
                    std::os::unix::fs::symlink(format!("/proc/self/fd/{fd}"), &link).unwrap();
                    link
                }
                _ => Path::new(name).join(fd.to_string()),
            };
            let (mut reader, writer) = std::io::pipe().unwrap();
            let result = backend.get_stream("k", &path_of(writer.as_raw_fd())).await;
            drop(writer);
            let mut received = Vec::new();
            reader.read_to_end(&mut received).unwrap();
            if result.is_err() || received != b"body" {
                wrong.push(format!("{engine:?}, pipe by {name}: {result:?}, {received:?}"));
            }

            let named = files.path().join("named");
            for kind in ["named", "unlinked", "nameless"] {
                let mut open = match kind {
                    "nameless" => tempfile::tempfile_in(files.path()).unwrap(),
                    _ => std::fs::File::options()
                        .read(true)
                        .write(true)
                        .create(true)
                        .truncate(true)
                        .open(&named)
                        .unwrap(),
                };
                if kind == "unlinked" {
                    std::fs::remove_file(&named).unwrap();
                }
                let result = backend.get_stream("k", &path_of(open.as_raw_fd())).await;
                let mut received = Vec::new();
                open.read_to_end(&mut received).unwrap();
                if result.is_err() || received != b"body" {
                    wrong.push(format!("{engine:?}, {kind} file by {name}: {result:?}, {received:?}"));
                }
            }
        }
        for file in std::fs::read_dir(files.path()).unwrap() {
            let name = file.unwrap().file_name().into_string().unwrap();
            if !name.starts_with("link-") {
                wrong.push(format!("{engine:?} left {name}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// What runs the test `test` of this file alone: in `s3_semantics`, which mounts it, it has modules in front.
fn test_name(test: &str) -> String {
    match module_path!().split_once("::") {
        Some((_, module)) => format!("{module}::{test}"),
        None => test.to_string(),
    }
}

/// Containers mount single files, which can't be renamed over.
#[tokio::test]
async fn a_download_into_a_mounted_file_writes_to_it() {
    use std::process::Command;
    const DEST: &str = "S3DB_TEST_MOUNTED_FILE";
    if let Some(dest) = std::env::var_os(DEST) {
        let dir = tempfile::tempdir().unwrap();
        for engine in [LocalEngine::Files, LocalEngine::Redb] {
            let backend = local(&dir.path().join(format!("{engine:?}")), engine);
            let body = format!("{engine:?}").into_bytes();
            assert_eq!(backend.put_cas("k", body.clone(), None).await.unwrap(), Cas::Ok);
            backend.get_stream("k", Path::new(&dest)).await.unwrap();
            assert_eq!(std::fs::read(&dest).unwrap(), body);
        }
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let (source, dest) = (dir.path().join("source"), dir.path().join("dest"));
    std::fs::write(&source, b"old").unwrap();
    std::fs::write(&dest, b"under the mount").unwrap();
    let mounted = |then: &[&std::ffi::OsStr]| {
        let mut command = Command::new("unshare");
        command.args(["-rm", "sh", "-c", r#"mount --bind "$0" "$1" && shift && exec "$@""#]);
        command.args([&source, &dest]).args(then).env(DEST, &dest);
        command.output()
    };
    if !mounted(&["true".as_ref()]).is_ok_and(|ran| ran.status.success()) {
        eprintln!("skipped: this system doesn't let the test mount a file");
        return;
    }
    let this = std::env::current_exe().unwrap();
    let name = test_name("a_download_into_a_mounted_file_writes_to_it");
    let ran = mounted(&[this.as_ref(), "--exact".as_ref(), name.as_ref()]).unwrap();
    assert!(ran.status.success(), "{}", String::from_utf8_lossy(&ran.stdout));
    assert_eq!(std::fs::read(&source).unwrap(), b"Redb");
    assert_eq!(std::fs::read(&dest).unwrap(), b"under the mount");
}
