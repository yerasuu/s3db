//! What a dropped future leaves on the `files` engine, and of a download on both. See
//! `redb_cancel.rs` for the writes of the other one.

#![allow(deprecated)]

mod dropped_calls;

use dropped_calls::{Abandoned, Call, Engine, KEY, MAX_STEPS, at_v1, drop_at, runtimes, steps_losing_v2};
#[cfg(feature = "streaming")]
use s3db::LocalBackend;
use s3db::{Backend, Cas, Cipher, CipherAlgorithm, DeleteOutcome, FilesBackend, UpdateOp, get_json, run_update};
#[cfg(feature = "streaming")]
use s3db::{LocalEngine, LocalParams};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

fn open(dir: &Path) -> Arc<FilesBackend> {
    FilesBackend::open(dir)
}

#[test]
fn a_dropped_delete_cas_never_deletes_a_later_version() {
    let lost = steps_losing_v2::<FilesBackend>(|db, etag| {
        Box::pin(async move {
            let _ = db.delete_cas(KEY, &etag).await.unwrap();
        })
    });
    assert!(lost.is_empty(), "an acknowledged v2 was gone after a drop at {lost:?}");
}

#[test]
fn a_dropped_delete_never_deletes_a_later_version() {
    let lost = steps_losing_v2::<FilesBackend>(|db, _| {
        Box::pin(async move {
            let _ = db.delete(KEY).await.unwrap();
        })
    });
    assert!(lost.is_empty(), "an acknowledged v2 was gone after a drop at {lost:?}");
}

#[test]
fn a_dropped_put_never_replaces_a_later_version() {
    let lost = steps_losing_v2::<FilesBackend>(|db, etag| {
        Box::pin(async move {
            let _ = db.put_cas(KEY, b"dropped".to_vec(), Some(&etag)).await.unwrap();
        })
    });
    assert!(lost.is_empty(), "an acknowledged v2 was gone after a drop at {lost:?}");
}

#[cfg(feature = "streaming")]
#[test]
fn a_dropped_put_stream_never_replaces_a_later_version() {
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), b"dropped").unwrap();
    let lost = steps_losing_v2::<FilesBackend>(|db, _| {
        let source = source.path().to_path_buf();
        Box::pin(async move { db.put_stream(KEY, &source).await.unwrap() })
    });
    assert!(lost.is_empty(), "an acknowledged v2 was gone after a drop at {lost:?}");
}

/// Drops the write of `v2` that `call` is at every step. The etag is the version: one etag
/// with two bodies lets a writer that read the first replace the second without a conflict.
fn assert_v2_never_has_the_etag_of_v1(call: impl Fn(Arc<FilesBackend>, String) -> Call) {
    let mut torn = Vec::new();
    for step in 0..MAX_STEPS {
        let dir = tempfile::tempdir().unwrap();
        let (slow, other) = runtimes();
        let etag = at_v1::<FilesBackend>(&other, dir.path());
        if !drop_at(&slow, call(open(dir.path()), etag.clone()), step, |abandoned| {
            abandoned.let_it_run()
        }) {
            assert!(torn.is_empty(), "v2 has the etag of v1 after a drop at {torn:?}");
            return;
        }
        let (body, now) = other.block_on(open(dir.path()).get(KEY)).unwrap();
        if body == b"v2" && now.as_deref() == Some(etag.as_str()) {
            torn.push(step);
        }
    }
    panic!("the call never ended");
}

#[test]
fn a_dropped_put_never_leaves_its_body_under_the_old_etag() {
    assert_v2_never_has_the_etag_of_v1(|db, etag| {
        Box::pin(async move {
            let _ = db.put_cas(KEY, b"v2".to_vec(), Some(&etag)).await.unwrap();
        })
    });
}

#[cfg(feature = "streaming")]
#[test]
fn a_dropped_put_stream_never_leaves_its_body_under_the_old_etag() {
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), b"v2").unwrap();
    assert_v2_never_has_the_etag_of_v1(|db, _| {
        let source = source.path().to_path_buf();
        Box::pin(async move { db.put_stream(KEY, &source).await.unwrap() })
    });
}

/// Whoever drops a `put_stream` may go on to change its file: that mustn't get stored.
#[cfg(feature = "streaming")]
#[test]
fn a_dropped_put_stream_never_stores_what_its_file_became() {
    let mut stored = Vec::new();
    for step in 0..MAX_STEPS {
        let dir = tempfile::tempdir().unwrap();
        let (slow, other) = runtimes();
        at_v1::<FilesBackend>(&other, dir.path());
        let source = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(source.path(), b"v2").unwrap();
        let (db, path) = (open(dir.path()), source.path().to_path_buf());
        let call = Box::pin(async move { db.put_stream(KEY, &path).await.unwrap() });
        if !drop_at(&slow, call, step, |abandoned| {
            std::fs::write(source.path(), b"something else").unwrap();
            abandoned.let_it_run();
        }) {
            assert!(stored.is_empty(), "the file was stored as it was later: {stored:?}");
            return;
        }
        let (body, _) = other.block_on(open(dir.path()).get(KEY)).unwrap();
        if body != b"v1" && body != b"v2" {
            stored.push(step);
        }
    }
    panic!("the call never ended");
}

/// What is on disk at any moment is what a process that dies then leaves behind. Seen from
/// outside, without the lock that keeps reads from it.
#[test]
fn a_new_body_is_never_on_disk_with_the_counter_of_the_old_one() {
    const WRITES: usize = 100;
    let dir = tempfile::tempdir().unwrap();
    let (_, other) = runtimes();
    let db = open(dir.path());
    let mut versions: Vec<u64> = Vec::new();
    let write = |at: usize, etag: Option<String>| {
        other.block_on(async {
            let stored = db.put_cas(KEY, at.to_string().into_bytes(), etag.as_deref()).await;
            assert_eq!(stored.unwrap(), Cas::Ok);
            db.get(KEY).await.unwrap().1.unwrap()
        })
    };
    let mut etag = write(0, None);
    versions.push(etag.parse().unwrap());

    let body_path = dir.path().join(KEY);
    let counter_path = dir.path().join(format!("{KEY}.s3dbrev"));
    let number = |path: &Path| std::fs::read_to_string(path).unwrap().parse::<u64>().unwrap();
    let done = AtomicBool::new(false);
    let seen = std::thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let mut seen = Vec::new();
            while !done.load(Ordering::SeqCst) {
                // The body first: by the time the counter is read it can only have gone up.
                let body = number(&body_path);
                seen.push((body, number(&counter_path)));
            }
            seen
        });
        for at in 1..=WRITES {
            etag = write(at, Some(etag.clone()));
            versions.push(etag.parse().unwrap());
        }
        done.store(true, Ordering::SeqCst);
        watcher.join().unwrap()
    });
    let torn = seen
        .iter()
        .filter(|(body, counter)| versions[usize::try_from(*body).unwrap()] > *counter)
        .count();
    assert_eq!(torn, 0, "of {} looks", seen.len());
}

/// Cuts a download into a file at every step, then downloads another key into the same file
/// before the abandoned step runs, as a retry after a timeout would.
#[cfg(feature = "streaming")]
fn assert_a_dropped_download_leaves_a_later_one_alone(engine: LocalEngine) {
    let open = |dir: &Path| LocalBackend::new(&LocalParams::new(dir.to_string_lossy().into_owned(), engine));
    let mut damaged = Vec::new();
    for step in 0..MAX_STEPS {
        let dir = tempfile::tempdir().unwrap();
        let downloads = tempfile::tempdir().unwrap();
        let dest = downloads.path().join("dest");
        let (slow, other) = runtimes();
        other.block_on(async {
            let db = open(dir.path());
            assert_eq!(db.put_cas(KEY, b"first".to_vec(), None).await.unwrap(), Cas::Ok);
            assert_eq!(db.put_cas("n/other", b"retry".to_vec(), None).await.unwrap(), Cas::Ok);
        });
        let db = Arc::new(open(dir.path()));
        let path = dest.clone();
        // A `redb` file takes one handle at a time, which the retry has to share.
        let retrying = Arc::clone(&db);
        let call = Box::pin(async move { db.get_stream(KEY, &path).await.unwrap() });
        let dropped = drop_at(&slow, call, step, |abandoned| {
            other.block_on(retrying.get_stream("n/other", &dest)).unwrap();
            abandoned.let_it_run();
        });
        if !dropped {
            assert!(step > 0, "the call wasn't cut anywhere");
            assert!(
                damaged.is_empty(),
                "the retry was overwritten after a drop at {damaged:?}"
            );
            return;
        }
        if std::fs::read(&dest).unwrap() != b"retry" {
            damaged.push(step);
        }
        let left = std::fs::read_dir(downloads.path()).unwrap().count();
        assert_eq!(left, 1, "files left next to the destination after a drop at {step}");
    }
    panic!("the call never ended");
}

#[cfg(feature = "streaming")]
#[test]
fn a_dropped_get_stream_never_overwrites_a_later_download_on_files() {
    assert_a_dropped_download_leaves_a_later_one_alone(LocalEngine::Files);
}

#[cfg(feature = "streaming")]
#[test]
fn a_dropped_get_stream_never_overwrites_a_later_download_on_redb() {
    assert_a_dropped_download_leaves_a_later_one_alone(LocalEngine::Redb);
}

/// Large enough that a download of it is still running after its first poll.
#[cfg(feature = "streaming")]
const LARGE: usize = 8 << 20;

/// Downloads `k` into `dest`, and gives what each look at the unfinished file told of it. It
/// can't be missed: only a poll of the call renames it.
#[cfg(feature = "streaming")]
async fn watch_download(db: &LocalBackend, dest: &Path) -> Vec<std::fs::Metadata> {
    let mut seen = Vec::new();
    let mut call = db.get_stream("k", dest);
    std::future::poll_fn(|context| {
        let polled = call.as_mut().poll(context);
        if polled.is_pending() {
            let files = std::fs::read_dir(dest.parent().unwrap()).unwrap().map(Result::unwrap);
            let unfinished = files.filter(|file| file.file_name().to_string_lossy().starts_with(".s3db-download-"));
            seen.extend(unfinished.map(|file| file.metadata().unwrap()));
        }
        polled
    })
    .await
    .unwrap();
    assert!(!seen.is_empty(), "the unfinished file was never seen");
    seen
}

/// Others could read the body while it came in, and from then on if the process was killed.
#[cfg(feature = "streaming")]
#[tokio::test]
async fn an_unfinished_download_is_never_more_open_than_the_finished_one() {
    use std::os::unix::fs::PermissionsExt;
    let mode = |of: &std::fs::Metadata| of.permissions().mode() & 0o777;
    let set_mode = |path: &Path, mode| std::fs::set_permissions(path, PermissionsExt::from_mode(mode)).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let plain = dir.path().join("plain");
    std::fs::write(&plain, b"").unwrap();
    let default_mode = mode(&std::fs::metadata(&plain).unwrap());

    for engine in [LocalEngine::Files, LocalEngine::Redb] {
        let root = dir.path().join(format!("{engine:?}"));
        let db = LocalBackend::new(&LocalParams::new(root.to_string_lossy().into_owned(), engine));
        assert_eq!(db.put_cas("k", vec![7; LARGE], None).await.unwrap(), Cas::Ok);
        let stored_modes: &[u32] = match engine {
            LocalEngine::Files => &[0o600, 0o640, 0o400],
            _ => &[0],
        };
        for &stored in stored_modes {
            if engine == LocalEngine::Files {
                set_mode(&root.join("k"), stored);
            }
            for replaced in [None, Some(0o600), Some(0o640), Some(0o666)] {
                let downloads = tempfile::tempdir().unwrap();
                let dest = downloads.path().join("dest");
                if let Some(replaced) = replaced {
                    std::fs::write(&dest, b"mine").unwrap();
                    set_mode(&dest, replaced);
                }
                let seen = watch_download(&db, &dest).await;
                let case = format!("{engine:?}, stored {stored:o}, replacing {:o}", replaced.unwrap_or(0));
                let finished = mode(&std::fs::metadata(&dest).unwrap());
                let expected = match engine {
                    LocalEngine::Files => stored,
                    _ => replaced.unwrap_or(default_mode),
                };
                assert_eq!(finished, expected, "{case}: {finished:o}");
                for unfinished in seen.iter().map(mode) {
                    // What its owner may do is not what this is about.
                    assert_eq!(unfinished & 0o077 & !finished, 0, "{case}: {unfinished:o}");
                }
            }
        }
    }
}

/// Writing into the destination kept its owner and group; replacing it has to hand them on.
#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_replaced_destination_keeps_its_owner_and_group() {
    use std::os::unix::fs::{MetadataExt, chown};
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("dest");
    std::fs::write(&dest, b"mine").unwrap();
    let own = std::fs::metadata(&dest).unwrap();
    // Another user for root, else another group the process belongs to.
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let groups = status.lines().find_map(|line| line.strip_prefix("Groups:"));
    let other_group = groups
        .into_iter()
        .flat_map(str::split_whitespace)
        .filter_map(|group| group.parse().ok())
        .find(|&group| group != own.gid() && chown(&dest, None, Some(group)).is_ok());
    let other_user = chown(&dest, Some(own.uid() + 1), None).is_ok();
    if other_group.is_none() && !other_user {
        eprintln!("skipped: no other owner or group to give the destination");
        return;
    }
    let before = std::fs::metadata(&dest).unwrap();
    for engine in [LocalEngine::Files, LocalEngine::Redb] {
        let root = dir.path().join(format!("{engine:?}")).to_string_lossy().into_owned();
        let db = LocalBackend::new(&LocalParams::new(root, engine));
        assert_eq!(db.put_cas("k", vec![7; LARGE], None).await.unwrap(), Cas::Ok);
        for unfinished in watch_download(&db, &dest).await {
            // Or what the mode gives that group would go to another one meanwhile.
            assert_eq!(unfinished.gid(), before.gid(), "{engine:?}");
        }
        let after = std::fs::metadata(&dest).unwrap();
        assert_eq!((after.uid(), after.gid()), (before.uid(), before.gid()), "{engine:?}");
    }
}

/// Lets the abandoned step run once a transaction has committed, right before it writes
/// `key`.
#[derive(Debug)]
struct AtApply {
    inner: Arc<FilesBackend>,
    key: &'static str,
    abandoned: Mutex<Option<Abandoned>>,
}

#[async_trait::async_trait]
impl Backend for AtApply {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        if key == self.key
            && let Some(abandoned) = self.abandoned.lock().unwrap().take()
        {
            abandoned.let_it_run();
        }
        self.inner.put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete(key).await
    }

    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> anyhow::Result<Cas> {
        self.inner.delete_cas(key, expected_etag).await
    }

    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

/// The directory of `data/a/b` would be where the transaction has to put `data/a`.
#[test]
fn a_dropped_creation_never_takes_the_place_of_a_committed_key() {
    let mut lost = Vec::new();
    let mut committed = 0;
    for step in 0..MAX_STEPS {
        let dir = tempfile::tempdir().unwrap();
        let (slow, other) = runtimes();
        let db = open(dir.path());
        let call = Box::pin(async move {
            let _ = db.put_cas("data/a/b", b"below".to_vec(), None).await.unwrap();
        });
        let done = Mutex::new(false);
        let cipher = Cipher::from_key(&[7; 32], CipherAlgorithm::default());
        let dropped = drop_at(&slow, call, step, |abandoned| {
            let racing = AtApply {
                inner: open(dir.path()),
                key: "data/a",
                abandoned: Mutex::new(Some(abandoned)),
            };
            let ops = vec![UpdateOp::create("data/a".into(), &2i64).unwrap()];
            let ran = other.block_on(run_update(&racing, &cipher, ops));
            *done.lock().unwrap() = ran.is_ok_and(|report| report.is_committed());
        });
        if !dropped {
            assert!(committed > 0, "the transaction never got through");
            assert!(lost.is_empty(), "a committed value was lost after a drop at {lost:?}");
            return;
        }
        if *done.lock().unwrap() {
            committed += 1;
            let read = other.block_on(get_json::<i64>(&*open(dir.path()), "data/a", &cipher));
            if !read.is_ok_and(|(value, _)| value == 2) {
                lost.push(step);
            }
        }
    }
    panic!("the call never ended");
}
