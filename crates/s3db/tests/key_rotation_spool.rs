//! A key rotation has to find the spool under whatever wraps it, and to wait for the
//! writes queued there: a hidden one is lost with the key it was sealed under.

use anyhow::{Result, bail};
use s3db::key_rotation::{
    KeyRing, forget_key, forget_key_unchecked, get_or_create_keyring, reencrypt, rotate, scan_key_usage,
};
use s3db::{
    Backend, CacheConfig, CachedBackend, Cas, Cipher, CompressionStrategy, DeleteOutcome, ErrorKind, LocalBackend,
    LocalEngine, LocalParams, MeteredBackend, NoopMetrics, RecoveryReport, RequestCache, ResilienceConfig,
    RetryBackend, SpooledBackend, ThrottledBackend, build_resilient_backend,
};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};
use tokio::sync::Notify;

const NO_LIMIT: u64 = u64::MAX;
const KEY: &str = "notes/a.json";

/// An application's own backend: over a driver, or over the whole stack.
#[derive(Debug)]
struct Own {
    inner: Arc<dyn Backend>,
    /// While set, conditional writes fail.
    down: AtomicBool,
    /// While set, they wait for `release`.
    slow: AtomicBool,
    entered: Notify,
    release: Notify,
    /// While set, the next listing waits for `release_list` before it returns.
    hold_list: AtomicBool,
    listed: Notify,
    release_list: Notify,
}

impl Own {
    fn new(inner: Arc<dyn Backend>) -> Arc<Self> {
        Arc::new(Own {
            inner,
            down: AtomicBool::new(false),
            slow: AtomicBool::new(false),
            entered: Notify::new(),
            release: Notify::new(),
            hold_list: AtomicBool::new(false),
            listed: Notify::new(),
            release_list: Notify::new(),
        })
    }
}

#[async_trait::async_trait]
impl Backend for Own {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn as_spool(&self) -> Option<&SpooledBackend> {
        self.inner.as_spool()
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if self.slow.load(Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if self.down.load(Ordering::SeqCst) {
            bail!("remote unreachable");
        }
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let listing = self.inner.list_prefix(prefix).await;
        if self.hold_list.swap(false, Ordering::SeqCst) {
            self.listed.notify_one();
            self.release_list.notified().await;
        }
        listing
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

fn local(dir: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        dir.join("bucket").to_string_lossy().into_owned(),
        LocalEngine::Redb,
    )))
}

/// A store whose key was rotated, with the ring, the retired key's id and its cipher.
async fn rotated(dir: &Path) -> (Arc<Own>, KeyRing, String, Cipher) {
    let store = Own::new(local(dir));
    let mut ring = get_or_create_keyring(store.as_ref(), "p1", &HashMap::new())
        .await
        .unwrap();
    let old = ring.active_key_id().to_string();
    let old_cipher = ring.active_only().clone();
    rotate(store.as_ref(), &mut ring, "p2").await.unwrap();
    (store, ring, old, old_cipher)
}

fn sealed(cipher: &Cipher) -> Vec<u8> {
    cipher.seal(KEY, b"v", CompressionStrategy::None).unwrap()
}

fn spool_files(spool: &Path) -> Vec<PathBuf> {
    let files = std::fs::read_dir(spool).unwrap().map(|entry| entry.unwrap().path());
    files.filter(|path| path.is_file()).collect()
}

/// Makes `file` look like one whose owner is long gone.
fn age(file: &Path) -> SystemTime {
    let old = SystemTime::now() - Duration::from_secs(120);
    let handle = std::fs::File::options().write(true).open(file).unwrap();
    handle.set_modified(old).unwrap();
    std::fs::metadata(file).unwrap().modified().unwrap()
}

/// Leaves a queued write in a spool file whose owner is gone.
async fn abandon_a_write(store: &Arc<Own>, spool: &Path, body: Vec<u8>) -> PathBuf {
    let dead = SpooledBackend::new(store.clone(), spool);
    dead.enqueue(KEY, body, None).await.unwrap();
    drop(dead);
    spool_files(spool).remove(0)
}

#[tokio::test]
async fn a_decorator_of_the_application_shows_the_spool_under_it() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, old_cipher) = rotated(dir.path()).await;
    let config = ResilienceConfig::default().with_local_dir(dir.path().into());
    let backend = Own::new(build_resilient_backend(store, config, Arc::new(NoopMetrics)).backend);
    let body = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, sealed(&old_cipher));
    let write = serde_json::json!({ "key": KEY, "expected_etag": null, "body": body });
    let file = dir.path().join("spool/rejected/0a.json");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, write.to_string()).unwrap();

    let usage = scan_key_usage(backend.as_ref(), &ring, &old, "").await.unwrap();
    assert_eq!(usage.set_aside_under_this_key, [file]);
    assert!(forget_key(backend.as_ref(), &ring, &old).await.is_err());
    let report = reencrypt(backend.as_ref(), &ring, NO_LIMIT).await.unwrap();
    assert_eq!(report.set_aside_rewritten, 1);
    forget_key(backend.as_ref(), &ring, &old).await.unwrap();
}

#[tokio::test]
async fn every_layer_of_this_crate_shows_the_spool_under_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = local(dir.path());
    assert!(store.as_spool().is_none());
    let config = ResilienceConfig::default();
    let over = |inner: Arc<dyn Backend>| -> [Arc<dyn Backend>; 5] {
        [
            Arc::new(MeteredBackend::new(inner.clone(), Arc::new(NoopMetrics))),
            Arc::new(RetryBackend::new(inner.clone(), 0, Duration::ZERO)),
            Arc::new(ThrottledBackend::new(inner.clone(), &config)),
            Arc::new(CachedBackend::new(inner.clone(), CacheConfig::default())),
            Arc::new(RequestCache::new(inner)),
        ]
    };
    for layer in over(store.clone()) {
        assert!(layer.as_spool().is_none(), "{layer:?}");
    }
    let spool = Arc::new(SpooledBackend::new(store, dir.path().join("spool")));
    for layer in over(spool.clone()) {
        let shown = layer.as_spool().unwrap_or_else(|| panic!("{layer:?}"));
        assert!(std::ptr::eq(shown, spool.as_ref()), "{layer:?}");
    }
}

#[tokio::test]
async fn a_key_is_not_forgotten_while_a_write_is_queued() {
    let dir = tempfile::tempdir().unwrap();
    let (store, mut ring, old, old_cipher) = rotated(dir.path()).await;
    let spool = Arc::new(SpooledBackend::new(store.clone(), dir.path().join("spool")));
    let backend = RequestCache::new(spool.clone());
    spool.enqueue(KEY, sealed(&old_cipher), None).await.unwrap();

    let refused = forget_key(&backend, &ring, &old).await.unwrap_err();
    assert!(format!("{refused:#}").contains("queued"), "{refused:#}");
    assert_eq!(store.get(KEY).await.unwrap().1, None, "checking delivers nothing");

    // Once delivered it is an object like any other.
    assert_eq!(spool.recover_pending().await.unwrap().resolved, 1);
    let refused = forget_key(&backend, &ring, &old).await.unwrap_err();
    assert!(!format!("{refused:#}").contains("queued"), "{refused:#}");
    reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
    forget_key(&backend, &ring, &old).await.unwrap();
    ring.forget_retired(&old);
    assert_eq!(ring.open(KEY, &store.get(KEY).await.unwrap().0).unwrap(), b"v");
}

#[tokio::test]
async fn a_key_is_not_forgotten_while_a_dead_process_left_a_write_queued() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, old_cipher) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    let file = abandon_a_write(&store, &root, sealed(&old_cipher)).await;
    let modified = age(&file);
    let backend = SpooledBackend::new(store.clone(), &root);

    // Twice, as looking at the file must not make it pass for a new one.
    for _ in 0..2 {
        let refused = forget_key(&backend, &ring, &old).await.unwrap_err();
        let name = file.file_name().unwrap().to_str().unwrap();
        assert!(format!("{refused:#}").contains(name), "{refused:#}");
        assert_eq!(std::fs::metadata(&file).unwrap().modified().unwrap(), modified);
    }
    forget_key_unchecked(&backend, &ring, &old).await.unwrap();
    // Nothing left to forget, so nothing to check.
    forget_key(&backend, &ring, &old).await.unwrap();
}

#[tokio::test]
async fn a_spool_file_that_cannot_be_read_blocks_forgetting() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, _) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    std::fs::create_dir(&root).unwrap();
    let damaged = root.join("damaged.redb");
    std::fs::write(&damaged, b"not a database").unwrap();
    age(&damaged);
    let backend = SpooledBackend::new(store, &root);

    let refused = forget_key(&backend, &ring, &old).await.unwrap_err();
    assert!(format!("{refused:#}").contains("damaged.redb"), "{refused:#}");
    std::fs::remove_file(damaged).unwrap();
    forget_key(&backend, &ring, &old).await.unwrap();
}

/// It may be sealed under the old key and land once the bucket has been gone over.
#[tokio::test]
async fn a_write_in_progress_is_waited_for() {
    for fails in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (store, ring, old, old_cipher) = rotated(dir.path()).await;
        let backend = Arc::new(SpooledBackend::new(store.clone(), dir.path().join("spool")));
        store.slow.store(true, Ordering::SeqCst);
        store.down.store(fails, Ordering::SeqCst);
        let (writer, body) = (backend.clone(), sealed(&old_cipher));
        let write = tokio::spawn(async move { writer.put_cas(KEY, body, None).await });
        store.entered.notified().await;
        store.slow.store(false, Ordering::SeqCst);

        let mut forgetting = Box::pin(forget_key(backend.as_ref(), &ring, &old));
        let early = tokio::time::timeout(Duration::from_millis(200), &mut forgetting).await;
        assert!(early.is_err(), "{early:?}");
        store.release.notify_one();
        assert_eq!(write.await.unwrap().is_err(), fails);
        store.down.store(false, Ordering::SeqCst);
        // One that failed never lands.
        assert_eq!(forgetting.await.is_ok(), fails);
    }
}

/// A request that was sent arrives all the same, whoever waits for its answer.
#[tokio::test]
async fn a_write_that_was_given_up_is_waited_for() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, old_cipher) = rotated(dir.path()).await;
    let backend = Arc::new(SpooledBackend::new(store.clone(), dir.path().join("spool")));
    store.slow.store(true, Ordering::SeqCst);
    let (writer, body) = (backend.clone(), sealed(&old_cipher));
    let write = tokio::spawn(async move { writer.put_cas(KEY, body, None).await });
    store.entered.notified().await;
    store.slow.store(false, Ordering::SeqCst);
    write.abort();
    assert!(write.await.unwrap_err().is_cancelled());

    let mut forgetting = Box::pin(forget_key(backend.as_ref(), &ring, &old));
    let early = tokio::time::timeout(Duration::from_millis(200), &mut forgetting).await;
    assert!(early.is_err(), "{early:?}");
    store.release.notify_one();
    let refused = forgetting.await.unwrap_err();
    assert!(
        format!("{refused:#}").contains("still encrypted under it"),
        "{refused:#}"
    );
    assert_eq!(old_cipher.open(KEY, &store.get(KEY).await.unwrap().0).unwrap(), b"v");
}

/// The store may have the request and apply it yet, and nobody is left to be told.
#[test]
fn a_write_cut_off_with_its_runtime_blocks_forgetting() {
    let runtime = || tokio::runtime::Runtime::new().unwrap();
    for is_given_up in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (own, writers) = (runtime(), runtime());
        let (store, ring, old, old_cipher) = own.block_on(rotated(dir.path()));
        let backend = Arc::new(SpooledBackend::new(store.clone(), dir.path().join("spool")));
        // One that got its answer leaves no doubt.
        let (writer, body) = (backend.clone(), sealed(&old_cipher));
        let answered = writers.block_on(async move { writer.put_cas(KEY, body, None).await });
        assert_eq!(answered.unwrap(), Cas::Ok);
        own.block_on(backend.delete(KEY)).unwrap().ensure_complete().unwrap();

        store.slow.store(true, Ordering::SeqCst);
        let (writer, body) = (backend.clone(), sealed(&old_cipher));
        let write = writers.spawn(async move { writer.put_cas(KEY, body, None).await });
        own.block_on(store.entered.notified());
        store.slow.store(false, Ordering::SeqCst);
        if is_given_up {
            write.abort();
            assert!(own.block_on(write).unwrap_err().is_cancelled());
        }
        drop(writers);

        let refused = own.block_on(forget_key(backend.as_ref(), &ring, &old)).unwrap_err();
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{refused:#}");
        assert!(format!("{refused:#}").contains("shut down"), "{refused:#}");
        // The spool goes on.
        let (writer, body) = (backend.clone(), sealed(ring.active_only()));
        assert_eq!(own.block_on(writer.put_cas(KEY, body, None)).unwrap(), Cas::Ok);
        own.block_on(forget_key_unchecked(backend.as_ref(), &ring, &old))
            .unwrap();
    }
}

/// What it holds may need the key, and nobody can tell until its owner lets go of it.
#[tokio::test]
async fn a_spool_file_in_use_elsewhere_blocks_forgetting() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, _) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    let server = SpooledBackend::new(store.clone(), &root);
    server.enqueue(KEY, sealed(ring.active_only()), None).await.unwrap();
    assert_eq!(server.recover_pending().await.unwrap().resolved, 1);
    let file = spool_files(&root).remove(0);
    age(&file);
    let backend = SpooledBackend::new(store.clone(), &root);

    let refused = forget_key(&backend, &ring, &old).await.unwrap_err();
    assert_eq!(s3db::ErrorKind::of(&refused), s3db::ErrorKind::Conflict);
    assert!(
        format!("{refused:#}").contains(&file.display().to_string()),
        "{refused:#}"
    );
    let usage = scan_key_usage(&backend, &ring, &old, "users/").await.unwrap();
    assert_eq!(
        usage.unseen_files.kept(),
        std::slice::from_ref(&file),
        "it doesn't say which keys it holds"
    );
    assert!(!usage.is_unused());
    let report = reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
    assert_eq!(
        (report.queued, report.unseen_files.kept()),
        (0, std::slice::from_ref(&file))
    );
    assert!(!report.is_complete());

    // Its own file is no obstacle to the backend that has it open.
    forget_key(&server, &ring, &old).await.unwrap();
}

#[tokio::test]
async fn a_spool_file_just_changed_blocks_forgetting() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, old_cipher) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    let file = abandon_a_write(&store, &root, sealed(&old_cipher)).await;
    let backend = SpooledBackend::new(store.clone(), &root);
    let name = file.display().to_string();

    let refused = forget_key(&backend, &ring, &old).await.unwrap_err();
    assert!(format!("{refused:#}").contains(&name), "{refused:#}");
    let report = reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
    assert_eq!(report.unseen_files.kept(), std::slice::from_ref(&file));
    assert!(!report.is_complete());
    assert_eq!(store.get(KEY).await.unwrap().1, None, "checking delivers nothing");
    // The way out when a key has to go whatever is lost.
    forget_key_unchecked(&backend, &ring, &old).await.unwrap();
    assert!(file.exists());
}

/// Going over the bucket may take hours.
#[tokio::test]
async fn a_spool_file_that_turns_up_during_the_check_blocks_forgetting() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, old_cipher) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    let backend = SpooledBackend::new(store.clone(), &root);

    store.hold_list.store(true, Ordering::SeqCst);
    let turn_up = async {
        store.listed.notified().await;
        let file = abandon_a_write(&store, &root, sealed(&old_cipher)).await;
        store.release_list.notify_one();
        file
    };
    let (forgotten, file) = tokio::join!(forget_key(&backend, &ring, &old), turn_up);
    let refused = format!("{:#}", forgotten.unwrap_err());
    assert!(refused.contains(&file.display().to_string()), "{refused}");
}

/// What `forget_key` would refuse over is not reported as fine beforehand, nor is a
/// bucket finished while a write under the old key may still land in it.
#[tokio::test]
async fn queued_writes_count_as_needing_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, old_cipher) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    let file = abandon_a_write(&store, &root, sealed(&old_cipher)).await;
    age(&file);
    let backend = SpooledBackend::new(store.clone(), &root);

    assert!(!scan_key_usage(&backend, &ring, &old, "").await.unwrap().is_unused());
    assert!(
        !scan_key_usage(&backend, &ring, &old, "notes/")
            .await
            .unwrap()
            .is_unused()
    );
    assert!(
        scan_key_usage(&backend, &ring, &old, "users/")
            .await
            .unwrap()
            .is_unused()
    );
    assert!(!reencrypt(&backend, &ring, NO_LIMIT).await.unwrap().is_complete());
    assert_eq!(store.get(KEY).await.unwrap().1, None, "looking delivers nothing");

    assert_eq!(backend.recover_pending().await.unwrap().resolved, 1);
    let report = reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    let usage = scan_key_usage(&backend, &ring, &old, "").await.unwrap();
    assert!(usage.is_unused(), "{usage:?}");
}

/// It doesn't say which keys it holds, so it is reported whatever was scanned.
#[tokio::test]
async fn a_spool_file_that_cannot_be_read_counts_for_every_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, _) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    std::fs::create_dir(&root).unwrap();
    let damaged = root.join("damaged.redb");
    std::fs::write(&damaged, b"not a database").unwrap();
    age(&damaged);
    let backend = SpooledBackend::new(store, &root);
    assert!(
        !scan_key_usage(&backend, &ring, &old, "users/")
            .await
            .unwrap()
            .is_unused()
    );
}

fn write_of(cipher: &Cipher, value: &[u8]) -> String {
    let body = cipher.seal(KEY, value, CompressionStrategy::None).unwrap();
    let body = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, body);
    serde_json::json!({ "key": KEY, "expected_etag": null, "body": body }).to_string()
}

/// The name of a file that `reencrypt` has half written in `rejected`, as a process
/// that died there would leave it.
async fn unfinished_name(backend: &Arc<SpooledBackend>, ring: &Arc<KeyRing>, rejected: &Path, old: &Cipher) -> PathBuf {
    let write = write_of(old, &vec![7; 8 << 20]);
    let file = rejected.join("0a.json");
    for _ in 0..50 {
        std::fs::write(&file, &write).unwrap();
        let (backend, ring) = (backend.clone(), ring.clone());
        let run = tokio::spawn(async move { reencrypt(backend.as_ref(), &ring, NO_LIMIT).await.unwrap() });
        while !run.is_finished() {
            let mut paths = std::fs::read_dir(rejected).unwrap().map(|entry| entry.unwrap().path());
            if let Some(found) = paths.find(|path| *path != file) {
                assert_eq!(run.await.unwrap().set_aside_rewritten, 1);
                return found;
            }
            tokio::task::yield_now().await;
        }
    }
    panic!("no unfinished file was seen");
}

/// Nobody reads it, and it may hold a value under a key that is due to go.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_left_half_written_is_removed_unless_in_use() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, _, old_cipher) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    let rejected = root.join("rejected");
    std::fs::create_dir_all(&rejected).unwrap();
    let (backend, ring) = (Arc::new(SpooledBackend::new(store, &root)), Arc::new(ring));
    let unfinished = unfinished_name(&backend, &ring, &rejected, &old_cipher).await;
    assert!(!unfinished.exists());

    let write = write_of(&old_cipher, b"v");
    let half = &write[..write.len() / 2];
    // Of a person or a program of theirs, by their names.
    let theirs = [".0a.json.swp", ".tmpAb12Cd", "draft.tmp"].map(|name| rejected.join(name));
    for path in &theirs {
        std::fs::write(path, half).unwrap();
        age(path);
    }
    for by_sweep in [true, false] {
        let clean = async || {
            if by_sweep {
                assert_eq!(backend.recover_pending().await.unwrap().still_pending, 0);
            } else {
                // Not deleted, but each may be what is left of a write.
                let mut left = reencrypt(backend.as_ref(), &ring, NO_LIMIT).await.unwrap();
                assert_eq!(left.set_aside_unreadable, theirs);
                left.set_aside_unreadable = Default::default();
                assert!(left.is_complete(), "{left:?}");
            }
        };
        std::fs::write(&unfinished, half).unwrap();
        clean().await;
        assert!(unfinished.exists(), "its writer may not have locked it yet");

        age(&unfinished);
        let writer = std::fs::File::open(&unfinished).unwrap();
        writer.lock().unwrap();
        clean().await;
        assert!(unfinished.exists(), "its writer is still at it");

        drop(writer);
        clean().await;
        assert!(!unfinished.exists());
        assert!(theirs.iter().all(|path| path.exists()));
    }
    assert!(rejected.join("0a.json").exists());
}

/// Whoever deals with them may rename them, and each may be the only copy of a value.
#[tokio::test]
async fn a_write_set_aside_is_known_by_what_it_holds() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, old_cipher) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    let rejected = root.join("rejected");
    std::fs::create_dir_all(rejected.join("dealt with.json")).unwrap();
    let names = [
        "0a",
        "0b.JSON",
        "0c.json.bak",
        "a-b",
        "for-ana 0d.json",
        "s3-later.json",
    ];
    let mut renamed = names.map(|name| rejected.join(name));
    renamed.sort();
    for path in &renamed {
        std::fs::write(path, write_of(&old_cipher, b"v")).unwrap();
    }
    let theirs = [("README", "ask Ana"), ("todo.txt", "{ nothing yet"), ("empty", "")];
    for (name, text) in theirs {
        std::fs::write(rejected.join(name), text).unwrap();
    }
    let backend = SpooledBackend::new(store, &root);

    let usage = scan_key_usage(&backend, &ring, &old, "").await.unwrap();
    assert_eq!(usage.set_aside_under_this_key, renamed);
    assert_eq!(usage.set_aside_unreadable, [] as [PathBuf; 0]);
    assert!(forget_key(&backend, &ring, &old).await.is_err());

    let report = reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.set_aside_rewritten, renamed.len() as u64);
    forget_key(&backend, &ring, &old).await.unwrap();
    for (name, text) in theirs {
        assert_eq!(std::fs::read_to_string(rejected.join(name)).unwrap(), text);
    }
}

/// Renamed and damaged, it may still be all there is of a value, and a warning in the
/// log stops nobody from dropping the key it needs.
#[tokio::test]
async fn a_renamed_write_that_no_longer_parses_blocks_forgetting() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, old_cipher) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    let rejected = root.join("rejected");
    std::fs::create_dir_all(&rejected).unwrap();
    let file = rejected.join("0a.json.bak");
    let whole = write_of(&old_cipher, b"v");
    let backend = SpooledBackend::new(store, &root);
    let half = &whole[..whole.len() / 2];
    let damaged = [
        half.to_string(),
        format!("\u{feff}{whole}"),
        format!("[{whole}]"),
        whole.replace("\"key\"", "\"kee\""),
        whole.replace("\"body\":\"", "\"body\":\"?"),
    ];
    let left = [file.clone()];
    for text in damaged {
        std::fs::write(&file, &text).unwrap();
        let usage = scan_key_usage(&backend, &ring, &old, "").await.unwrap();
        assert_eq!(usage.set_aside_unreadable, left, "{text}");
        let refused = forget_key(&backend, &ring, &old).await.unwrap_err();
        assert!(format!("{refused:#}").contains("0a.json.bak"), "{refused:#}");
        let report = reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
        assert_eq!(report.set_aside_unreadable, left, "{text}");
        assert_eq!(std::fs::read_to_string(&file).unwrap(), text);
    }
    std::fs::remove_file(&file).unwrap();
    forget_key(&backend, &ring, &old).await.unwrap();
}

/// Several stores may share the directory, and the keys of one say nothing about what
/// another's need, whatever its files are called by now.
#[tokio::test]
async fn a_renamed_write_of_another_store_is_left_out() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, _) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    let rejected = root.join("rejected");
    std::fs::create_dir_all(&rejected).unwrap();
    let stranger = Cipher::from_key(&Cipher::random_key().unwrap(), s3db::CipherAlgorithm::default());
    let mut write: serde_json::Value = serde_json::from_str(&write_of(&stranger, b"v")).unwrap();
    write["store"] = "s3-0123456789abcdef".into();
    let file = rejected.join("renamed.json");
    std::fs::write(&file, write.to_string()).unwrap();
    let backend = SpooledBackend::new(store, &root);

    let report = reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    forget_key(&backend, &ring, &old).await.unwrap();
    assert_eq!(std::fs::read_to_string(&file).unwrap(), write.to_string());
}

/// While the sweep has the file open nobody can look into it, but it ends.
#[tokio::test]
async fn a_sweep_in_progress_is_waited_for() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, old_cipher) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    age(&abandon_a_write(&store, &root, sealed(&old_cipher)).await);
    let backend = Arc::new(SpooledBackend::new(store.clone(), &root));
    store.slow.store(true, Ordering::SeqCst);
    let sweeper = backend.clone();
    let sweep = tokio::spawn(async move { sweeper.recover_pending().await });
    store.entered.notified().await;
    store.slow.store(false, Ordering::SeqCst);

    let mut forgetting = Box::pin(forget_key(backend.as_ref(), &ring, &old));
    let early = tokio::time::timeout(Duration::from_millis(200), &mut forgetting).await;
    assert!(early.is_err(), "{early:?}");
    // Nobody else waits, another sweep included.
    let cas = backend.put_cas("other", b"v".to_vec(), None).await.unwrap();
    assert_eq!(cas, Cas::Ok);
    assert_eq!(backend.delete("other").await.unwrap().confirmed, 1);
    assert_eq!(backend.recover_pending().await.unwrap().skipped_files, 1);

    store.release.notify_one();
    assert_eq!(sweep.await.unwrap().unwrap().resolved, 1);
    let refused = forgetting.await.unwrap_err();
    assert!(format!("{refused:#}").contains("1 are still encrypted"), "{refused:#}");
}

/// The bucket was listed before the write landed, and the file it was in, which could
/// not be looked into at first, is gone by the time the listing has been gone over.
#[tokio::test]
async fn a_write_delivered_during_the_scan_is_found() {
    for by_another_process in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (store, ring, old, old_cipher) = rotated(dir.path()).await;
        let root = dir.path().join("spool");
        let file = abandon_a_write(&store, &root, sealed(&old_cipher)).await;
        let backend = SpooledBackend::new(store.clone(), &root);
        let other = Arc::new(SpooledBackend::new(store.clone(), &root));
        let mut sweep = None;
        if by_another_process {
            age(&file);
            store.slow.store(true, Ordering::SeqCst);
            let sweeper = other.clone();
            sweep = Some(tokio::spawn(async move { sweeper.recover_pending().await }));
            store.entered.notified().await;
            store.slow.store(false, Ordering::SeqCst);
        }

        store.hold_list.store(true, Ordering::SeqCst);
        let deliver = async {
            store.listed.notified().await;
            let swept = match sweep {
                Some(sweep) => {
                    store.release.notify_one();
                    sweep.await.unwrap()
                }
                None => {
                    age(&file);
                    backend.recover_pending().await
                }
            };
            assert_eq!(swept.unwrap().resolved, 1);
            store.release_list.notify_one();
        };
        let (usage, ()) = tokio::join!(scan_key_usage(&backend, &ring, &old, ""), deliver);
        let usage = usage.unwrap();
        assert_eq!(usage.still_encrypted_under_this_key, 1, "{usage:?}");
        assert_eq!(usage.unseen_files, [] as [PathBuf; 0]);
        let refused = forget_key(&backend, &ring, &old).await.unwrap_err();
        assert!(format!("{refused:#}").contains("1 are still encrypted"), "{refused:#}");
    }
}

/// As for `scan_key_usage`: a report that calls this complete would send whoever reads it to
/// drop a key that what has just landed still needs.
#[tokio::test]
async fn a_write_delivered_during_a_reencrypt_is_encrypted_again() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, old_cipher) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    // Younger than a minute, so nobody looks into it yet.
    let file = abandon_a_write(&store, &root, sealed(&old_cipher)).await;
    let backend = SpooledBackend::new(store.clone(), &root);
    let other = SpooledBackend::new(store.clone(), &root);

    store.hold_list.store(true, Ordering::SeqCst);
    let deliver = async {
        store.listed.notified().await;
        age(&file);
        assert_eq!(other.recover_pending().await.unwrap().resolved, 1);
        store.release_list.notify_one();
    };
    let (report, ()) = tokio::join!(reencrypt(&backend, &ring, NO_LIMIT), deliver);
    let report = report.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.rewritten, 1);
    let usage = scan_key_usage(&backend, &ring, &old, "").await.unwrap();
    assert!(usage.is_unused(), "{usage:?}");
}

/// Its owner let go of it meanwhile, with the write still in it.
#[tokio::test]
async fn a_write_that_shows_up_in_the_queue_during_a_reencrypt_counts() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, _, old_cipher) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    let file = abandon_a_write(&store, &root, sealed(&old_cipher)).await;
    let backend = SpooledBackend::new(store.clone(), &root);

    store.hold_list.store(true, Ordering::SeqCst);
    let let_go = async {
        store.listed.notified().await;
        age(&file);
        store.release_list.notify_one();
    };
    let (report, ()) = tokio::join!(reencrypt(&backend, &ring, NO_LIMIT), let_go);
    let report = report.unwrap();
    assert!(!report.is_complete(), "{report:?}");
    assert_eq!((report.queued, report.queued_files.into_kept()), (1, vec![file]));
}

/// The run failed and says so, and the next one does what is left. Queued, the rewrite
/// would land whenever the spool is swept, long after the record of it is gone.
#[tokio::test]
async fn a_rewrite_that_fails_is_not_queued() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, _, old_cipher) = rotated(dir.path()).await;
    let before = sealed(&old_cipher);
    assert_eq!(store.put_cas(KEY, before.clone(), None).await.unwrap(), Cas::Ok);
    let root = dir.path().join("spool");
    let backend = SpooledBackend::new(store.clone(), &root);

    store.down.store(true, Ordering::SeqCst);
    assert!(reencrypt(&backend, &ring, NO_LIMIT).await.is_err());
    store.down.store(false, Ordering::SeqCst);
    assert_eq!(backend.recover_pending().await.unwrap(), RecoveryReport::default());
    assert_eq!(store.get(KEY).await.unwrap().0, before);
    assert!(reencrypt(&backend, &ring, NO_LIMIT).await.unwrap().is_complete());
}

/// Whoever renames one keeps the start of its name, and what is left of the contents may
/// be too little to tell. Only a warning in the log would let the key go.
#[tokio::test]
async fn a_damaged_write_is_known_by_its_name_or_its_start() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, _) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    let rejected = root.join("rejected");
    std::fs::create_dir_all(&rejected).unwrap();
    let backend = SpooledBackend::new(store, &root);
    let id = "0123456789abcdef0123456789abcdef";
    let damaged = [
        (format!("{id}.json.bak"), ""),
        (format!("for-ana {id}"), "\0\0\0\0"),
        ("cut".to_string(), r#"{"key":"notes/a.json","expec"#),
        ("cut-of-s3".to_string(), r#"{"store":"s3-0123456789abcdef","key":"no"#),
    ];
    for (name, text) in damaged {
        let file = rejected.join(&name);
        std::fs::write(&file, text).unwrap();
        let usage = scan_key_usage(&backend, &ring, &old, "").await.unwrap();
        assert_eq!(usage.set_aside_unreadable.kept(), std::slice::from_ref(&file), "{name}");
        let report = reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
        assert_eq!(
            report.set_aside_unreadable.kept(),
            std::slice::from_ref(&file),
            "{name}"
        );
        let refused = forget_key(&backend, &ring, &old).await.unwrap_err();
        assert!(format!("{refused:#}").contains(&name), "{refused:#}");
        std::fs::remove_file(file).unwrap();
    }

    // Named for another store, or with an id that isn't one of these: not its business.
    let theirs = [
        format!("s3-0123456789abcdef-{id}.bak"),
        format!("{id}0"),
        id[1..].to_string(),
    ];
    for name in theirs {
        std::fs::write(rejected.join(name), "").unwrap();
    }
    forget_key(&backend, &ring, &old).await.unwrap();
}

/// A group of this process other than the one its new files get, if it has one.
fn another_group(of: u32) -> Option<u32> {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let groups = status.lines().find_map(|line| line.strip_prefix("Groups:")).unwrap();
    let mut groups = groups.split_whitespace().map(|group| group.parse::<u32>().unwrap());
    groups.find(|&group| group != of)
}

/// Run by `root`, a new file of its own would be one the application can't read. Without
/// `root` only the group and the permissions can show that the old ones are kept.
#[tokio::test]
async fn sealing_a_set_aside_write_again_keeps_who_may_read_it() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt, chown};

    let dir = tempfile::tempdir().unwrap();
    let (store, ring, _, old_cipher) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    let file = root.join("rejected/0a.json");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, write_of(&old_cipher, b"v")).unwrap();
    let group = another_group(std::fs::metadata(&file).unwrap().gid());
    if group.is_some() {
        chown(&file, None, group).unwrap();
    }
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o400)).unwrap();
    let before = std::fs::metadata(&file).unwrap();

    let report = reencrypt(&SpooledBackend::new(store, &root), &ring, NO_LIMIT)
        .await
        .unwrap();

    assert_eq!(report.set_aside_rewritten, 1);
    let after = std::fs::metadata(&file).unwrap();
    assert_ne!(after.ino(), before.ino());
    assert_eq!((after.uid(), after.gid()), (before.uid(), before.gid()));
    assert_eq!(after.mode() & 0o777, 0o400);
}

/// They are gone over a batch at a time, of which none may be left out.
#[tokio::test]
async fn every_file_set_aside_is_looked_at_however_many_there_are() {
    const FILES: u64 = 2500;
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, _) = rotated(dir.path()).await;
    let root = dir.path().join("spool");
    let rejected = root.join("rejected");
    std::fs::create_dir_all(&rejected).unwrap();
    for n in 0..FILES {
        std::fs::write(rejected.join(format!("{n:05}.json")), "damaged").unwrap();
    }
    let backend = SpooledBackend::new(store.clone(), &root);
    let usage = scan_key_usage(&backend, &ring, &old, "").await.unwrap();
    assert_eq!(usage.set_aside_unreadable.total(), FILES);
    let report = reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
    assert_eq!(report.set_aside_unreadable.total(), FILES);
    assert_eq!(
        report.set_aside_unreadable.kept().first(),
        Some(&rejected.join("00000.json"))
    );
}
