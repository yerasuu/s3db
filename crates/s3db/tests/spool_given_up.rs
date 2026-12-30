//! Changes through a [`SpooledBackend`] whose caller gives up on them, by dropping the future or never polling it
//! again. The store may still apply them, so whatever depends on their end has to wait for it, or say that it can't.

use anyhow::{Context, Result};
use s3db::atomic::{AtomicBackend, BatchOp, BatchOutcome};
use s3db::backup::{
    BackupOptions, Destination, OnExisting, RestoreOptions, RestoreProgress, Source, abandon_restore,
    backup_collection, restore_collection,
};
use s3db::key_rotation::{KeyRing, forget_key, get_or_create_keyring, rotate};
use s3db::{
    Backend, Cas, Cipher, Collection, CompressionStrategy, DeleteOutcome, LocalBackend, LocalEngine, LocalParams,
    RecoveryReport, SecondaryIndex, Segment, ShardedIndex, SpooledBackend, put_json,
};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Waker;
use std::time::Duration;
use tokio::sync::Notify;

const KEY: &str = "notes/a.json";

/// A store that takes its time: while `is_slow`, each change waits for `release` before it is applied.
#[derive(Debug)]
struct Slow {
    inner: Arc<dyn Backend>,
    is_slow: AtomicBool,
    entered: Notify,
    release: Notify,
}

impl Slow {
    fn new(dir: &Path) -> Arc<Self> {
        let params = LocalParams::new(dir.join("data").to_string_lossy().into_owned(), LocalEngine::Redb);
        Arc::new(Slow {
            inner: Arc::new(LocalBackend::new(&params)),
            is_slow: AtomicBool::new(false),
            entered: Notify::new(),
            release: Notify::new(),
        })
    }

    /// The next change waits, and those after it don't.
    fn hold_next(&self) {
        self.is_slow.store(true, Ordering::SeqCst);
    }

    async fn pass(&self) {
        if self.is_slow.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }

    async fn value(&self) -> Option<Vec<u8>> {
        let (body, etag) = self.inner.get(KEY).await.unwrap();
        etag.map(|_| body)
    }
}

#[async_trait::async_trait]
impl Backend for Slow {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn as_atomic(&self) -> Option<&dyn AtomicBackend> {
        Some(self)
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.pass().await;
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.pass().await;
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.pass().await;
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.pass().await;
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.pass().await;
        self.inner.put_stream(key, source).await
    }
}

#[async_trait::async_trait]
impl AtomicBackend for Slow {
    async fn commit_batch(&self, ops: Vec<BatchOp>) -> Result<BatchOutcome> {
        self.pass().await;
        let inner = self.inner.as_atomic().context("redb has transactions")?;
        inner.commit_batch(ops).await
    }
}

fn spooled(store: &Arc<Slow>, dir: &Path) -> Arc<SpooledBackend> {
    Arc::new(SpooledBackend::new(store.clone(), dir.join("spool")))
}

/// The ways to write a value.
#[derive(Debug, Clone, Copy)]
enum Write {
    Batch,
    #[cfg(feature = "streaming")]
    Stream,
}

const WRITES: &[Write] = &[
    Write::Batch,
    #[cfg(feature = "streaming")]
    Write::Stream,
];

impl Write {
    async fn run(self, backend: &dyn Backend, body: Vec<u8>, _dir: &Path) -> Result<()> {
        match self {
            Write::Batch => {
                let atomic = backend.as_atomic().context("no transactions")?;
                let put = BatchOp::put(KEY.to_string(), body, None);
                assert_eq!(atomic.commit_batch(vec![put]).await?, BatchOutcome::Applied);
                Ok(())
            }
            #[cfg(feature = "streaming")]
            Write::Stream => {
                let source = _dir.join("source");
                std::fs::write(&source, body)?;
                backend.put_stream(KEY, &source).await
            }
        }
    }
}

/// A ring whose key was rotated, the id of the retired one, and its cipher.
async fn rotated(store: &Slow) -> (KeyRing, String, Cipher) {
    let mut ring = get_or_create_keyring(store, "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    let old_cipher = ring.active_only().clone();
    rotate(store, &mut ring, "p2").await.unwrap();
    (ring, old, old_cipher)
}

/// Begins `change` and gives up on it once it got to the store.
async fn give_up<T: Send + 'static>(store: &Slow, change: impl Future<Output = T> + Send + 'static) {
    store.hold_next();
    let change = tokio::spawn(change);
    store.entered.notified().await;
    change.abort();
    assert!(change.await.is_err_and(|e| e.is_cancelled()));
}

async fn is_waiting(call: impl Future) -> bool {
    tokio::time::timeout(Duration::from_millis(200), call).await.is_err()
}

/// Until it ends, nobody can tell whether the store has a value that needs the key.
#[tokio::test]
async fn a_key_is_not_forgotten_while_a_stream_or_a_batch_is_on_its_way() {
    for &write in WRITES {
        for is_given_up in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = Slow::new(dir.path());
            let (ring, old, old_cipher) = rotated(&store).await;
            let backend = spooled(&store, dir.path());
            let body = old_cipher.seal(KEY, b"v", CompressionStrategy::None).unwrap();
            let (writer, root) = (backend.clone(), dir.path().to_path_buf());
            let begun = async move { write.run(writer.as_ref(), body, &root).await };
            if is_given_up {
                give_up(&store, begun).await;
            } else {
                store.hold_next();
                tokio::spawn(begun);
                store.entered.notified().await;
            }

            let mut forgetting = Box::pin(forget_key(backend.as_ref(), &ring, &old));
            assert!(is_waiting(&mut forgetting).await, "{write:?} {is_given_up}");
            store.release.notify_one();
            let refused = forgetting.await.unwrap_err();
            assert!(
                format!("{refused:#}").contains("still encrypted under it"),
                "{refused:#}"
            );
        }
    }
}

/// Its body is sealed already, and it isn't in the queue yet.
#[tokio::test]
async fn a_key_is_not_forgotten_while_a_write_is_being_queued() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let (ring, old, old_cipher) = rotated(&store).await;
    let backend = spooled(&store, dir.path());
    backend.enqueue("other", b"v".to_vec(), None).await.unwrap();
    assert_eq!(backend.recover_pending().await.unwrap().resolved, 1);

    // As another process that shares the directory has it for a moment.
    let counter = std::fs::File::open(dir.path().join("spool/order/counter")).unwrap();
    counter.lock().unwrap();
    let body = old_cipher.seal(KEY, b"v", CompressionStrategy::None).unwrap();
    let writer = backend.clone();
    let queueing = tokio::spawn(async move { writer.enqueue(KEY, body, None).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut forgetting = Box::pin(forget_key(backend.as_ref(), &ring, &old));
    assert!(is_waiting(&mut forgetting).await);
    counter.unlock().unwrap();
    queueing.await.unwrap().unwrap();
    let refused = forgetting.await.unwrap_err();
    assert!(format!("{refused:#}").contains("still queued"), "{refused:#}");
}

/// A batch changes its keys as any other call does.
#[tokio::test]
async fn a_batch_makes_what_was_queued_for_its_keys_too_old() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    backend.enqueue(KEY, b"queued".to_vec(), None).await.unwrap();
    let batch = vec![BatchOp::delete(KEY.to_string())];
    let done = backend.as_atomic().unwrap().commit_batch(batch).await.unwrap();
    assert_eq!(done, BatchOutcome::Applied);
    assert_eq!(backend.recover_pending().await.unwrap(), RecoveryReport::default());
    assert_eq!(store.value().await, None);
}

/// Or the next sweep would bring back what was deleted.
#[tokio::test]
async fn a_delete_that_was_given_up_takes_what_was_queued_with_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    backend.enqueue(KEY, b"queued".to_vec(), None).await.unwrap();
    let deleter = backend.clone();
    give_up(&store, async move { deleter.delete(KEY).await }).await;

    // Nobody can tell yet whether it is to be delivered.
    let _ = backend.recover_pending().await.unwrap();
    assert_eq!(store.value().await, None);
    store.release.notify_one();
    // It waits for the first one.
    backend.delete(KEY).await.unwrap().ensure_complete().unwrap();
    assert_eq!(backend.recover_pending().await.unwrap(), RecoveryReport::default());
    assert_eq!(store.value().await, None);
}

/// It has no condition, so it would land over whatever came after it.
#[tokio::test]
async fn a_change_without_a_condition_that_was_given_up_undoes_nothing_later() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    let deleter = backend.clone();
    give_up(&store, async move { deleter.delete(KEY).await }).await;

    let mut put = backend.put_cas(KEY, b"later".to_vec(), None);
    assert!(is_waiting(&mut put).await);
    backend.enqueue(KEY, b"queued".to_vec(), None).await.unwrap();
    let report = backend.recover_pending().await.unwrap();
    assert_eq!((report.resolved, report.still_pending), (0, 1), "{report:?}");
    // Those of other keys go on.
    assert_eq!(backend.put_cas("other", b"v".to_vec(), None).await.unwrap(), Cas::Ok);

    store.release.notify_one();
    assert_eq!(put.await.unwrap(), Cas::Ok);
    assert_eq!(store.value().await.as_deref(), Some(b"later".as_slice()));
}

/// A runtime of one thread, which only goes on with its tasks during a `block_on`.
fn undriven() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// What `call` fails with, in time.
async fn refusal<T: std::fmt::Debug>(call: impl Future<Output = Result<T>>) -> anyhow::Error {
    let answer = tokio::time::timeout(Duration::from_secs(60), call).await;
    let refused = answer.expect("it waits for ever").unwrap_err();
    assert_eq!(s3db::ErrorKind::of(&refused), s3db::ErrorKind::Conflict, "{refused:#}");
    assert!(format!("{refused:#}").contains("nobody goes on"), "{refused:#}");
    refused
}

/// Nobody can tell whether the store gets it, now or once somebody drives that runtime again.
#[test]
fn a_write_left_in_a_runtime_that_nobody_drives_is_an_error_and_not_a_wait() {
    for is_given_up in [false, true] {
        let (driven, left) = (undriven(), undriven());
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let (ring, old, old_cipher) = driven.block_on(rotated(&store));
        let backend = spooled(&store, dir.path());
        let body = old_cipher.seal(KEY, b"v", CompressionStrategy::None).unwrap();
        let writer = backend.clone();
        let write = async move { writer.put_cas(KEY, body, None).await };
        if is_given_up {
            left.block_on(give_up(&store, write));
        } else {
            store.hold_next();
            left.spawn(write);
            left.block_on(store.entered.notified());
        }

        driven.block_on(refusal(forget_key(backend.as_ref(), &ring, &old)));
        if is_given_up {
            driven.block_on(refusal(backend.delete(KEY)));
        }

        store.release.notify_one();
        let forgetting = left.block_on(forget_key(backend.as_ref(), &ring, &old));
        let refused = forgetting.unwrap_err();
        assert!(
            format!("{refused:#}").contains("still encrypted under it"),
            "{refused:#}"
        );
    }
}

/// It has a write in hand that may be delivered at any moment.
#[test]
fn a_sweep_left_in_a_runtime_that_nobody_drives_is_an_error_and_not_a_wait() {
    let (driven, left) = (undriven(), undriven());
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let (ring, old, _) = driven.block_on(rotated(&store));
    let backend = spooled(&store, dir.path());
    left.block_on(backend.enqueue(KEY, b"queued".to_vec(), None)).unwrap();
    store.hold_next();
    let sweeper = backend.clone();
    let sweep = left.spawn(async move { sweeper.recover_pending().await });
    left.block_on(store.entered.notified());

    driven.block_on(refusal(forget_key(backend.as_ref(), &ring, &old)));
    driven.block_on(refusal(backend.delete(KEY)));
    // With its runtime goes what it holds. The store may have the write and create the key yet, so it can't be deleted.
    drop(sweep);
    drop(left);
    driven.block_on(cut_off(backend.delete(KEY)));
    // The write is still queued, and sending it again does no harm: only one of them creates it.
    let report = driven.block_on(backend.recover_pending()).unwrap();
    assert_eq!((report.resolved, report.still_pending), (1, 0), "{report:?}");
    assert_eq!(driven.block_on(store.value()).as_deref(), Some(b"queued".as_slice()));
}

/// `call` fails because the store may still apply a change that a shutdown cut off.
async fn cut_off<T: std::fmt::Debug>(call: impl Future<Output = Result<T>>) {
    let answer = tokio::time::timeout(Duration::from_secs(60), call).await;
    let refused = answer.expect("it waits for ever").unwrap_err();
    assert_eq!(s3db::ErrorKind::of(&refused), s3db::ErrorKind::Conflict, "{refused:#}");
    assert!(format!("{refused:#}").contains("shut down"), "{refused:#}");
}

/// Begins `change` in a runtime that is shut down once the store has it, also after giving up on it.
fn shut_down_with<T: Send + 'static>(
    store: &Slow,
    is_given_up: bool,
    change: impl Future<Output = Result<T>> + Send + 'static,
) {
    let runtime = undriven();
    if is_given_up {
        runtime.block_on(give_up(store, change));
    } else {
        store.hold_next();
        runtime.spawn(change);
        runtime.block_on(store.entered.notified());
    }
}

/// Nobody can tell when it lands, so nothing that it would undo is stored meanwhile.
#[test]
fn a_change_cut_off_by_a_shutdown_undoes_nothing_later() {
    for is_given_up in [false, true] {
        let driven = undriven();
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let backend = spooled(&store, dir.path());
        let deleter = backend.clone();
        shut_down_with(&store, is_given_up, async move { deleter.delete(KEY).await });

        driven.block_on(async {
            cut_off(backend.put_cas(KEY, b"later".to_vec(), None)).await;
            cut_off(backend.delete_cas(KEY, "1")).await;
            for &write in WRITES {
                cut_off(write.run(backend.as_ref(), b"later".to_vec(), dir.path())).await;
            }
            assert_eq!(store.value().await, None);
            // Accepted, but not delivered yet. Nor is it taken for delivered when its value is there.
            backend.enqueue(KEY, b"queued".to_vec(), None).await.unwrap();
            for is_there in [false, true] {
                if is_there {
                    let stored = store.inner.put_cas(KEY, b"queued".to_vec(), None).await;
                    assert_eq!(stored.unwrap(), Cas::Ok);
                }
                let report = backend.recover_pending().await.unwrap();
                assert_eq!((report.resolved, report.still_pending), (0, 1), "{report:?}");
            }
            // Those of other keys go on, but not one that also has this.
            assert_eq!(backend.put_cas("other", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
            let both = ["other", KEY].map(|key| BatchOp::delete(key.to_string()));
            cut_off(backend.as_atomic().unwrap().commit_batch(both.to_vec())).await;
            assert!(store.inner.get("other").await.unwrap().1.is_some());

            // The same delete again comes to the same in any order, and changes nothing for the rest.
            backend.delete(KEY).await.unwrap().ensure_complete().unwrap();
            let both = ["other", KEY].map(str::to_string);
            backend.delete_many(&both).await.unwrap().ensure_complete().unwrap();
            assert_eq!(store.value().await, None);
            assert_eq!(backend.recover_pending().await.unwrap(), RecoveryReport::default());
            cut_off(backend.put_cas(KEY, b"later".to_vec(), None)).await;
        });
    }
}

#[test]
fn a_value_cut_off_by_a_shutdown_comes_back_after_no_delete() {
    for &write in WRITES {
        let driven = undriven();
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let backend = spooled(&store, dir.path());
        let (writer, source) = (backend.clone(), dir.path().to_path_buf());
        shut_down_with(&store, false, async move {
            write.run(writer.as_ref(), b"cut off".to_vec(), &source).await
        });
        driven.block_on(cut_off(backend.delete(KEY)));
        driven.block_on(cut_off(backend.delete_many(&[KEY.to_string()])));
    }
}

/// The store tells which of them came first, as it does with those that end.
#[test]
fn a_conditional_write_cut_off_by_a_shutdown_keeps_no_other_from_the_key() {
    let driven = undriven();
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    let writer = backend.clone();
    shut_down_with(&store, true, async move {
        writer.put_cas(KEY, b"cut off".to_vec(), None).await
    });
    driven.block_on(async {
        assert_eq!(backend.put_cas(KEY, b"later".to_vec(), None).await.unwrap(), Cas::Ok);
        // It would find no value and create the key.
        cut_off(backend.delete(KEY)).await;
        assert_eq!(store.value().await.as_deref(), Some(b"later".as_slice()));
    });
}

/// However long the store takes to answer.
#[tokio::test]
async fn a_slow_write_is_not_taken_for_one_that_nobody_goes_on_with() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    let deleter = backend.clone();
    give_up(&store, async move { deleter.delete(KEY).await }).await;
    let put = backend.put_cas(KEY, b"later".to_vec(), None);
    let release = async {
        tokio::time::sleep(Duration::from_secs(8)).await;
        store.release.notify_one();
    };
    assert_eq!(tokio::join!(put, release).0.unwrap(), Cas::Ok);
}

/// Whoever deletes a key after giving up on creating it wants it gone.
#[tokio::test]
async fn a_delete_waits_for_a_write_that_was_given_up() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    let writer = backend.clone();
    give_up(&store, async move { writer.put_cas(KEY, b"v".to_vec(), None).await }).await;
    let mut delete = backend.delete(KEY);
    assert!(is_waiting(&mut delete).await);
    store.release.notify_one();
    delete.await.unwrap().ensure_complete().unwrap();
    assert_eq!(store.value().await, None);
}

static BY_EMAIL: SecondaryIndex = SecondaryIndex::new("notes", "email", Segment::Raw);

/// The creation finds the value taken only until it is released.
#[tokio::test]
async fn a_release_waits_for_a_claim_that_was_given_up() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    let cipher = Cipher::disabled();
    let holder = async || {
        let found = BY_EMAIL.resolve::<u32>(store.inner.as_ref(), &cipher, "a").await;
        found.unwrap().0
    };
    assert!(claim_of(&backend, 1).await.unwrap());
    give_up(&store, claim_of(&backend, 2)).await;

    let mut release = Box::pin(BY_EMAIL.release(backend.as_ref(), "a"));
    assert!(is_waiting(&mut release).await);
    assert_eq!(holder().await, Some(1));
    store.release.notify_one();
    release.await.unwrap();
    assert_eq!(holder().await, None);
    assert!(claim_of(&backend, 3).await.unwrap());
}

/// `holder` claims `a`.
fn claim_of(backend: &Arc<SpooledBackend>, holder: u32) -> impl Future<Output = Result<bool>> + Send + 'static {
    let backend = backend.clone();
    async move {
        let cipher = Cipher::disabled();
        BY_EMAIL.claim_once(backend.as_ref(), &cipher, "a", &holder).await
    }
}

#[test]
fn a_claim_cut_off_by_a_shutdown_comes_back_after_no_release() {
    let driven = undriven();
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    assert!(driven.block_on(claim_of(&backend, 1)).unwrap());
    shut_down_with(&store, true, claim_of(&backend, 2));
    driven.block_on(cut_off(BY_EMAIL.release(backend.as_ref(), "a")));
}

/// It names the version it deletes, so it takes no later claim, and can be repeated.
#[test]
fn a_release_cut_off_by_a_shutdown_keeps_nobody_from_the_value() {
    let driven = undriven();
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    assert!(driven.block_on(claim_of(&backend, 1)).unwrap());
    let releaser = backend.clone();
    shut_down_with(
        &store,
        true,
        async move { BY_EMAIL.release(releaser.as_ref(), "a").await },
    );
    driven.block_on(async {
        // The second time there is nothing to release.
        for _ in 0..2 {
            BY_EMAIL.release(backend.as_ref(), "a").await.unwrap();
        }
        assert!(claim_of(&backend, 2).await.unwrap());
    });
}

/// The creation would bring the cursor back after the restore is over, and no other backup could be restored then.
#[tokio::test]
async fn a_restore_waits_for_a_cursor_that_was_given_up() {
    static NOTES: Collection = Collection::new("notes");
    const CURSOR: &str = "notes/.restore.json";
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    let cipher = Cipher::disabled();
    let (inner, through) = (store.inner.as_ref(), backend.as_ref() as &dyn Backend);
    assert_eq!(NOTES.put(inner, &cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
    let (source, destination) = (Source::new(inner, &cipher), Destination::new(inner, &cipher));
    backup_collection(source, destination, &NOTES, "daily", BackupOptions::default())
        .await
        .unwrap();
    let writer = backend.clone();
    give_up(
        &store,
        async move { writer.put_cas(CURSOR, b"begun".to_vec(), None).await },
    )
    .await;

    let (source, destination) = (Source::new(through, &cipher), Destination::new(through, &cipher));
    let overwrite = RestoreOptions::default().on_existing(OnExisting::Overwrite);
    let mut restore = Box::pin(restore_collection(source, destination, &NOTES, "daily", overwrite));
    assert!(is_waiting(&mut restore).await);
    store.release.notify_one();
    restore.await.unwrap();
    assert_eq!(inner.get(CURSOR).await.unwrap().1, None);
}

/// The creation would bring the record back after it was abandoned, and no other backup could be restored then.
#[tokio::test]
async fn abandoning_a_restore_waits_for_a_cursor_that_was_given_up() {
    static NOTES: Collection = Collection::new("notes");
    const CURSOR: &str = "notes/.restore.json";
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    let writer = backend.clone();
    let begin = async move {
        let cipher = Cipher::disabled();
        put_json(writer.as_ref(), CURSOR, &RestoreProgress::default(), None, &cipher).await
    };
    give_up(&store, begin).await;
    // Another attempt got its record in first.
    let cipher = Cipher::disabled();
    let record = RestoreProgress::default();
    let written = put_json(store.inner.as_ref(), CURSOR, &record, None, &cipher).await;
    assert_eq!(written.unwrap(), Cas::Ok);

    let mut abandoning = Box::pin(abandon_restore(backend.as_ref(), &cipher, &NOTES));
    assert!(is_waiting(&mut abandoning).await);
    store.release.notify_one();
    abandoning.await.unwrap();
    assert_eq!(store.inner.get(CURSOR).await.unwrap().1, None);
}

/// As [`a_release_waits_for_a_claim_that_was_given_up`]: the claim would take the value again for its own holder.
#[tokio::test]
async fn a_release_by_holder_waits_for_a_claim_that_was_given_up() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    let cipher = Cipher::disabled();
    give_up(&store, claim_of(&backend, 1)).await;
    assert!(claim_of(&backend, 1).await.unwrap());

    let mut release = Box::pin(BY_EMAIL.release_if_held_by(backend.as_ref(), &cipher, "a", &1u32));
    assert!(is_waiting(&mut release).await);
    store.release.notify_one();
    assert!(release.await.unwrap());
    let held = BY_EMAIL
        .resolve::<u32>(store.inner.as_ref(), &cipher, "a")
        .await
        .unwrap();
    assert_eq!(held.1, None);
}

#[tokio::test]
async fn a_sharded_release_waits_for_a_claim_that_was_given_up() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    let cipher = Cipher::disabled();
    let index = Arc::new(ShardedIndex::new("notes.index", "email", Segment::Raw));
    let claim = |raw: &'static str| {
        let (index, backend) = (index.clone(), backend.clone());
        async move {
            let cipher = Cipher::disabled();
            index.claim_once(backend.as_ref(), &cipher, raw, &1u32).await
        }
    };
    // The first claim of an index also writes what is kept about it, which is not the change to hold here.
    assert!(claim("b").await.unwrap());
    give_up(&store, claim("a")).await;
    assert!(claim("a").await.unwrap());

    let mut release = Box::pin(index.release(backend.as_ref(), &cipher, "a"));
    assert!(is_waiting(&mut release).await);
    store.release.notify_one();
    release.await.unwrap();
    let held = index.resolve::<u32>(store.inner.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(held.1, None);
}

/// How many times it was woken.
#[derive(Default)]
struct Wakes(AtomicUsize);

impl std::task::Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// That it was woken long ago and never polled says nothing about now: it may have been gone on with again, and the
/// one who asks be polled before it is. So each one who waits wakes it, and gives it the time to be polled.
#[tokio::test]
async fn each_one_who_waits_gives_a_stopped_write_another_chance() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let (ring, old, _) = rotated(&store).await;
    let backend = spooled(&store, dir.path());
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    store.hold_next();
    let mut write = Box::pin(backend.put_cas(KEY, b"v".to_vec(), None));
    while store.is_slow.load(Ordering::SeqCst) {
        assert!(
            write
                .as_mut()
                .poll(&mut std::task::Context::from_waker(&waker))
                .is_pending()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    refusal(forget_key(backend.as_ref(), &ring, &old)).await;
    let before = wakes.0.load(Ordering::SeqCst);
    refusal(forget_key(backend.as_ref(), &ring, &old)).await;
    assert!(wakes.0.load(Ordering::SeqCst) > before);

    store.release.notify_one();
    assert_eq!(write.await.unwrap(), Cas::Ok);
}
