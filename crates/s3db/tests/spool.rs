//! What `SpooledBackend` does with the writes it was asked to queue, through its public
//! surface only, over an inner backend that can hold or lose one write the way a slow or
//! flaky network does. The cases a crash leaves behind (a file of a dead owner) are covered
//! by backdating the file, as a recovery sweep would find it a minute later.

use anyhow::{Result, anyhow};
use s3db::{
    Backend, Cas, DeleteOutcome, ListPage, LocalBackend, LocalEngine, LocalParams, RecoveryReport, SpooledBackend,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};
use tokio::sync::Notify;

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

fn local(root: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    )))
}

/// What the first `put_cas` through [`Flaky`] does instead of a plain write.
#[derive(Debug, Clone, Copy)]
enum FirstPut {
    /// Waits for [`Flaky::release`] before writing: a request still in flight.
    Hold,
    /// Writes, then reports an error: the reply was lost after the write landed.
    LoseReply,
}

#[derive(Debug)]
struct Flaky {
    inner: Arc<dyn Backend>,
    first_put: FirstPut,
    put_armed: AtomicBool,
    /// While set, every call but the first `put_cas` fails, as during an outage.
    down: AtomicBool,
    entered: Notify,
    release: Notify,
}

impl Flaky {
    fn new(inner: Arc<dyn Backend>, first_put: FirstPut) -> Arc<Self> {
        Arc::new(Flaky {
            inner,
            first_put,
            put_armed: AtomicBool::new(true),
            down: AtomicBool::new(false),
            entered: Notify::new(),
            release: Notify::new(),
        })
    }

    /// Reaches nothing until `down` is cleared, and works from then on.
    fn down(inner: &Arc<dyn Backend>) -> Arc<Self> {
        let flaky = Self::new(Arc::clone(inner), FirstPut::Hold);
        flaky.put_armed.store(false, Ordering::SeqCst);
        flaky.down.store(true, Ordering::SeqCst);
        flaky
    }
}

#[async_trait::async_trait]
impl Backend for Flaky {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        if self.down.load(Ordering::SeqCst) {
            return Err(anyhow!("remote unreachable"));
        }
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if !self.put_armed.swap(false, Ordering::SeqCst) {
            if self.down.load(Ordering::SeqCst) {
                return Err(anyhow!("remote unreachable"));
            }
            return self.inner.put_cas(key, body, expected_etag).await;
        }
        match self.first_put {
            FirstPut::Hold => {
                self.entered.notify_one();
                self.release.notified().await;
                self.inner.put_cas(key, body, expected_etag).await
            }
            FirstPut::LoseReply => {
                assert_eq!(self.inner.put_cas(key, body, expected_etag).await?, Cas::Ok);
                Err(anyhow!("connection reset after the request was sent"))
            }
        }
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        if self.down.load(Ordering::SeqCst) {
            return Err(anyhow!("remote unreachable"));
        }
        self.inner.delete(key).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        if self.down.load(Ordering::SeqCst) {
            return Err(anyhow!("remote unreachable"));
        }
        self.inner.delete_many(keys).await
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        if self.down.load(Ordering::SeqCst) {
            return Err(anyhow!("remote unreachable"));
        }
        self.inner.delete_cas(key, expected_etag).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        self.inner.list_page(prefix, after, limit).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.inner.put_stream(key, source).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

/// A read-modify-write increment, retried on `Conflict` like
/// `Collection::update`; returns how many conflicts it had to retry.
async fn increment(backend: &dyn Backend, key: &str) -> Result<usize> {
    let mut conflicts = 0;
    loop {
        let (bytes, etag) = backend.get(key).await?;
        let n: u64 = std::str::from_utf8(&bytes)?.parse()?;
        match backend
            .put_cas(key, (n + 1).to_string().into_bytes(), etag.as_deref())
            .await?
        {
            Cas::Ok => return Ok(conflicts),
            Cas::Conflict => conflicts += 1,
        }
    }
}

fn spool_files(root: &Path) -> Vec<PathBuf> {
    match std::fs::read_dir(root) {
        Ok(entries) => entries
            .map(|e| e.unwrap().path())
            .filter(|path| path.is_file())
            .collect(),
        Err(_) => Vec::new(),
    }
}

/// Backdates every spool file past the orphan age, as if its owner had died
/// a while ago.
fn age_all(root: &Path) {
    let old = SystemTime::now() - Duration::from_secs(120);
    for path in spool_files(root) {
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(old)
            .unwrap();
    }
}

/// A sweep that left no file unexamined.
fn report_of(resolved: usize, still_pending: usize) -> RecoveryReport {
    let mut report = RecoveryReport::default();
    report.resolved = resolved;
    report.still_pending = still_pending;
    report
}

/// #331: a sweep that runs while a write is still in flight must not replay
/// it, or the write lands twice and its caller sees a `Conflict` for its own
/// landed write.
#[tokio::test]
async fn a_sweep_during_an_in_flight_write_does_not_apply_it_twice() {
    let dir = tempfile::tempdir().unwrap();
    let store = local(&dir.path().join("data"));
    assert_eq!(store.put_cas("counter", b"0".to_vec(), None).await.unwrap(), Cas::Ok);
    let flaky = Flaky::new(Arc::clone(&store), FirstPut::Hold);
    let spooled = Arc::new(SpooledBackend::new(
        Arc::clone(&flaky) as Arc<dyn Backend>,
        dir.path().join("spool"),
    ));

    let writer = tokio::spawn({
        let spooled = Arc::clone(&spooled);
        async move { increment(spooled.as_ref(), "counter").await }
    });
    flaky.entered.notified().await;
    let report = spooled.recover_pending().await.unwrap();
    flaky.release.notify_one();
    let conflicts = writer.await.unwrap().unwrap();

    assert_eq!(
        store.get("counter").await.unwrap().0,
        b"1",
        "one increment, applied once"
    );
    assert_eq!(conflicts, 0, "the writer must not see a conflict for its own write");
    assert_eq!(report, RecoveryReport::default(), "an in-flight write is not pending");
}

/// #332: a create whose reply was lost had landed; once someone deletes the
/// key, a later sweep must not create it again.
#[tokio::test]
async fn a_landed_create_with_a_lost_reply_is_not_resurrected_after_a_delete() {
    let dir = tempfile::tempdir().unwrap();
    let store = local(&dir.path().join("data"));
    let flaky = Flaky::new(Arc::clone(&store), FirstPut::LoseReply);
    let spooled = SpooledBackend::new(flaky as Arc<dyn Backend>, dir.path().join("spool"));

    let put = spooled.put_cas("k", b"value".to_vec(), None).await;
    assert_eq!(put.unwrap(), Cas::Ok, "the write landed, and the caller is told so");
    // Another process, which never saw this spool, deletes the key.
    store.delete("k").await.unwrap().ensure_complete().unwrap();

    let report = spooled.recover_pending().await.unwrap();
    assert_eq!((report.still_pending, report.set_aside), (0, 0), "{report:?}");
    assert_eq!(store.get("k").await.unwrap().1, None, "a deleted key must stay deleted");
}

#[tokio::test]
async fn a_delete_through_the_spool_supersedes_a_queued_create() {
    let dir = tempfile::tempdir().unwrap();
    let store = local(&dir.path().join("data"));
    let spooled = SpooledBackend::new(Arc::clone(&store), dir.path().join("spool"));

    for keys in [vec!["k"], vec!["other", "k"]] {
        spooled.enqueue("k", b"value".to_vec(), None).await.unwrap();
        let keys: Vec<_> = keys.into_iter().map(String::from).collect();
        spooled.delete_many(&keys).await.unwrap().ensure_complete().unwrap();
        assert_eq!(spooled.recover_pending().await.unwrap(), RecoveryReport::default());
    }
    spooled.enqueue("k", b"value".to_vec(), None).await.unwrap();
    spooled.delete("k").await.unwrap().ensure_complete().unwrap();

    assert_eq!(spooled.recover_pending().await.unwrap(), RecoveryReport::default());
    assert_eq!(store.get("k").await.unwrap().1, None, "a deleted key must stay deleted");
}

/// The queued write was accepted, and nothing took its place.
#[tokio::test]
async fn a_delete_that_fails_leaves_the_queue_alone() {
    let dir = tempfile::tempdir().unwrap();
    let store = local(&dir.path().join("data"));
    let flaky = Flaky::down(&store);
    let root = dir.path().join("spool");
    let spooled = SpooledBackend::new(flaky.clone(), &root);
    let other = SpooledBackend::new(flaky.clone(), &root);
    spooled.enqueue("k", b"value".to_vec(), None).await.unwrap();

    for process in [&spooled, &other] {
        assert!(process.delete("k").await.is_err());
        assert!(process.delete_many(&["k".to_string()]).await.is_err());
        assert!(process.delete_cas("k", "1").await.is_err());
    }
    flaky.down.store(false, Ordering::SeqCst);

    assert_eq!(spooled.recover_pending().await.unwrap(), report_of(1, 0));
    assert_eq!(store.get("k").await.unwrap().0, b"value");
}

/// What `enqueue` is for: a write accepted while the remote is down is delivered, once, by
/// the same live backend's next sweep.
#[tokio::test]
async fn a_write_queued_during_an_outage_is_delivered_by_the_next_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let store = local(&dir.path().join("data"));
    let flaky = Flaky::down(&store);
    let spooled = SpooledBackend::new(flaky.clone(), dir.path().join("spool"));

    spooled.enqueue("k", b"value".to_vec(), None).await.unwrap();
    assert_eq!(
        spooled.recover_pending().await.unwrap(),
        report_of(0, 1),
        "still down: kept for the next sweep"
    );
    flaky.down.store(false, Ordering::SeqCst);

    let report = spooled.recover_pending().await.unwrap();
    assert_eq!(report, report_of(1, 0));
    assert_eq!(store.get("k").await.unwrap().0, b"value");
    assert_eq!(spooled.recover_pending().await.unwrap(), RecoveryReport::default());
}

/// Same guarantee across a restart: the dead instance's file is adopted by
/// the next one and its write lands exactly once.
#[tokio::test]
async fn a_write_queued_before_a_restart_is_delivered_once_by_the_next_instance() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let store = local(&dir.path().join("data"));
    assert_eq!(store.put_cas("counter", b"0".to_vec(), None).await.unwrap(), Cas::Ok);

    let before = SpooledBackend::new(Arc::clone(&store), &root);
    let etag = store.get("counter").await.unwrap().1;
    before.enqueue("counter", b"1".to_vec(), etag.as_deref()).await.unwrap();
    drop(before);
    age_all(&root);

    let after = SpooledBackend::new(Arc::clone(&store), &root);
    let report = after.recover_pending().await.unwrap();
    assert_eq!(report, report_of(1, 0));
    assert_eq!(store.get("counter").await.unwrap().0, b"1");
    assert!(spool_files(&root).is_empty(), "a drained orphan is removed");
    assert_eq!(after.recover_pending().await.unwrap(), RecoveryReport::default());
    assert_eq!(store.get("counter").await.unwrap().0, b"1");
}

/// A conditional delete that lands supersedes a queued create the same way a
/// plain delete does: the create had landed (nobody heard), the caller read it and
/// deleted that version, and a sweep must not bring it back.
#[tokio::test]
async fn a_landed_conditional_delete_supersedes_a_queued_create() {
    let dir = tempfile::tempdir().unwrap();
    let store = local(&dir.path().join("data"));
    let flaky = Flaky::new(Arc::clone(&store), FirstPut::LoseReply);
    let spooled = SpooledBackend::new(flaky, dir.path().join("spool"));

    spooled.enqueue("k", b"value".to_vec(), None).await.unwrap();
    assert_eq!(spooled.recover_pending().await.unwrap(), report_of(0, 1));
    let etag = spooled.get("k").await.unwrap().1.unwrap();
    assert_eq!(spooled.delete_cas("k", &etag).await.unwrap(), Cas::Ok);

    assert_eq!(spooled.recover_pending().await.unwrap(), RecoveryReport::default());
    assert_eq!(store.get("k").await.unwrap().1, None, "a deleted key must stay deleted");
}

crate::not_over_ballots! {
    "S3 refuses the made up etag instead of answering that it is not the one there",
/// A conditional delete that conflicts removed nothing, so the write it
/// raced is still owed and the next sweep delivers it.
#[tokio::test]
async fn a_conflicting_conditional_delete_keeps_the_queued_write() {
    let dir = tempfile::tempdir().unwrap();
    let store = local(&dir.path().join("data"));
    assert_eq!(store.put_cas("k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
    let read = store.get("k").await.unwrap().1.unwrap();
    let spooled = SpooledBackend::new(Arc::clone(&store), dir.path().join("spool"));

    spooled.enqueue("k", b"v2".to_vec(), Some(&read)).await.unwrap();
    let stale = format!("{read}-stale");
    assert_eq!(spooled.delete_cas("k", &stale).await.unwrap(), Cas::Conflict);

    assert_eq!(spooled.recover_pending().await.unwrap(), report_of(1, 0));
    assert_eq!(store.get("k").await.unwrap().0, b"v2");
}
}

/// Leaves one queued write in a spool file under `root` whose owner is gone.
async fn abandon_a_write(store: &Arc<dyn Backend>, root: &Path, key: &str) {
    let dead = SpooledBackend::new(Arc::clone(store), root);
    dead.enqueue(key, b"value".to_vec(), None).await.unwrap();
}

/// One damaged file says nothing about the others: their writes are still
/// owed, and a sweep that gives up at the damaged one never delivers them.
#[tokio::test]
async fn an_unreadable_spool_file_does_not_stop_the_others() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let store = local(&dir.path().join("data"));
    abandon_a_write(&store, &root, "a").await;
    abandon_a_write(&store, &root, "b").await;
    let damaged = root.join("damaged.redb");
    std::fs::write(&damaged, b"not a database").unwrap();
    age_all(&root);

    let report = SpooledBackend::new(Arc::clone(&store), &root)
        .recover_pending()
        .await
        .unwrap();

    assert_eq!(
        report,
        report_of(2, 1),
        "whatever the damaged file holds was not delivered, and the caller has to hear it"
    );
    assert_eq!(store.get("a").await.unwrap().0, b"value");
    assert_eq!(store.get("b").await.unwrap().0, b"value");
    assert_eq!(spool_files(&root), [damaged], "kept, for whoever can repair it");
}

#[tokio::test]
async fn an_undecodable_entry_does_not_stop_the_rest_of_its_file() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let store = local(&dir.path().join("data"));
    abandon_a_write(&store, &root, "a").await;
    let file = spool_files(&root).remove(0);
    {
        let table: redb::TableDefinition<&str, &[u8]> = redb::TableDefinition::new("pending_writes");
        let db = redb::Database::open(&file).unwrap();
        let txn = db.begin_write().unwrap();
        // Op ids are hex, so this one is scanned first.
        txn.open_table(table)
            .unwrap()
            .insert("", b"garbage".as_slice())
            .unwrap();
        txn.commit().unwrap();
    }
    age_all(&root);

    let report = SpooledBackend::new(Arc::clone(&store), &root)
        .recover_pending()
        .await
        .unwrap();

    assert_eq!(report, report_of(1, 1));
    assert_eq!(store.get("a").await.unwrap().0, b"value");
    assert_eq!(spool_files(&root), [file], "a file with an undelivered entry is kept");
}

/// A flipped bit can pass `redb`'s opening and only blow up when the database
/// is closed; that is one bad file in the report, not a panic in the caller.
#[tokio::test]
async fn a_damaged_spool_file_is_counted_instead_of_panicking() {
    let dir = tempfile::tempdir().unwrap();
    let store = local(&dir.path().join("data"));
    let model = dir.path().join("model");
    {
        let dead = SpooledBackend::new(Arc::clone(&store), &model);
        for n in 0..5u8 {
            dead.enqueue(&format!("k{n}"), vec![n; 150], None).await.unwrap();
        }
    }
    let healthy = std::fs::read(spool_files(&model).remove(0)).unwrap();

    // Where `redb` 5 keeps the page allocator's state in a file this small.
    let mut failed = 0;
    for bit in 0..32 * 8 {
        let mut damaged = healthy.clone();
        damaged[32912 + bit / 8] ^= 1 << (bit % 8);
        let root = dir.path().join(format!("run{bit}"));
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("damaged.redb"), damaged).unwrap();
        age_all(&root);

        let report = SpooledBackend::new(Arc::clone(&store), &root)
            .recover_pending()
            .await
            .unwrap();
        failed += usize::from(report.still_pending > 0);
    }
    assert!(failed > 0, "none of the flips damaged anything");
}

/// A file too young to adopt may hold writes, so the report can't read as
/// "nothing left".
#[tokio::test]
async fn a_spool_file_too_young_to_adopt_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let store = local(&dir.path().join("data"));
    abandon_a_write(&store, &root, "a").await;

    let sweeper = SpooledBackend::new(Arc::clone(&store), &root);
    let report = sweeper.recover_pending().await.unwrap();

    assert_eq!(report.skipped_files, 1, "a write is still queued");
    assert_eq!((report.resolved, report.still_pending), (0, 0));
    assert_eq!(store.get("a").await.unwrap().1, None, "left for a later sweep");
    assert_eq!(spool_files(&root).len(), 1);
}

crate::not_over_ballots! {
    "its double doesn't say which S3 store it is, so the queue of that store isn't its own",
/// Opening an orphan rewrites it; that must not make it look newly created to
/// the next sweep, which would then stop counting its writes.
#[tokio::test]
async fn an_adopted_file_with_writes_left_is_counted_again_by_the_next_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let store = local(&dir.path().join("data"));
    abandon_a_write(&store, &root, "a").await;
    age_all(&root);
    let sweeper = SpooledBackend::new(Flaky::down(&store), &root);

    for sweep in 0..2 {
        let report = sweeper.recover_pending().await.unwrap();
        assert_eq!(report, report_of(0, 1), "sweep {sweep}");
    }
}
}

/// Another instance's live file is not an orphan, and it isn't nothing either.
#[tokio::test]
async fn a_spool_file_held_by_a_running_backend_is_reported_as_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let store = local(&dir.path().join("data"));
    let live = SpooledBackend::new(Arc::clone(&store), &root);
    live.enqueue("a", b"value".to_vec(), None).await.unwrap();
    age_all(&root);

    let report = SpooledBackend::new(store, &root).recover_pending().await.unwrap();

    assert_eq!(report.skipped_files, 1);
    assert_eq!((report.resolved, report.still_pending), (0, 0));
}

/// A queued write of `key` that a sweep has delivered, and whose record a crash kept from being
/// cleared. The backend that comes with it keeps a file open in the directory, as another process does,
/// or the sweep would also forget the order of what it delivered.
async fn deliver_and_keep_queued(
    store: &Arc<dyn Backend>,
    root: &Path,
    key: &str,
    expected_etag: Option<&str>,
) -> SpooledBackend {
    let dead = SpooledBackend::new(Arc::clone(store), root);
    dead.enqueue(key, b"delivered".to_vec(), expected_etag).await.unwrap();
    drop(dead);
    age_all(root);
    let [path] = spool_files(root).try_into().unwrap();
    let queued = std::fs::read(&path).unwrap();
    let live = SpooledBackend::new(Arc::clone(store), root);
    live.enqueue("other", b"value".to_vec(), None).await.unwrap();

    let sweeper = SpooledBackend::new(Arc::clone(store), root);
    assert_eq!(sweeper.recover_pending().await.unwrap().resolved, 1);
    assert_eq!(store.get(key).await.unwrap().0, b"delivered");
    assert!(!path.exists());
    std::fs::write(&path, queued).unwrap();
    age_all(root);
    live
}

#[tokio::test]
async fn a_delivered_creation_still_queued_does_not_bring_back_a_deleted_key() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let store = local(&dir.path().join("data"));
    let _live = deliver_and_keep_queued(&store, &root, "k", None).await;
    // From a machine that doesn't share the spool.
    store.delete("k").await.unwrap().ensure_complete().unwrap();

    let sweeper = SpooledBackend::new(Arc::clone(&store), &root);
    let report = sweeper.recover_pending().await.unwrap();

    assert_eq!(store.get("k").await.unwrap().1, None);
    assert_eq!((report.resolved, report.still_pending, report.set_aside), (1, 0, 0));
}

/// Nobody has to look at a write that did its job.
#[tokio::test]
async fn a_delivered_write_still_queued_is_not_set_aside_when_its_key_changes() {
    for creates in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("spool");
        let store = local(&dir.path().join("data"));
        if !creates {
            assert_eq!(store.put_cas("k", b"first".to_vec(), None).await.unwrap(), Cas::Ok);
        }
        let replaced = store.get("k").await.unwrap().1;
        let _live = deliver_and_keep_queued(&store, &root, "k", replaced.as_deref()).await;
        let etag = store.get("k").await.unwrap().1;
        let put = store.put_cas("k", b"newer".to_vec(), etag.as_deref()).await;
        assert_eq!(put.unwrap(), Cas::Ok);

        let sweeper = SpooledBackend::new(Arc::clone(&store), &root);
        let report = sweeper.recover_pending().await.unwrap();

        assert_eq!(store.get("k").await.unwrap().0, b"newer", "creates: {creates}");
        assert_eq!(
            (report.resolved, report.still_pending, report.set_aside),
            (1, 0, 0),
            "creates: {creates}"
        );
    }
}

#[tokio::test]
async fn a_write_queued_after_a_delivered_one_is_still_delivered() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let store = local(&dir.path().join("data"));
    let live = deliver_and_keep_queued(&store, &root, "k", None).await;
    store.delete("k").await.unwrap().ensure_complete().unwrap();
    live.enqueue("k", b"later".to_vec(), None).await.unwrap();

    let sweeper = SpooledBackend::new(Arc::clone(&store), &root);
    assert_eq!(sweeper.recover_pending().await.unwrap().resolved, 1);
    assert_eq!(store.get("k").await.unwrap().1, None, "the later one is of `live`");
    let report = live.recover_pending().await.unwrap();

    assert_eq!(store.get("k").await.unwrap().0, b"later");
    assert_eq!((report.resolved, report.still_pending, report.set_aside), (2, 0, 0));
}

/// Deleting a damaged counter, as its error says to, started the numbers again, and a write
/// could then get that of one delivered before. See `spool_counter` too.
#[tokio::test]
async fn a_write_with_the_number_of_a_delivered_one_is_still_delivered() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let store = local(&dir.path().join("data"));
    let spooled = SpooledBackend::new(Arc::clone(&store), &root);
    spooled.enqueue("k", b"first".to_vec(), None).await.unwrap();
    // Its file is what keeps the order of `k` from being forgotten.
    let live = SpooledBackend::new(Arc::clone(&store), &root);
    live.enqueue("other", b"value".to_vec(), None).await.unwrap();
    assert_eq!(live.recover_pending().await.unwrap().resolved, 1);
    assert_eq!(spooled.recover_pending().await.unwrap().resolved, 1);
    store.delete("k").await.unwrap().ensure_complete().unwrap();
    std::fs::remove_file(root.join("order/counter")).unwrap();

    spooled.enqueue("k", b"second".to_vec(), None).await.unwrap();
    let report = spooled.recover_pending().await.unwrap();

    assert_eq!(store.get("k").await.unwrap().0, b"second");
    assert_eq!((report.resolved, report.still_pending, report.set_aside), (1, 0, 0));
}

crate::not_over_ballots! {
    "its double doesn't say which S3 store it is, so it never gets the write and the test would wait for ever",
/// A sweep that is given up may leave something of a write to be done, and the write in the queue. The
/// next one can't touch it meanwhile, which doesn't mean that the file is empty.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_with_a_write_in_the_hand_of_a_stopped_sweep_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let store = local(&dir.path().join("data"));
    abandon_a_write(&store, &root, "a").await;
    age_all(&root);
    let flaky = Flaky::new(Arc::clone(&store), FirstPut::Hold);
    let sweeper = Arc::new(SpooledBackend::new(flaky.clone(), &root));
    let sweep = || {
        let sweeper = Arc::clone(&sweeper);
        tokio::spawn(async move { sweeper.recover_pending().await.unwrap() })
    };

    let stopped = sweep();
    flaky.entered.notified().await;
    // It loses to somebody else, can't read who, and has to record that: which waits for this lock.
    assert_eq!(store.put_cas("a", b"theirs".to_vec(), None).await.unwrap(), Cas::Ok);
    flaky.down.store(true, Ordering::SeqCst);
    let counter = std::fs::File::open(root.join("order/counter")).unwrap();
    counter.lock().unwrap();
    flaky.release.notify_one();
    tokio::time::sleep(Duration::from_millis(300)).await;
    stopped.abort();
    assert!(stopped.await.unwrap_err().is_cancelled());
    flaky.down.store(false, Ordering::SeqCst);
    age_all(&root);

    let next = sweep();
    tokio::time::sleep(Duration::from_millis(300)).await;
    counter.unlock().unwrap();
    assert_eq!(next.await.unwrap(), report_of(0, 1));
    assert_eq!(spool_files(&root).len(), 1, "the write is still in it");
    let last = sweep().await.unwrap();
    assert_eq!((last.set_aside, last.still_pending), (1, 0), "{last:?}");
}
}

/// Or it would come back once the delivery arrives.
#[tokio::test]
async fn a_delete_waits_for_a_delivery_that_was_given_up() {
    let dir = tempfile::tempdir().unwrap();
    let store = local(&dir.path().join("data"));
    let flaky = Flaky::new(Arc::clone(&store), FirstPut::Hold);
    let spooled = Arc::new(SpooledBackend::new(flaky.clone(), dir.path().join("spool")));
    spooled.enqueue("a", b"value".to_vec(), None).await.unwrap();
    let sweeper = Arc::clone(&spooled);
    let sweep = tokio::spawn(async move { sweeper.recover_pending().await });
    flaky.entered.notified().await;
    sweep.abort();
    assert!(sweep.await.unwrap_err().is_cancelled());

    let mut delete = Box::pin(spooled.delete("a"));
    let early = tokio::time::timeout(Duration::from_millis(200), &mut delete).await;
    assert!(early.is_err(), "{early:?}");
    flaky.release.notify_one();
    delete.await.unwrap().ensure_complete().unwrap();
    assert_eq!(spooled.recover_pending().await.unwrap(), RecoveryReport::default());
    assert_eq!(store.get("a").await.unwrap().1, None);
}

/// A store that answers nothing: whoever gives up on each write and goes on with the next would
/// otherwise fill the memory with them.
#[tokio::test]
async fn there_is_a_limit_to_the_writes_given_up() {
    let dir = tempfile::tempdir().unwrap();
    let stuck = Arc::new(Stuck {
        inner: local(&dir.path().join("data")),
        is_stuck: AtomicBool::new(true),
        release: Notify::new(),
    });
    let spooled = SpooledBackend::new(stuck.clone(), dir.path().join("spool"));
    let mut given_up = 0;
    let refused = loop {
        let key = format!("k{given_up}");
        let put = spooled.put_cas(&key, vec![1; 32 << 20], None);
        match tokio::time::timeout(Duration::from_millis(100), put).await {
            Err(_) => given_up += 1,
            Ok(answered) => break answered.unwrap_err(),
        }
        assert!(given_up < 20);
    };
    assert_eq!(
        s3db::ErrorKind::of(&refused),
        s3db::ErrorKind::Overloaded,
        "{refused:#}"
    );
    assert!(given_up > 1, "{given_up}");

    stuck.is_stuck.store(false, Ordering::SeqCst);
    stuck.release.notify_waiters();
    let mut put = spooled.put_cas("after", b"value".to_vec(), None).await;
    for _ in 0..500 {
        if put.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        put = spooled.put_cas("after", b"value".to_vec(), None).await;
    }
    assert_eq!(put.unwrap(), Cas::Ok);
}

/// Its writes wait while it is stuck.
#[derive(Debug)]
struct Stuck {
    inner: Arc<dyn Backend>,
    is_stuck: AtomicBool,
    release: Notify,
}

#[async_trait::async_trait]
impl Backend for Stuck {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if self.is_stuck.load(Ordering::SeqCst) {
            self.release.notified().await;
            // What became of it is of no interest here, only that it ended.
            return Ok(Cas::Conflict);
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
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}
