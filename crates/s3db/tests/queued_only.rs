//! Removals of a key that has nothing in the store yet, only a write that `SpooledBackend::enqueue` accepted. Once one of
//! them says that the key is gone, no later sweep creates it.

use anyhow::{Result, bail, ensure};
use s3db::ttl::{ExpiryConfig, ExpiryReport, expire_due, set_expiry};
use s3db::{
    Backend, BatchOp, Blob, Cas, Cipher, Collection, CompressionStrategy, DeleteOutcome, ErrorKind, GcConfig,
    LocalBackend, LocalEngine, LocalParams, MultiIndex, RecoveryReport, RetryBackend, SecondaryIndex, Segment,
    ShardedIndex, SpooledBackend, delete_object_cas, delete_prefix, gc,
};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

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

static DOCS: Collection = Collection::new("docs");
static FILES: Blob = Blob::new("files");
static BY_TAG: MultiIndex = MultiIndex::new("idx", "tag", Segment::Raw);
static BY_EMAIL: SecondaryIndex = SecondaryIndex::new("idx", "email", Segment::Raw);
static BY_ID: SecondaryIndex = SecondaryIndex::new("idx", "id", Segment::Base64);

const ENTRY: &str = "docs/a.json";
const CLAIM: &str = "idx/email/a.json";

#[derive(Debug, Clone, Copy, PartialEq)]
enum Fault {
    /// Nothing is done.
    Refused,
    /// It is done, and nobody is told.
    Unanswered,
    /// Nor can it be found out by reading the key right after.
    Silent,
}

/// A store with one engine under it, whose next change of a key may fail.
#[derive(Debug)]
struct Store {
    inner: LocalBackend,
    fault: Mutex<Option<(&'static str, Fault)>>,
    /// The key whose next read fails.
    silent: Mutex<Option<String>>,
    reads: AtomicUsize,
}

impl Store {
    fn new(dir: &Path) -> Arc<Self> {
        let params = LocalParams::new(dir.join("data").to_string_lossy().into_owned(), LocalEngine::Redb);
        Arc::new(Store {
            inner: LocalBackend::new(&params),
            fault: Mutex::default(),
            silent: Mutex::default(),
            reads: AtomicUsize::new(0),
        })
    }

    /// The next change of a key with `part` in it.
    fn fail_next(&self, part: &'static str, fault: Fault) {
        *self.fault.lock().unwrap() = Some((part, fault));
    }

    async fn change<T>(&self, key: &str, change: impl Future<Output = Result<T>>) -> Result<T> {
        let fault = self
            .fault
            .lock()
            .unwrap()
            .take_if(|(part, _)| key.contains(*part))
            .map(|(_, fault)| fault);
        if fault == Some(Fault::Refused) {
            bail!("the store fails");
        }
        let done = change.await?;
        if fault == Some(Fault::Silent) {
            *self.silent.lock().unwrap() = Some(key.to_string());
        }
        if fault.is_some() {
            bail!("the answer was lost");
        }
        Ok(done)
    }

    async fn is_there(&self, key: &str) -> bool {
        self.inner.get(key).await.unwrap().1.is_some()
    }
}

#[async_trait::async_trait]
impl Backend for Store {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn as_atomic(&self) -> Option<&dyn s3db::atomic::AtomicBackend> {
        self.inner.as_atomic()
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        if self.silent.lock().unwrap().take_if(|silent| silent == key).is_some() {
            bail!("the store doesn't answer");
        }
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.change(key, self.inner.put_cas(key, body, expected_etag)).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.change(key, self.inner.delete(key)).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.change(key, self.inner.delete_cas(key, expected_etag)).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

/// Every way there is to remove a key that can be queued.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Removal {
    Object,
    Several,
    InBatch,
    Prefix,
    Entry,
    EntryForGood,
    Expired,
    ExpiredForGood,
    BlobWhole,
    Released,
    ReleasedTyped,
    ReleasedByHolder,
    ReleasedUnused,
    Member,
    Members,
    Sharded,
    ShardedOldLayout,
    ShardedNewLayout,
}

use Removal::*;

const ALL: [Removal; 18] = [
    Object,
    Several,
    InBatch,
    Prefix,
    Entry,
    EntryForGood,
    Expired,
    ExpiredForGood,
    BlobWhole,
    Released,
    ReleasedTyped,
    ReleasedByHolder,
    ReleasedUnused,
    Member,
    Members,
    Sharded,
    ShardedOldLayout,
    ShardedNewLayout,
];

fn sharded() -> ShardedIndex {
    ShardedIndex::new("idx", "hot", Segment::Raw)
}

fn holder() -> String {
    "me".to_string()
}

impl Removal {
    /// What `backend` has before the value is there.
    async fn prepare(self, backend: &dyn Backend) {
        let cipher = &Cipher::disabled();
        match self {
            Expired | ExpiredForGood => {
                let soon = SystemTime::now() + Duration::from_secs(60);
                set_expiry(backend, cipher, &DOCS, "a", soon).await.unwrap();
            }
            ShardedOldLayout | ShardedNewLayout => {
                sharded().begin_rebalance(backend, cipher).await.unwrap();
            }
            _ => {}
        }
    }

    /// Stores the value in `backend`.
    async fn store(self, backend: &dyn Backend) {
        let cipher = &Cipher::disabled();
        let me = holder();
        match self {
            Object | Several | InBatch | Prefix | Entry | EntryForGood | Expired | ExpiredForGood => {
                let stored = DOCS.put(backend, cipher, "a", &1, None).await.unwrap();
                assert_eq!(stored, Cas::Ok);
            }
            BlobWhole => assert_eq!(FILES.put(backend, cipher, "a", b"1", None).await.unwrap(), Cas::Ok),
            Released | ReleasedByHolder | ReleasedUnused => {
                assert!(BY_EMAIL.claim_once(backend, cipher, "a", &me).await.unwrap());
            }
            ReleasedTyped => assert!(BY_ID.claim_once_typed(backend, cipher, &7u64, &me).await.unwrap()),
            Member | Members => BY_TAG.add_member(backend, cipher, "t", "a").await.unwrap(),
            Sharded | ShardedOldLayout => assert!(sharded().claim_once(backend, cipher, "a", &me).await.unwrap()),
            ShardedNewLayout => {
                sharded().begin_rebalance(backend, cipher).await.unwrap();
                assert!(sharded().claim_once(backend, cipher, "a", &me).await.unwrap());
            }
        }
    }

    /// The key and the bytes that [`Self::store`] gives.
    async fn value(self) -> (String, Vec<u8>) {
        let dir = tempfile::tempdir().unwrap();
        let scratch = Store::new(dir.path());
        self.store(scratch.as_ref()).await;
        let listed = scratch.list_prefix("").await.unwrap();
        let mut values = listed
            .into_iter()
            .filter(|(key, _)| !key.contains("/.") && !key.starts_with('.'));
        let (key, _) = values.next().unwrap();
        assert_eq!(values.next(), None);
        let body = scratch.get(&key).await.unwrap().0;
        (key, body)
    }

    async fn run(self, backend: &dyn Backend) -> Result<()> {
        let cipher = &Cipher::disabled();
        match self {
            Object => backend.delete(ENTRY).await?.ensure_complete()?,
            Several => {
                let keys = ["docs/0.json", ENTRY].map(str::to_string);
                backend.delete_many(&keys).await?.ensure_complete()?;
            }
            InBatch => {
                let batch = vec![BatchOp::delete(ENTRY.to_string())];
                let _ = backend.as_atomic().unwrap().commit_batch(batch).await?;
            }
            Prefix => assert!(delete_prefix(backend, "docs/").await?.is_complete()),
            Entry => drop(DOCS.delete(backend, cipher, "a").await?),
            EntryForGood => drop(DOCS.delete_without_archive(backend, cipher, "a").await?),
            Expired | ExpiredForGood => {
                let report = expire(backend, self == Expired).await;
                if let Some(failure) = report.failures.iter().next() {
                    bail!("{}", failure.error);
                }
                ensure!(report.expired == 1, "{report:?}");
            }
            BlobWhole => assert!(FILES.delete(backend, cipher, "a").await?.is_complete()),
            Released => BY_EMAIL.release(backend, "a").await?,
            ReleasedTyped => BY_ID.release_typed(backend, &7u64).await?,
            ReleasedByHolder => assert!(BY_EMAIL.release_if_held_by(backend, cipher, "a", &holder()).await?),
            ReleasedUnused => {
                let is_used = || async { Ok(false) };
                assert!(
                    BY_EMAIL
                        .release_if_unused(backend, cipher, "a", &holder(), is_used)
                        .await?
                );
            }
            Member => BY_TAG.remove(backend, "t", "a").await?,
            Members => assert!(BY_TAG.clear(backend, "t").await?.is_complete()),
            Sharded | ShardedOldLayout | ShardedNewLayout => sharded().release(backend, cipher, "a").await?,
        }
        Ok(())
    }
}

/// A sweep of the deadlines, once the one of [`Removal::prepare`] has passed.
async fn expire(backend: &dyn Backend, soft: bool) -> ExpiryReport {
    let later = SystemTime::now() + Duration::from_secs(120);
    let config = ExpiryConfig::default().with_soft(soft);
    expire_due(backend, &Cipher::disabled(), &DOCS, later, &config)
        .await
        .unwrap()
}

/// Whose queue has the value.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Queue {
    Own,
    /// Of a process that is gone, long enough ago to be adopted.
    Gone,
    /// Of another one that goes on.
    Running,
}

fn spooled(store: &Arc<Store>, dir: &Path) -> Arc<SpooledBackend> {
    Arc::new(SpooledBackend::new(store.clone(), dir.join("spool")))
}

fn age_files(dir: &Path) {
    for entry in std::fs::read_dir(dir.join("spool")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|extension| extension == "redb") {
            let file = std::fs::File::options().write(true).open(path).unwrap();
            file.set_modified(SystemTime::now() - Duration::from_secs(120)).unwrap();
        }
    }
}

impl Queue {
    /// The backend to remove with, and that of whoever queued the value if it is another one.
    async fn with(
        self,
        store: &Arc<Store>,
        dir: &Path,
        (key, body): (&str, Vec<u8>),
    ) -> (Arc<SpooledBackend>, Option<Arc<SpooledBackend>>) {
        let backend = spooled(store, dir);
        if self == Queue::Own {
            backend.enqueue(key, body, None).await.unwrap();
            return (backend, None);
        }
        let other = spooled(store, dir);
        other.enqueue(key, body, None).await.unwrap();
        if self == Queue::Running {
            return (backend, Some(other));
        }
        drop(other);
        age_files(dir);
        (backend, None)
    }
}

async fn sweep(backend: &SpooledBackend, dir: &Path) -> RecoveryReport {
    let report = backend.recover_pending().await.unwrap();
    // The first one may leave a file it has just looked into for the next.
    age_files(dir);
    let again = backend.recover_pending().await.unwrap();
    assert_eq!(again.still_pending, 0);
    report
}

crate::not_over_ballots! {
    "one of its removals is a native transaction, which S3 has not",
#[tokio::test]
async fn what_was_only_queued_does_not_come_back_after_any_removal() {
    let mut back = Vec::new();
    for removal in ALL {
        let (key, body) = removal.value().await;
        for queue in [Queue::Own, Queue::Gone, Queue::Running] {
            let dir = tempfile::tempdir().unwrap();
            let store = Store::new(dir.path());
            removal.prepare(store.as_ref()).await;
            let (backend, other) = queue.with(&store, dir.path(), (&key, body.clone())).await;
            if let Err(error) = removal.run(backend.as_ref()).await {
                back.push(format!("{removal:?} {queue:?}: {error:#}"));
            }
            for backend in [Some(&backend), other.as_ref()].into_iter().flatten() {
                let _ = sweep(backend, dir.path()).await;
            }
            if store.is_there(&key).await {
                back.push(format!("{removal:?} {queue:?}: it is back"));
            }

            // It is a removal, not a ban.
            backend.enqueue(&key, body.clone(), None).await.unwrap();
            assert_eq!(sweep(&backend, dir.path()).await.resolved, 1, "{removal:?} {queue:?}");
            assert!(store.is_there(&key).await, "{removal:?} {queue:?}");
        }
    }
    assert!(back.is_empty(), "{back:#?}");
}
}

/// Whoever doesn't have it can't take it away from who does.
#[tokio::test]
async fn a_conditional_removal_leaves_what_others_have_queued() {
    let cipher = &Cipher::disabled();
    let (key, body) = Released.value().await;
    for queue in [Queue::Own, Queue::Gone, Queue::Running] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        let (backend, other) = queue.with(&store, dir.path(), (&key, body.clone())).await;
        let backend_ref = backend.as_ref();
        let you = "you".to_string();
        assert!(
            BY_EMAIL
                .release_if_held_by(backend_ref, cipher, "a", &you)
                .await
                .unwrap()
        );
        assert_eq!(delete_object_cas(backend_ref, &key, "1").await.unwrap(), Cas::Conflict);
        let is_used = || async { Ok(true) };
        let me = holder();
        let released = BY_EMAIL.release_if_unused(backend_ref, cipher, "a", &me, is_used);
        assert!(!released.await.unwrap(), "{queue:?}");
        for backend in [Some(&backend), other.as_ref()].into_iter().flatten() {
            let _ = sweep(backend, dir.path()).await;
        }
        assert!(store.is_there(&key).await, "{queue:?}");
    }
}

/// Only that of the holder goes, whoever else has queued one for the same value.
#[tokio::test]
async fn a_release_drops_the_claim_of_its_holder_alone() {
    let cipher = &Cipher::disabled();
    let (_, mine) = Released.value().await;
    let yours = {
        let dir = tempfile::tempdir().unwrap();
        let scratch = Store::new(dir.path());
        assert!(
            BY_EMAIL
                .claim_once(scratch.as_ref(), cipher, "a", &"you")
                .await
                .unwrap()
        );
        scratch.get(CLAIM).await.unwrap().0
    };
    for queue in [Queue::Own, Queue::Gone, Queue::Running] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        let (backend, other) = queue.with(&store, dir.path(), (CLAIM, mine.clone())).await;
        backend.enqueue(CLAIM, yours.clone(), None).await.unwrap();
        assert!(
            BY_EMAIL
                .release_if_held_by(backend.as_ref(), cipher, "a", &holder())
                .await
                .unwrap()
        );
        // First the one that has it, if it is another.
        if let Some(other) = other {
            let report = sweep(&other, dir.path()).await;
            assert_eq!((report.resolved, report.set_aside), (1, 0), "{queue:?}");
            assert!(!store.is_there(CLAIM).await, "{queue:?}");
        }
        let report = sweep(&backend, dir.path()).await;
        assert_eq!(report.set_aside, 0, "{queue:?}");
        assert_eq!(store.get(CLAIM).await.unwrap().0, yours, "{queue:?}");
    }
}

/// Nor is it said that it is released if it can't be told.
#[tokio::test]
async fn a_release_fails_over_a_claim_that_nobody_can_tell_the_holder_of() {
    let cipher = &Cipher::disabled();
    let long = "x".repeat(5000);
    let body = {
        let dir = tempfile::tempdir().unwrap();
        let scratch = Store::new(dir.path());
        assert!(BY_EMAIL.claim_once(scratch.as_ref(), cipher, "a", &long).await.unwrap());
        scratch.get(CLAIM).await.unwrap().0
    };
    for queue in [Queue::Own, Queue::Gone, Queue::Running] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        let (backend, other) = queue.with(&store, dir.path(), (CLAIM, body.clone())).await;
        let released = BY_EMAIL.release_if_held_by(backend.as_ref(), cipher, "a", &long).await;
        let Some(other) = other else {
            assert!(released.unwrap(), "{queue:?}");
            let _ = sweep(&backend, dir.path()).await;
            assert!(!store.is_there(CLAIM).await, "{queue:?}");
            continue;
        };
        let refused = released.unwrap_err();
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{refused:#}");
        let _ = sweep(&other, dir.path()).await;
        assert!(
            BY_EMAIL
                .release_if_held_by(backend.as_ref(), cipher, "a", &long)
                .await
                .unwrap()
        );
        assert!(!store.is_there(CLAIM).await);
    }
}

/// Whoever finishes the delete says that it is done, and nothing tells that it was by then. What was queued before isn't
/// lost either.
#[tokio::test]
async fn an_unanswered_delete_that_others_finish_is_not_undone_by_the_queue() {
    let cipher = &Cipher::disabled();
    let (_, body) = Entry.value().await;
    for by_sweep in [false, true] {
        for queue in [Queue::Own, Queue::Gone, Queue::Running] {
            let dir = tempfile::tempdir().unwrap();
            let store = Store::new(dir.path());
            Entry.store(store.as_ref()).await;
            let (backend, other) = queue.with(&store, dir.path(), (ENTRY, body.clone())).await;
            store.fail_next(ENTRY, Fault::Unanswered);
            DOCS.delete(backend.as_ref(), cipher, "a").await.unwrap_err();
            // Without the spool, as from another machine.
            if by_sweep {
                let config = GcConfig::default().with_tombstone_retry_age(Duration::ZERO);
                tokio::time::sleep(Duration::from_millis(5)).await;
                let report = gc::sweep(store.as_ref(), cipher, &DOCS, &config).await.unwrap();
                assert_eq!(report.tombstones_purged_now, 1, "{queue:?}");
            } else {
                assert!(DOCS.retry_pending_purge(store.as_ref(), cipher, "a").await.unwrap());
            }
            let report = sweep(other.as_ref().unwrap_or(&backend), dir.path()).await;
            assert_eq!((report.resolved, report.set_aside), (0, 1), "{queue:?}");
            assert!(!store.is_there(ENTRY).await, "{queue:?}");

            // It is a delete, not a ban.
            backend.enqueue(ENTRY, body.clone(), None).await.unwrap();
            assert_eq!(sweep(&backend, dir.path()).await.resolved, 1, "{queue:?}");
            assert!(store.is_there(ENTRY).await, "{queue:?}");
        }
    }
}

/// The log of a key is compacted as it grows, and what others still have to know stays in it.
#[tokio::test]
async fn a_long_log_forgets_no_removal() {
    let cipher = &Cipher::disabled();
    let log_of = |dir: &Path| {
        let logs = std::fs::read_dir(dir.join("spool/order")).unwrap();
        let mut logs = logs.map(|log| log.unwrap().path());
        logs.find(|path| path.extension().is_some_and(|extension| extension == "log"))
            .unwrap()
    };
    // Of no use, so that they go if it is compacted.
    let blank = [b'\n'; 100];
    for is_release in [true, false] {
        let removal = if is_release { ReleasedByHolder } else { Entry };
        let (key, body) = removal.value().await;
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        if !is_release {
            removal.store(store.as_ref()).await;
        }
        let (backend, other) = Queue::Running.with(&store, dir.path(), (&key, body)).await;
        if is_release {
            removal.run(backend.as_ref()).await.unwrap();
        } else {
            store.fail_next(ENTRY, Fault::Unanswered);
            removal.run(backend.as_ref()).await.unwrap_err();
            assert!(DOCS.retry_pending_purge(store.as_ref(), cipher, "a").await.unwrap());
        }
        let mut log = std::fs::File::options().append(true).open(log_of(dir.path())).unwrap();
        std::io::Write::write_all(&mut log, &blank).unwrap();
        for _ in 0..100 {
            backend.enqueue(&key, vec![1], Some("1")).await.unwrap();
            assert_eq!(backend.recover_pending().await.unwrap().set_aside, 1);
        }
        let log = std::fs::read(log_of(dir.path())).unwrap();
        assert!(!log.windows(blank.len()).any(|part| part == blank), "it was compacted");
        let _ = sweep(&other.unwrap(), dir.path()).await;
        assert!(!store.is_there(&key).await, "{removal:?}");
    }
}

/// The store has said that the key had another version, or none: what is queued may be of a name used again.
#[tokio::test]
async fn a_delete_that_did_nothing_leaves_the_queue() {
    let (_, body) = Entry.value().await;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::new(dir.path());
    let (backend, _) = Queue::Own.with(&store, dir.path(), (ENTRY, body)).await;
    assert_eq!(backend.delete_cas(ENTRY, "1").await.unwrap(), Cas::Conflict);
    assert_eq!(sweep(&backend, dir.path()).await.resolved, 1);
    assert!(store.is_there(ENTRY).await);
}

/// It has claimed the deadline, and nobody else would come back to an entry without one.
#[tokio::test]
async fn an_expiry_that_goes_on_takes_what_was_queued_when_it_began() {
    let (_, body) = Expired.value().await;
    let newer = Cipher::disabled().seal(ENTRY, &[2], CompressionStrategy::None).unwrap();
    for queue in [Queue::Own, Queue::Gone, Queue::Running] {
        for is_delivered in [false, true] {
            for is_soft in [false, true] {
                let about = format!("{queue:?} {is_delivered} {is_soft}");
                let dir = tempfile::tempdir().unwrap();
                let store = Store::new(dir.path());
                Expired.prepare(store.as_ref()).await;
                let (backend, other) = queue.with(&store, dir.path(), (ENTRY, body.clone())).await;
                let owner = other.as_ref().unwrap_or(&backend);
                store.fail_next("/.expiry-at/", Fault::Silent);
                assert_eq!(expire(backend.as_ref(), is_soft).await.failures.total(), 1, "{about}");
                if is_delivered {
                    assert_eq!(sweep(owner, dir.path()).await.resolved, 1, "{about}");
                    assert!(store.is_there(ENTRY).await, "{about}");
                }
                assert_eq!(expire(backend.as_ref(), is_soft).await.expired, 1, "{about}");
                let _ = sweep(owner, dir.path()).await;
                assert!(!store.is_there(ENTRY).await, "{about}");
            }
        }

        // What was queued since stays, as what is stored since does.
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        Expired.prepare(store.as_ref()).await;
        let (backend, other) = queue.with(&store, dir.path(), (ENTRY, body.clone())).await;
        let owner = other.as_ref().unwrap_or(&backend);
        store.fail_next("/.expiry-at/", Fault::Silent);
        assert_eq!(expire(backend.as_ref(), false).await.failures.total(), 1, "{queue:?}");
        owner.enqueue(ENTRY, newer.clone(), None).await.unwrap();
        assert_eq!(expire(backend.as_ref(), false).await.expired, 1, "{queue:?}");
        for backend in [owner, &backend] {
            let _ = sweep(backend, dir.path()).await;
        }
        assert_eq!(store.get(ENTRY).await.unwrap().0, newer, "{queue:?}");
    }
}

/// Nothing says then that the entry was deleted.
#[tokio::test]
async fn a_removal_that_fails_leaves_the_queue() {
    for removal in [Entry, EntryForGood] {
        for queue in [Queue::Own, Queue::Gone, Queue::Running] {
            let (key, body) = removal.value().await;
            let dir = tempfile::tempdir().unwrap();
            let store = Store::new(dir.path());
            let (backend, other) = queue.with(&store, dir.path(), (&key, body)).await;
            store.fail_next("/.deleted/", Fault::Refused);
            removal.run(backend.as_ref()).await.unwrap_err();
            for backend in [Some(&backend), other.as_ref()].into_iter().flatten() {
                let _ = sweep(backend, dir.path()).await;
            }
            assert!(store.is_there(&key).await, "{removal:?} {queue:?}");
        }
    }
}

/// It could still be delivered, so nobody is told that it is gone. Nothing is lost: it works once that is repaired.
#[tokio::test]
async fn a_removal_fails_if_the_queue_can_not_be_changed() {
    for removal in [Entry, EntryForGood, Expired, BlobWhole, Sharded] {
        let (key, body) = removal.value().await;
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        removal.prepare(store.as_ref()).await;
        let (backend, _) = Queue::Own.with(&store, dir.path(), (&key, body)).await;
        let counter = dir.path().join("spool/order/counter");
        let whole = std::fs::read(&counter).unwrap();
        std::fs::write(&counter, vec![7; whole.len()]).unwrap();
        let failed = removal.run(backend.as_ref()).await.unwrap_err();
        if removal != Expired {
            assert_eq!(
                ErrorKind::of(&failed),
                ErrorKind::Unconfirmed,
                "{removal:?}: {failed:#}"
            );
        }
        std::fs::write(&counter, whole).unwrap();
        removal.run(backend.as_ref()).await.unwrap();
        let _ = sweep(&backend, dir.path()).await;
        assert!(!store.is_there(&key).await, "{removal:?}");
    }
}

/// With a value there, its delete is what counts, and that can't depend on the disk of the spool.
#[tokio::test]
async fn an_entry_that_is_stored_goes_though_the_order_can_not_be_read() {
    for removal in [Entry, BlobWhole, ReleasedByHolder, Sharded] {
        let (key, body) = removal.value().await;
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        removal.store(store.as_ref()).await;
        let (backend, _) = Queue::Own.with(&store, dir.path(), (&key, body)).await;
        let order = std::fs::read_dir(dir.path().join("spool/order")).unwrap();
        let logs = order.map(|entry| entry.unwrap().path());
        for log in logs.filter(|path| path.extension().is_some_and(|extension| extension == "log")) {
            std::fs::remove_file(&log).unwrap();
            std::fs::create_dir(&log).unwrap();
        }
        removal.run(backend.as_ref()).await.unwrap();
        assert!(!store.is_there(&key).await, "{removal:?}");
        // Nor is it there for a removal to find, so whether something is queued is all that is left to tell.
        let refused = removal.run(backend.as_ref()).await.unwrap_err();
        assert_eq!(
            ErrorKind::of(&refused),
            ErrorKind::Unconfirmed,
            "{removal:?}: {refused:#}"
        );
    }
}

/// The delete got to the store, which is found out by reading the key.
#[tokio::test]
async fn a_delete_whose_answer_was_lost_drops_the_queue_too() {
    let cipher = &Cipher::disabled();
    let (key, body) = BlobWhole.value().await;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::new(dir.path());
    BlobWhole.store(store.as_ref()).await;
    let (backend, _) = Queue::Own.with(&store, dir.path(), (&key, body)).await;
    store.fail_next(".json", Fault::Unanswered);
    assert!(FILES.delete(backend.as_ref(), cipher, "a").await.unwrap().is_complete());
    let _ = sweep(&backend, dir.path()).await;
    assert!(!store.is_there(&key).await);

    let (_, body) = Entry.value().await;
    Entry.store(store.as_ref()).await;
    backend.enqueue(ENTRY, body, None).await.unwrap();
    let retried = RetryBackend::new(backend.clone(), 3, Duration::from_millis(1));
    let etag = store.get(ENTRY).await.unwrap().1.unwrap();
    store.fail_next(ENTRY, Fault::Unanswered);
    // Gone, and it can't say by whom.
    let in_doubt = retried.delete_cas(ENTRY, &etag).await.unwrap_err();
    assert_eq!(ErrorKind::of(&in_doubt), ErrorKind::Unconfirmed, "{in_doubt:#}");
    let _ = sweep(&backend, dir.path()).await;
    assert!(!store.is_there(ENTRY).await);
}

/// As with an entry that is stored: what was written after an unfinished sweep took the deadline stays.
#[tokio::test]
async fn what_is_queued_after_an_expiry_began_stays() {
    let (key, body) = Expired.value().await;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::new(dir.path());
    Expired.prepare(store.as_ref()).await;
    Expired.store(store.as_ref()).await;
    let backend = spooled(&store, dir.path());
    store.fail_next(ENTRY, Fault::Unanswered);
    assert_eq!(expire(backend.as_ref(), false).await.failures.total(), 1);
    assert!(!store.is_there(&key).await);
    backend.enqueue(&key, body, None).await.unwrap();
    assert_eq!(expire(backend.as_ref(), false).await.expired, 1);
    let _ = sweep(&backend, dir.path()).await;
    assert!(store.is_there(&key).await);
}

/// Most removals find nothing queued, and pay nothing for this.
#[tokio::test]
async fn a_removal_reads_no_more_with_nothing_queued() {
    for removal in [Entry, BlobWhole, ReleasedByHolder, Sharded] {
        let mut reads = Vec::new();
        for is_spooled in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = Store::new(dir.path());
            let spool = spooled(&store, dir.path());
            let other = Cipher::disabled()
                .seal("other", b"1", CompressionStrategy::None)
                .unwrap();
            spool.enqueue("other", other, None).await.unwrap();
            let backend: &dyn Backend = if is_spooled { spool.as_ref() } else { store.as_ref() };
            removal.run(backend).await.unwrap();
            reads.push(store.reads.load(Ordering::Relaxed));
        }
        assert_eq!(reads[0], reads[1], "{removal:?}");
    }
}

/// Whichever gets to the key first: what was delivered is removed, and what wasn't isn't any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_at_the_same_time_as_a_sweep_leaves_nothing() {
    for removal in [Entry, ExpiredForGood, BlobWhole, ReleasedByHolder, Sharded] {
        let (key, body) = removal.value().await;
        for round in 0..12 {
            for queue in [Queue::Own, Queue::Gone] {
                let dir = tempfile::tempdir().unwrap();
                let store = Store::new(dir.path());
                removal.prepare(store.as_ref()).await;
                let (backend, _) = queue.with(&store, dir.path(), (&key, body.clone())).await;
                let sweeping = backend.clone();
                let delivery = tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(round)).await;
                    sweeping.recover_pending().await
                });
                removal.run(backend.as_ref()).await.unwrap();
                let _ = delivery.await.unwrap().unwrap();
                let _ = sweep(&backend, dir.path()).await;
                assert!(!store.is_there(&key).await, "{removal:?} {queue:?} {round}");
            }
        }
    }
}
