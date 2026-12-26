//! Two entries of which the `files` engine can't have both usual records: with one named
//! `a`, whose record is the file `a.json`, that of `a.json/b` would need a directory there.
#![allow(deprecated)]

use anyhow::{Result, anyhow};
use s3db::backup::{BackupOptions, Destination, RestoreOptions, Source, backup_collection, restore_collection};
use s3db::compat::{ApplyOptions, ApplyReport, CheckOptions, Issue, Severity, Step, StepOutcome, apply, check};
use s3db::ttl::{ExpiryReport, clear_expiry, expire_due, expiry_of, set_expiry, set_ttl};
use s3db::{
    Backend, BackupManifest, CacheConfig, CachedBackend, Cas, Cipher, CipherAlgorithm, Collection, DeleteOutcome,
    ExpiryConfig, LocalBackend, LocalEngine, LocalParams, SpooledBackend, list_all_keys,
};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const REPOS: Collection = Collection::new_with_suffix("repos", "/.conf/config.json");
const BACKUP: &str = ".conf/backups/one/repos";
const FAR: u64 = 32_000_000_000;

/// In the order they are created.
const ORDERS: [[&str; 2]; 2] = [["a", "a.json/b"], ["a.json/b", "a"]];

fn open(root: &Path, engine: LocalEngine) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(root.to_string_lossy().into_owned(), engine))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

fn at(seconds: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(seconds)
}

/// Record times are in milliseconds: this puts the next one strictly later.
async fn tick() {
    tokio::time::sleep(Duration::from_millis(5)).await;
}

async fn put(backend: &dyn Backend, name: &str, value: u32) {
    let (_, etag) = REPOS.get::<u32>(backend, &cipher(), name).await.unwrap();
    let put = REPOS.put(backend, &cipher(), name, &value, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

async fn value(backend: &dyn Backend, name: &str) -> Option<u32> {
    REPOS.get(backend, &cipher(), name).await.unwrap().0
}

async fn created_at(backend: &dyn Backend, name: &str) -> Option<u64> {
    REPOS.created_at(backend, &cipher(), name).await.unwrap()
}

async fn set(backend: &dyn Backend, name: &str, seconds: u64) {
    set_expiry(backend, &cipher(), &REPOS, name, at(seconds)).await.unwrap();
}

async fn deadline(backend: &dyn Backend, name: &str) -> Option<SystemTime> {
    expiry_of(backend, &cipher(), &REPOS, name).await.unwrap()
}

async fn expire(backend: &dyn Backend) -> ExpiryReport {
    let report = expire_due(backend, &cipher(), &REPOS, SystemTime::now(), &ExpiryConfig::default()).await;
    report.unwrap()
}

async fn keys(backend: &dyn Backend, prefix: &str) -> Vec<String> {
    list_all_keys(backend, prefix).await.unwrap()
}

async fn copy(from: &dyn Backend, to: &dyn Backend) {
    for key in keys(from, "").await {
        let (body, _) = from.get(&key).await.unwrap();
        assert_eq!(to.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
    }
}

#[tokio::test]
async fn both_have_a_creation_time() {
    for [first, second] in ORDERS {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path(), LocalEngine::Files);
        put(&backend, first, 1).await;
        tick().await;
        put(&backend, second, 2).await;

        let created = [created_at(&backend, first).await, created_at(&backend, second).await];
        assert!(created[0].is_some() && created[1] > created[0], "{second}: {created:?}");
        for (name, created) in [(first, created[0]), (second, created[1])] {
            tick().await;
            put(&backend, name, 3).await;
            REPOS.delete(&backend, &cipher(), name).await.unwrap();
            REPOS.restore::<u32>(&backend, &cipher(), name).await.unwrap();
            assert_eq!(value(&backend, name).await, Some(3));
            REPOS.delete(&backend, &cipher(), name).await.unwrap();
            put(&backend, name, 4).await;
            assert_eq!(created_at(&backend, name).await, created, "{name}");
        }
        assert_eq!(keys(&backend, "repos/.created/").await.len(), 2);
    }
}

#[tokio::test]
async fn both_expire() {
    for [first, second] in ORDERS {
        for same_deadline in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let backend = open(dir.path(), LocalEngine::Files);
            put(&backend, first, 1).await;
            put(&backend, second, 1).await;
            set(&backend, first, if same_deadline { 5 } else { FAR }).await;
            set(&backend, second, FAR).await;
            assert_eq!(deadline(&backend, second).await, Some(at(FAR)));
            set(&backend, second, 5).await;
            assert_eq!(deadline(&backend, second).await, Some(at(5)));
            assert_eq!(keys(&backend, "repos/.expiry/").await.len(), 2, "{second}");

            let report = expire(&backend).await;

            assert_eq!(report.failures.len(), 0, "{report:?}");
            assert_eq!(report.stale_markers, 0, "{report:?}");
            assert_eq!(report.expired, 1 + u64::from(same_deadline), "{report:?}");
            assert_eq!(value(&backend, second).await, None);
            assert_eq!(value(&backend, first).await, (!same_deadline).then_some(1));
        }
    }
}

/// The file that was in the way goes with the deadline it is of. What was stored while it
/// was there still counts.
#[tokio::test]
async fn a_deadline_outlives_the_one_that_was_in_its_way() {
    for [first, second] in ORDERS {
        for then in [None, Some(6), Some(FAR)] {
            let dir = tempfile::tempdir().unwrap();
            let backend = open(dir.path(), LocalEngine::Files);
            put(&backend, second, 1).await;
            set(&backend, first, 5).await;
            set(&backend, second, 5).await;
            clear_expiry(&backend, &cipher(), &REPOS, first).await.unwrap();
            assert_eq!(deadline(&backend, first).await, None);
            assert_eq!(deadline(&backend, second).await, Some(at(5)), "{second}");

            if let Some(seconds) = then {
                set(&backend, second, seconds).await;
            }

            let expected = then.unwrap_or(5);
            assert_eq!(deadline(&backend, second).await, Some(at(expected)));
            assert_eq!(keys(&backend, "repos/.expiry-at/").await.len(), 1);
            assert_eq!(expire(&backend).await.expired, u64::from(expected != FAR));
            assert_eq!(value(&backend, second).await, (expected == FAR).then_some(1));
            clear_expiry(&backend, &cipher(), &REPOS, second).await.unwrap();
            assert_eq!(deadline(&backend, second).await, None);
        }
    }
}

/// A directory stays when what was in it is gone, here one for the marks of a deadline
/// that the first of them had no reason to avoid.
#[tokio::test]
async fn a_deadline_moves_to_where_only_its_mark_has_no_place() {
    let dir = tempfile::tempdir().unwrap();
    let backend = open(dir.path(), LocalEngine::Files);
    for name in ["a", "a.json/b"] {
        put(&backend, name, 1).await;
    }
    set(&backend, "a", FAR).await;
    let marks = format!("repos/.expiry/{:020}/", 7000);
    let foreign = format!("{marks}a.json/b.json");
    assert_eq!(backend.put_cas(&foreign, vec![1], None).await.unwrap(), Cas::Ok);
    assert!(backend.delete(&foreign).await.unwrap().confirmed == 1);

    set(&backend, "a", 7).await;

    assert_eq!(deadline(&backend, "a").await, Some(at(7)));
    let marked = keys(&backend, "repos/.expiry/").await;
    assert!(marked.len() == 1 && marked[0].starts_with(&marks), "{marked:?}");
    set(&backend, "a", 8).await;
    assert_eq!(keys(&backend, "repos/.expiry/").await.len(), 1, "the old mark is gone");
    assert_eq!(expire(&backend).await.expired, 1);
    assert_eq!(value(&backend, "a").await, None);
}

/// As `s3db-local-migrate` leaves it: with room for the usual keys of both.
#[tokio::test]
async fn both_keep_their_times_in_a_bucket_moved_to_redb() {
    for [first, second] in ORDERS {
        let dir = tempfile::tempdir().unwrap();
        let from = open(&dir.path().join("files"), LocalEngine::Files);
        put(&from, first, 1).await;
        put(&from, second, 1).await;
        set(&from, first, 5).await;
        set(&from, second, 5).await;
        let created = [created_at(&from, first).await, created_at(&from, second).await];
        let to = open(&dir.path().join("redb"), LocalEngine::Redb);
        copy(&from, &to).await;

        tick().await;
        for (name, created) in [(first, created[0]), (second, created[1])] {
            assert!(created.is_some());
            REPOS.delete(&to, &cipher(), name).await.unwrap();
            put(&to, name, 2).await;
            assert_eq!(created_at(&to, name).await, created, "{name}");
            assert_eq!(deadline(&to, name).await, Some(at(5)), "{name}");
        }
        set(&to, second, FAR).await;
        assert_eq!(keys(&to, "repos/.created/").await.len(), 2);
        assert_eq!(keys(&to, "repos/.expiry-at/").await.len(), 2);
        assert_eq!(expire(&to).await.expired, 1);
        assert_eq!(value(&to, first).await, None);
        assert_eq!(value(&to, second).await, Some(2));
    }
}

/// The cache remembers that nothing was at the usual key.
#[tokio::test]
async fn a_cached_absence_does_not_hide_a_deadline() {
    for [first, second] in ORDERS {
        let dir = tempfile::tempdir().unwrap();
        let store: Arc<dyn Backend> = Arc::new(open(dir.path(), LocalEngine::Files));
        let backend = CachedBackend::new(store, CacheConfig::default());
        put(&backend, first, 1).await;
        put(&backend, second, 1).await;
        set(&backend, first, 5).await;
        assert_eq!(deadline(&backend, second).await, None);

        set(&backend, second, 6).await;

        assert_eq!(deadline(&backend, second).await, Some(at(6)), "{second}");
        assert!(created_at(&backend, second).await.is_some());
    }
}

/// Written later at the usual key, once that has a place, it would come before the one in
/// force.
#[tokio::test]
async fn a_spool_keeps_no_write_that_went_to_the_other_key() {
    for [first, second] in ORDERS {
        let dir = tempfile::tempdir().unwrap();
        let store: Arc<dyn Backend> = Arc::new(open(&dir.path().join("bucket"), LocalEngine::Files));
        let backend = SpooledBackend::new(store, dir.path().join("spool"));
        put(&backend, first, 1).await;
        put(&backend, second, 1).await;
        set(&backend, first, 5).await;
        set(&backend, second, 5).await;
        clear_expiry(&backend, &cipher(), &REPOS, first).await.unwrap();
        set(&backend, second, FAR).await;

        let report = backend.recover_pending().await.unwrap();

        assert_eq!(report.still_pending, 0, "{report:?}");
        assert_eq!(deadline(&backend, second).await, Some(at(FAR)), "{second}");
    }
}

async fn back_up(from: &dyn Backend, to: &dyn Backend) -> Result<BackupManifest> {
    let cipher = cipher();
    let (from, to) = (Source::new(from, &cipher), Destination::new(to, &cipher));
    backup_collection(from, to, &REPOS, "one", BackupOptions::default()).await
}

async fn restore(from: &dyn Backend, to: &dyn Backend) {
    let cipher = cipher();
    let (from, to) = (Source::new(from, &cipher), Destination::new(to, &cipher));
    restore_collection(from, to, &REPOS, "one", RestoreOptions::default())
        .await
        .unwrap();
}

/// Creates `name` with a deadline, and deletes it if `deleted`.
async fn entry(backend: &dyn Backend, name: &str, deleted: bool) -> Option<u64> {
    put(backend, name, 1).await;
    set(backend, name, FAR).await;
    let created = created_at(backend, name).await;
    if deleted {
        REPOS.delete(backend, &cipher(), name).await.unwrap();
    }
    created
}

/// Checks that `name` is as [`entry`] left it, deleted or not.
async fn assert_entry(backend: &dyn Backend, name: &str, deleted: bool, created: Option<u64>) {
    assert!(created.is_some());
    if deleted {
        assert_eq!(value(backend, name).await, None);
        REPOS.restore::<u32>(backend, &cipher(), name).await.unwrap();
    }
    assert_eq!(value(backend, name).await, Some(1), "{name}");
    assert_eq!(created_at(backend, name).await, created, "{name}");
    assert_eq!(deadline(backend, name).await, Some(at(FAR)), "{name}");
}

#[tokio::test]
async fn a_backup_in_files_holds_both() {
    for deleted in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let live = open(&dir.path().join("live"), LocalEngine::Files);
        let created = [
            entry(&live, "a", deleted).await,
            entry(&live, "a.json/b", deleted).await,
        ];
        let backup = open(&dir.path().join("backup"), LocalEngine::Files);

        let manifest = back_up(&live, &backup).await.unwrap();

        assert_eq!((manifest.creation_times, manifest.expiry_deadlines), (2, 2));
        for engine in [LocalEngine::Files, LocalEngine::Redb] {
            let dest = open(&dir.path().join(format!("{engine:?}")), engine);
            restore(&backup, &dest).await;
            assert_entry(&dest, "a", deleted, created[0]).await;
            assert_entry(&dest, "a.json/b", deleted, created[1]).await;
        }
    }
}

/// Run again under the same id once the other one has appeared.
#[tokio::test]
async fn an_interrupted_backup_goes_on_with_both() {
    for [first, second] in ORDERS {
        for deleted in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let live = open(&dir.path().join("live"), LocalEngine::Redb);
            let created = entry(&live, first, deleted).await;
            let backup = open(&dir.path().join("backup"), LocalEngine::Files);
            back_up(&live, &backup).await.unwrap();
            backup
                .delete(&format!("{BACKUP}.manifest.json"))
                .await
                .unwrap()
                .ensure_complete()
                .unwrap();
            let created = [created, entry(&live, second, deleted).await];

            back_up(&live, &backup).await.unwrap();

            let dest = open(&dir.path().join("dest"), LocalEngine::Files);
            restore(&backup, &dest).await;
            assert_entry(&dest, first, deleted, created[0]).await;
            assert_entry(&dest, second, deleted, created[1]).await;
        }
    }
}

/// A store that knows nothing of second keys, as S3: what this crate tells its own drivers
/// about a call doesn't reach another task.
#[derive(Debug)]
struct Remote {
    inner: Arc<LocalBackend>,
    /// Every key read or written one by one.
    asked: Mutex<Vec<String>>,
}

impl Remote {
    fn new(inner: LocalBackend) -> Self {
        Remote {
            inner: Arc::new(inner),
            asked: Mutex::default(),
        }
    }

    fn ask(&self, key: &str) -> (Arc<LocalBackend>, String) {
        self.asked.lock().unwrap().push(key.to_string());
        (Arc::clone(&self.inner), key.to_string())
    }

    async fn call<T: Send + 'static>(call: impl Future<Output = Result<T>> + Send + 'static) -> Result<T> {
        tokio::spawn(call).await.map_err(|e| anyhow!(e))?
    }
}

#[async_trait::async_trait]
impl Backend for Remote {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        let (inner, key) = self.ask(key);
        Self::call(async move { inner.get(&key).await }).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let ((inner, key), expected) = (self.ask(key), expected_etag.map(str::to_string));
        Self::call(async move { inner.put_cas(&key, body, expected.as_deref()).await }).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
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

/// Tombstones and due markers are at such a key for every name.
fn has_no_other_key(key: &str) -> bool {
    key.contains("/.deleted/") || key.contains("/.expiry/")
}

#[tokio::test]
async fn a_backup_with_both_can_be_moved_to_another_store() {
    for deleted in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let live = open(&dir.path().join("live"), LocalEngine::Files);
        let created = [
            entry(&live, "a", deleted).await,
            entry(&live, "a.json/b", deleted).await,
        ];
        let backup = open(&dir.path().join("backup"), LocalEngine::Files);
        back_up(&live, &backup).await.unwrap();
        let moved = Remote::new(open(&dir.path().join("moved"), LocalEngine::Redb));
        copy(&backup, &moved).await;

        let dest = Remote::new(open(&dir.path().join("dest"), LocalEngine::Redb));
        restore(&moved, &dest).await;

        assert_entry(&dest, "a", deleted, created[0]).await;
        assert_entry(&dest, "a.json/b", deleted, created[1]).await;
        let unnamed = keys(&dest, "repos/").await;
        let unnamed = unnamed
            .iter()
            .filter(|key| key.contains("/.by-hash/") && !has_no_other_key(key));
        assert_eq!(unnamed.count(), 0, "there the usual keys fit");
    }
}

/// Each request is paid for there, and nothing but the `files` engine puts a short name
/// anywhere else.
#[tokio::test]
async fn another_store_is_not_asked_for_the_second_key() {
    let dir = tempfile::tempdir().unwrap();
    let remote = Remote::new(open(dir.path(), LocalEngine::Redb));
    for name in ["a", "a.json/b"] {
        put(&remote, name, 1).await;
        put(&remote, name, 2).await;
        assert_eq!(deadline(&remote, name).await, None);
        set(&remote, name, FAR).await;
        set(&remote, name, 5).await;
        clear_expiry(&remote, &cipher(), &REPOS, name).await.unwrap();
        set(&remote, name, 5).await;
        assert!(created_at(&remote, name).await.is_some());
    }
    assert_eq!(expire(&remote).await.expired, 2);

    let asked = remote.asked.lock().unwrap();
    let second = asked
        .iter()
        .filter(|key| key.contains("/.by-hash/") && !has_no_other_key(key));
    assert_eq!(second.collect::<Vec<_>>(), Vec::<&String>::new());
}

async fn move_times(backend: &dyn Backend) -> ApplyReport {
    let options = ApplyOptions::default().with_steps([Step::MoveTimes]);
    apply(backend, &cipher(), &options).await.unwrap()
}

/// How many records `check` says are where only a local engine looks.
async fn misplaced(backend: &dyn Backend) -> u64 {
    let report = check(backend, Some(&cipher()), &CheckOptions::default()).await.unwrap();
    let found: Vec<_> = report.of(Issue::TimesAtHashedKeys).collect();
    for found in &found {
        assert_eq!((found.scope.as_str(), found.severity), ("repos", Severity::Optional));
        assert_eq!(found.fixed_by, Some(Step::MoveTimes));
        assert!(found.examples.iter().all(|key| key.contains("/.by-hash/")), "{found:?}");
    }
    assert_eq!(report.plan().contains(&Step::MoveTimes), !found.is_empty());
    assert_eq!(report.of(Issue::UnreadableRecords).count(), 0);
    found.iter().map(|found| found.count).sum()
}

const ALL_MOVED: StepOutcome = StepOutcome::Done { changed: 2 };

#[tokio::test]
async fn a_copy_in_another_store_gets_the_times_back() {
    for [first, second] in ORDERS {
        for is_swept in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let live = open(&dir.path().join("live"), LocalEngine::Files);
            put(&live, first, 1).await;
            put(&live, second, 1).await;
            set(&live, first, 6).await;
            set(&live, second, 6).await;
            let created = created_at(&live, second).await;
            back_up(&live, &live).await.unwrap();
            let remote = Remote::new(open(&dir.path().join("copy"), LocalEngine::Redb));
            copy(&live, &remote).await;
            let backup = keys(&remote, ".conf/backups/").await;
            assert_eq!(created_at(&remote, second).await, None);
            assert_eq!(deadline(&remote, second).await, None);
            assert_eq!(misplaced(&remote).await, 2);
            if is_swept {
                // It drops the marker of the second one, for which it finds no deadline.
                assert_eq!(expire(&remote).await.expired, 1);
                assert_eq!(keys(&remote, "repos/.expiry/").await.len(), 0);
                put(&remote, first, 1).await;
                set(&remote, first, 6).await;
            }

            let moved = move_times(&remote).await;

            assert!(moved.is_complete(), "{moved:?}");
            assert_eq!(misplaced(&remote).await, 0);
            assert_eq!(keys(&remote, ".conf/backups/").await, backup);
            assert_eq!(created_at(&remote, second).await, created);
            assert!(created_at(&remote, first).await.is_some());
            for name in [first, second] {
                assert_eq!(deadline(&remote, name).await, Some(at(6)), "{name}");
            }
            let again = move_times(&remote).await;
            assert_eq!(again.outcome(Step::MoveTimes), Some(&StepOutcome::Done { changed: 0 }));
            let report = expire(&remote).await;
            assert_eq!((report.expired, report.stale_markers), (2, 0), "{report:?}");
            assert_eq!(value(&remote, second).await, None);
            assert_eq!(keys(&remote, "repos/.expiry/").await.len(), 0);
        }
    }
}

#[tokio::test]
async fn a_copy_gets_a_deadline_that_never_comes_back() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Files);
    for name in ["a", "a.json/b"] {
        put(&live, name, 1).await;
        set_ttl(&live, &cipher(), &REPOS, name, Duration::MAX).await.unwrap();
    }
    let remote = Remote::new(open(&dir.path().join("copy"), LocalEngine::Redb));
    copy(&live, &remote).await;

    assert!(move_times(&remote).await.is_complete());

    let never = deadline(&live, "a").await;
    assert_eq!(deadline(&remote, "a.json/b").await, never);
    set(&remote, "a.json/b", 5).await;
    assert_eq!(expire(&remote).await.expired, 1);
}

#[tokio::test]
async fn what_the_copy_got_before_its_times_stays() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Files);
    for name in ["a", "a.json/b"] {
        entry(&live, name, false).await;
    }
    let created = created_at(&live, "a.json/b").await;
    let remote = Remote::new(open(&dir.path().join("copy"), LocalEngine::Redb));
    copy(&live, &remote).await;
    tick().await;
    REPOS.delete(&remote, &cipher(), "a.json/b").await.unwrap();
    put(&remote, "a.json/b", 2).await;
    assert!(created_at(&remote, "a.json/b").await > created);
    set(&remote, "a.json/b", 7).await;

    assert!(move_times(&remote).await.is_complete());

    assert_eq!(created_at(&remote, "a.json/b").await, created);
    assert_eq!(deadline(&remote, "a.json/b").await, Some(at(7)));
    assert_eq!(expire(&remote).await.expired, 1);
    assert_eq!(value(&remote, "a.json/b").await, None);
}

/// Where they came from, the other name is still in the way.
#[tokio::test]
async fn the_files_engine_keeps_the_times_it_has_no_place_for() {
    for [first, second] in ORDERS {
        let dir = tempfile::tempdir().unwrap();
        let live = open(dir.path(), LocalEngine::Files);
        put(&live, first, 1).await;
        put(&live, second, 1).await;
        set(&live, first, 5).await;
        set(&live, second, 5).await;
        let created = created_at(&live, second).await;
        let before = keys(&live, "").await;
        assert_eq!(misplaced(&live).await, 2);

        let left = move_times(&live).await;

        assert_eq!(
            left.outcome(Step::MoveTimes),
            Some(&StepOutcome::Done { changed: 0 }),
            "{left:?}"
        );
        assert!(!left.is_complete());
        let mut named: Vec<_> = left.unmigrated.iter().map(|left| left.key.clone()).collect();
        named.sort();
        let hashed = before
            .iter()
            .filter(|key| key.contains("/.by-hash/") && !has_no_other_key(key));
        assert_eq!(named, hashed.cloned().collect::<Vec<_>>());
        assert_eq!(keys(&live, "").await, before);
        assert_eq!(created_at(&live, second).await, created);
        assert_eq!(deadline(&live, second).await, Some(at(5)));
        assert_eq!(expire(&live).await.expired, 2);
    }
}

/// The deadline that was in the way is gone, and the bucket stays in use.
#[tokio::test]
async fn the_files_engine_goes_on_with_what_was_moved() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn Backend> = Arc::new(open(&dir.path().join("bucket"), LocalEngine::Files));
    let live = SpooledBackend::new(store, dir.path().join("spool"));
    for name in ["a", "a.json/b"] {
        put(&live, name, 1).await;
        set(&live, name, 5).await;
    }
    clear_expiry(&live, &cipher(), &REPOS, "a").await.unwrap();

    let moved = move_times(&live).await;

    assert_eq!(
        moved.outcome(Step::MoveTimes),
        Some(&StepOutcome::Done { changed: 1 }),
        "{moved:?}"
    );
    assert_eq!(moved.unmigrated.len(), 1);
    assert!(moved.unmigrated[0].key.starts_with("repos/.created/.by-hash/"));
    assert_eq!(live.recover_pending().await.unwrap().resolved, 0, "nothing is owed");
    assert!(keys(&live, "repos/.expiry-at/").await == ["repos/.expiry-at/a.json/b.json"]);
    assert_eq!(deadline(&live, "a.json/b").await, Some(at(5)));
    set(&live, "a.json/b", FAR).await;
    clear_expiry(&live, &cipher(), &REPOS, "a.json/b").await.unwrap();
    assert_eq!(deadline(&live, "a.json/b").await, None);
    assert_eq!(keys(&live, "repos/.expiry/").await.len(), 0);
    set(&live, "a.json/b", 5).await;
    set(&live, "a", 5).await;
    assert_eq!(deadline(&live, "a").await, Some(at(5)));
    assert_eq!(expire(&live).await.expired, 2);
}

/// There both have a place, so nothing is left to do in what is copied from it.
#[tokio::test]
async fn the_redb_engine_has_room_for_all_of_them() {
    for [first, second] in ORDERS {
        let dir = tempfile::tempdir().unwrap();
        let live = open(&dir.path().join("live"), LocalEngine::Files);
        let created = [entry(&live, first, false).await, entry(&live, second, false).await];
        let redb = open(&dir.path().join("redb"), LocalEngine::Redb);
        copy(&live, &redb).await;

        let moved = move_times(&redb).await;

        assert_eq!(moved.outcome(Step::MoveTimes), Some(&ALL_MOVED), "{moved:?}");
        assert!(moved.is_complete());
        let remote = Remote::new(open(&dir.path().join("copy"), LocalEngine::Redb));
        copy(&redb, &remote).await;
        for (name, created) in [(first, created[0]), (second, created[1])] {
            assert_entry(&redb, name, false, created).await;
            assert_entry(&remote, name, false, created).await;
        }
        set(&redb, second, 5).await;
        assert_eq!(expire(&redb).await.expired, 1);
        assert_eq!(deadline(&redb, second).await, None);
    }
}

/// Every store looks for those at both keys.
#[tokio::test]
async fn the_times_of_a_long_name_stay_where_they_are() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Files);
    let name = "n".repeat(245);
    let created = entry(&live, &name, false).await;
    let remote = Remote::new(open(&dir.path().join("copy"), LocalEngine::Redb));
    copy(&live, &remote).await;
    let before = keys(&remote, "").await;
    assert_eq!(misplaced(&remote).await, 0);

    let moved = move_times(&remote).await;

    assert_eq!(moved.outcome(Step::MoveTimes), Some(&StepOutcome::Done { changed: 0 }));
    assert!(moved.is_complete());
    assert_eq!(keys(&remote, "").await, before);
    assert_entry(&remote, &name, false, created).await;
}

/// A bucket that stays in a local engine needs nothing of it, and couldn't finish it.
#[tokio::test]
async fn times_are_only_moved_when_asked_for() {
    assert!(!ApplyOptions::default().steps.contains(&Step::MoveTimes));
    assert_eq!("move-times".parse::<Step>().unwrap(), Step::MoveTimes);
}

#[tokio::test]
async fn a_damaged_record_is_left_and_named() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Files);
    for name in ["a", "a.json/b"] {
        entry(&live, name, false).await;
    }
    let remote = Remote::new(open(&dir.path().join("copy"), LocalEngine::Redb));
    copy(&live, &remote).await;
    let damaged = keys(&remote, "repos/.created/.by-hash/").await.remove(0);
    let (_, etag) = remote.get(&damaged).await.unwrap();
    assert_eq!(
        remote.put_cas(&damaged, vec![0], etag.as_deref()).await.unwrap(),
        Cas::Ok
    );
    let report = check(&remote, Some(&cipher()), &CheckOptions::default()).await.unwrap();
    let unreadable: Vec<_> = report.of(Issue::UnreadableRecords).collect();
    assert_eq!(unreadable[0].examples, [damaged.as_str()]);

    let moved = move_times(&remote).await;

    assert_eq!(moved.outcome(Step::MoveTimes), Some(&StepOutcome::Done { changed: 1 }));
    assert_eq!(moved.unmigrated.len(), 1);
    assert_eq!(moved.unmigrated[0].key, damaged);
    assert_eq!(deadline(&remote, "a.json/b").await, Some(at(FAR)));
}
