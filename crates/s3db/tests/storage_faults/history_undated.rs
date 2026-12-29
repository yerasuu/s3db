//! What `gc::sweep` makes of an archived version without its time and of a time
//! without its version, also when either is only half written or can't be read.

use crate::faulty::{Fault, Faulty, Op, Unconditional};
use anyhow::Result;
use futures::future::BoxFuture;
use s3db::backup::{
    BackupOptions, Destination, OnExisting, RestoreOptions, Source, backup_collection, restore_collection,
};
use s3db::gc::sweep;
use s3db::{
    Backend, Cas, Cipher, Collection, CompressionStrategy, DeleteOutcome, ErrorKind, GcConfig, GcReport, ReadSnapshot,
};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(crate) const WIDGETS: Collection = Collection::new("widgets");
const ENTRY: &str = "widgets/a.json";
const HISTORY: &str = "widgets/.history/a/";
pub(crate) const HOUR: Duration = Duration::from_secs(3600);

pub(crate) fn value_key(version: &str) -> String {
    format!("{HISTORY}{version}.json")
}

pub(crate) fn time_key(version: &str) -> String {
    format!("{HISTORY}{version}.meta.json")
}

/// Record times are in milliseconds: this puts the next one strictly later.
pub(crate) async fn tick() {
    tokio::time::sleep(Duration::from_millis(5)).await;
}

async fn live_etag(backend: &dyn Backend) -> Option<String> {
    backend.get(ENTRY).await.unwrap().1
}

pub(crate) async fn exists(backend: &dyn Backend, key: &str) -> bool {
    backend.get(key).await.unwrap().1.is_some()
}

pub(crate) async fn put(backend: &dyn Backend, cipher: &Cipher, value: u32) -> Result<Cas> {
    let etag = live_etag(backend).await;
    WIDGETS.put(backend, cipher, "a", &value, etag.as_deref()).await
}

/// Writes 1 and 2 to `a` and returns the version that held the 1.
pub(crate) async fn overwritten(backend: &dyn Backend, cipher: &Cipher) -> String {
    assert_eq!(put(backend, cipher, 1).await.unwrap(), Cas::Ok);
    let version = live_etag(backend).await.unwrap();
    assert_eq!(put(backend, cipher, 2).await.unwrap(), Cas::Ok);
    version
}

pub(crate) async fn remove(backend: &dyn Backend, key: &str) {
    assert!(exists(backend, key).await);
    backend.delete(key).await.unwrap().ensure_complete().unwrap();
}

pub(crate) async fn sweep_older_than(backend: &dyn Backend, cipher: &Cipher, max_age: Duration) -> GcReport {
    tick().await;
    let mut config = GcConfig::default();
    config.history_max_age = Some(max_age);
    sweep(backend, cipher, &WIDGETS, &config).await.unwrap()
}

pub(crate) async fn time_of(backend: &dyn Backend, cipher: &Cipher, version: &str) -> Option<u64> {
    WIDGETS.version_timestamp(backend, cipher, "a", version).await.unwrap()
}

pub(crate) async fn seen(snapshot: &ReadSnapshot, backend: &dyn Backend, cipher: &Cipher) -> Option<u32> {
    snapshot.get(backend, cipher, &WIDGETS, "a").await.unwrap()
}

#[tokio::test]
async fn a_version_without_a_time_ages_from_the_first_sweep_that_finds_it() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let version = overwritten(backend.as_ref(), &cipher).await;
    remove(backend.as_ref(), &time_key(&version)).await;

    let found = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;
    assert_eq!((found.history_versions_dated, found.history_versions_pruned), (1, 0));
    let young = sweep_older_than(backend.as_ref(), &cipher, HOUR).await;
    assert_eq!(young, GcReport::default());
    assert_eq!(
        WIDGETS.list_versions(backend.as_ref(), "a").await.unwrap(),
        [version.as_str()]
    );

    let old = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;
    assert_eq!((old.history_versions_dated, old.history_versions_pruned), (0, 1));
    assert!(!exists(backend.as_ref(), &value_key(&version)).await);
    assert!(!exists(backend.as_ref(), &time_key(&version)).await);
}

/// It was replaced before the snapshot was opened, and dated after.
#[tokio::test]
async fn a_version_dated_late_does_not_show_in_an_earlier_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let version = overwritten(backend.as_ref(), &cipher).await;
    remove(backend.as_ref(), &time_key(&version)).await;
    tick().await;
    let snapshot = ReadSnapshot::open(backend.as_ref(), &cipher, HOUR).await.unwrap();

    let found = sweep_older_than(backend.as_ref(), &cipher, HOUR).await;

    assert_eq!(found.history_versions_dated, 1);
    assert_eq!(seen(&snapshot, backend.as_ref(), &cipher).await, Some(2));
    assert_eq!(time_of(backend.as_ref(), &cipher, &version).await, None);
}

#[tokio::test]
async fn a_version_that_cannot_be_dated_is_left_to_the_next_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let version = overwritten(backend.as_ref(), &cipher).await;
    remove(backend.as_ref(), &time_key(&version)).await;

    backend.next(Op::Put, &time_key(&version), Fault::Fail);
    let refused = sweep_older_than(backend.as_ref(), &cipher, HOUR).await;
    assert_eq!(
        (refused.history_versions_dated, refused.history_versions_date_failed),
        (0, 1)
    );

    let next = sweep_older_than(backend.as_ref(), &cipher, HOUR).await;
    assert_eq!((next.history_versions_dated, next.history_versions_date_failed), (1, 0));
}

#[tokio::test]
async fn the_archive_of_the_live_value_is_not_dated() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    assert_eq!(put(backend.as_ref(), &cipher, 1).await.unwrap(), Cas::Ok);
    let version = live_etag(backend.as_ref()).await.unwrap();
    backend.next(Op::Put, &time_key(&version), Fault::Fail);
    assert!(put(backend.as_ref(), &cipher, 2).await.is_err());
    assert!(exists(backend.as_ref(), &value_key(&version)).await);

    let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;

    assert_eq!(report, GcReport::default());
    assert!(!exists(backend.as_ref(), &time_key(&version)).await);
}

/// The sweep read an older live value, so the one being archived looks like one
/// nobody is going to date.
#[tokio::test]
async fn a_writer_dates_its_version_over_what_a_sweep_wrote_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    // The sweep only lists a name that has some history.
    overwritten(backend.as_ref(), &cipher).await;
    let (other, other_cipher) = (backend.sibling(), Arc::clone(&cipher));
    let halfway = async move {
        assert_eq!(put(other.as_ref(), &other_cipher, 3).await.unwrap(), Cas::Ok);
        let version = live_etag(other.as_ref()).await.unwrap();
        other.next(Op::Put, &time_key(&version), Fault::Fail);
        assert!(put(other.as_ref(), &other_cipher, 4).await.is_err());
    };
    backend.next(Op::List, HISTORY, Fault::After(Box::pin(halfway)));

    let report = sweep_older_than(backend.as_ref(), &cipher, HOUR).await;
    assert!(!backend.has_faults(), "the race was never set up");
    assert_eq!(report.history_versions_dated, 1);
    tick().await;
    let snapshot = ReadSnapshot::open(backend.as_ref(), &cipher, HOUR).await.unwrap();
    tick().await;
    let version = live_etag(backend.as_ref()).await.unwrap();
    assert_eq!(put(backend.as_ref(), &cipher, 4).await.unwrap(), Cas::Ok);

    assert!(time_of(backend.as_ref(), &cipher, &version).await.is_some());
    assert_eq!(seen(&snapshot, backend.as_ref(), &cipher).await, Some(3));
}

#[tokio::test]
async fn a_restored_version_keeps_its_time_when_a_sweep_finds_it_half_written() {
    let dir = tempfile::tempdir().unwrap();
    let (live, cipher) = Faulty::new(&dir.path().join("live"));
    let version = overwritten(live.as_ref(), &cipher).await;
    let archived_at = time_of(live.as_ref(), &cipher, &version).await;
    assert!(archived_at.is_some());
    let (backup, _) = Faulty::new(&dir.path().join("backup"));
    backup_collection(
        Source::new(live.as_ref(), &cipher),
        Destination::new(backup.as_ref(), &cipher),
        &WIDGETS,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap();

    let (dest, _) = Faulty::new(&dir.path().join("dest"));
    let (other, other_cipher) = (dest.sibling(), Arc::clone(&cipher));
    let sweeps = async move {
        let report = sweep_older_than(other.as_ref(), &other_cipher, HOUR).await;
        assert_eq!(report.history_versions_dated, 1);
    };
    dest.next(Op::Put, &time_key(&version), Fault::After(Box::pin(sweeps)));
    restore_collection(
        Source::new(backup.as_ref(), &cipher),
        Destination::new(dest.as_ref(), &cipher),
        &WIDGETS,
        "daily",
        RestoreOptions::default(),
    )
    .await
    .unwrap();

    assert!(!dest.has_faults(), "the race was never set up");
    assert_eq!(time_of(dest.as_ref(), &cipher, &version).await, archived_at);
}

#[tokio::test]
async fn a_time_without_its_version_is_removed_once_it_is_old() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let version = overwritten(backend.as_ref(), &cipher).await;
    remove(backend.as_ref(), &value_key(&version)).await;

    assert!(sweep_older_than(backend.as_ref(), &cipher, HOUR).await.is_complete());
    assert!(exists(backend.as_ref(), &time_key(&version)).await);
    let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;
    assert_eq!(report.history_versions_pruned, 1);
    assert!(report.is_complete());
    assert!(!exists(backend.as_ref(), &time_key(&version)).await);
}

/// The listing misses a version that is archived while it goes on.
#[tokio::test]
async fn a_time_whose_version_comes_back_during_the_sweep_is_kept() {
    for (op, lost_reply) in [(Op::Get, false), (Op::DeleteCas, false), (Op::DeleteCas, true)] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let version = overwritten(backend.as_ref(), &cipher).await;
        let archived_at = time_of(backend.as_ref(), &cipher, &version).await;
        let (sealed, _) = backend.get(&value_key(&version)).await.unwrap();
        remove(backend.as_ref(), &value_key(&version)).await;

        let (other, back) = (backend.sibling(), value_key(&version));
        let comes_back = async move {
            assert_eq!(other.put_cas(&back, sealed, None).await.unwrap(), Cas::Ok);
        };
        if lost_reply {
            // The value is back by the time the reply is missed.
            backend.next(Op::DeleteCas, &time_key(&version), Fault::LandThenFail);
            backend.next(Op::Get, &value_key(&version), Fault::After(Box::pin(async {})));
            backend.next(Op::Get, &value_key(&version), Fault::After(Box::pin(comes_back)));
        } else {
            backend.next(op, &time_key(&version), Fault::After(Box::pin(comes_back)));
        }
        assert!(
            sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO)
                .await
                .is_complete()
        );

        assert!(!backend.has_faults(), "{op:?} {lost_reply}: the race was never set up");
        assert_eq!(
            time_of(backend.as_ref(), &cipher, &version).await,
            archived_at,
            "{op:?} {lost_reply}"
        );
    }
}

#[tokio::test]
async fn a_time_written_anew_during_the_sweep_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let version = overwritten(backend.as_ref(), &cipher).await;
    remove(backend.as_ref(), &value_key(&version)).await;

    let (other, other_cipher, time) = (backend.sibling(), Arc::clone(&cipher), time_key(&version));
    let redates = async move {
        let etag = other.get(&time).await.unwrap().1;
        let record = json!({ "archived_at_ms": 7 });
        let cas = s3db::put_json(other.as_ref(), &time, &record, etag.as_deref(), &other_cipher).await;
        assert_eq!(cas.unwrap(), Cas::Ok);
    };
    backend.next(Op::DeleteCas, &time_key(&version), Fault::After(Box::pin(redates)));
    assert!(
        sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO)
            .await
            .is_complete()
    );

    assert!(!backend.has_faults(), "the race was never set up");
    assert_eq!(time_of(backend.as_ref(), &cipher, &version).await, Some(7));
}

#[tokio::test]
async fn without_conditional_deletes_an_old_time_without_its_version_is_removed() {
    for encrypted in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (inner, cipher) = Faulty::new(dir.path());
        let cipher = if encrypted {
            cipher
        } else {
            Arc::new(Cipher::disabled())
        };
        let backend = Unconditional(inner);
        let version = overwritten(&backend, &cipher).await;
        remove(&backend, &value_key(&version)).await;

        assert!(sweep_older_than(&backend, &cipher, HOUR).await.is_complete());
        assert!(exists(&backend, &time_key(&version)).await, "{encrypted}");
        let report = sweep_older_than(&backend, &cipher, Duration::ZERO).await;

        assert_eq!(report.history_versions_pruned, 1, "{encrypted}");
        assert!(report.is_complete(), "{encrypted}");
        assert!(!exists(&backend, &time_key(&version)).await, "{encrypted}");
    }
}

#[tokio::test]
async fn without_conditional_deletes_a_version_without_a_time_still_ages_out() {
    let dir = tempfile::tempdir().unwrap();
    let (inner, cipher) = Faulty::new(dir.path());
    let backend = Unconditional(inner);
    let version = overwritten(&backend, &cipher).await;
    remove(&backend, &time_key(&version)).await;

    let found = sweep_older_than(&backend, &cipher, Duration::ZERO).await;
    assert_eq!(found.history_versions_dated, 1);
    let old = sweep_older_than(&backend, &cipher, Duration::ZERO).await;

    assert_eq!(old.history_versions_pruned, 1);
    assert!(!exists(&backend, &value_key(&version)).await);
}

#[tokio::test]
async fn without_conditional_deletes_a_time_whose_version_comes_back_is_kept() {
    for op in [Op::Get, Op::Delete] {
        let dir = tempfile::tempdir().unwrap();
        let (inner, cipher) = Faulty::new(dir.path());
        let backend = Unconditional(Arc::clone(&inner));
        let version = overwritten(&backend, &cipher).await;
        let archived_at = time_of(&backend, &cipher, &version).await;
        let (sealed, _) = backend.get(&value_key(&version)).await.unwrap();
        remove(&backend, &value_key(&version)).await;

        let (other, back) = (inner.sibling(), value_key(&version));
        let comes_back = async move {
            assert_eq!(other.put_cas(&back, sealed, None).await.unwrap(), Cas::Ok);
        };
        inner.next(op, &time_key(&version), Fault::After(Box::pin(comes_back)));
        assert!(sweep_older_than(&backend, &cipher, Duration::ZERO).await.is_complete());

        assert!(!inner.has_faults(), "{op:?}: the race was never set up");
        assert!(archived_at.is_some());
        assert_eq!(time_of(&backend, &cipher, &version).await, archived_at, "{op:?}");
    }
}

/// Its next writer moves that time up, which a plain delete could undo.
#[tokio::test]
async fn without_conditional_deletes_the_time_of_the_live_version_stays() {
    let dir = tempfile::tempdir().unwrap();
    let (inner, cipher) = Faulty::new(dir.path());
    let backend = Unconditional(Arc::clone(&inner));
    assert_eq!(put(&backend, &cipher, 1).await.unwrap(), Cas::Ok);
    let version = live_etag(&backend).await.unwrap();
    inner.next(Op::Put, ENTRY, Fault::Fail);
    assert!(put(&backend, &cipher, 2).await.is_err());
    remove(&backend, &value_key(&version)).await;

    assert!(sweep_older_than(&backend, &cipher, Duration::ZERO).await.is_complete());

    assert!(exists(&backend, &time_key(&version)).await);
}

#[tokio::test]
async fn without_conditional_deletes_a_time_a_restore_would_replace_stays() {
    let dir = tempfile::tempdir().unwrap();
    let (inner, cipher) = Faulty::new(dir.path());
    let backend = Unconditional(inner);
    let version = overwritten(&backend, &cipher).await;
    remove(&backend, &time_key(&version)).await;
    let found = sweep_older_than(&backend, &cipher, HOUR).await;
    assert_eq!(found.history_versions_dated, 1);
    remove(&backend, &value_key(&version)).await;

    assert!(sweep_older_than(&backend, &cipher, Duration::ZERO).await.is_complete());

    assert!(exists(&backend, &time_key(&version)).await);
}

pub(crate) async fn back_up(live: &dyn Backend, backup: &dyn Backend, cipher: &Cipher) {
    backup_collection(
        Source::new(live, cipher),
        Destination::new(backup, cipher),
        &WIDGETS,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap();
}

async fn bring_back(backup: &dyn Backend, dest: &dyn Backend, cipher: &Cipher) {
    restore_collection(
        Source::new(backup, cipher),
        Destination::new(dest, cipher),
        &WIDGETS,
        "daily",
        RestoreOptions::default().on_existing(OnExisting::Overwrite),
    )
    .await
    .unwrap();
}

/// The restore finds the time still there and counts on it.
#[tokio::test]
async fn a_version_restored_while_it_is_pruned_keeps_its_time() {
    for (by_sweep, conditional) in [(true, false), (false, false), (true, true), (false, true)] {
        let case = format!("by a sweep: {by_sweep}, conditional deletes: {conditional}");
        let dir = tempfile::tempdir().unwrap();
        let (inner, cipher) = Faulty::new(&dir.path().join("live"));
        let version = overwritten(inner.as_ref(), &cipher).await;
        let archived_at = time_of(inner.as_ref(), &cipher, &version).await;
        assert!(archived_at.is_some());
        let (backup, _) = Faulty::new(&dir.path().join("backup"));
        back_up(inner.as_ref(), backup.as_ref(), &cipher).await;

        let (other, other_cipher) = (inner.sibling(), Arc::clone(&cipher));
        let restores = async move { bring_back(backup.as_ref(), other.as_ref(), &other_cipher).await };
        let op = if conditional { Op::DeleteCas } else { Op::Delete };
        inner.next(op, &time_key(&version), Fault::After(Box::pin(restores)));
        let backend: Arc<dyn Backend> = if conditional {
            Arc::clone(&inner) as _
        } else {
            Arc::new(Unconditional(Arc::clone(&inner)))
        };
        if by_sweep {
            let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;
            assert_eq!(report.history_versions_pruned, 1, "{case}");
        } else {
            let removed = WIDGETS.forget_history_version(backend.as_ref(), "a", &version).await;
            assert!(removed.unwrap(), "{case}");
        }

        assert!(!inner.has_faults(), "{case}: the race was never set up");
        assert!(exists(backend.as_ref(), &value_key(&version)).await, "{case}");
        assert_eq!(
            time_of(backend.as_ref(), &cipher, &version).await,
            archived_at,
            "{case}"
        );
    }
}

/// The time there is one a sweep made up, which gives way to the backup's.
#[tokio::test]
async fn a_version_dated_by_a_sweep_and_restored_while_it_is_pruned_gets_its_own_time() {
    for conditional in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (inner, cipher) = Faulty::new(&dir.path().join("live"));
        let version = overwritten(inner.as_ref(), &cipher).await;
        let archived_at = time_of(inner.as_ref(), &cipher, &version).await;
        let (backup, _) = Faulty::new(&dir.path().join("backup"));
        back_up(inner.as_ref(), backup.as_ref(), &cipher).await;
        remove(inner.as_ref(), &time_key(&version)).await;
        let found = sweep_older_than(inner.as_ref(), &cipher, HOUR).await;
        assert_eq!(found.history_versions_dated, 1);

        // Behind the delete of the value, and before anything looks for it again.
        let (other, other_cipher) = (inner.sibling(), Arc::clone(&cipher));
        let restores = async move { bring_back(backup.as_ref(), other.as_ref(), &other_cipher).await };
        let (op, backend): (_, Arc<dyn Backend>) = if conditional {
            (Op::DeleteCas, Arc::clone(&inner) as _)
        } else {
            (Op::Get, Arc::new(Unconditional(Arc::clone(&inner))))
        };
        let at = if conditional {
            time_key(&version)
        } else {
            value_key(&version)
        };
        inner.next(op, &at, Fault::After(Box::pin(restores)));
        let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;

        assert_eq!(report.history_versions_pruned, 1, "{conditional}");
        assert!(!inner.has_faults(), "{conditional}: the race was never set up");
        assert_eq!(
            time_of(backend.as_ref(), &cipher, &version).await,
            archived_at,
            "{conditional}"
        );
    }
}

/// A store without conditional deletes that takes a while to find that out, as the
/// `s3` driver does the first time: what `meanwhile` holds happens in that time.
struct SlowToRefuse {
    inner: Unconditional,
    meanwhile: Mutex<Option<BoxFuture<'static, ()>>>,
}

impl std::fmt::Debug for SlowToRefuse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SlowToRefuse")
    }
}

#[async_trait::async_trait]
impl Backend for SlowToRefuse {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        let meanwhile = self.meanwhile.lock().unwrap().take();
        if let Some(other) = meanwhile {
            other.await;
        }
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

/// The time read is one a sweep made up, which can't be told without the cipher,
/// and the restore replaces it before it is deleted.
#[tokio::test]
async fn a_version_dated_by_a_sweep_and_restored_while_it_is_forgotten_gets_its_own_time() {
    let dir = tempfile::tempdir().unwrap();
    let (inner, cipher) = Faulty::new(&dir.path().join("live"));
    let version = overwritten(inner.as_ref(), &cipher).await;
    let archived_at = time_of(inner.as_ref(), &cipher, &version).await;
    assert!(archived_at.is_some());
    let (backup, _) = Faulty::new(&dir.path().join("backup"));
    back_up(inner.as_ref(), backup.as_ref(), &cipher).await;
    remove(inner.as_ref(), &time_key(&version)).await;
    let found = sweep_older_than(inner.as_ref(), &cipher, HOUR).await;
    assert_eq!(found.history_versions_dated, 1);

    let (other, other_cipher) = (inner.sibling(), Arc::clone(&cipher));
    let restores = async move { bring_back(backup.as_ref(), other.as_ref(), &other_cipher).await };
    let backend = SlowToRefuse {
        inner: Unconditional(inner),
        meanwhile: Mutex::new(Some(Box::pin(restores))),
    };
    assert!(WIDGETS.forget_history_version(&backend, "a", &version).await.unwrap());

    assert!(backend.meanwhile.lock().unwrap().is_none(), "the race was never set up");
    assert!(exists(&backend, &value_key(&version)).await);
    assert_eq!(time_of(&backend, &cipher, &version).await, archived_at);
}

pub(crate) async fn overwrite(backend: &dyn Backend, key: &str, body: Vec<u8>) {
    let etag = backend.get(key).await.unwrap().1;
    assert!(etag.is_some(), "{key} is missing");
    assert_eq!(backend.put_cas(key, body, etag.as_deref()).await.unwrap(), Cas::Ok);
}

/// What may be found where a time should be, besides a time.
pub(crate) const UNREADABLE: [&str; 5] = ["damaged", "empty", "another key", "another shape", "newer format"];

/// The bytes of such a record, to be stored at `key`.
pub(crate) fn unreadable(what: &str, cipher: &Cipher, key: &str) -> Vec<u8> {
    let sealed = |cipher: &Cipher, record: serde_json::Value| {
        let plain = rmp_serde::to_vec_named(&record).unwrap();
        cipher.seal(key, &plain, CompressionStrategy::None).unwrap()
    };
    match what {
        "damaged" => b"damaged".to_vec(),
        "empty" => Vec::new(),
        "another key" => {
            let other = Cipher::from_key(&[9; 32], s3db::CipherAlgorithm::default());
            sealed(&other, json!({ "archived_at_ms": 1 }))
        }
        "another shape" => sealed(cipher, json!({ "archived_at_ms": "x" })),
        "newer format" => sealed(cipher, json!({ "format": 2, "archived_at_ms": 1, "added_later": "x" })),
        _ => unreachable!("{what}"),
    }
}

/// How many unreadable times a sweep is to report as damaged and as newer, when
/// `what` is the only one.
fn reported_as(what: &str) -> (usize, usize) {
    if what == "newer format" { (0, 1) } else { (1, 0) }
}

fn unreadable_times(report: &GcReport) -> (usize, usize) {
    (report.history_times_unreadable, report.history_times_newer_format)
}

/// `b` is listed, and so swept, after `a`.
async fn overwritten_after_a(backend: &dyn Backend, cipher: &Cipher) {
    for value in [1u32, 2] {
        let etag = backend.get("widgets/b.json").await.unwrap().1;
        let put = WIDGETS.put(backend, cipher, "b", &value, etag.as_deref()).await;
        assert_eq!(put.unwrap(), Cas::Ok);
    }
}

#[tokio::test]
async fn a_time_that_cannot_be_read_keeps_its_version_and_does_not_stop_the_sweep() {
    for what in UNREADABLE {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let version = overwritten(backend.as_ref(), &cipher).await;
        let key = time_key(&version);
        overwrite(backend.as_ref(), &key, unreadable(what, &cipher, &key)).await;
        let before = backend.get(&key).await.unwrap();
        overwritten_after_a(backend.as_ref(), &cipher).await;

        for pruned in [1, 0] {
            let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;
            assert_eq!(unreadable_times(&report), reported_as(what), "{what}");
            assert_eq!(report.history_versions_pruned, pruned, "{what}");
            assert_eq!(report.history_versions_dated, 0, "{what}");
        }

        assert_eq!(backend.get(&key).await.unwrap(), before, "{what}");
        let kept = WIDGETS
            .get_version::<u32>(backend.as_ref(), &cipher, "a", &version)
            .await;
        assert_eq!(kept.unwrap(), Some(1), "{what}");
    }
}

#[tokio::test]
async fn a_time_that_cannot_be_read_and_has_no_version_is_reported_until_it_is_removed_by_hand() {
    for what in UNREADABLE {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let version = overwritten(backend.as_ref(), &cipher).await;
        let key = time_key(&version);
        overwrite(backend.as_ref(), &key, unreadable(what, &cipher, &key)).await;
        let before = backend.get(&key).await.unwrap();
        remove(backend.as_ref(), &value_key(&version)).await;

        for _ in 0..2 {
            let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;
            assert_eq!(unreadable_times(&report), reported_as(what), "{what}");
        }
        assert_eq!(backend.get(&key).await.unwrap(), before, "{what}");

        let had_value = WIDGETS.forget_history_version(backend.as_ref(), "a", &version).await;
        assert!(!had_value.unwrap(), "{what}");
        let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;
        assert_eq!(report, GcReport::default(), "{what}");
    }
}

#[tokio::test]
async fn a_time_that_cannot_be_read_is_an_unknown_one() {
    for what in UNREADABLE {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let version = overwritten(backend.as_ref(), &cipher).await;
        let key = time_key(&version);
        overwrite(backend.as_ref(), &key, unreadable(what, &cipher, &key)).await;
        let before = backend.get(&key).await.unwrap();

        let time = WIDGETS
            .version_timestamp(backend.as_ref(), &cipher, "a", &version)
            .await;

        assert_eq!(time.unwrap(), None, "{what}");
        assert_eq!(backend.get(&key).await.unwrap(), before, "{what}");
    }
}

/// A store that doesn't answer says nothing of the time.
#[tokio::test]
async fn a_time_the_store_does_not_answer_for_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let version = overwritten(backend.as_ref(), &cipher).await;
    backend.next(Op::Get, &time_key(&version), Fault::Fail);
    let time = WIDGETS
        .version_timestamp(backend.as_ref(), &cipher, "a", &version)
        .await;
    assert!(time.is_err());
}

/// Unlike when the store only fails to remove it: here nothing tells what is left.
#[tokio::test]
async fn a_time_without_a_version_the_store_does_not_answer_for_fails_the_sweep_at_its_end() {
    for asked in [time_key, value_key] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let version = overwritten(backend.as_ref(), &cipher).await;
        remove(backend.as_ref(), &value_key(&version)).await;
        overwritten_after_a(backend.as_ref(), &cipher).await;
        tick().await;

        let asked = asked(&version);
        backend.next(Op::Get, &asked, Fault::Fail);
        let config = GcConfig::default().with_history_max_age(Some(Duration::ZERO));
        let swept = sweep(backend.as_ref(), &cipher, &WIDGETS, &config).await;

        assert!(
            !backend.has_faults(),
            "{asked}: the sweep never got to the injected fault"
        );
        let error = swept.expect_err("the report would say that it is complete");
        assert!(format!("{error:#}").contains("injected"), "{error:#}");
        assert!(exists(backend.as_ref(), &time_key(&version)).await, "{asked}");
        let versions_of_b = WIDGETS.list_versions(backend.as_ref(), "b").await.unwrap();
        assert!(versions_of_b.is_empty(), "{asked}: the sweep stopped halfway");
        let next = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;
        assert!(next.is_complete(), "{asked}: {next:?}");
        assert!(!exists(backend.as_ref(), &time_key(&version)).await, "{asked}");
    }
}

/// The version a snapshot wants has its own time, and an older one a bad one.
#[tokio::test]
async fn a_snapshot_reads_past_a_damaged_time_but_not_past_a_newer_one() {
    for what in UNREADABLE {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let version = overwritten(backend.as_ref(), &cipher).await;
        let key = time_key(&version);
        overwrite(backend.as_ref(), &key, unreadable(what, &cipher, &key)).await;
        let before = backend.get(&key).await.unwrap();
        tick().await;
        let snapshot = ReadSnapshot::open(backend.as_ref(), &cipher, HOUR).await.unwrap();
        tick().await;
        assert_eq!(put(backend.as_ref(), &cipher, 3).await.unwrap(), Cas::Ok);

        let read = snapshot.get::<u32>(backend.as_ref(), &cipher, &WIDGETS, "a").await;

        if what == "newer format" {
            let error = read.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
            assert!(format!("{error:#}").contains("newer version of s3db"), "{error:#}");
        } else {
            assert_eq!(read.unwrap(), Some(2), "{what}");
        }
        assert_eq!(backend.get(&key).await.unwrap(), before, "{what}");
    }
}

/// Replacing the live value moves up the time an earlier attempt left.
#[tokio::test]
async fn a_newer_time_of_the_live_version_is_not_written_over() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    assert_eq!(put(backend.as_ref(), &cipher, 1).await.unwrap(), Cas::Ok);
    let version = live_etag(backend.as_ref()).await.unwrap();
    backend.next(Op::Put, ENTRY, Fault::Fail);
    assert!(put(backend.as_ref(), &cipher, 2).await.is_err());
    let key = time_key(&version);
    overwrite(backend.as_ref(), &key, unreadable("newer format", &cipher, &key)).await;
    let before = backend.get(&key).await.unwrap();

    let error = put(backend.as_ref(), &cipher, 2).await.unwrap_err();

    assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
    assert_eq!(backend.get(&key).await.unwrap(), before);
    assert_eq!(live_etag(backend.as_ref()).await, Some(version));
}
