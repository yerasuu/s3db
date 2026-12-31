//! What the application writes and deletes while a restore runs, or before an interrupted one is run
//! again, isn't lost.

use anyhow::{Result, bail};
use futures::future::BoxFuture;
use s3db::backup::{
    BackupOptions, BlobSource, Destination, OnExisting, RestoreOptions, RestoreReport, Source, backup_blobs,
    backup_collection, restore_blobs, restore_collection,
};
use s3db::ttl::{expiry_of, set_expiry};
use s3db::{
    Backend, Blob, Cas, Cipher, CipherAlgorithm, Collection, DeleteOutcome, LocalBackend, LocalEngine, LocalParams,
    PurgeState, RestorePhase, put_json,
};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const DOCS: Collection = Collection::new("docs");
const FILES: Blob = Blob::new("files");
const ID: &str = "daily";

type Step = Box<dyn FnOnce(Arc<LocalBackend>) -> BoxFuture<'static, Result<()>> + Send>;

/// A store where something happens right before a write or a conditional delete of one key, once. If that fails,
/// so does the request.
struct Interrupted {
    inner: Arc<LocalBackend>,
    before: Mutex<Vec<(String, Step)>>,
}

impl std::fmt::Debug for Interrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Interrupted")
    }
}

impl Interrupted {
    fn new(root: &Path) -> Self {
        let inner = Arc::new(local(root));
        let before = Mutex::default();
        Interrupted { inner, before }
    }

    /// The first key that starts with `key`.
    fn before<F>(&self, key: &str, step: impl FnOnce(Arc<LocalBackend>) -> F + Send + 'static)
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let step: Step = Box::new(move |store| Box::pin(step(store)));
        self.before.lock().unwrap().push((key.to_string(), step));
    }

    fn die_before(&self, key: &str) {
        self.before(key, |_| async { bail!("the process died") });
    }

    async fn reach(&self, key: &str) -> Result<()> {
        let step = {
            let mut before = self.before.lock().unwrap();
            let at = before.iter().position(|(at, _)| key.starts_with(at));
            at.map(|at| before.remove(at).1)
        };
        match step {
            Some(step) => step(self.inner.clone()).await,
            None => Ok(()),
        }
    }
}

#[async_trait::async_trait]
impl Backend for Interrupted {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.reach(key).await?;
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.reach(key).await?;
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

fn local(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

async fn put(backend: &dyn Backend, docs: &Collection, name: &str, value: u32) {
    let (_, etag) = backend.get(&docs.key(name).unwrap()).await.unwrap();
    let put = docs.put(backend, &cipher(), name, &value, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

async fn get(backend: &dyn Backend, name: &str) -> Option<u32> {
    DOCS.get(backend, &cipher(), name).await.unwrap().0
}

async fn etag(backend: &dyn Backend, name: &str) -> Option<String> {
    backend.get(&DOCS.key(name).unwrap()).await.unwrap().1
}

/// Every archived value of `name`.
async fn archived(backend: &dyn Backend, name: &str) -> Vec<u32> {
    let mut values = Vec::new();
    for version in DOCS.list_versions(backend, name).await.unwrap() {
        let value = DOCS.get_version(backend, &cipher(), name, &version).await.unwrap();
        values.push(value.unwrap());
    }
    values.sort_unstable();
    values
}

async fn back_up(store: &dyn Backend) {
    let cipher = cipher();
    let (from, to) = (Source::new(store, &cipher), Destination::new(store, &cipher));
    backup_collection(from, to, &DOCS, ID, BackupOptions::default())
        .await
        .unwrap();
}

/// A backup of `names`, each with the value 1.
async fn backup_of(root: &Path, names: &[&str]) -> LocalBackend {
    let store = local(root);
    for name in names {
        put(&store, &DOCS, name, 1).await;
    }
    back_up(&store).await;
    store
}

async fn restore(from: &dyn Backend, to: &dyn Backend, docs: &Collection, mode: OnExisting) -> Result<RestoreReport> {
    let cipher = cipher();
    let (from, to) = (Source::new(from, &cipher), Destination::new(to, &cipher));
    restore_collection(from, to, docs, ID, RestoreOptions::default().on_existing(mode)).await
}

/// What the report says of `kept`, `left_deleted` and `replaced_unarchived`.
#[track_caller]
fn assert_left(report: &RestoreReport, [kept, left_deleted, replaced]: [&[&str]; 3]) {
    assert_eq!(report.kept.kept(), kept);
    assert_eq!(report.left_deleted.kept(), left_deleted);
    assert_eq!(report.replaced_unarchived.kept(), replaced);
}

/// With `a` and `b` restored, `a` is changed and `b` deleted before the restore is run again, with the options that
/// it began with or with others.
#[tokio::test]
async fn an_interrupted_restore_keeps_what_was_done_since() {
    use OnExisting::{Overwrite, Refuse};
    let dir = tempfile::tempdir().unwrap();
    let backup = backup_of(&dir.path().join("backup"), &["a", "b", "c"]).await;
    for (case, began, goes_on) in [
        (0, Refuse, Refuse),
        (1, Refuse, Overwrite),
        (2, Overwrite, Overwrite),
        (3, Overwrite, Refuse),
    ] {
        let live = Interrupted::new(&dir.path().join(format!("live-{case}")));
        live.die_before("docs/c.json");
        restore(&backup, &live, &DOCS, began).await.unwrap_err();
        put(&live, &DOCS, "a", 2).await;
        DOCS.delete(&live, &cipher(), "b").await.unwrap();

        let report = restore(&backup, &live, &DOCS, goes_on).await.unwrap();
        assert_eq!((get(&live, "b").await, get(&live, "c").await), (None, Some(1)));
        if began == Refuse {
            assert_eq!(get(&live, "a").await, Some(2), "case {case}");
            assert_left(&report, [&["a"], &["b"], &[]]);
        } else {
            assert_eq!(get(&live, "a").await, Some(1), "case {case}");
            assert_eq!(archived(&live, "a").await, [1, 2], "case {case}");
            assert_left(&report, [&[], &["b"], &[]]);
        }
        DOCS.restore::<u32>(&live, &cipher(), "b").await.unwrap();
        assert_eq!(get(&live, "b").await, Some(1), "case {case}");
    }
}

/// The options decide, since a cursor of 0.8 doesn't say.
#[tokio::test]
async fn a_restore_that_an_older_version_began_goes_by_the_options() {
    #[derive(serde::Serialize)]
    struct OldProgress {
        backup_id: &'static str,
        started_at_ms: u64,
        phase: RestorePhase,
        last_name: Option<&'static str>,
        last_key: Option<&'static str>,
        entities_restored: u64,
        tombstones_restored: u64,
        history_restored: u64,
        times_restored: Option<u64>,
        undated_versions: u64,
    }
    let dir = tempfile::tempdir().unwrap();
    let backup = backup_of(&dir.path().join("backup"), &["a", "b"]).await;
    let far = UNIX_EPOCH + Duration::from_secs(1 << 33);
    for (mode, value) in [(OnExisting::Refuse, 2), (OnExisting::Overwrite, 1)] {
        let live = local(&dir.path().join(format!("live-{value}")));
        let started_at = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let progress = OldProgress {
            backup_id: ID,
            started_at_ms: started_at.as_millis() as u64,
            phase: RestorePhase::Entities,
            last_name: None,
            last_key: None,
            entities_restored: 0,
            tombstones_restored: 0,
            history_restored: 0,
            times_restored: Some(0),
            undated_versions: 0,
        };
        let written = put_json(&live, "docs/.restore.json", &progress, None, &cipher()).await;
        assert_eq!(written.unwrap(), Cas::Ok);
        put(&live, &DOCS, "a", 2).await;
        put(&live, &DOCS, "b", 1).await;
        // The backup has none, and nothing says whether that release got to restore it.
        set_expiry(&live, &cipher(), &DOCS, "b", far).await.unwrap();
        restore(&backup, &live, &DOCS, mode).await.unwrap();
        assert_eq!(get(&live, "a").await, Some(value));
        assert_eq!(expiry_of(&live, &cipher(), &DOCS, "b").await.unwrap(), None);
    }
}

/// Between the first look at the entry and the write that restores it.
#[tokio::test]
async fn an_entry_created_while_the_restore_runs_is_kept_with_its_own_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let backup = local(&dir.path().join("backup"));
    put(&backup, &DOCS, "a", 1).await;
    let soon = SystemTime::now() + Duration::from_secs(3600);
    set_expiry(&backup, &cipher(), &DOCS, "a", soon).await.unwrap();
    back_up(&backup).await;

    let live = Interrupted::new(&dir.path().join("live"));
    live.before("docs/a.json", |store| async move {
        put(store.as_ref(), &DOCS, "a", 2).await;
        Ok(())
    });
    let report = restore(&backup, &live, &DOCS, OnExisting::Refuse).await.unwrap();
    assert_eq!(get(&live, "a").await, Some(2));
    let expiry = expiry_of(&live, &cipher(), &DOCS, "a").await.unwrap();
    assert_eq!(expiry, None, "it would expire by the deadline of another value");
    assert_left(&report, [&["a"], &[], &[]]);
}

#[tokio::test]
async fn every_value_that_a_restore_replaces_is_archived() {
    let dir = tempfile::tempdir().unwrap();
    let backup = backup_of(&dir.path().join("backup"), &["a", "same"]).await;
    let live = Interrupted::new(&dir.path().join("live"));
    put(&live, &DOCS, "a", 2).await;
    put(&live, &DOCS, "same", 1).await;
    let same = etag(&live, "same").await;
    live.before("docs/a.json", |store| async move {
        put(store.as_ref(), &DOCS, "a", 3).await;
        Ok(())
    });
    let report = restore(&backup, &live, &DOCS, OnExisting::Overwrite).await.unwrap();
    assert_eq!(get(&live, "a").await, Some(1));
    assert_eq!(archived(&live, "a").await, [2, 3]);
    assert_eq!(etag(&live, "same").await, same, "nothing to write");
    assert!(archived(&live, "same").await.is_empty());
    assert_left(&report, [&[], &[], &[]]);
}

/// As left by a delete that never landed, by somebody with another key.
#[tokio::test]
async fn a_replaced_value_goes_next_to_an_archive_that_does_not_open() {
    let dir = tempfile::tempdir().unwrap();
    let backup = backup_of(&dir.path().join("backup"), &["a"]).await;
    let live = local(&dir.path().join("live"));
    put(&live, &DOCS, "a", 2).await;
    let version = etag(&live, "a").await.unwrap();
    let key = format!("docs/.history/a/{version}.json");
    assert_eq!(live.put_cas(&key, b"damaged".to_vec(), None).await.unwrap(), Cas::Ok);
    let report = restore(&backup, &live, &DOCS, OnExisting::Overwrite).await.unwrap();
    assert_eq!(get(&live, "a").await, Some(1));
    let beside = format!("{version}.2");
    let replaced = DOCS.get_version::<u32>(&live, &cipher(), "a", &beside).await;
    assert_eq!(replaced.unwrap(), Some(2));
    let archived_at = DOCS.version_timestamp(&live, &cipher(), "a", &beside).await;
    assert!(archived_at.unwrap().is_some());
    assert_left(&report, [&[], &[], &[]]);
}

#[tokio::test]
async fn a_restore_says_what_it_replaced_without_a_copy() {
    const PLAIN: Collection = DOCS.without_history();
    let dir = tempfile::tempdir().unwrap();
    let backup = backup_of(&dir.path().join("backup"), &["a", "same"]).await;
    let live = local(&dir.path().join("live"));
    put(&live, &PLAIN, "a", 2).await;
    put(&live, &PLAIN, "same", 1).await;
    let report = restore(&backup, &live, &PLAIN, OnExisting::Overwrite).await.unwrap();
    assert_eq!(get(&live, "a").await, Some(1));
    assert_left(&report, [&[], &[], &["a"]]);

    // Restoring is how an entry that doesn't open is repaired.
    let damaged = local(&dir.path().join("damaged"));
    let key = DOCS.key("a").unwrap();
    assert_eq!(damaged.put_cas(&key, b"damaged".to_vec(), None).await.unwrap(), Cas::Ok);
    let report = restore(&backup, &damaged, &DOCS, OnExisting::Overwrite).await.unwrap();
    assert_eq!(get(&damaged, "a").await, Some(1));
    assert_left(&report, [&[], &[], &["a"]]);
}

/// One owed from before the restore would take the entry away after it, with the same etag. One asked for since is
/// the application's.
#[tokio::test]
async fn a_delete_that_is_owed_goes_on_only_if_it_is_later_than_the_restore() {
    let dir = tempfile::tempdir().unwrap();
    let backup = backup_of(&dir.path().join("backup"), &["a", "b"]).await;
    let live = Interrupted::new(&dir.path().join("live"));
    put(&live, &DOCS, "a", 1).await;
    live.die_before("docs/a.json");
    DOCS.delete(&live, &cipher(), "a").await.unwrap_err();
    // The times that tell them apart are in milliseconds.
    tokio::time::sleep(Duration::from_millis(5)).await;

    live.die_before("docs/b.json");
    restore(&backup, &live, &DOCS, OnExisting::Overwrite).await.unwrap_err();
    assert!(DOCS.list_tombstones(&live, &cipher()).await.unwrap().is_empty());
    // Nothing is owed any more.
    assert!(!DOCS.retry_pending_purge(&live, &cipher(), "a").await.unwrap());
    assert_eq!(get(&live, "a").await, Some(1));

    live.die_before("docs/a.json");
    DOCS.delete(&live, &cipher(), "a").await.unwrap_err();
    let report = restore(&backup, &live, &DOCS, OnExisting::Overwrite).await.unwrap();
    let (name, tombstone) = DOCS.list_tombstones(&live, &cipher()).await.unwrap().remove(0);
    assert_eq!((name.as_str(), tombstone.purge_state), ("a", PurgeState::Pending));
    assert_left(&report, [&[], &["a"], &[]]);
    assert!(DOCS.retry_pending_purge(&live, &cipher(), "a").await.unwrap());
    assert_eq!(get(&live, "a").await, None);
}

#[tokio::test]
async fn a_deadline_set_on_a_restored_entry_stays() {
    let dir = tempfile::tempdir().unwrap();
    let backup = backup_of(&dir.path().join("backup"), &["a", "b"]).await;
    let live = Interrupted::new(&dir.path().join("live"));
    live.die_before("docs/b.json");
    restore(&backup, &live, &DOCS, OnExisting::Refuse).await.unwrap_err();
    let far = UNIX_EPOCH + Duration::from_secs(1 << 33);
    set_expiry(&live, &cipher(), &DOCS, "a", far).await.unwrap();
    restore(&backup, &live, &DOCS, OnExisting::Refuse).await.unwrap();
    assert_eq!(expiry_of(&live, &cipher(), &DOCS, "a").await.unwrap(), Some(far));
}

/// The backup has `gone` deleted with the value 1. It was created and deleted again since the restore began.
#[tokio::test]
async fn the_tombstone_of_a_later_delete_is_not_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let backup = local(&dir.path().join("backup"));
    put(&backup, &DOCS, "gone", 1).await;
    DOCS.delete(&backup, &cipher(), "gone").await.unwrap();
    back_up(&backup).await;

    let live = Interrupted::new(&dir.path().join("live"));
    live.die_before("docs/.deleted/");
    restore(&backup, &live, &DOCS, OnExisting::Refuse).await.unwrap_err();
    put(&live, &DOCS, "gone", 2).await;
    DOCS.delete(&live, &cipher(), "gone").await.unwrap();
    restore(&backup, &live, &DOCS, OnExisting::Refuse).await.unwrap();
    DOCS.restore::<u32>(&live, &cipher(), "gone").await.unwrap();
    assert_eq!(get(&live, "gone").await, Some(2));
    assert_eq!(archived(&live, "gone").await, [1, 2]);
}

/// Over two runs, and with names that don't all fit in the record of an unfinished restore.
#[tokio::test]
async fn the_report_counts_what_an_earlier_run_replaced() {
    const PLAIN: Collection = DOCS.without_history();
    let dir = tempfile::tempdir().unwrap();
    let names: Vec<String> = (0..290)
        .map(|n| format!("{n:03}{}/{}", "x".repeat(230), "y".repeat(230)))
        .collect();
    let backup = backup_of(
        &dir.path().join("backup"),
        &names.iter().map(String::as_str).collect::<Vec<_>>(),
    )
    .await;
    let live = Interrupted::new(&dir.path().join("live"));
    for name in &names {
        put(&live, &PLAIN, name, 2).await;
    }
    live.die_before(&DOCS.key(&names[200]).unwrap());
    restore(&backup, &live, &PLAIN, OnExisting::Overwrite)
        .await
        .unwrap_err();
    let report = restore(&backup, &live, &PLAIN, OnExisting::Overwrite).await.unwrap();
    assert_eq!(report.replaced_unarchived.total(), 290);
    assert!(report.replaced_unarchived.omitted() > 0);
    assert_eq!(report.replaced_unarchived.kept()[0], names[0]);
    assert_eq!(get(&live, &names[289]).await, Some(1));
}

#[tokio::test]
async fn blobs_written_while_they_are_restored_are_kept_or_reported() {
    let dir = tempfile::tempdir().unwrap();
    let cipher = Arc::new(cipher());
    let backup: Arc<dyn Backend> = Arc::new(local(&dir.path().join("backup")));
    for name in ["a", "b"] {
        let put = FILES.put(backup.as_ref(), &cipher, name, b"backed up", None).await;
        assert_eq!(put.unwrap(), Cas::Ok);
    }
    let to = Destination::new(backup.as_ref(), &cipher);
    backup_blobs(BlobSource::new(&backup, &cipher), to, &FILES, ID)
        .await
        .unwrap();
    let restore = async |live: &dyn Backend, mode| {
        let options = RestoreOptions::default().on_existing(mode);
        let to = Destination::new(live, &cipher);
        restore_blobs(BlobSource::new(&backup, &cipher), to, &FILES, ID, options)
            .await
            .unwrap()
    };
    let contents = async |live: &Interrupted, name| {
        let live: Arc<dyn Backend> = live.inner.clone();
        FILES.get(&live, &cipher, name).await.unwrap()
    };

    for theirs in [b"another".as_slice(), b"backed up"] {
        let live = Interrupted::new(&dir.path().join(format!("live-{}", theirs.len())));
        live.before("files/a.json", move |store| async move {
            let cipher = self::cipher();
            assert_eq!(
                FILES.put(store.as_ref(), &cipher, "a", theirs, None).await.unwrap(),
                Cas::Ok
            );
            Ok(())
        });
        let report = restore(&live, OnExisting::Refuse).await;
        assert_eq!(contents(&live, "a").await.0.unwrap(), theirs);
        assert_eq!(contents(&live, "b").await.0.unwrap(), b"backed up");
        let kept: &[&str] = if theirs == b"another" { &["a"] } else { &[] };
        assert_left(&report, [kept, &[], &[]]);

        let (_, same) = contents(&live, "b").await;
        let report = restore(&live, OnExisting::Overwrite).await;
        assert_eq!(contents(&live, "a").await.0.unwrap(), b"backed up");
        assert_eq!(contents(&live, "b").await.1, same, "nothing to write");
        assert_left(&report, [&[], &[], kept]);
    }
}
