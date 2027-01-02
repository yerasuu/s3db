//! [`Step::MoveTimes`] cut off at each of its writes, and with other calls in between.
#![allow(deprecated)]

use super::LocalBackend;
use super::faulty::{Fault, Faulty, Marking, Op};
use super::history_undated::{UNREADABLE, overwrite, unreadable};
use anyhow::{Result, bail};
use s3db::backup::{
    BackupOptions, Destination, OnExisting, RestoreOptions, Source, backup_collection, restore_collection,
};
use s3db::compat::{ApplyOptions, ApplyReport, CheckOptions, Issue, Step, StepOutcome, apply, check};
use s3db::ttl::{clear_expiry, expire_due, expiry_of, set_expiry};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, DeleteOutcome, ErrorKind, ExpiryConfig, ExpiryReport,
    LocalEngine, LocalParams, get_json, list_all_keys, put_json,
};
use serde_json::{Map, Value};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Notify, oneshot};

const REPOS: Collection = Collection::new_with_suffix("repos", "/.conf/config.json");
/// Its records are at their hashed keys, since those of `a` were in the way.
const NAME: &str = "a.json/b";
const USUAL_DEADLINE: &str = "repos/.expiry-at/a.json/b.json";

fn at(seconds: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(seconds)
}

async fn set(backend: &dyn Backend, cipher: &Cipher, seconds: u64) {
    let set = set_expiry(backend, cipher, &REPOS, NAME, at(seconds)).await;
    set.unwrap();
}

async fn deadline(backend: &dyn Backend, cipher: &Cipher) -> Option<SystemTime> {
    expiry_of(backend, cipher, &REPOS, NAME).await.unwrap()
}

/// A bucket copied from the `files` engine, and when the entry was created.
async fn copied(root: &Path) -> (Arc<Faulty>, Arc<Cipher>, Option<u64>) {
    let (backend, cipher) = Faulty::new(&root.join("copy"));
    let path = root.join("live").to_string_lossy().into_owned();
    let live = LocalBackend::new(&LocalParams::new(path, LocalEngine::Files));
    for name in ["a", NAME] {
        let put = REPOS.put(&live, &cipher, name, &1, None).await;
        assert_eq!(put.unwrap(), Cas::Ok);
        set_expiry(&live, &cipher, &REPOS, name, at(5)).await.unwrap();
    }
    for key in list_all_keys(&live, "").await.unwrap() {
        let (body, _) = live.get(&key).await.unwrap();
        assert_eq!(backend.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
    }
    let created = REPOS.created_at(&live, &cipher, NAME).await.unwrap();
    assert!(created.is_some());
    (backend, cipher, created)
}

async fn move_times(backend: &dyn Backend, cipher: &Cipher) -> ApplyReport {
    let options = ApplyOptions::default().with_steps([Step::MoveTimes]);
    apply(backend, cipher, &options).await.unwrap()
}

/// Every record of the entry is at its usual key, and says what it should.
async fn assert_moved(backend: &dyn Backend, cipher: &Cipher, created: Option<u64>, expected: Option<u64>) {
    let report = check(backend, Some(cipher), &CheckOptions::default()).await.unwrap();
    assert_eq!(report.of(Issue::TimesAtHashedKeys).count(), 0, "{report:?}");
    assert_eq!(REPOS.created_at(backend, cipher, NAME).await.unwrap(), created);
    assert_eq!(deadline(backend, cipher).await, expected.map(at));
    let config = ExpiryConfig::default();
    let swept = expire_due(backend, cipher, &REPOS, at(1_000), &config).await.unwrap();
    assert!(swept.is_complete(), "{swept:?}");
    let is_there = REPOS.get::<u32>(backend, cipher, NAME).await.unwrap().0.is_some();
    assert_eq!(is_there, expected.is_none());
}

/// A process that dies at its write number `after`: that one lands or not, and none
/// after it does.
#[derive(Debug)]
struct Dying {
    inner: Arc<dyn Backend>,
    left: AtomicUsize,
    lands: bool,
}

impl Dying {
    fn new(inner: Arc<dyn Backend>, after: usize, lands: bool) -> Self {
        let left = AtomicUsize::new(after);
        Dying { inner, left, lands }
    }

    fn is_dead(&self) -> bool {
        self.left.load(Ordering::SeqCst) == 0
    }

    async fn write<T>(&self, write: impl Future<Output = Result<T>>) -> Result<T> {
        if self.is_dead() {
            bail!("injected: it is dead");
        }
        if self.left.fetch_sub(1, Ordering::SeqCst) > 1 {
            return write.await;
        }
        if self.lands {
            write.await?;
        }
        bail!("injected: it died here")
    }
}

#[async_trait::async_trait]
impl Backend for Dying {
    // As a decorator has to: the provided body would write objects of its own to find out,
    // which these tests would count as writes of the operation.
    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.write(self.inner.put_cas(key, body, expected_etag)).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.write(self.inner.delete(key)).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        // Not a write where the store doesn't have it.
        match self
            .inner
            .delete_cas(&format!("{key}.no-such-key"), expected_etag)
            .await
        {
            Ok(_) => self.write(self.inner.delete_cas(key, expected_etag)).await,
            unsupported => unsupported,
        }
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.write(self.inner.delete_many(keys)).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Meanwhile {
    Nothing,
    /// Cancelled, and once more, which finds that it is.
    Cancelled,
    Renewed,
    RenewedAndCancelled,
}

/// The bucket through another process, on a store that has conditional deletes or not.
fn on_store(faulty: &Faulty, is_conditional: bool) -> Arc<dyn Backend> {
    let sibling = faulty.sibling();
    if is_conditional {
        sibling
    } else {
        Arc::new(Marking::new(&sibling, "/.by-hash/"))
    }
}

/// Returns whether it got to its end without dying.
async fn dies_and_is_run_again(
    (bucket, cipher, created): (&Path, &Cipher, Option<u64>),
    is_conditional: bool,
    lands: bool,
    meanwhile: Meanwhile,
    after: usize,
) -> bool {
    use Meanwhile::{Cancelled, Nothing, Renewed, RenewedAndCancelled};
    let case = format!("conditional: {is_conditional}, lands: {lands}, {meanwhile:?}, write {after}");
    let dir = tempfile::tempdir().unwrap();
    for file in std::fs::read_dir(bucket).unwrap() {
        let file = file.unwrap();
        std::fs::copy(file.path(), dir.path().join(file.file_name())).unwrap();
    }
    let faulty = Faulty::open(dir.path());
    let store = on_store(&faulty, is_conditional);
    let store = store.as_ref();
    let dying = Dying::new(on_store(&faulty, is_conditional), after, lands);
    let report = move_times(&dying, cipher).await;
    if !dying.is_dead() {
        assert!(report.is_complete(), "{case}: {report:?}");
        return true;
    }
    assert_eq!(deadline(store, cipher).await, Some(at(5)), "{case}");
    assert_eq!(REPOS.created_at(store, cipher, NAME).await.unwrap(), created, "{case}");

    if [Renewed, RenewedAndCancelled].contains(&meanwhile) {
        set(store, cipher, 6).await;
    }
    if [Cancelled, RenewedAndCancelled].contains(&meanwhile) {
        for _ in 0..2 {
            clear_expiry(store, cipher, &REPOS, NAME).await.unwrap();
            assert_eq!(deadline(store, cipher).await, None, "{case}");
        }
    }
    let resumed = move_times(store, cipher).await;

    assert!(resumed.is_complete(), "{case}: {resumed:?}");
    let expected = match meanwhile {
        Nothing => Some(5),
        Renewed => Some(6),
        Cancelled | RenewedAndCancelled => None,
    };
    // Sweeps, which there only delete an entry on a store that can do it conditionally.
    assert_moved(faulty.as_ref(), cipher, created, expected).await;
    false
}

#[tokio::test]
async fn a_move_that_died_anywhere_is_finished_by_running_it_again() {
    use Meanwhile::{Cancelled, Nothing, Renewed, RenewedAndCancelled};
    let dir = tempfile::tempdir().unwrap();
    let (_, cipher, created) = copied(dir.path()).await;
    let bucket = &dir.path().join("copy");
    let cipher = cipher.as_ref();
    let mut runs = Vec::new();
    for is_conditional in [true, false] {
        for lands in [true, false] {
            for meanwhile in [Nothing, Cancelled, Renewed, RenewedAndCancelled] {
                runs.push(async move {
                    let mut after = 1;
                    while !dies_and_is_run_again((bucket, cipher, created), is_conditional, lands, meanwhile, after)
                        .await
                    {
                        after += 1;
                    }
                    assert!(after > 5, "it has more writes than that");
                });
            }
        }
    }
    futures::future::join_all(runs).await;
}

/// By a call that found it where it was, right before the copy is there.
#[tokio::test]
async fn a_deadline_changed_while_it_is_copied_stays_changed() {
    for expected in [Some(6), None] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, created) = copied(dir.path()).await;
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let change = async move {
            match expected {
                Some(seconds) => set(other.as_ref(), &other_cipher, seconds).await,
                None => clear_expiry(other.as_ref(), &other_cipher, &REPOS, NAME).await.unwrap(),
            }
        };
        backend.next(Op::Put, USUAL_DEADLINE, Fault::After(Box::pin(change)));

        let moved = move_times(backend.as_ref(), &cipher).await;

        assert!(moved.is_complete(), "{moved:?}");
        assert!(!backend.has_faults());
        assert_moved(backend.as_ref(), &cipher, created, expected).await;
    }
}

/// By a call that found it where it was, and the run dies once its copy of the old one is
/// there. That copy may even have a due marker, made after the call dropped the first one.
#[tokio::test]
async fn a_copy_of_a_deadline_changed_before_a_run_died_expires_nothing() {
    for expected in [Some(2_000), None] {
        for has_marker in [true, false] {
            for is_run_again in [true, false] {
                let case = format!("{expected:?}, marker: {has_marker}, run again: {is_run_again}");
                let dir = tempfile::tempdir().unwrap();
                let (backend, cipher, _) = copied(dir.path()).await;
                let (other, other_cipher) = (backend.sibling(), cipher.clone());
                let change = async move {
                    match expected {
                        Some(seconds) => set(other.as_ref(), &other_cipher, seconds).await,
                        None => clear_expiry(other.as_ref(), &other_cipher, &REPOS, NAME).await.unwrap(),
                    }
                };
                let dying = if has_marker {
                    // The marker is looked for before it is copied, and made if it is gone.
                    backend.next(Op::Get, "repos/.expiry/*", Fault::After(Box::pin(change)));
                    2
                } else {
                    backend.next(Op::Put, USUAL_DEADLINE, Fault::After(Box::pin(change)));
                    1
                };
                // The times of creation are moved first, in two writes.
                let dying = Dying::new(backend.clone(), 2 + dying, true);
                let options = ApplyOptions::default().with_steps([Step::MoveTimes]);
                let died = apply(&dying, &cipher, &options).await;
                assert!(dying.is_dead() && !backend.has_faults(), "{case}: {died:?}");
                let usual = backend.get(USUAL_DEADLINE).await.unwrap();
                assert!(usual.1.is_some(), "{case}: it died before the copy");

                assert_eq!(deadline(backend.as_ref(), &cipher).await, expected.map(at), "{case}");
                if is_run_again {
                    assert!(move_times(backend.as_ref(), &cipher).await.is_complete(), "{case}");
                }
                for _ in 0..2 {
                    let config = ExpiryConfig::default();
                    let swept = expire_due(backend.as_ref(), &cipher, &REPOS, at(1_000), &config).await;
                    assert!(swept.unwrap().is_complete(), "{case}");
                    let (entry, _) = REPOS.get::<u32>(backend.as_ref(), &cipher, NAME).await.unwrap();
                    assert!(entry.is_some(), "{case}: deleted");
                    assert_eq!(deadline(backend.as_ref(), &cipher).await, expected.map(at), "{case}");
                }
            }
        }
    }
}

/// Runs the move until it dies right after its copy of the deadline is there, which `change`
/// got in before.
async fn die_after_copying(backend: &Arc<Faulty>, cipher: &Cipher, change: impl Future<Output = ()> + Send + 'static) {
    backend.next(Op::Put, USUAL_DEADLINE, Fault::After(Box::pin(change)));
    // The time of creation is moved first, in two writes.
    let dying = Dying::new(backend.clone(), 3, true);
    let options = ApplyOptions::default().with_steps([Step::MoveTimes]);
    let died = apply(&dying, cipher, &options).await;
    assert!(dying.is_dead() && !backend.has_faults(), "{died:?}");
    let usual = backend.get(USUAL_DEADLINE).await.unwrap();
    assert!(usual.1.is_some(), "it died before the copy");
}

// One that has passed isn't restored.
const BACKED_UP: u64 = 8_000_000_000;

/// Deletes the entry with [`BACKED_UP`] as its deadline, and returns a backup of that.
async fn back_up_deleted(backend: &dyn Backend, cipher: &Cipher, root: &Path) -> Arc<Faulty> {
    set(backend, cipher, BACKED_UP).await;
    REPOS.delete(backend, cipher, NAME).await.unwrap();
    back_up(backend, cipher, root).await
}

async fn back_up(backend: &dyn Backend, cipher: &Cipher, root: &Path) -> Arc<Faulty> {
    let (stored, _) = Faulty::new(&root.join("backup"));
    let (from, to) = (Source::new(backend, cipher), Destination::new(stored.as_ref(), cipher));
    let backed_up = backup_collection(from, to, &REPOS, "daily", BackupOptions::default()).await;
    backed_up.unwrap();
    stored
}

async fn restore(stored: &dyn Backend, backend: &dyn Backend, cipher: &Cipher) {
    let (from, to) = (Source::new(stored, cipher), Destination::new(backend, cipher));
    let options = RestoreOptions::default().on_existing(OnExisting::Overwrite);
    let restored = restore_collection(from, to, &REPOS, "daily", options).await;
    restored.unwrap();
}

/// A copy that doesn't count is no deadline of the destination's, which a restore would keep.
#[tokio::test]
async fn a_restore_gives_a_deleted_entry_its_deadline_over_a_copy_that_does_not_count() {
    for (changed, expected) in [(None, BACKED_UP), (Some(BACKED_UP + 5), BACKED_UP + 5)] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, _) = copied(dir.path()).await;
        let stored = back_up_deleted(backend.as_ref(), &cipher, dir.path()).await;
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let change = async move {
            match changed {
                Some(seconds) => set(other.as_ref(), &other_cipher, seconds).await,
                None => clear_expiry(other.as_ref(), &other_cipher, &REPOS, NAME).await.unwrap(),
            }
        };
        die_after_copying(&backend, &cipher, change).await;
        assert_eq!(deadline(backend.as_ref(), &cipher).await, changed.map(at));

        restore(stored.as_ref(), backend.as_ref(), &cipher).await;

        let (entry, _) = REPOS.get::<u32>(backend.as_ref(), &cipher, NAME).await.unwrap();
        assert!(entry.is_none(), "{changed:?}: not deleted any more");
        assert_eq!(
            deadline(backend.as_ref(), &cipher).await,
            Some(at(expected)),
            "{changed:?}"
        );
        assert!(move_times(backend.as_ref(), &cipher).await.is_complete(), "{changed:?}");
        assert_eq!(
            deadline(backend.as_ref(), &cipher).await,
            Some(at(expected)),
            "{changed:?}"
        );
    }
}

/// Whether the copy counts can't be told then, and the restore could never be finished.
#[tokio::test]
async fn a_restore_leaves_a_copy_whose_original_cannot_be_read() {
    for what in UNREADABLE {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, _) = copied(dir.path()).await;
        let stored = back_up_deleted(backend.as_ref(), &cipher, dir.path()).await;
        die_after_copying(&backend, &cipher, async {}).await;
        let hashed = list_all_keys(backend.as_ref(), "repos/.expiry-at/.by-hash/")
            .await
            .unwrap();
        let [hashed] = hashed.try_into().unwrap();
        overwrite(backend.as_ref(), &hashed, unreadable(what, &cipher, &hashed)).await;
        let before = backend.get(USUAL_DEADLINE).await.unwrap();

        restore(stored.as_ref(), backend.as_ref(), &cipher).await;

        assert_eq!(backend.get(USUAL_DEADLINE).await.unwrap(), before, "{what}");
    }
}

/// The copy says that there is none, and the original has been given one since.
#[tokio::test]
async fn a_deadline_set_while_a_cancelled_one_was_copied_can_be_cancelled() {
    for is_run_again in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, _) = copied(dir.path()).await;
        // One with a fence is never deleted, only written over.
        rewrite(backend.as_ref(), &cipher, |record| {
            record.insert("fenced".into(), true.into());
        })
        .await;
        clear_expiry(backend.as_ref(), &cipher, &REPOS, NAME).await.unwrap();
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let change = async move { set(other.as_ref(), &other_cipher, 500).await };
        die_after_copying(&backend, &cipher, change).await;
        assert_eq!(deadline(backend.as_ref(), &cipher).await, Some(at(500)));

        clear_expiry(backend.as_ref(), &cipher, &REPOS, NAME).await.unwrap();

        assert_eq!(deadline(backend.as_ref(), &cipher).await, None, "{is_run_again}");
        if is_run_again {
            assert!(move_times(backend.as_ref(), &cipher).await.is_complete());
        }
        let config = ExpiryConfig::default();
        let swept = expire_due(backend.as_ref(), &cipher, &REPOS, at(1_000), &config).await;
        assert!(swept.unwrap().is_complete(), "{is_run_again}");
        let (entry, _) = REPOS.get::<u32>(backend.as_ref(), &cipher, NAME).await.unwrap();
        assert!(entry.is_some(), "{is_run_again}: deleted");
        assert_eq!(deadline(backend.as_ref(), &cipher).await, None, "{is_run_again}");
    }
}

const HASHED_DEADLINE: &str = "repos/.expiry-at/.by-hash/*";

/// Gives the entry a deadline or cancels the one it has.
async fn change(backend: &dyn Backend, cipher: &Cipher, to: Option<u64>) -> Result<()> {
    match to {
        Some(seconds) => set_expiry(backend, cipher, &REPOS, NAME, at(seconds)).await,
        None => clear_expiry(backend, cipher, &REPOS, NAME).await,
    }
}

/// That of `a`, at 5, is not due then.
async fn sweep_at_4(backend: &dyn Backend, cipher: &Cipher) -> ExpiryReport {
    let config = ExpiryConfig::default().with_soft(false);
    expire_due(backend, cipher, &REPOS, at(4), &config).await.unwrap()
}

async fn is_there(backend: &dyn Backend) -> bool {
    backend.get(&REPOS.key(NAME).unwrap()).await.unwrap().1.is_some()
}

/// The copy says that a sweep is deleting the entry, and that sweep has given up since.
#[tokio::test]
async fn a_copy_of_a_claim_given_back_does_not_keep_the_deadline_from_changing() {
    for to in [Some(2_000), None] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, _) = copied(dir.path()).await;
        set(backend.as_ref(), &cipher, 4).await;
        // A soft expiry gives back the claim on an entry that it can't archive.
        overwrite(backend.as_ref(), &REPOS.key(NAME).unwrap(), b"damaged".to_vec()).await;
        let (same, other, other_cipher) = (backend.clone(), backend.sibling(), cipher.clone());
        let claimed = async move {
            let copy = async move { die_after_copying(&other, &other_cipher, async {}).await };
            same.next(Op::Put, HASHED_DEADLINE, Fault::After(Box::pin(copy)));
        };
        backend.next(Op::Put, HASHED_DEADLINE, Fault::After(Box::pin(claimed)));
        let config = ExpiryConfig::default();
        let swept = expire_due(backend.as_ref(), &cipher, &REPOS, at(4), &config).await;
        assert_eq!(swept.unwrap().unarchivable, 1);
        assert!(!backend.has_faults());
        assert_eq!(deadline(backend.as_ref(), &cipher).await, Some(at(4)));

        change(backend.as_ref(), &cipher, to).await.unwrap();

        assert_eq!(deadline(backend.as_ref(), &cipher).await, to.map(at));
        assert!(sweep_at_4(backend.as_ref(), &cipher).await.is_complete());
        assert!(is_there(backend.as_ref()).await, "{to:?}: deleted");
        assert_eq!(deadline(backend.as_ref(), &cipher).await, to.map(at));
    }
}

/// The copy doesn't say so: the sweep claimed the original after it was copied.
#[tokio::test]
async fn a_deadline_does_not_change_behind_a_copy_while_a_sweep_deletes_the_entry() {
    for to in [Some(2_000), None] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, _) = copied(dir.path()).await;
        set(backend.as_ref(), &cipher, 4).await;
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let copy = async move { die_after_copying(&other, &other_cipher, async {}).await };
        backend.next(Op::Put, HASHED_DEADLINE, Fault::After(Box::pin(copy)));
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let late = async move {
            let changed = change(other.as_ref(), &other_cipher, to).await;
            let kind = changed.map_err(|error| ErrorKind::of(&error));
            assert_eq!(kind, Err(ErrorKind::Conflict), "{to:?}");
        };
        let entry = REPOS.key(NAME).unwrap();
        backend.next(Op::DeleteCas, &entry, Fault::After(Box::pin(late)));

        assert!(sweep_at_4(backend.as_ref(), &cipher).await.is_complete());

        assert!(!backend.has_faults());
        assert!(!is_there(backend.as_ref()).await);
        assert!(sweep_at_4(backend.as_ref(), &cipher).await.is_complete());
        assert_eq!(deadline(backend.as_ref(), &cipher).await, None);
        change(backend.as_ref(), &cipher, to).await.unwrap();
        assert_eq!(deadline(backend.as_ref(), &cipher).await, to.map(at));
    }
}

/// A sweep that found the original before it was copied claims nothing after the change.
#[tokio::test]
async fn a_sweep_deletes_nothing_once_a_copied_deadline_is_changed() {
    for to in [Some(2_000), None] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, _) = copied(dir.path()).await;
        set(backend.as_ref(), &cipher, 4).await;
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let copy_and_change = async move {
            die_after_copying(&other, &other_cipher, async {}).await;
            change(other.as_ref(), &other_cipher, to).await.unwrap();
        };
        backend.next(Op::Put, HASHED_DEADLINE, Fault::After(Box::pin(copy_and_change)));

        for _ in 0..2 {
            assert!(sweep_at_4(backend.as_ref(), &cipher).await.is_complete());
            assert!(is_there(backend.as_ref()).await, "{to:?}: deleted");
            assert_eq!(deadline(backend.as_ref(), &cipher).await, to.map(at));
        }
        assert!(!backend.has_faults());
    }
}

/// Those of [`UNREADABLE`] that may be written over.
const REPLACEABLE: [&str; 4] = ["damaged", "empty", "another key", "another shape"];

async fn hashed_deadline(backend: &dyn Backend) -> String {
    let hashed = list_all_keys(backend, "repos/.expiry-at/.by-hash/").await.unwrap();
    let [hashed] = hashed.try_into().unwrap();
    hashed
}

/// Stores the value the entry has again, which makes it another version.
async fn write_again(backend: &dyn Backend, cipher: &Cipher) {
    let (value, etag) = REPOS.get::<u32>(backend, cipher, NAME).await.unwrap();
    let put = REPOS.put(backend, cipher, NAME, &value.unwrap(), etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

fn kind_for(what: &str) -> ErrorKind {
    if what == "newer format" {
        ErrorKind::Config
    } else {
        ErrorKind::Corrupt
    }
}

/// The copy doesn't say that a sweep is deleting the entry, and what does can't be read.
#[tokio::test]
async fn a_deadline_does_not_change_behind_a_copy_when_the_claim_on_its_original_cannot_be_read() {
    for what in UNREADABLE {
        for to in [Some(2_000), None] {
            let case = format!("{what}, {to:?}");
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher, _) = copied(dir.path()).await;
            set(backend.as_ref(), &cipher, 4).await;
            let (other, other_cipher) = (backend.sibling(), cipher.clone());
            let copy = async move { die_after_copying(&other, &other_cipher, async {}).await };
            backend.next(Op::Put, HASHED_DEADLINE, Fault::After(Box::pin(copy)));
            let (other, other_cipher, late_case) = (backend.sibling(), cipher.clone(), case.clone());
            let late = async move {
                let hashed = hashed_deadline(other.as_ref()).await;
                overwrite(other.as_ref(), &hashed, unreadable(what, &other_cipher, &hashed)).await;
                let changed = change(other.as_ref(), &other_cipher, to).await;
                let kind = changed.map_err(|error| ErrorKind::of(&error));
                assert_eq!(
                    kind,
                    Err(kind_for(what)),
                    "{late_case}: the entry is deleted all the same"
                );
            };
            let entry = REPOS.key(NAME).unwrap();
            backend.next(Op::DeleteCas, &entry, Fault::After(Box::pin(late)));

            let _ = sweep_at_4(backend.as_ref(), &cipher).await;

            assert!(!backend.has_faults(), "{case}");
            assert!(!is_there(backend.as_ref()).await, "{case}");
            let changed = change(backend.as_ref(), &cipher, to).await;
            if what == "newer format" {
                assert_eq!(ErrorKind::of(&changed.unwrap_err()), ErrorKind::Config, "{case}");
                continue;
            }
            changed.unwrap();
            assert_eq!(deadline(backend.as_ref(), &cipher).await, to.map(at), "{case}");
            assert!(sweep_at_4(backend.as_ref(), &cipher).await.is_complete(), "{case}");
        }
    }
}

/// It may delete any version it finds while its claim stands, those written since included. Here
/// it seals with a key that whoever changes the deadline doesn't have.
#[tokio::test]
async fn a_sweep_whose_claim_cannot_be_read_does_not_go_on_to_an_entry_written_again() {
    for to in [Some(2_000), None] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, _) = copied(dir.path()).await;
        set(backend.as_ref(), &cipher, 4).await;
        let rotated = Cipher::from_key(&[9; 32], CipherAlgorithm::default());
        let sweeping = rotated.with_retired_keys([cipher.as_ref()]).unwrap();
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let copy = async move { die_after_copying(&other, &other_cipher, async {}).await };
        backend.next(Op::Put, HASHED_DEADLINE, Fault::After(Box::pin(copy)));
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let late = async move {
            let refused = change(other.as_ref(), &other_cipher, to).await.unwrap_err();
            assert_eq!(ErrorKind::of(&refused), ErrorKind::Corrupt, "{to:?}: {refused:#}");
            write_again(other.as_ref(), &other_cipher).await;
            change(other.as_ref(), &other_cipher, to).await.unwrap();
        };
        let entry = REPOS.key(NAME).unwrap();
        backend.next(Op::DeleteCas, &entry, Fault::After(Box::pin(late)));

        let _ = sweep_at_4(backend.as_ref(), &sweeping).await;

        assert!(!backend.has_faults(), "{to:?}");
        assert!(is_there(backend.as_ref()).await, "{to:?}: deleted");
        assert_eq!(deadline(backend.as_ref(), &cipher).await, to.map(at));
    }
}

/// The copy has the claim of a sweep on an earlier version of the entry. Another one has claimed
/// the present version since, for a deadline set before the copy was there.
#[tokio::test]
async fn a_copied_claim_that_is_over_does_not_hide_one_that_cannot_be_read() {
    for to in [Some(2_000), None] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, _) = copied(dir.path()).await;
        set(backend.as_ref(), &cipher, 4).await;
        let entry = REPOS.key(NAME).unwrap();
        backend.next(Op::DeleteCas, &entry, Fault::Fail);
        assert!(!sweep_at_4(backend.as_ref(), &cipher).await.is_complete());

        let sweeper = backend.sibling();
        let (is_claiming, is_copied) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let (claiming, copied) = (is_claiming.clone(), is_copied.clone());
        let wait = async move {
            claiming.notify_one();
            copied.notified().await;
        };
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let late = async move {
            let hashed = hashed_deadline(other.as_ref()).await;
            overwrite(other.as_ref(), &hashed, b"damaged".to_vec()).await;
            let changed = change(other.as_ref(), &other_cipher, to).await;
            let kind = changed.map_err(|error| ErrorKind::of(&error));
            assert_eq!(
                kind,
                Err(ErrorKind::Corrupt),
                "{to:?}: the entry is deleted all the same"
            );
        };
        sweeper.next(Op::Put, HASHED_DEADLINE, Fault::After(Box::pin(wait)));
        sweeper.next(Op::DeleteCas, &entry, Fault::After(Box::pin(late)));
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let (sweep_store, sweep_cipher) = (sweeper.clone(), cipher.clone());
        let (started, sweep) = oneshot::channel();
        let renewed = async move {
            write_again(other.as_ref(), &other_cipher).await;
            set(other.as_ref(), &other_cipher, 4).await;
            let sweep = tokio::spawn(async move { sweep_at_4(sweep_store.as_ref(), &sweep_cipher).await });
            is_claiming.notified().await;
            started.send(sweep).unwrap();
        };
        die_after_copying(&backend, &cipher, renewed).await;
        is_copied.notify_one();
        let _ = sweep.await.unwrap().await.unwrap();

        assert!(!sweeper.has_faults(), "{to:?}");
        assert!(!is_there(backend.as_ref()).await, "{to:?}");
    }
}

/// Whether a sweep has claimed the original since it was copied can't be told, and one that did
/// may still delete the version there was.
#[tokio::test]
async fn a_copy_whose_original_cannot_be_read_can_be_changed_once_the_entry_is_written_again() {
    for what in REPLACEABLE {
        for to in [Some(2_000), None] {
            let case = format!("{what}, {to:?}");
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher, _) = copied(dir.path()).await;
            die_after_copying(&backend, &cipher, async {}).await;
            let hashed = hashed_deadline(backend.as_ref()).await;
            let stored = unreadable(what, &cipher, &hashed);
            overwrite(backend.as_ref(), &hashed, stored.clone()).await;

            for _ in 0..2 {
                let error = change(backend.as_ref(), &cipher, to).await.unwrap_err();
                assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{case}: {error:#}");
                assert!(error.to_string().contains("write the entry again"), "{case}: {error}");
                assert_eq!(backend.get(&hashed).await.unwrap().0, stored, "{case}");
            }
            write_again(backend.as_ref(), &cipher).await;

            for _ in 0..2 {
                change(backend.as_ref(), &cipher, to).await.unwrap();
                assert_eq!(deadline(backend.as_ref(), &cipher).await, to.map(at), "{case}");
            }
            assert!(sweep_at_4(backend.as_ref(), &cipher).await.is_complete(), "{case}");
            assert!(is_there(backend.as_ref()).await, "{case}: deleted");
        }
    }
}

/// A refused change leaves a note on the copy, which must not count once the original can be read.
#[tokio::test]
async fn an_original_put_right_after_a_refused_change_counts_again() {
    for to in [Some(2_000), None] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, _) = copied(dir.path()).await;
        die_after_copying(&backend, &cipher, async {}).await;
        let hashed = hashed_deadline(backend.as_ref()).await;
        let (original, _) = backend.get(&hashed).await.unwrap();
        overwrite(backend.as_ref(), &hashed, b"damaged".to_vec()).await;
        change(backend.as_ref(), &cipher, to).await.unwrap_err();

        overwrite(backend.as_ref(), &hashed, original).await;

        assert_eq!(deadline(backend.as_ref(), &cipher).await, Some(at(5)));
        change(backend.as_ref(), &cipher, to).await.unwrap();
        assert_eq!(deadline(backend.as_ref(), &cipher).await, to.map(at));
    }
}

/// The version that wrote it may be sweeping, and what it means can't be told here.
#[tokio::test]
async fn a_copy_whose_original_is_of_a_newer_version_is_left_to_that_version() {
    for to in [Some(2_000), None] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, _) = copied(dir.path()).await;
        die_after_copying(&backend, &cipher, async {}).await;
        let hashed = hashed_deadline(backend.as_ref()).await;
        let stored = unreadable("newer format", &cipher, &hashed);
        overwrite(backend.as_ref(), &hashed, stored.clone()).await;
        let copy = backend.get(USUAL_DEADLINE).await.unwrap();

        for _ in 0..2 {
            let error = change(backend.as_ref(), &cipher, to).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{to:?}: {error:#}");
            assert!(error.to_string().contains("with that version"), "{to:?}: {error}");
            write_again(backend.as_ref(), &cipher).await;
        }

        assert_eq!(backend.get(USUAL_DEADLINE).await.unwrap(), copy, "{to:?}");
        assert_eq!(backend.get(&hashed).await.unwrap().0, stored, "{to:?}");
    }
}

/// Leaves what a sweep that died deleting the entry does, copied by a run that died too, with an
/// original that `what` describes. Returns the version of the entry being deleted and what is at
/// the key of the original.
async fn copied_claim(what: &str, backend: &Arc<Faulty>, cipher: &Cipher) -> (String, String, Vec<u8>) {
    set(backend.as_ref(), cipher, 4).await;
    let entry = REPOS.key(NAME).unwrap();
    backend.next(Op::DeleteCas, &entry, Fault::Fail);
    let swept = sweep_at_4(backend.as_ref(), cipher).await;
    assert_eq!(swept.failures.total(), 1, "{what}: {swept:?}");
    die_after_copying(backend, cipher, async {}).await;
    let hashed = list_all_keys(backend.as_ref(), "repos/.expiry-at/.by-hash/")
        .await
        .unwrap();
    let [hashed] = hashed.try_into().unwrap();
    let stored = unreadable(what, cipher, &hashed);
    overwrite(backend.as_ref(), &hashed, stored.clone()).await;
    let version = backend.get(&entry).await.unwrap().1.unwrap();
    (version, hashed, stored)
}

/// That sweep may still be about to delete it, and nothing stored tells any more. No sweep gets
/// past the original either, so without a hint the caller would try again for ever.
#[tokio::test]
async fn a_copied_claim_whose_original_cannot_be_read_says_how_to_change_the_deadline() {
    for what in UNREADABLE {
        for to in [Some(2_000), None] {
            let case = format!("{what}, {to:?}");
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher, _) = copied(dir.path()).await;
            let (_, hashed, stored) = copied_claim(what, &backend, &cipher).await;

            for _ in 0..2 {
                let error = change(backend.as_ref(), &cipher, to).await.unwrap_err();

                assert_eq!(ErrorKind::of(&error), kind_for(what), "{case}: {error:#}");
                let text = format!("{error:#}");
                assert!(text.contains(&hashed), "{case}: {text}");
                let hint = if what == "newer format" {
                    "with that version"
                } else {
                    "write the entry again"
                };
                assert!(text.contains(hint), "{case}: {text}");
                assert!(!sweep_at_4(backend.as_ref(), &cipher).await.is_complete(), "{case}");
            }

            assert!(is_there(backend.as_ref()).await, "{case}: deleted");
            assert_eq!(backend.get(&hashed).await.unwrap().0, stored, "{case}");
        }
    }
}

/// The delete that may still land is of the version there was.
#[tokio::test]
async fn an_entry_written_again_gets_past_a_copied_claim_whose_original_cannot_be_read() {
    for what in REPLACEABLE {
        for to in [Some(2_000), None] {
            for is_conditional in [true, false] {
                let case = format!("{what}, {to:?}, conditional: {is_conditional}");
                let dir = tempfile::tempdir().unwrap();
                let (backend, cipher, _) = copied(dir.path()).await;
                let (version, _, _) = copied_claim(what, &backend, &cipher).await;
                let store = on_store(&backend, is_conditional);
                let store = store.as_ref();
                change(store, &cipher, to).await.unwrap_err();
                let (value, etag) = REPOS.get::<u32>(store, &cipher, NAME).await.unwrap();
                let put = REPOS.put(store, &cipher, NAME, &value.unwrap(), etag.as_deref()).await;
                assert_eq!(put.unwrap(), Cas::Ok, "{case}");

                change(store, &cipher, to).await.unwrap();

                let late = backend.delete_cas(&REPOS.key(NAME).unwrap(), &version).await;
                assert_eq!(late.unwrap(), Cas::Conflict, "{case}");
                for _ in 0..2 {
                    assert_eq!(deadline(store, &cipher).await, to.map(at), "{case}");
                    let swept = sweep_at_4(store, &cipher).await;
                    assert!(swept.is_complete(), "{case}: {swept:?}");
                }
                let (kept, _) = REPOS.get::<u32>(store, &cipher, NAME).await.unwrap();
                assert_eq!(kept, value, "{case}");
            }
        }
    }
}

#[tokio::test]
async fn a_deleted_entry_gets_past_a_copied_claim_whose_original_cannot_be_read() {
    for what in REPLACEABLE {
        for to in [Some(2_000), None] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher, _) = copied(dir.path()).await;
            copied_claim(what, &backend, &cipher).await;
            REPOS.delete(backend.as_ref(), &cipher, NAME).await.unwrap();

            change(backend.as_ref(), &cipher, to).await.unwrap();

            assert_eq!(deadline(backend.as_ref(), &cipher).await, to.map(at), "{what}");
            assert!(sweep_at_4(backend.as_ref(), &cipher).await.is_complete(), "{what}");
        }
    }
}

/// The deadline goes before the entry, so a restore doesn't get past it by itself.
#[tokio::test]
async fn a_restore_over_a_copied_claim_whose_original_cannot_be_read_can_be_finished() {
    for what in REPLACEABLE {
        for backed_up in [Some(BACKED_UP), None] {
            let case = format!("{what}, {backed_up:?}");
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher, _) = copied(dir.path()).await;
            let (source, _) = Faulty::new(&dir.path().join("source"));
            let put = REPOS.put(source.as_ref(), &cipher, NAME, &2, None).await;
            assert_eq!(put.unwrap(), Cas::Ok);
            change(source.as_ref(), &cipher, backed_up).await.unwrap();
            let stored = back_up(source.as_ref(), &cipher, dir.path()).await;
            copied_claim(what, &backend, &cipher).await;
            let (from, to) = (
                Source::new(stored.as_ref(), &cipher),
                Destination::new(backend.as_ref(), &cipher),
            );
            let options = RestoreOptions::default().on_existing(OnExisting::Overwrite);
            let refused = restore_collection(from, to, &REPOS, "daily", options)
                .await
                .unwrap_err();
            assert!(
                format!("{refused:#}").contains("write the entry again"),
                "{case}: {refused:#}"
            );
            assert!(is_there(backend.as_ref()).await, "{case}: deleted");

            let (value, etag) = REPOS.get::<u32>(backend.as_ref(), &cipher, NAME).await.unwrap();
            let value = value.unwrap();
            let put = REPOS
                .put(backend.as_ref(), &cipher, NAME, &value, etag.as_deref())
                .await;
            assert_eq!(put.unwrap(), Cas::Ok, "{case}");
            restore(stored.as_ref(), backend.as_ref(), &cipher).await;

            assert_eq!(deadline(backend.as_ref(), &cipher).await, backed_up.map(at), "{case}");
            let (restored, _) = REPOS.get::<u32>(backend.as_ref(), &cipher, NAME).await.unwrap();
            assert_eq!(restored, Some(2), "{case}");
        }
    }
}

/// What the original says counts again if the record written over the copy is deleted.
#[tokio::test]
async fn a_restore_over_a_damaged_copy_does_not_bring_back_its_original() {
    for what in REPLACEABLE {
        for backed_up in [Some(BACKED_UP), None] {
            for is_run_again in [true, false] {
                let case = format!("{what}, {backed_up:?}, run again: {is_run_again}");
                let dir = tempfile::tempdir().unwrap();
                let (backend, cipher, _) = copied(dir.path()).await;
                let (source, _) = Faulty::new(&dir.path().join("source"));
                let put = REPOS.put(source.as_ref(), &cipher, NAME, &2, None).await;
                assert_eq!(put.unwrap(), Cas::Ok);
                change(source.as_ref(), &cipher, backed_up).await.unwrap();
                let stored = back_up(source.as_ref(), &cipher, dir.path()).await;
                die_after_copying(&backend, &cipher, async {}).await;
                let damaged = unreadable(what, &cipher, USUAL_DEADLINE);
                overwrite(backend.as_ref(), USUAL_DEADLINE, damaged).await;

                restore(stored.as_ref(), backend.as_ref(), &cipher).await;

                assert_eq!(deadline(backend.as_ref(), &cipher).await, backed_up.map(at), "{case}");
                clear_expiry(backend.as_ref(), &cipher, &REPOS, NAME).await.unwrap();
                assert_eq!(deadline(backend.as_ref(), &cipher).await, None, "{case}");
                if is_run_again {
                    assert!(move_times(backend.as_ref(), &cipher).await.is_complete(), "{case}");
                }
                let config = ExpiryConfig::default();
                let swept = expire_due(backend.as_ref(), &cipher, &REPOS, at(1_000), &config).await;
                assert!(swept.unwrap().is_complete(), "{case}");
                assert!(is_there(backend.as_ref()).await, "{case}: deleted");
                assert_eq!(deadline(backend.as_ref(), &cipher).await, None, "{case}");
            }
        }
    }
}

/// Another version of the entry in a backup, to be restored with that deadline.
async fn back_up_another(cipher: &Cipher, backed_up: Option<u64>, root: &Path) -> Arc<Faulty> {
    let (source, _) = Faulty::new(&root.join("source"));
    let put = REPOS.put(source.as_ref(), cipher, NAME, &2, None).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    change(source.as_ref(), cipher, backed_up).await.unwrap();
    back_up(source.as_ref(), cipher, root).await
}

/// The sweep would take the restored entry for the one that was due, written again since: it is
/// only its claim, on the original, that tells it to stop.
#[tokio::test]
async fn a_sweep_deletes_nothing_restored_over_a_damaged_copy() {
    for what in ["intact"].into_iter().chain(REPLACEABLE) {
        for backed_up in [Some(BACKED_UP), None] {
            for is_soft in [true, false] {
                let case = format!("original: {what}, {backed_up:?}, soft: {is_soft}");
                let dir = tempfile::tempdir().unwrap();
                let (backend, cipher, _) = copied(dir.path()).await;
                let stored = back_up_another(&cipher, backed_up, dir.path()).await;
                set(backend.as_ref(), &cipher, 4).await;
                // It has the keys that the restore doesn't.
                let theirs = Cipher::from_key(&[9; 32], CipherAlgorithm::default());
                let sweeping = theirs.with_retired_keys([cipher.as_ref()]).unwrap();
                let sweeping = if what == "another key" {
                    &sweeping
                } else {
                    cipher.as_ref()
                };
                let (other, other_cipher) = (backend.sibling(), cipher.clone());
                let copy = async move { die_after_copying(&other, &other_cipher, async {}).await };
                backend.next(Op::Put, HASHED_DEADLINE, Fault::After(Box::pin(copy)));
                let (other, other_cipher) = (backend.sibling(), cipher.clone());
                let restored = async move {
                    let other = other.as_ref();
                    overwrite(other, USUAL_DEADLINE, b"damaged".to_vec()).await;
                    // The claim is sealed with another key already then.
                    if !["intact", "another key"].contains(&what) {
                        let hashed = hashed_deadline(other).await;
                        overwrite(other, &hashed, unreadable(what, &other_cipher, &hashed)).await;
                    }
                    restore(stored.as_ref(), other, &other_cipher).await;
                };
                let entry = REPOS.key(NAME).unwrap();
                backend.next(Op::DeleteCas, &entry, Fault::After(Box::pin(restored)));

                let config = ExpiryConfig::default().with_soft(is_soft);
                let _ = expire_due(backend.as_ref(), sweeping, &REPOS, at(4), &config).await;

                assert!(!backend.has_faults(), "{case}");
                for _ in 0..2 {
                    let (kept, _) = REPOS.get::<u32>(backend.as_ref(), &cipher, NAME).await.unwrap();
                    assert_eq!(kept, Some(2), "{case}: deleted");
                    assert_eq!(deadline(backend.as_ref(), &cipher).await, backed_up.map(at), "{case}");
                    assert!(sweep_at_4(backend.as_ref(), &cipher).await.is_complete(), "{case}");
                }
            }
        }
    }
}

/// The original has a deadline that is due. The one that was damaged may have been a later one.
#[tokio::test]
async fn a_restore_over_a_damaged_copy_that_dies_anywhere_expires_nothing() {
    for what in ["intact"].into_iter().chain(REPLACEABLE) {
        let mut after = 1;
        loop {
            let case = format!("original: {what}, write {after}");
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher, _) = copied(dir.path()).await;
            let stored = back_up_another(&cipher, Some(BACKED_UP), dir.path()).await;
            die_after_copying(&backend, &cipher, async {}).await;
            if what != "intact" {
                let hashed = hashed_deadline(backend.as_ref()).await;
                overwrite(backend.as_ref(), &hashed, unreadable(what, &cipher, &hashed)).await;
            }
            overwrite(backend.as_ref(), USUAL_DEADLINE, b"damaged".to_vec()).await;
            let dying = Dying::new(backend.clone(), after, true);
            let (from, to) = (Source::new(stored.as_ref(), &cipher), Destination::new(&dying, &cipher));
            let options = RestoreOptions::default().on_existing(OnExisting::Overwrite);
            let restored = restore_collection(from, to, &REPOS, "daily", options).await;
            if !dying.is_dead() {
                restored.unwrap();
                break;
            }

            let config = ExpiryConfig::default().with_soft(false);
            let swept = expire_due(backend.as_ref(), &cipher, &REPOS, at(1_000), &config).await;
            // A damaged record is a failure of its own there.
            let _ = swept.unwrap();

            assert!(is_there(backend.as_ref()).await, "{case}: deleted");
            if what == "intact" {
                restore(stored.as_ref(), backend.as_ref(), &cipher).await;
                assert_eq!(deadline(backend.as_ref(), &cipher).await, Some(at(BACKED_UP)), "{case}");
            }
            after += 1;
        }
        assert!(after > 5, "{what}: it has more writes than that");
    }
}

/// The version that wrote it may be sweeping, and the restore can't stop it.
#[tokio::test]
async fn a_restore_over_a_damaged_copy_leaves_an_original_of_a_newer_version() {
    for backed_up in [Some(BACKED_UP), None] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, _) = copied(dir.path()).await;
        let stored = back_up_another(&cipher, backed_up, dir.path()).await;
        die_after_copying(&backend, &cipher, async {}).await;
        let hashed = hashed_deadline(backend.as_ref()).await;
        let newer = unreadable("newer format", &cipher, &hashed);
        overwrite(backend.as_ref(), &hashed, newer.clone()).await;
        overwrite(backend.as_ref(), USUAL_DEADLINE, b"damaged".to_vec()).await;

        for _ in 0..2 {
            let (from, to) = (
                Source::new(stored.as_ref(), &cipher),
                Destination::new(backend.as_ref(), &cipher),
            );
            let options = RestoreOptions::default().on_existing(OnExisting::Overwrite);
            let refused = restore_collection(from, to, &REPOS, "daily", options).await;
            let error = refused.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{backed_up:?}: {error:#}");
        }

        let (kept, _) = REPOS.get::<u32>(backend.as_ref(), &cipher, NAME).await.unwrap();
        assert_eq!(kept, Some(1), "{backed_up:?}");
        assert_eq!(backend.get(&hashed).await.unwrap().0, newer, "{backed_up:?}");
        assert_eq!(
            backend.get(USUAL_DEADLINE).await.unwrap().0,
            b"damaged",
            "{backed_up:?}"
        );
    }
}

/// By a call that found the copy, before the original is out of the way.
#[tokio::test]
async fn a_deadline_changed_after_it_is_copied_stays_changed() {
    for expected in [Some(6), None] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, created) = copied(dir.path()).await;
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let change = async move {
            match expected {
                Some(seconds) => set(other.as_ref(), &other_cipher, seconds).await,
                None => clear_expiry(other.as_ref(), &other_cipher, &REPOS, NAME).await.unwrap(),
            }
        };
        backend.next(Op::Put, "repos/.expiry-at/.by-hash/*", Fault::After(Box::pin(change)));

        let moved = move_times(backend.as_ref(), &cipher).await;

        assert!(moved.is_complete(), "{moved:?}");
        assert!(!backend.has_faults());
        assert_moved(backend.as_ref(), &cipher, created, expected).await;
    }
}

#[tokio::test]
async fn two_runs_at_once_move_it_once() {
    let hashed = "repos/.expiry-at/.by-hash/*";
    for (op, key) in [
        (Op::Put, USUAL_DEADLINE),
        (Op::Put, hashed),
        (Op::DeleteCas, hashed),
        (Op::Put, "repos/.created/a.json/b.json"),
        (Op::DeleteCas, "repos/.created/.by-hash/*"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, created) = copied(dir.path()).await;
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let whole_run = async move {
            let report = move_times(other.as_ref(), &other_cipher).await;
            assert!(report.is_complete(), "{report:?}");
        };
        backend.next(op, key, Fault::After(Box::pin(whole_run)));

        let moved = move_times(backend.as_ref(), &cipher).await;

        assert!(
            matches!(moved.outcome(Step::MoveTimes), Some(StepOutcome::Done { .. })),
            "{op:?} {key}: {moved:?}"
        );
        assert!(!backend.has_faults());
        assert_moved(backend.as_ref(), &cipher, created, Some(5)).await;
    }
}

/// Changes the record of the deadline that is at its hashed key. Returns it.
async fn rewrite(backend: &dyn Backend, cipher: &Cipher, change: impl FnOnce(&mut Map<String, Value>)) -> Value {
    let key = list_all_keys(backend, "repos/.expiry-at/.by-hash/").await.unwrap();
    let (mut record, etag) = get_json::<Value>(backend, &key[0], cipher).await.unwrap();
    change(record.as_object_mut().unwrap());
    let put = put_json(backend, &key[0], &record, etag.as_deref(), cipher).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    record
}

#[tokio::test]
async fn a_deadline_keeps_its_marker_and_its_fence() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher, created) = copied(dir.path()).await;
    let backend = backend.as_ref();
    let mut before = rewrite(backend, &cipher, |record| {
        record.insert("fenced".into(), true.into());
    })
    .await;
    let markers = list_all_keys(backend, "repos/.expiry/").await.unwrap();

    assert!(move_times(backend, &cipher).await.is_complete());

    let (after, _) = get_json::<Value>(backend, USUAL_DEADLINE, &cipher).await.unwrap();
    before.as_object_mut().unwrap().remove("name");
    assert!(before["due_id"].is_u64());
    assert_eq!(after, before);
    assert_eq!(list_all_keys(backend, "repos/.expiry/").await.unwrap(), markers);
    assert_moved(backend, &cipher, created, Some(5)).await;
}

/// As builds from before each marker had its own key stored them.
#[tokio::test]
async fn a_deadline_that_names_no_marker_gets_one() {
    for is_never in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, created) = copied(dir.path()).await;
        let backend = backend.as_ref();
        rewrite(backend, &cipher, |record| {
            record.remove("due_id").unwrap();
            if is_never {
                record.insert("expires_at_ms".into(), u64::MAX.into());
            }
        })
        .await;

        assert!(move_times(backend, &cipher).await.is_complete());

        if is_never {
            assert_eq!(
                deadline(backend, &cipher).await,
                UNIX_EPOCH.checked_add(Duration::from_millis(u64::MAX))
            );
            clear_expiry(backend, &cipher, &REPOS, NAME).await.unwrap();
        }
        assert_moved(backend, &cipher, created, (!is_never).then_some(5)).await;
    }
}

/// The originals are deleted last, by a request that gets no answer and that `RetryBackend` repeats.
#[tokio::test]
async fn records_whose_delete_landed_are_moved() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher, created) = copied(dir.path()).await;
    backend.next(Op::DeleteCas, HASHED_DEADLINE, Fault::LandThenFail);
    backend.next(Op::DeleteCas, "repos/.created/.by-hash/*", Fault::LandThenFail);
    let retrying = s3db::RetryBackend::new(backend.clone(), 2, Duration::from_millis(1));

    let moved = move_times(&retrying, &cipher).await;

    assert!(!backend.has_faults());
    assert!(moved.is_complete(), "{moved:?}");
    assert_moved(backend.as_ref(), &cipher, created, Some(5)).await;
}
