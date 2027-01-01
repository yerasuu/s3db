//! Every due marker has a key of its own, so that whatever is cut halfway, and
//! whoever gets in between, the next sweep finishes with it.

use super::faulty::{Faulty, Unconditional};
use anyhow::{Result, bail};
use futures::future::BoxFuture;
use s3db::ttl::{clear_expiry, expire_due, expiry_of, set_expiry};
use s3db::{Backend, Cas, Cipher, Collection, DeleteOutcome, ExpiryConfig, ExpiryReport, list_all_keys, put_json};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const SESSIONS: Collection = Collection::new("sessions");
const NOW: u64 = 2_000;
const PAST: u64 = 1_000;
const LATER: u64 = 9_000;

fn at(ms: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms)
}

fn hard() -> ExpiryConfig {
    ExpiryConfig::default().with_soft(false)
}

/// A process that dies before one of its requests, with others that run whole before
/// another of them.
struct Process {
    inner: Arc<Faulty>,
    /// `false` for a store as R2 may be, allowed to delete entries.
    conditional: bool,
    sent: AtomicUsize,
    dies_before: usize,
    meanwhile: Mutex<Option<(usize, BoxFuture<'static, ()>)>>,
}

impl std::fmt::Debug for Process {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Process")
    }
}

impl Process {
    fn new(inner: &Arc<Faulty>, conditional: bool) -> Self {
        Process {
            inner: inner.sibling(),
            conditional,
            sent: AtomicUsize::new(0),
            dies_before: usize::MAX,
            meanwhile: Mutex::new(None),
        }
    }

    fn dies_before(mut self, request: usize) -> Self {
        self.dies_before = request;
        self
    }

    fn meanwhile(self, before: usize, other: impl Future<Output = ()> + Send + 'static) -> Self {
        *self.meanwhile.lock().unwrap() = Some((before, Box::pin(other)));
        self
    }

    fn sent(&self) -> usize {
        self.sent.load(Ordering::SeqCst)
    }

    async fn request(&self) -> Result<()> {
        let request = self.sent.fetch_add(1, Ordering::SeqCst);
        let other = {
            let mut meanwhile = self.meanwhile.lock().unwrap();
            meanwhile.take_if(|(before, _)| *before == request)
        };
        if let Some((_, other)) = other {
            other.await;
        }
        if request >= self.dies_before {
            bail!("the process is dead");
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Backend for Process {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.request().await?;
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.request().await?;
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.request().await?;
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.request().await?;
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.request().await?;
        if self.conditional || !key.contains("/.") {
            return self.inner.delete_cas(key, expected_etag).await;
        }
        Unconditional(Arc::clone(&self.inner))
            .delete_cas(key, expected_etag)
            .await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.request().await?;
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.request().await?;
        self.inner.get_range(key, offset, len).await
    }
}

async fn put(backend: &dyn Backend, cipher: &Cipher, name: &str) {
    let cas = SESSIONS.put(backend, cipher, name, &1u32, None).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

async fn value(backend: &dyn Backend, cipher: &Cipher, name: &str) -> Option<u32> {
    SESSIONS.get(backend, cipher, name).await.unwrap().0
}

async fn deadline(backend: &dyn Backend, cipher: &Cipher, name: &str) -> Option<SystemTime> {
    expiry_of(backend, cipher, &SESSIONS, name).await.unwrap()
}

async fn sweep(backend: &dyn Backend, cipher: &Cipher) -> Result<ExpiryReport> {
    expire_due(backend, cipher, &SESSIONS, at(NOW), &hard()).await
}

async fn markers(backend: &dyn Backend) -> Vec<String> {
    list_all_keys(backend, "sessions/.expiry/").await.unwrap()
}

/// Stores a deadline and its marker as v0.7.1 does.
async fn put_old(backend: &dyn Backend, cipher: &Cipher, name: &str, ms: u64) {
    put_old_marker(backend, cipher, name, ms).await;
    let record = json!({ "expires_at_ms": ms });
    let cas = put_json(
        backend,
        &format!("sessions/.expiry-at/{name}.json"),
        &record,
        None,
        cipher,
    )
    .await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

async fn put_old_marker(backend: &dyn Backend, cipher: &Cipher, name: &str, ms: u64) {
    let key = format!("sessions/.expiry/{ms:020}/{name}.json");
    let cas = put_json(backend, &key, &7u64, None, cipher).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

/// What a name has before the race.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Before {
    Nothing,
    Deadline(u64),
    Cancelled,
    /// As v0.7.1 stores it.
    Old(u64),
    /// Its marker is all that is left of a `set_expiry`.
    Orphan,
    /// Only that of the deadline it replaced, of an older release.
    OldOrphan,
}

impl Before {
    async fn set_up(self, backend: &Arc<Faulty>, conditional: bool, cipher: &Cipher, name: &str) {
        let store = Process::new(backend, conditional);
        put(&store, cipher, name).await;
        let set = async |ms| {
            set_expiry(&store, cipher, &SESSIONS, name, at(ms)).await.unwrap();
        };
        match self {
            Before::Nothing => {}
            Before::Deadline(ms) => set(ms).await,
            Before::Cancelled => {
                set(PAST).await;
                clear_expiry(&store, cipher, &SESSIONS, name).await.unwrap();
            }
            Before::Old(ms) => put_old(&store, cipher, name, ms).await,
            Before::Orphan => {
                let there = markers(&store).await.len();
                // It reads the deadline, and writes the marker before the deadline.
                let dying = Process::new(backend, conditional).dies_before(2);
                set_expiry(&dying, cipher, &SESSIONS, name, at(PAST)).await.unwrap_err();
                assert_eq!(markers(&store).await.len(), there + 1);
            }
            Before::OldOrphan => {
                set(LATER).await;
                put_old_marker(&store, cipher, name, PAST).await;
            }
        }
    }
}

/// Whatever was cut before, two more sweeps leave nothing to expire.
async fn assert_settled(backend: &Arc<Faulty>, conditional: bool, cipher: &Cipher, name: &str, case: &str) {
    let store = Process::new(backend, conditional);
    let was_due = deadline(&store, cipher, name).await.is_some_and(|due| due <= at(NOW));
    for _ in 0..2 {
        let report = sweep(&store, cipher).await.unwrap();
        assert!(report.failures.is_empty(), "{case}: {report:?}");
    }
    if was_due {
        assert_eq!(value(&store, cipher, name).await, None, "{case}: it never expires");
    }
    let left = deadline(&store, cipher, name).await;
    assert!(left.is_none_or(|due| due > at(NOW)), "{case}: {left:?}");
    let due = |key: &String| key.as_str() < format!("sessions/.expiry/{:020}/", NOW + 1).as_str();
    let left: Vec<_> = markers(&store).await.into_iter().filter(due).collect();
    assert_eq!(left, Vec::<String>::new(), "{case}");
    // Out of the way of the next case.
    clear_expiry(&store, cipher, &SESSIONS, name).await.unwrap();
}

/// Without conditional deletes, a sweep cut just after its plain delete left an entry
/// with a deadline and no marker, if the same deadline was set right before it.
#[tokio::test]
async fn a_deadline_set_during_a_sweep_that_dies_is_met() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let befores = [
        Before::Deadline(PAST),
        Before::Old(PAST),
        Before::Orphan,
        Before::OldOrphan,
    ];
    for (conditional, before) in [true, false].into_iter().flat_map(|c| befores.map(|b| (c, b))) {
        'races: for set_at in 0.. {
            for dies_before in set_at.. {
                let case = format!("{conditional} {before:?} set at {set_at}, dead at {dies_before}");
                let name = case.replace(|c: char| !c.is_ascii_alphanumeric(), "-");
                before.set_up(&backend, conditional, &cipher, &name).await;
                let (store, other_cipher) = (Process::new(&backend, conditional), Arc::clone(&cipher));
                let is_set = Arc::new(AtomicUsize::new(0));
                let (told, same) = (Arc::clone(&is_set), name.clone());
                let sets = async move {
                    if value(&store, &other_cipher, &same).await.is_none() {
                        put(&store, &other_cipher, &same).await;
                    }
                    let set = set_expiry(&store, &other_cipher, &SESSIONS, &same, at(PAST)).await;
                    told.store(usize::from(set.is_ok()), Ordering::SeqCst);
                };
                let sweeper = Process::new(&backend, conditional)
                    .meanwhile(set_at, sets)
                    .dies_before(dies_before);
                // This sweep may die, as arranged.
                let _ = sweep(&sweeper, &cipher).await;
                assert_settled(&backend, conditional, &cipher, &name, &case).await;
                if is_set.load(Ordering::SeqCst) == 1 {
                    assert_eq!(value(backend.as_ref(), &cipher, &name).await, None, "{case}");
                }
                if sweeper.sent() <= set_at {
                    break 'races;
                }
                if sweeper.sent() <= dies_before {
                    break;
                }
            }
        }
    }
}

/// The other way round, both dying.
#[tokio::test]
async fn a_deadline_whose_setting_dies_during_a_sweep_that_dies_is_met_or_unset() {
    setting_dies_during_a_sweep_that_dies(true).await;
}

#[tokio::test]
async fn a_deadline_whose_setting_dies_is_met_or_unset_without_conditional_deletes() {
    setting_dies_during_a_sweep_that_dies(false).await;
}

async fn setting_dies_during_a_sweep_that_dies(conditional: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let befores = [
        Before::Nothing,
        Before::Deadline(PAST),
        Before::Deadline(LATER),
        Before::Deadline(u64::MAX),
        Before::Cancelled,
        Before::Old(LATER),
        Before::Old(u64::MAX),
    ];
    for before in befores {
        // More requests than any of them sends, checked below.
        for (swept_at, dies_before) in (0..12).flat_map(|at| (at..=12).map(move |dies| (at, dies))) {
            // Around where it rewrites the deadline and deletes the marker.
            for sweep_dies_before in [3, 4, 5, usize::MAX] {
                let case = format!(
                    "{conditional} {before:?} swept at {swept_at} until {sweep_dies_before}, dead at {dies_before}"
                );
                let name = case.replace(|c: char| !c.is_ascii_alphanumeric(), "-");
                before.set_up(&backend, conditional, &cipher, &name).await;
                let sweeper = Process::new(&backend, conditional).dies_before(sweep_dies_before);
                let other_cipher = Arc::clone(&cipher);
                let sweeps = async move {
                    // This sweep may die, as arranged.
                    let _ = sweep(&sweeper, &other_cipher).await;
                };
                let setter = Process::new(&backend, conditional)
                    .meanwhile(swept_at, sweeps)
                    .dies_before(dies_before);
                let set = set_expiry(&setter, &cipher, &SESSIONS, &name, at(PAST)).await;

                assert_settled(&backend, conditional, &cipher, &name, &case).await;
                if set.is_ok() {
                    assert_eq!(value(backend.as_ref(), &cipher, &name).await, None, "{case}");
                }
                assert!(setter.sent() <= 12, "{case}: {}", setter.sent());
                // It ended before the sweep or its own death: the same as another case.
                if setter.sent() <= swept_at || (setter.sent() < dies_before && dies_before < 12) {
                    break;
                }
            }
        }
    }
}

#[tokio::test]
async fn an_entry_whose_expiry_was_cancelled_stays_whatever_dies() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let befores = [Before::Deadline(PAST), Before::Old(PAST), Before::Orphan];
    for (conditional, before) in [true, false].into_iter().flat_map(|c| befores.map(|b| (c, b))) {
        for (swept_at, dies_before) in (0..7).flat_map(|at| (at..7).map(move |dies| (at, dies))) {
            let case = format!("{conditional} {before:?} swept at {swept_at}, dead at {dies_before}");
            let name = case.replace(|c: char| !c.is_ascii_alphanumeric(), "-");
            before.set_up(&backend, conditional, &cipher, &name).await;
            let (sweeper, other_cipher) = (Process::new(&backend, conditional), Arc::clone(&cipher));
            let sweeps = async move {
                // This sweep may die, as arranged.
                let _ = sweep(&sweeper, &other_cipher).await;
            };
            let clearer = Process::new(&backend, conditional)
                .meanwhile(swept_at, sweeps)
                .dies_before(dies_before);
            let there = value(backend.as_ref(), &cipher, &name).await;
            let cleared = clear_expiry(&clearer, &cipher, &SESSIONS, &name).await;
            let after = value(backend.as_ref(), &cipher, &name).await;

            assert_settled(&backend, conditional, &cipher, &name, &case).await;
            assert!(there.is_some());
            if cleared.is_ok() {
                // A sweep that got there first may have deleted it.
                let left = value(backend.as_ref(), &cipher, &name).await;
                assert_eq!(left, after, "{case}");
            }
        }
    }
}

#[tokio::test]
async fn a_replaced_marker_goes_at_once_on_every_store() {
    for conditional in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let store = Process::new(&backend, conditional);
        put(&store, &cipher, "a").await;
        let mut seen: Vec<String> = Vec::new();
        for ms in [LATER, LATER, u64::MAX - 3, LATER] {
            set_expiry(&store, &cipher, &SESSIONS, "a", at(ms)).await.unwrap();
            let marker: [String; 1] = markers(&store).await.try_into().unwrap();
            assert!(!seen.contains(&marker[0]), "{marker:?} was used before");
            seen.extend(marker);
        }
        clear_expiry(&store, &cipher, &SESSIONS, "a").await.unwrap();
        assert_eq!(markers(&store).await, Vec::<String>::new());
    }
}

/// Replaced on a store without conditional deletes, its marker stayed for good: no sweep
/// ever gets to that deadline.
#[tokio::test]
async fn a_deadline_of_never_leaves_no_marker() {
    for conditional in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let store = Process::new(&backend, conditional);
        put(&store, &cipher, "a").await;
        for ms in [u64::MAX, u64::MAX - 1] {
            set_expiry(&store, &cipher, &SESSIONS, "a", at(ms)).await.unwrap();
            assert_eq!(deadline(&store, &cipher, "a").await, Some(at(u64::MAX)));
            assert_eq!(sweep(&store, &cipher).await.unwrap(), ExpiryReport::default());
        }
        set_expiry(&store, &cipher, &SESSIONS, "a", at(LATER)).await.unwrap();
        clear_expiry(&store, &cipher, &SESSIONS, "a").await.unwrap();
        assert_eq!(markers(&store).await, Vec::<String>::new());
        assert_eq!(value(&store, &cipher, "a").await, Some(1));
    }
}

/// Without it, what is stored as the deadline is a sweep of v0.6.3 deleting the entry.
#[tokio::test]
async fn the_marker_of_never_of_an_older_release_goes_whatever_dies() {
    for conditional in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let store = Process::new(&backend, conditional);
        for dies_before in 0..8 {
            let name = format!("a{dies_before}");
            put(&store, &cipher, &name).await;
            put_old(&store, &cipher, &name, u64::MAX).await;
            let dying = Process::new(&backend, conditional).dies_before(dies_before);
            // This sweep may die, as arranged.
            let _ = sweep(&dying, &cipher).await;
            assert_eq!(deadline(&store, &cipher, &name).await, Some(at(u64::MAX)));

            let report = sweep(&store, &cipher).await.unwrap();
            assert!(report.failures.is_empty() && report.expired == 0, "{report:?}");
            assert_eq!(markers(&store).await, Vec::<String>::new(), "{dies_before}");
            assert_eq!(deadline(&store, &cipher, &name).await, Some(at(u64::MAX)));
            assert_eq!(value(&store, &cipher, &name).await, Some(1));
            set_expiry(&store, &cipher, &SESSIONS, &name, at(PAST)).await.unwrap();
            assert_eq!(sweep(&store, &cipher).await.unwrap().expired, 1);
        }
    }
}

/// Behind more markers than a sweep lists at once, all of them of later deadlines.
#[tokio::test]
async fn a_marker_of_never_that_was_replaced_goes() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = Process::new(&backend, false);
    put(&store, &cipher, "a").await;
    set_expiry(&store, &cipher, &SESSIONS, "a", at(LATER)).await.unwrap();
    put_old_marker(&store, &cipher, "a", u64::MAX).await;
    for number in 0..500 {
        put_old_marker(&store, &cipher, &format!("b{number}"), LATER).await;
    }

    for stale in [1, 0] {
        let report = sweep(&store, &cipher).await.unwrap();
        assert_eq!((report.stale_markers, report.expired), (stale, 0), "{report:?}");
        assert!(report.is_complete(), "{report:?}");
    }
    assert_eq!(markers(&store).await.len(), 501);
    assert_eq!(deadline(&store, &cipher, "a").await, Some(at(LATER)));
}

/// A sweep converting it between the two reads of someone else.
#[tokio::test]
async fn never_is_not_taken_for_a_claim_while_a_sweep_stores_it_anew() {
    for clears in [true, false] {
        for swept_at in 0..4 {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            Before::Old(u64::MAX).set_up(&backend, false, &cipher, "a").await;
            let sweeps = |backend: &Arc<Faulty>| {
                let (sweeper, cipher) = (Process::new(backend, false), Arc::clone(&cipher));
                async move { assert!(sweep(&sweeper, &cipher).await.unwrap().is_complete()) }
            };
            let reader = Process::new(&backend, false).meanwhile(swept_at, sweeps(&backend));
            assert_eq!(deadline(&reader, &cipher, "a").await, Some(at(u64::MAX)), "{swept_at}");

            let other = Process::new(&backend, false).meanwhile(swept_at, sweeps(&backend));
            if clears {
                clear_expiry(&other, &cipher, &SESSIONS, "a").await.unwrap();
            } else {
                set_expiry(&other, &cipher, &SESSIONS, "a", at(LATER)).await.unwrap();
            }
            let left = deadline(backend.as_ref(), &cipher, "a").await;
            assert_eq!(left, (!clears).then(|| at(LATER)), "{swept_at}");
        }
    }
}

/// Its key has only the hash of the name.
#[tokio::test]
async fn an_entry_whose_marker_is_damaged_expires() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = Process::new(&backend, true);
    for name in ["a", "b/c"] {
        put(&store, &cipher, name).await;
        set_expiry(&store, &cipher, &SESSIONS, name, at(PAST)).await.unwrap();
    }
    for marker in markers(&store).await {
        let (_, etag) = store.get(&marker).await.unwrap();
        let damaged = store.put_cas(&marker, b"damaged".to_vec(), etag.as_deref()).await;
        assert_eq!(damaged.unwrap(), Cas::Ok);
    }

    let report = sweep(&store, &cipher).await.unwrap();
    assert_eq!((report.expired, report.failures.total()), (2, 0), "{report:?}");
    assert_eq!(markers(&store).await, Vec::<String>::new());
}
