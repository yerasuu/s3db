//! Transactions through the public surface, on a backend where single calls
//! can be made to fail or stall: what a retry, a sweep and a slow attempt may
//! and may not do to data that is already committed.

use anyhow::{Result, bail};
use s3db::ErrorKind;
use s3db::key_rotation::{SkipReason, get_or_create_keyring, reencrypt, rotate};
use s3db::txn::{self, TxnOp};
use s3db::{
    Backend, Cas, Cipher, DeleteOutcome, LocalBackend, LocalEngine, LocalParams, UpdateOp, UpdateState, get_json,
    put_json, recover_stale_updates, run_update,
};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Call {
    Get,
    Put,
    Delete,
    DeleteCas,
}

enum Fault {
    /// Errors without reaching the store.
    Fail,
    /// Fails for good, as on a backend that lacks the operation.
    Unsupported,
    /// Signals `reached`, then waits for `resume` before going through.
    Stall {
        reached: Arc<Semaphore>,
        resume: Arc<Semaphore>,
    },
}

struct Faulty {
    inner: LocalBackend,
    /// Each fires once, on the first matching call.
    faults: Mutex<Vec<(Call, String, Fault)>>,
    /// Refuses every `delete_cas`, as the S3 driver does on MinIO and R2.
    no_delete_cas: bool,
}

impl std::fmt::Debug for Faulty {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Faulty")
    }
}

impl Faulty {
    /// The `files` engine: it has no native transaction, so it takes the same
    /// record-and-sweep path as S3.
    fn new(root: &Path) -> Arc<Self> {
        Arc::new(Self::over_files(root, false))
    }

    fn without_delete_cas(root: &Path) -> Arc<Self> {
        Arc::new(Self::over_files(root, true))
    }

    #[allow(deprecated)]
    fn over_files(root: &Path, no_delete_cas: bool) -> Self {
        Faulty {
            inner: LocalBackend::new(&LocalParams::new(
                root.to_string_lossy().into_owned(),
                LocalEngine::Files,
            )),
            faults: Mutex::default(),
            no_delete_cas,
        }
    }

    fn inject(&self, call: Call, key_part: &str, fault: Fault) {
        self.faults.lock().unwrap().push((call, key_part.to_string(), fault));
    }

    fn stall(&self, call: Call, key_part: &str) -> (Arc<Semaphore>, Arc<Semaphore>) {
        let (reached, resume) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
        let fault = Fault::Stall {
            reached: Arc::clone(&reached),
            resume: Arc::clone(&resume),
        };
        self.inject(call, key_part, fault);
        (reached, resume)
    }

    async fn hit(&self, call: Call, key: &str) -> Result<()> {
        let fault = {
            let mut faults = self.faults.lock().unwrap();
            let found = faults.iter().position(|(c, part, _)| *c == call && key.contains(part));
            found.map(|at| faults.remove(at).2)
        };
        match fault {
            None => {}
            Some(Fault::Fail) => bail!("injected failure on {key}"),
            Some(Fault::Unsupported) => self.refuse().await?,
            Some(Fault::Stall { reached, resume }) => {
                reached.add_permits(1);
                resume.acquire().await?.forget();
            }
        }
        Ok(())
    }

    /// Only the crate can mark an error as permanent, which is what the driver
    /// does with a key it can never accept.
    async fn refuse(&self) -> Result<()> {
        self.inner.delete_cas("../outside", "1").await.map(drop)
    }
}

#[async_trait::async_trait]
impl Backend for Faulty {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.hit(Call::Get, key).await?;
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.hit(Call::Put, key).await?;
        self.inner.put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.hit(Call::Delete, key).await?;
        self.inner.delete(key).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.hit(Call::DeleteCas, key).await?;
        if self.no_delete_cas {
            self.refuse().await?;
        }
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
        self.inner.put_stream(key, source).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], s3db::CipherAlgorithm::default())
}

async fn value(backend: &Faulty, key: &str) -> Option<i64> {
    let (value, etag) = get_json::<i64>(backend, key, &cipher()).await.unwrap();
    etag.map(|_| value)
}

async fn put(backend: &Faulty, key: &str, value: i64) {
    let (_, etag) = backend.get(key).await.unwrap();
    let cas = put_json(backend, key, &value, etag.as_deref(), &cipher())
        .await
        .unwrap();
    assert_eq!(cas, Cas::Ok);
}

async fn keys(backend: &Faulty, prefix: &str) -> Vec<String> {
    let listed = backend.list_prefix(prefix).await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

/// Applied in key order: `a` first, `b` second.
fn batch() -> Vec<TxnOp> {
    vec![
        TxnOp::create("data/a".into(), &1i64).unwrap(),
        TxnOp::create("data/b".into(), &2i64).unwrap(),
    ]
}

async fn sweep(backend: &Faulty) -> usize {
    sweep_with(backend, &cipher()).await
}

async fn sweep_with(backend: &Faulty, cipher: &Cipher) -> usize {
    // The sweep only takes records strictly older than `max_age`.
    tokio::time::sleep(Duration::from_millis(5)).await;
    txn::recover_stale(backend, cipher, Duration::from_millis(1))
        .await
        .unwrap()
}

#[tokio::test]
async fn running_a_committed_batch_again_conflicts_and_keeps_its_data() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    assert_eq!(txn::run(&*backend, &cipher(), batch()).await.unwrap(), Cas::Ok);

    assert_eq!(txn::run(&*backend, &cipher(), batch()).await.unwrap(), Cas::Conflict);

    assert_eq!(value(&backend, "data/a").await, Some(1));
    assert_eq!(value(&backend, "data/b").await, Some(2));
}

#[tokio::test]
async fn sweeping_a_failed_attempt_keeps_what_its_retry_committed() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    backend.inject(Call::Put, "data/b", Fault::Fail);
    assert!(txn::run(&*backend, &cipher(), batch()).await.is_err());
    assert_eq!(
        value(&backend, "data/a").await,
        Some(1),
        "the failed attempt created this one"
    );
    assert_eq!(txn::run(&*backend, &cipher(), batch()).await.unwrap(), Cas::Ok);

    assert_eq!(sweep(&backend).await, 1);

    assert_eq!(value(&backend, "data/a").await, Some(1));
    assert_eq!(value(&backend, "data/b").await, Some(2));
    assert_eq!(sweep(&backend).await, 0, "the second look isn't counted");
    assert!(keys(&backend, ".conf/txn/").await.is_empty());
}

#[tokio::test]
async fn a_failed_attempt_without_a_retry_is_still_rolled_back() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    backend.inject(Call::Put, "data/b", Fault::Fail);
    assert!(txn::run(&*backend, &cipher(), batch()).await.is_err());

    assert_eq!(sweep(&backend).await, 1);

    assert_eq!(value(&backend, "data/a").await, None);
    assert_eq!(sweep(&backend).await, 0, "the second look isn't counted");
    assert_eq!(keys(&backend, "").await, Vec::<String>::new());
}

/// Two unrelated writers of an index entry or a claim store equal values.
#[tokio::test]
async fn a_rollback_keeps_an_equal_value_written_by_somebody_else() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    backend.inject(Call::Put, "data/a", Fault::Fail);
    assert!(txn::run(&*backend, &cipher(), batch()).await.is_err());
    put(&backend, "data/a", 1).await;

    assert_eq!(sweep(&backend).await, 1);
    sweep(&backend).await;

    assert_eq!(value(&backend, "data/a").await, Some(1));
}

/// The retry takes `a` over from the failed attempt, so undoing it is the
/// retry's job: the failed attempt's record no longer recognizes it.
#[tokio::test]
async fn a_retry_that_conflicts_leaves_nothing_of_either_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    backend.inject(Call::Put, "data/b", Fault::Fail);
    assert!(txn::run(&*backend, &cipher(), batch()).await.is_err());
    put(&backend, "data/b", 99).await;

    assert_eq!(txn::run(&*backend, &cipher(), batch()).await.unwrap(), Cas::Conflict);
    sweep(&backend).await;

    assert_eq!(value(&backend, "data/a").await, None);
    assert_eq!(value(&backend, "data/b").await, Some(99));
    assert_eq!(sweep(&backend).await, 0, "the second look isn't counted");
    assert!(keys(&backend, ".conf/txn/").await.is_empty());
}

/// The sweep takes a slow attempt for dead, the attempt creates one more key,
/// and then it does die.
#[tokio::test]
async fn a_key_created_after_the_sweep_by_an_attempt_that_dies_is_rolled_back() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    let (reached, resume) = backend.stall(Call::Put, "data/b");
    let slow = tokio::spawn({
        let backend = Arc::clone(&backend);
        async move { txn::run(&*backend, &cipher(), batch()).await }
    });
    reached.acquire().await.unwrap().forget();
    assert_eq!(sweep(&backend).await, 1);
    assert_eq!(value(&backend, "data/a").await, None);

    let (dies, _never) = backend.stall(Call::Get, "data/a");
    resume.add_permits(1);
    dies.acquire().await.unwrap().forget();
    slow.abort();
    assert_eq!(value(&backend, "data/b").await, Some(2));

    assert_eq!(sweep(&backend).await, 0, "counted already");
    assert_eq!(value(&backend, "data/b").await, None);
    assert!(keys(&backend, ".conf/txn/").await.is_empty());
}

type Stalled = (tokio::task::JoinHandle<Result<Cas>>, Arc<Semaphore>);

/// A batch whose attempt stalls before creating `data/b`, until two sweeps have
/// given it up. The permit lets it go on.
async fn stalled_past_two_sweeps(backend: &Arc<Faulty>, cipher: Cipher) -> Stalled {
    let (reached, resume) = backend.stall(Call::Put, "data/b");
    let slow = tokio::spawn({
        let (backend, cipher) = (Arc::clone(backend), cipher.clone());
        async move { txn::run(&*backend, &cipher, batch()).await }
    });
    reached.acquire().await.unwrap().forget();
    assert_eq!(sweep_with(backend, &cipher).await, 1);
    assert_eq!(sweep_with(backend, &cipher).await, 0, "counted already");
    (slow, resume)
}

/// Lets the stalled attempt create `data/b`, and stops it for good right after.
async fn dies_after_its_write(backend: &Faulty, (slow, resume): Stalled) {
    let (dies, _never) = backend.stall(Call::Get, "data/a");
    resume.add_permits(1);
    dies.acquire().await.unwrap().forget();
    slow.abort();
    assert!(slow.await.unwrap_err().is_cancelled());
    assert!(keys(backend, "data/b").await.len() == 1, "created after the sweeps");
}

#[tokio::test]
async fn a_key_created_long_after_the_attempt_was_given_up_is_rolled_back() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    let stalled = stalled_past_two_sweeps(&backend, cipher()).await;
    for _ in 0..3 {
        sweep(&backend).await;
    }
    dies_after_its_write(&backend, stalled).await;

    assert_eq!(sweep(&backend).await, 0, "counted already");

    assert_eq!(value(&backend, "data/b").await, None, "half a batch");
    assert_eq!(txn::run(&*backend, &cipher(), batch()).await.unwrap(), Cas::Ok);
    sweep(&backend).await;
    assert_eq!(value(&backend, "data/a").await, Some(1), "not the dead attempt's");
    assert_eq!(value(&backend, "data/b").await, Some(2), "not the dead attempt's");
}

/// `data/b` holds the value the batch would write there, so only its bytes tell
/// that it is somebody else's.
#[tokio::test]
async fn without_conditional_deletes_a_batch_that_loses_leaves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::without_delete_cas(dir.path());
    put(&backend, "data/b", 2).await;

    assert_eq!(txn::run(&*backend, &cipher(), batch()).await.unwrap(), Cas::Conflict);

    assert_eq!(keys(&backend, "").await, ["data/b"]);
    assert_eq!(value(&backend, "data/b").await, Some(2));
}

/// The failed delete leaves what v0.7.1 did on such a backend: a record claimed
/// by a sweep that couldn't undo it.
#[tokio::test]
async fn without_conditional_deletes_a_stuck_record_is_resolved_by_a_later_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::without_delete_cas(dir.path());
    backend.inject(Call::Put, "data/b", Fault::Fail);
    assert!(txn::run(&*backend, &cipher(), batch()).await.is_err());
    backend.inject(Call::Delete, "data/a", Fault::Fail);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let failed = txn::recover_stale(&*backend, &cipher(), Duration::from_millis(1)).await;
    assert!(failed.is_err(), "the key is still there");
    assert_eq!(keys(&backend, "data/").await, ["data/a"]);
    assert_eq!(keys(&backend, ".conf/txn/").await.len(), 1);

    sweep(&backend).await;

    assert_eq!(keys(&backend, "").await, Vec::<String>::new());
}

#[tokio::test]
async fn without_conditional_deletes_a_key_created_after_the_sweeps_is_rolled_back() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::without_delete_cas(dir.path());
    let stalled = stalled_past_two_sweeps(&backend, cipher()).await;
    dies_after_its_write(&backend, stalled).await;

    sweep(&backend).await;

    assert_eq!(keys(&backend, "data/").await, Vec::<String>::new());
}

/// The sweep has recognized `data/a` as the failed attempt's when a retry takes
/// it over and commits the same value.
#[tokio::test]
async fn without_conditional_deletes_a_slow_sweep_keeps_what_a_retry_committed() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::without_delete_cas(dir.path());
    backend.inject(Call::Put, "data/b", Fault::Fail);
    assert!(txn::run(&*backend, &cipher(), batch()).await.is_err());
    let (reached, resume) = backend.stall(Call::DeleteCas, "data/a");
    let slow = tokio::spawn({
        let backend = Arc::clone(&backend);
        async move { sweep(&backend).await }
    });
    reached.acquire().await.unwrap().forget();
    assert_eq!(txn::run(&*backend, &cipher(), batch()).await.unwrap(), Cas::Ok);

    resume.add_permits(1);
    slow.await.unwrap();

    assert_eq!(value(&backend, "data/a").await, Some(1));
    assert_eq!(value(&backend, "data/b").await, Some(2));
}

#[tokio::test]
async fn an_attempt_that_outlives_its_sweeps_cleans_up_after_itself() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    let (slow, resume) = stalled_past_two_sweeps(&backend, cipher()).await;

    resume.add_permits(1);

    assert_eq!(slow.await.unwrap().unwrap(), Cas::Conflict);
    assert_eq!(keys(&backend, "").await, Vec::<String>::new());
}

/// What an abandoned attempt leaves for good must not keep a retired key in use,
/// and its late write has to stay recognizable.
#[tokio::test]
async fn an_abandoned_attempt_does_not_block_a_key_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    let mut ring = get_or_create_keyring(&*backend, "p1", &HashMap::new()).await.unwrap();
    let old = ring.cipher().unwrap();
    let stalled = stalled_past_two_sweeps(&backend, old.clone()).await;
    assert_eq!(put_json(&*backend, "data/a", &7i64, None, &old).await.unwrap(), Cas::Ok);
    dies_after_its_write(&backend, stalled).await;
    rotate(&*backend, &mut ring, "p2").await.unwrap();

    let report = reencrypt(&*backend, &ring, u64::MAX).await.unwrap();
    assert_eq!(report.skipped, [("data/b".to_string(), SkipReason::InTransaction)]);

    let new = ring.cipher().unwrap();
    assert_eq!(sweep_with(&backend, &new).await, 0);
    assert_eq!(keys(&backend, "data/").await, ["data/a"]);
    assert!(reencrypt(&*backend, &ring, u64::MAX).await.unwrap().is_complete());
    assert_eq!(
        get_json::<i64>(&*backend, "data/a", ring.active_only())
            .await
            .unwrap()
            .0,
        7
    );
}

/// The first attempt isn't dead, only slow, and wakes up after its retry has
/// committed the same batch.
#[tokio::test]
async fn a_slow_attempt_cannot_undo_the_retry_that_replaced_it() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    let (reached, resume) = backend.stall(Call::Put, "data/b");
    let slow = tokio::spawn({
        let backend = Arc::clone(&backend);
        async move { txn::run(&*backend, &cipher(), batch()).await }
    });
    reached.acquire().await.unwrap().forget();
    assert_eq!(txn::run(&*backend, &cipher(), batch()).await.unwrap(), Cas::Ok);

    resume.add_permits(1);
    assert_eq!(slow.await.unwrap().unwrap(), Cas::Conflict);

    assert_eq!(value(&backend, "data/a").await, Some(1));
    assert_eq!(value(&backend, "data/b").await, Some(2));
}

/// The record's own delete is best-effort, so a committed transaction can
/// leave it behind. Its data is live: only the record may go.
#[tokio::test]
async fn sweeping_a_committed_record_keeps_its_data() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    backend.inject(Call::Delete, ".conf/txn/", Fault::Fail);
    assert_eq!(txn::run(&*backend, &cipher(), batch()).await.unwrap(), Cas::Ok);
    assert_eq!(keys(&backend, ".conf/txn/").await.len(), 1, "the record is still there");

    assert_eq!(sweep(&backend).await, 0, "nothing was rolled back");

    assert!(keys(&backend, ".conf/txn/").await.is_empty());
    assert_eq!(value(&backend, "data/a").await, Some(1));
    assert_eq!(value(&backend, "data/b").await, Some(2));
}

/// A record exactly as 0.6.3 and earlier wrote it: no per-op hash.
async fn put_old_txn_record(backend: &Faulty, status: &str, cipher: &Cipher) {
    let record = serde_json::json!({
        "txn_id": "old",
        "status": status,
        "started_at_ms": 1,
        "ops": [
            { "key": "data/a", "value": 1 },
            { "key": "data/b", "value": 2 },
            { "key": "data/c", "value": 3 },
        ],
    });
    assert_eq!(
        put_json(backend, ".conf/txn/old.json", &record, None, cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
}

/// Such a record can't tell its own writes from anybody else's, an index entry
/// or a claim, say, whose value anyone would write: however much of the batch
/// is there, all of it stays. Only the record goes.
#[tokio::test]
async fn an_old_record_never_deletes_a_key() {
    let states: [&[(&str, i64)]; 5] = [
        &[("data/a", 1)],
        &[("data/a", 1), ("data/b", 2)],
        &[("data/b", 2)],
        &[("data/a", 99), ("data/b", 2)],
        &[("data/a", 1), ("data/b", 2), ("data/c", 3)],
    ];
    // One already claimed was counted by the sweep that did.
    for (status, counted) in [("Preparing", 1), ("Aborting", 0)] {
        for state in states {
            let dir = tempfile::tempdir().unwrap();
            let backend = Faulty::new(dir.path());
            put_old_txn_record(&backend, status, &cipher()).await;
            for (key, value) in state {
                put(&backend, key, *value).await;
            }

            assert_eq!(sweep(&backend).await, counted, "{status} {state:?}");

            for (key, stored) in state {
                assert_eq!(value(&backend, key).await, Some(*stored), "{status} {state:?}");
            }
            assert_eq!(keys(&backend, "").await.len(), state.len(), "{status} {state:?}");
        }
    }
}

/// The record's delete is best-effort, and what is left of it must not stay.
#[tokio::test]
async fn an_old_record_that_could_not_be_deleted_goes_with_the_next_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    put_old_txn_record(&backend, "Preparing", &cipher()).await;
    put(&backend, "data/a", 1).await;
    backend.inject(Call::Delete, ".conf/txn/", Fault::Fail);
    assert_eq!(sweep(&backend).await, 1);
    assert_eq!(keys(&backend, ".conf/txn/").await.len(), 1, "the record is still there");

    assert_eq!(sweep(&backend).await, 0);

    assert_eq!(keys(&backend, "").await, ["data/a"]);
}

#[tokio::test]
async fn an_old_record_does_not_block_a_key_rotation_once_swept() {
    for status in ["Preparing", "Aborting"] {
        let dir = tempfile::tempdir().unwrap();
        let backend = Faulty::new(dir.path());
        let mut ring = get_or_create_keyring(&*backend, "p1", &HashMap::new()).await.unwrap();
        let old = ring.cipher().unwrap();
        put_old_txn_record(&backend, status, &old).await;
        assert_eq!(put_json(&*backend, "data/a", &1i64, None, &old).await.unwrap(), Cas::Ok);
        rotate(&*backend, &mut ring, "p2").await.unwrap();

        sweep_with(&backend, &ring.cipher().unwrap()).await;

        let report = reencrypt(&*backend, &ring, u64::MAX).await.unwrap();
        assert!(report.is_complete(), "{status}: {report:?}");
        let kept = get_json::<i64>(&*backend, "data/a", ring.active_only()).await.unwrap();
        assert_eq!(kept.0, 1, "{status}");
        assert!(kept.1.is_some(), "{status}");
    }
}

/// Runs `attempt` up to where it reads its own record back, lets a sweep that
/// takes it for dead run up to its first read of `sweep_stops_at` (or to its
/// end), and only then lets each of them finish, the attempt first. Returns
/// what the attempt and the sweep reported.
async fn swept_before_reading_its_record<T, A, S>(
    backend: &Arc<Faulty>,
    record_prefix: &str,
    sweep_stops_at: Option<&str>,
    attempt: A,
    sweep: S,
) -> (T, usize)
where
    T: Send + 'static,
    A: Future<Output = T> + Send + 'static,
    S: Future<Output = usize> + Send + 'static,
{
    let (reached, resume) = backend.stall(Call::Get, record_prefix);
    let attempt = tokio::spawn(attempt);
    reached.acquire().await.unwrap().forget();
    let stopped = sweep_stops_at.map(|key| backend.stall(Call::Get, key));
    let sweep = tokio::spawn(sweep);
    let Some((sweep_reached, sweep_resume)) = stopped else {
        let swept = sweep.await.unwrap();
        resume.add_permits(1);
        return (attempt.await.unwrap(), swept);
    };
    sweep_reached.acquire().await.unwrap().forget();
    resume.add_permits(1);
    let outcome = attempt.await.unwrap();
    sweep_resume.add_permits(1);
    (outcome, sweep.await.unwrap())
}

/// With the sweep between claiming the record and rolling it back, or already
/// done with it.
#[tokio::test]
async fn an_attempt_swept_before_it_read_its_record_does_not_commit() {
    for sweep_stops_at in [Some("data/a"), None] {
        let dir = tempfile::tempdir().unwrap();
        let backend = Faulty::new(dir.path());
        let (attempt, sweeper) = (Arc::clone(&backend), Arc::clone(&backend));
        let (outcome, swept) = swept_before_reading_its_record(
            &backend,
            ".conf/txn/",
            sweep_stops_at,
            async move { txn::run(&*attempt, &cipher(), batch()).await.unwrap() },
            async move { sweep(&sweeper).await },
        )
        .await;

        assert_eq!((outcome, swept), (Cas::Conflict, 1), "{sweep_stops_at:?}");
        assert_eq!(value(&backend, "data/a").await, None);
        assert_eq!(value(&backend, "data/b").await, None);
        assert_eq!(sweep(&backend).await, 0);
        assert!(keys(&backend, ".conf/txn/").await.is_empty());
    }
}

const UPDATES: &str = ".conf/txn-update/";

async fn etag(backend: &Faulty, key: &str) -> String {
    backend.get(key).await.unwrap().1.unwrap()
}

async fn sweep_updates(backend: &Faulty) -> usize {
    tokio::time::sleep(Duration::from_millis(5)).await;
    recover_stale_updates(backend, &cipher(), Duration::from_millis(1))
        .await
        .unwrap()
        .recovered
}

#[tokio::test]
async fn an_update_swept_before_it_read_its_record_does_not_commit() {
    for sweep_stops_at in [Some(".locks/"), None] {
        let dir = tempfile::tempdir().unwrap();
        let backend = Faulty::new(dir.path());
        put(&backend, "data/a", 1).await;
        let op = UpdateOp::update("data/a".into(), &2i64, &etag(&backend, "data/a").await).unwrap();
        let (attempt, sweeper) = (Arc::clone(&backend), Arc::clone(&backend));
        let (report, swept) = swept_before_reading_its_record(
            &backend,
            UPDATES,
            sweep_stops_at,
            async move { run_update(&*attempt, &cipher(), vec![op]).await.unwrap() },
            async move { sweep_updates(&sweeper).await },
        )
        .await;

        assert_eq!((report.is_committed(), swept), (false, 1), "{sweep_stops_at:?}");
        assert_eq!(value(&backend, "data/a").await, Some(1));
        assert!(keys(&backend, UPDATES).await.is_empty());
    }
}

/// On a backend without conditional deletes, a lock whose plain delete fails
/// must not lose its record too: nothing else could ever release it.
#[tokio::test]
async fn a_lock_that_could_not_be_released_is_released_by_the_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    backend.inject(Call::DeleteCas, ".locks/", Fault::Unsupported);
    backend.inject(Call::Delete, ".locks/", Fault::Fail);
    let op = UpdateOp::create("data/a".into(), &1i64).unwrap();
    assert!(run_update(&*backend, &cipher(), vec![op]).await.unwrap().is_committed());
    assert_eq!(keys(&backend, ".conf/txn-update/.locks/").await.len(), 1);

    assert_eq!(sweep_updates(&backend).await, 1);

    assert!(keys(&backend, UPDATES).await.is_empty());
    assert_eq!(value(&backend, "data/a").await, Some(1));
}

/// A lock named after the whole key would pass the 255 bytes one segment may
/// take, here and on stores such as MinIO.
#[tokio::test]
async fn a_long_key_can_be_locked() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    let key = format!("data/{}end", "abcdefghij/".repeat(20));
    let op = UpdateOp::create(key.clone(), &1i64).unwrap();

    let report = run_update(&*backend, &cipher(), vec![op]).await.unwrap();

    assert!(report.is_committed());
    assert_eq!(value(&backend, &key).await, Some(1));
    assert!(keys(&backend, ".conf/txn-update/.locks/").await.is_empty());
}

/// Two sweeps find the same orphan lock. The slower one, on a backend without
/// conditional deletes, must not delete the lock taken once the other freed it.
#[tokio::test]
async fn a_slow_sweep_keeps_the_lock_of_a_new_owner() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    let lock = format!("{UPDATES}.locks/a.json");
    let orphan = serde_json::json!({ "txn_id": "gone", "acquired_at_ms": 1 });
    assert_eq!(
        put_json(&*backend, &lock, &orphan, None, &cipher()).await.unwrap(),
        Cas::Ok
    );
    backend.inject(Call::DeleteCas, ".locks/", Fault::Unsupported);
    let (reached, resume) = backend.stall(Call::Get, "gone.json");
    let slow = tokio::spawn({
        let backend = Arc::clone(&backend);
        async move { sweep_updates(&backend).await }
    });
    reached.acquire().await.unwrap().forget();
    backend.inner.delete(&lock).await.unwrap().ensure_complete().unwrap();
    let taken = serde_json::json!({ "txn_id": "new", "acquired_at_ms": 2 });
    assert_eq!(
        put_json(&backend.inner, &lock, &taken, None, &cipher()).await.unwrap(),
        Cas::Ok
    );

    resume.add_permits(1);
    slow.await.unwrap();

    let (left, _) = get_json::<serde_json::Value>(&*backend, &lock, &cipher())
        .await
        .unwrap();
    assert_eq!(left, taken);
}

/// A record and its locks exactly as 0.6.3 and earlier wrote them.
async fn put_old_update_record(backend: &Faulty, etags: [&str; 2], locked: &[&str]) {
    let record = serde_json::json!({
        "txn_id": "old",
        "status": "Committed",
        "started_at_ms": 1,
        "ops": [
            { "key": "data/a", "value": 10, "expected_etag": etags[0] },
            { "key": "data/b", "value": 20, "expected_etag": etags[1] },
        ],
    });
    assert_eq!(
        put_json(backend, &format!("{UPDATES}old.json"), &record, None, &cipher())
            .await
            .unwrap(),
        Cas::Ok
    );
    for lock in locked {
        let held = serde_json::json!({ "txn_id": "old", "acquired_at_ms": 1 });
        assert_eq!(
            put_json(backend, &format!("{UPDATES}.locks/{lock}.json"), &held, None, &cipher())
                .await
                .unwrap(),
            Cas::Ok
        );
    }
}

/// The record outlives its transaction when its final, best-effort delete
/// doesn't land.
#[tokio::test]
async fn sweeping_a_finished_update_keeps_newer_writes() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    put(&backend, "data/a", 100).await;
    let op = UpdateOp::update("data/a".into(), &50i64, &etag(&backend, "data/a").await).unwrap();
    // Every unconditional delete, so this holds however the locks are released.
    backend.inject(Call::Delete, ".conf/txn-update/", Fault::Fail);
    backend.inject(Call::Delete, ".conf/txn-update/", Fault::Fail);
    assert!(run_update(&*backend, &cipher(), vec![op]).await.unwrap().is_committed());
    assert!(!keys(&backend, UPDATES).await.is_empty(), "the record is still there");
    backend.faults.lock().unwrap().clear();
    put(&backend, "data/a", 999).await;

    assert_eq!(sweep_updates(&backend).await, 1);

    assert_eq!(value(&backend, "data/a").await, Some(999));
    assert!(keys(&backend, UPDATES).await.is_empty());
}

/// Same with the lock left behind as well: only the record's `Applied` status
/// says that there is nothing more to write.
#[tokio::test]
async fn sweeping_a_finished_update_that_kept_its_lock_keeps_newer_writes() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    put(&backend, "data/a", 100).await;
    let op = UpdateOp::update("data/a".into(), &50i64, &etag(&backend, "data/a").await).unwrap();
    backend.inject(Call::Get, ".locks/", Fault::Fail);
    backend.inject(Call::Delete, ".conf/txn-update/", Fault::Fail);
    backend.inject(Call::Delete, ".conf/txn-update/", Fault::Fail);
    assert!(run_update(&*backend, &cipher(), vec![op]).await.unwrap().is_committed());
    assert_eq!(
        keys(&backend, UPDATES).await.len(),
        2,
        "record and lock are still there"
    );
    backend.faults.lock().unwrap().clear();
    put(&backend, "data/a", 999).await;

    assert_eq!(sweep_updates(&backend).await, 1);

    assert_eq!(value(&backend, "data/a").await, Some(999));
    assert!(keys(&backend, UPDATES).await.is_empty());
}

/// Same, but the locks were released and the record never got past
/// `Committed`, which is also what a record left by an older version is.
#[tokio::test]
async fn an_old_committed_record_without_locks_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    put(&backend, "data/a", 1).await;
    put(&backend, "data/b", 2).await;
    let etags = [etag(&backend, "data/a").await, etag(&backend, "data/b").await];
    put_old_update_record(&backend, [&etags[0], &etags[1]], &[]).await;
    put(&backend, "data/a", 999).await;
    put(&backend, "data/b", 999).await;

    assert_eq!(sweep_updates(&backend).await, 1);

    assert_eq!(value(&backend, "data/a").await, Some(999));
    assert_eq!(value(&backend, "data/b").await, Some(999));
    assert!(keys(&backend, UPDATES).await.is_empty());
}

#[tokio::test]
async fn an_old_committed_record_that_holds_its_locks_is_completed() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    put(&backend, "data/a", 1).await;
    put(&backend, "data/b", 2).await;
    let etags = [etag(&backend, "data/a").await, etag(&backend, "data/b").await];
    // Lock names are the base64 of `data/a` and `data/b`.
    put_old_update_record(&backend, [&etags[0], &etags[1]], &["ZGF0YS9h", "ZGF0YS9i"]).await;
    put(&backend, "data/a", 10).await;

    assert_eq!(sweep_updates(&backend).await, 1);

    assert_eq!(value(&backend, "data/a").await, Some(10));
    assert_eq!(value(&backend, "data/b").await, Some(20));
    assert!(keys(&backend, UPDATES).await.is_empty());
}

/// A record that failed before taking its lock must not release the one a
/// live transaction holds: that lock is what recovery goes by.
#[tokio::test]
async fn sweeping_a_record_keeps_a_lock_it_never_took() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    backend.inject(Call::Put, ".locks/", Fault::Fail);
    let create = |value: i64| vec![UpdateOp::create("data/a".into(), &value).unwrap()];
    assert!(run_update(&*backend, &cipher(), create(1)).await.is_err());
    // Long enough that the sweep below takes the failed record but not the
    // live one, with margin so that a loaded machine can't age the live one
    // past the cutoff too.
    tokio::time::sleep(Duration::from_secs(12)).await;
    let (reached, resume) = backend.stall(Call::Get, "data/a");
    let live = tokio::spawn({
        let backend = Arc::clone(&backend);
        let ops = create(2);
        async move { run_update(&*backend, &cipher(), ops).await }
    });
    reached.acquire().await.unwrap().forget();

    let swept = recover_stale_updates(&*backend, &cipher(), Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(swept.recovered, 1);
    assert_eq!(keys(&backend, ".conf/txn-update/.locks/").await.len(), 1);

    resume.add_permits(1);
    assert!(live.await.unwrap().unwrap().is_committed());
    assert_eq!(value(&backend, "data/a").await, Some(2));
    assert!(keys(&backend, UPDATES).await.is_empty());
}

/// The sweep writes the key from the record alone, and running again has to
/// recognize the value it wrote.
#[tokio::test]
async fn a_swept_update_keeps_a_type_json_cannot_hold() {
    use std::net::IpAddr;
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    let addresses = [IpAddr::from([10, 0, 0, 1]), IpAddr::from([10, 0, 0, 2])];
    let ops = vec![
        UpdateOp::create("data/a".into(), &Some(addresses[0])).unwrap(),
        UpdateOp::create("data/b".into(), &Some(addresses[1])).unwrap(),
    ];
    // `a` is written, `b` isn't.
    backend.inject(Call::Put, "data/b", Fault::Fail);
    let report = run_update(&*backend, &cipher(), ops).await.unwrap();
    assert_eq!(report.state, UpdateState::Unfinished);
    let written = etag(&backend, "data/a").await;

    tokio::time::sleep(Duration::from_millis(5)).await;
    let recovered = recover_stale_updates(&*backend, &cipher(), Duration::from_millis(1)).await;
    assert_eq!(recovered.unwrap().recovered, 1);
    for (key, address) in [("data/a", addresses[0]), ("data/b", addresses[1])] {
        let (stored, _) = get_json::<Option<IpAddr>>(&*backend, key, &cipher()).await.unwrap();
        assert_eq!(stored, Some(address));
    }
    assert_eq!(etag(&backend, "data/a").await, written, "written once is enough");
}

#[tokio::test]
async fn an_update_with_an_empty_key_is_refused_and_leaves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    let ops = vec![
        UpdateOp::create("data/a".into(), &1i64).unwrap(),
        UpdateOp::create(String::new(), &2i64).unwrap(),
    ];
    let error = run_update(&*backend, &cipher(), ops).await.err().unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
    assert!(keys(&backend, "").await.is_empty());
}

/// v0.6.3 stored the record of such a batch before it panicked.
#[tokio::test]
async fn the_record_of_an_update_with_an_empty_key_is_swept() {
    for status in ["Preparing", "Aborting"] {
        let dir = tempfile::tempdir().unwrap();
        let backend = Faulty::new(dir.path());
        let record = serde_json::json!({
            "txn_id": "00",
            "status": status,
            "started_at_ms": 1,
            "ops": [{ "key": "", "value": 1, "expected_etag": null }],
        });
        assert_eq!(
            put_json(&*backend, ".conf/txn-update/00.json", &record, None, &cipher())
                .await
                .unwrap(),
            Cas::Ok
        );

        assert_eq!(sweep_updates(&backend).await, 1, "{status}");
        assert!(keys(&backend, "").await.is_empty(), "{status}");
    }
}

#[tokio::test]
async fn a_batch_with_an_empty_key_is_refused_and_leaves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    let ops = vec![
        TxnOp::create("data/a".into(), &1i64).unwrap(),
        TxnOp::create(String::new(), &2i64).unwrap(),
    ];
    let error = txn::run(&*backend, &cipher(), ops).await.err().unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
    assert!(keys(&backend, "").await.is_empty());
}

/// `run` used to store the record of such a batch before failing. The one with
/// no hashes is v0.6.3's, where "data/a" may well be a retry's committed write.
#[tokio::test]
async fn the_record_of_a_batch_with_an_empty_key_is_swept() {
    for hashes in [Some(["0", "0"]), None] {
        let dir = tempfile::tempdir().unwrap();
        let backend = Faulty::new(dir.path());
        assert_eq!(
            put_json(&*backend, "data/a", &1i64, None, &cipher()).await.unwrap(),
            Cas::Ok
        );
        let mut record = serde_json::json!({
            "txn_id": "00",
            "status": "Preparing",
            "started_at_ms": 1,
            "ops": [{ "key": "", "value": 2 }, { "key": "data/a", "value": 1 }],
        });
        if let Some(hashes) = hashes {
            record["sealed_hashes"] = serde_json::json!(hashes);
        }
        assert_eq!(
            put_json(&*backend, ".conf/txn/00.json", &record, None, &cipher())
                .await
                .unwrap(),
            Cas::Ok
        );

        let swept = txn::recover_stale(&*backend, &cipher(), Duration::ZERO).await;
        assert_eq!(swept.unwrap(), 1, "{hashes:?}");
        // A record with hashes is looked at once more before it goes.
        tokio::time::sleep(Duration::from_millis(5)).await;
        let again = txn::recover_stale(&*backend, &cipher(), Duration::ZERO).await;
        assert_eq!(again.unwrap(), 0, "{hashes:?}");
        // One with hashes, never seen to end, leaves its keys behind to be checked.
        let left: &[&str] = if hashes.is_some() {
            &[".conf/txn-aborted/00.json", "data/a"]
        } else {
            &["data/a"]
        };
        assert_eq!(keys(&backend, "").await, left, "{hashes:?}");
    }
}

async fn put_damaged(backend: &Faulty, key: &str) {
    assert_eq!(backend.put_cas(key, b"damaged".to_vec(), None).await.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn an_unreadable_record_does_not_keep_later_transactions_from_being_rolled_back() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    // Record names are lowercase hex, so this one is listed first.
    put_damaged(&backend, ".conf/txn/!.json").await;
    backend.inject(Call::Put, "data/b", Fault::Fail);
    assert!(txn::run(&*backend, &cipher(), batch()).await.is_err());

    tokio::time::sleep(Duration::from_millis(5)).await;
    let swept = txn::recover_stale(&*backend, &cipher(), Duration::from_millis(1)).await;
    assert!(format!("{:#}", swept.unwrap_err()).contains(".conf/txn/!.json"));
    assert_eq!(value(&backend, "data/a").await, None);
}

#[tokio::test]
async fn an_unreadable_record_does_not_keep_later_updates_from_being_finished() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    put(&backend, "data/a", 1).await;
    put(&backend, "data/b", 2).await;
    let (a, b) = (etag(&backend, "data/a").await, etag(&backend, "data/b").await);
    put_old_update_record(&backend, [&a, &b], &["ZGF0YS9h", "ZGF0YS9i"]).await;
    put_damaged(&backend, ".conf/txn-update/!.json").await;

    tokio::time::sleep(Duration::from_millis(5)).await;
    let swept = recover_stale_updates(&*backend, &cipher(), Duration::from_millis(1)).await;
    assert!(format!("{:#}", swept.unwrap_err()).contains(".conf/txn-update/!.json"));
    assert_eq!(value(&backend, "data/a").await, Some(10));
    assert_eq!(value(&backend, "data/b").await, Some(20));
    let left = keys(&backend, ".conf/txn-update/").await;
    assert_eq!(left, [".conf/txn-update/!.json"], "record and locks are gone");
}

#[tokio::test]
async fn an_unreadable_record_does_not_turn_a_conflict_into_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    put_damaged(&backend, ".conf/txn/!.json").await;
    put(&backend, "data/b", 99).await;

    assert_eq!(txn::run(&*backend, &cipher(), batch()).await.unwrap(), Cas::Conflict);
    assert_eq!(value(&backend, "data/a").await, None);
}

/// Until the value is known to be stored elsewhere, the record has its only copy.
#[tokio::test]
async fn a_record_stays_until_what_can_not_be_written_is_set_aside() {
    const ASIDE: &str = ".conf/txn-update-aborted/";
    let dir = tempfile::tempdir().unwrap();
    let backend = Faulty::new(dir.path());
    // The engine takes it for `data/a`, and v0.7.0 committed it all the same.
    let key = "data//a";
    let record = serde_json::json!({
        "txn_id": "00",
        "status": "Committed",
        "started_at_ms": 1,
        "ops": [{ "key": key, "value": 5, "expected_etag": null }],
    });
    let lock = serde_json::json!({ "txn_id": "00", "acquired_at_ms": 1 });
    let encoded = base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, key);
    for (key, value) in [
        (format!("{UPDATES}00.json"), record),
        (format!("{UPDATES}.locks/{encoded}.json"), lock),
    ] {
        assert_eq!(
            put_json(&*backend, &key, &value, None, &cipher()).await.unwrap(),
            Cas::Ok
        );
    }
    let kept = keys(&backend, "").await;

    backend.inject(Call::Put, ASIDE, Fault::Fail);
    let swept = recover_stale_updates(&*backend, &cipher(), Duration::from_millis(1)).await;
    assert!(swept.is_err());
    assert_eq!(keys(&backend, "").await, kept);

    // Stored, but the sweep dies before it lets go of the lock.
    backend.inject(Call::DeleteCas, ".locks/", Fault::Fail);
    let swept = recover_stale_updates(&*backend, &cipher(), Duration::from_millis(1)).await;
    assert!(swept.is_err());
    assert_eq!(keys(&backend, UPDATES).await, kept);

    assert_eq!(sweep_updates(&backend).await, 1);
    let aside = format!("{ASIDE}00-0.json");
    assert_eq!(keys(&backend, "").await, [aside.as_str()]);
    let (value, _) = get_json::<serde_json::Value>(&*backend, &aside, &cipher())
        .await
        .unwrap();
    assert_eq!((&value["op"]["key"], &value["op"]["value"]), (&key.into(), &5.into()));
}
