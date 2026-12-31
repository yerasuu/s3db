//! `a` and `a/b` written at the same time on the `files` engine, which can only
//! hold one of them: one writer wins, the other is told, and neither a lock nor
//! a record stays behind.
#![allow(deprecated)]

use futures::future::BoxFuture;
use s3db::txn::{self, TxnOp};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, DeleteOutcome, LocalBackend, LocalEngine, LocalParams, NoopMetrics,
    ResilienceConfig, UpdateOp, build_resilient_backend, get_json, put_json, recover_stale_updates, run_update,
};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What a [`run_update`] is about to do when somebody else gets in between.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    /// Read a key it has locked.
    Check,
    Commit,
    /// Write the first key, once committed.
    Apply,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Writer {
    Update,
    Run,
    Plain,
    #[cfg(feature = "streaming")]
    Stream,
}

const WRITERS: &[Writer] = &[
    Writer::Update,
    Writer::Run,
    Writer::Plain,
    #[cfg(feature = "streaming")]
    Writer::Stream,
];

/// Both orders, and with a level in between.
const CLASHES: [(&str, &str); 4] = [
    ("data/a", "data/a/b"),
    ("data/a/b", "data/a"),
    ("data/a", "data/a/b/c"),
    ("data/a/b/c", "data/a"),
];

/// A `files` backend that runs `other` once, right before `step`.
struct Interrupted {
    inner: Arc<dyn Backend>,
    step: Step,
    other: Mutex<Option<BoxFuture<'static, ()>>>,
}

impl std::fmt::Debug for Interrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Interrupted")
    }
}

impl Interrupted {
    async fn reached(&self, step: Step) {
        if step != self.step {
            return;
        }
        let other = self.other.lock().unwrap().take();
        if let Some(other) = other {
            // In a task of its own, as another process would be.
            tokio::spawn(other).await.unwrap();
        }
    }
}

#[async_trait::async_trait]
impl Backend for Interrupted {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        if key.starts_with("data/") {
            self.reached(Step::Check).await;
        }
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        if key.starts_with("data/") {
            self.reached(Step::Apply).await;
        } else if key.starts_with(".conf/txn-update/") && expected_etag.is_some() {
            // The first replacement of a record is the one that commits it.
            self.reached(Step::Commit).await;
        }
        self.inner.put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete(key).await
    }

    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> anyhow::Result<Cas> {
        self.inner.delete_cas(key, expected_etag).await
    }

    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> anyhow::Result<()> {
        self.inner.put_stream(key, source).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> anyhow::Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

fn files(root: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Files,
    )))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

async fn keys(backend: &dyn Backend) -> Vec<String> {
    let listed = backend.list_prefix("").await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

/// Whether `writer` got to create `key`.
async fn create(backend: &dyn Backend, writer: Writer, key: &str) -> bool {
    match writer {
        Writer::Update => {
            let ops = vec![UpdateOp::create(key.into(), &2i64).unwrap()];
            run_update(backend, &cipher(), ops)
                .await
                .is_ok_and(|report| report.is_committed())
        }
        Writer::Run => {
            let ops = vec![TxnOp::create(key.into(), &2i64).unwrap()];
            let done = txn::run(backend, &cipher(), ops).await.is_ok_and(|cas| cas == Cas::Ok);
            // The first sweep undoes a failed one, the second forgets it.
            for _ in 0..2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
                let swept = txn::recover_stale(backend, &cipher(), Duration::from_millis(1)).await;
                swept.unwrap();
            }
            done
        }
        Writer::Plain => put_json(backend, key, &2i64, None, &cipher())
            .await
            .is_ok_and(|cas| cas == Cas::Ok),
        #[cfg(feature = "streaming")]
        Writer::Stream => {
            let source = tempfile::NamedTempFile::new().unwrap();
            backend.put_stream(key, source.path()).await.is_ok()
        }
    }
}

/// `backend` with `other` creating `key` right before `step`, and whether it
/// could, once it has tried.
fn interrupted(
    backend: &Arc<dyn Backend>,
    step: Step,
    other: Writer,
    key: &'static str,
) -> (Arc<dyn Backend>, Arc<Mutex<Option<bool>>>) {
    let outcome = Arc::new(Mutex::new(None));
    let (told, inner) = (outcome.clone(), backend.clone());
    let action = async move {
        let created = create(&*inner, other, key).await;
        *told.lock().unwrap() = Some(created);
    };
    let interrupted = Interrupted {
        inner: backend.clone(),
        step,
        other: Mutex::new(Some(Box::pin(action))),
    };
    (Arc::new(interrupted), outcome)
}

async fn assert_nothing_left(backend: &dyn Backend, stored: &[&str], case: &str) {
    assert_eq!(keys(backend).await, stored, "{case}");
    tokio::time::sleep(Duration::from_millis(5)).await;
    let swept = recover_stale_updates(backend, &cipher(), Duration::from_millis(1)).await;
    assert_eq!(swept.unwrap().recovered, 0, "{case}");
}

#[tokio::test]
async fn an_update_racing_a_clashing_creation_never_gets_stuck() {
    for step in [Step::Check, Step::Commit, Step::Apply] {
        for (mine, theirs) in CLASHES {
            for &other in WRITERS {
                for decorated in [false, true] {
                    let case = format!("{other:?} of {theirs} before {step:?} of {mine}, decorated: {decorated}");
                    let dir = tempfile::tempdir().unwrap();
                    let spool = tempfile::tempdir().unwrap();
                    let backend = files(dir.path());
                    let (mut racing, created) = interrupted(&backend, step, other, theirs);
                    if decorated {
                        let config = {
                            let mut built = ResilienceConfig::default();
                            built.local_dir = spool.path().into();
                            built
                        };
                        racing = build_resilient_backend(racing, config, Arc::new(NoopMetrics)).backend;
                    }

                    let applied = create(&*racing, Writer::Update, mine).await;
                    let created = created.lock().unwrap().expect("never got to that step");
                    assert_ne!(applied, created, "{case}");
                    assert_nothing_left(&*backend, &[if applied { mine } else { theirs }], &case).await;
                }
            }
        }
    }
}

/// The delete makes room for the other key, but the update still owes its value.
#[tokio::test]
async fn a_key_deleted_while_it_is_updated_is_not_replaced_by_one_below_it() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    assert_eq!(
        put_json(&*backend, "data/a", &1i64, None, &cipher()).await.unwrap(),
        Cas::Ok
    );
    let etag = backend.get("data/a").await.unwrap().1.unwrap();
    let inner = backend.clone();
    let racing = Interrupted {
        inner: backend.clone(),
        step: Step::Apply,
        other: Mutex::new(Some(Box::pin(async move {
            inner.delete("data/a").await.unwrap().ensure_complete().unwrap();
            assert!(!create(&*inner, Writer::Plain, "data/a/b").await);
            // Expecting a version it never had: no creation, and no trace of one.
            let stale = inner.put_cas("data/a/b", vec![1], Some("1")).await;
            assert_eq!(stale.unwrap(), Cas::Conflict);
        }))),
    };

    let ops = vec![UpdateOp::update("data/a".into(), &3i64, &etag).unwrap()];
    assert!(run_update(&racing, &cipher(), ops).await.unwrap().is_committed());
    assert_eq!(get_json::<i64>(&*backend, "data/a", &cipher()).await.unwrap().0, 3);
    assert_nothing_left(&*backend, &["data/a"], "").await;
}

/// An update that gives up leaves the names it would have needed free.
#[tokio::test]
async fn an_update_that_loses_reserves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let (racing, created) = interrupted(&backend, Step::Commit, Writer::Plain, "data/z");
    let ops = ["data/a/b", "data/z/b"].map(|key| UpdateOp::create(key.into(), &1i64).unwrap());

    assert!(
        !run_update(&*racing, &cipher(), ops.into())
            .await
            .unwrap()
            .is_committed()
    );
    assert_eq!(*created.lock().unwrap(), Some(true));
    assert!(create(&*backend, Writer::Plain, "data/a").await);
    assert_nothing_left(&*backend, &["data/a", "data/z"], "").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_clashing_updates_at_once_at_most_one_is_applied() {
    for round in 0..40 {
        let dir = tempfile::tempdir().unwrap();
        let backend = files(dir.path());
        let [upper, lower] = ["data/a", "data/a/b"].map(|key| {
            let backend = backend.clone();
            tokio::spawn(async move { create(&*backend, Writer::Update, key).await })
        });
        let (upper, lower) = (upper.await.unwrap(), lower.await.unwrap());
        let stored: &[&str] = match (upper, lower) {
            (true, false) => &["data/a"],
            (false, true) => &["data/a/b"],
            (false, false) => &[],
            (true, true) => panic!("round {round}: both applied"),
        };
        assert_nothing_left(&*backend, stored, &format!("round {round}")).await;
    }
}
