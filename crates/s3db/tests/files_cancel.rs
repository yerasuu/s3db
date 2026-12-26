//! What a dropped future leaves on the `files` engine.
//!
//! What runs on the blocking pool goes on after its future is dropped. One blocking
//! thread, taken by a gate, is what a busy pool looks like, and makes the interleaving the
//! same every time.

#![allow(deprecated)]

use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, DeleteOutcome, FilesBackend, LocalEngine, LocalParams, UpdateOp, get_json,
    run_update,
};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::task::{Context, Waker};
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};

const KEY: &str = "n/k";
const MAX_STEPS: usize = 200;
/// Long enough for another client to get its write done, if no lock is in its way.
const HEAD_START: Duration = Duration::from_millis(500);

fn open(dir: &Path) -> Arc<FilesBackend> {
    let root = dir.to_string_lossy().into_owned();
    Arc::new(FilesBackend::new(&LocalParams::new(root, LocalEngine::Files)))
}

type Call = Pin<Box<dyn Future<Output = ()>>>;

/// The step of a dropped call that is queued and has not begun.
#[derive(Debug)]
struct Abandoned {
    let_go: Sender<()>,
    ran: Receiver<()>,
}

impl Abandoned {
    fn let_it_run(&self) {
        let _ = self.let_go.send(());
        self.ran.recv().unwrap();
    }
}

/// Drops `call` when its `step`th blocking operation has been queued and not begun, and
/// hands that to `meanwhile`, which has [`HEAD_START`] to do something before it runs: it
/// may be waiting for a lock that the operation has. `false` if the call ended first.
fn drop_at(slow: &Runtime, mut call: Call, step: usize, meanwhile: impl FnOnce(Abandoned) + Send) -> bool {
    let _in_runtime = slow.enter();
    let mut context = Context::from_waker(Waker::noop());
    for at in 0..MAX_STEPS {
        let (open_gate, gate) = channel::<()>();
        let gate = slow.spawn_blocking(move || gate.recv());
        let polled = call.as_mut().poll(&mut context);
        let run_queued = || {
            open_gate.send(()).unwrap();
            slow.block_on(async { gate.await.unwrap().unwrap() });
            slow.block_on(slow.spawn_blocking(|| ())).unwrap();
        };
        if at == step && polled.is_pending() {
            drop(call);
            let (let_go, asked) = channel();
            let (told, ran) = channel();
            std::thread::scope(|scope| {
                scope.spawn(move || meanwhile(Abandoned { let_go, ran }));
                let _ = asked.recv_timeout(HEAD_START);
                run_queued();
                let _ = told.send(());
            });
            return true;
        }
        run_queued();
        if polled.is_ready() {
            return false;
        }
    }
    panic!("the call never ended");
}

fn runtimes() -> (Runtime, Runtime) {
    let slow = Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let other = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    (slow, other)
}

/// A key at `v1`, read by whoever is about to call.
fn at_v1(other: &Runtime, dir: &Path) -> String {
    let db = open(dir);
    other.block_on(async {
        assert_eq!(db.put_cas(KEY, b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
        db.get(KEY).await.unwrap().1.unwrap()
    })
}

/// Another client stores `v2` over whatever there is, and is told that it is stored.
fn store_v2(other: &Runtime, dir: &Path) {
    let db = open(dir);
    other.block_on(async {
        // The dropped call may land in between, once.
        for _ in 0..2 {
            let (_, etag) = db.get(KEY).await.unwrap();
            if db.put_cas(KEY, b"v2".to_vec(), etag.as_deref()).await.unwrap() == Cas::Ok {
                return;
            }
        }
        panic!("v2 was never stored");
    });
}

/// Runs `call` once per step it can be dropped at, and says after which ones the `v2` that
/// another client stored later isn't what is read.
fn steps_losing_v2(call: impl Fn(Arc<FilesBackend>, String) -> Call) -> Vec<(usize, String)> {
    let mut lost = Vec::new();
    for step in 0..MAX_STEPS {
        let dir = tempfile::tempdir().unwrap();
        let (slow, other) = runtimes();
        let etag = at_v1(&other, dir.path());
        if !drop_at(&slow, call(open(dir.path()), etag), step, |abandoned| {
            store_v2(&other, dir.path());
            abandoned.let_it_run();
        }) {
            assert!(step > 3, "the call wasn't cut anywhere");
            return lost;
        }
        let (body, etag) = other.block_on(open(dir.path()).get(KEY)).unwrap();
        if body != b"v2" {
            lost.push((step, format!("{:?} {etag:?}", String::from_utf8_lossy(&body))));
        }
    }
    panic!("the call never ended");
}

#[test]
fn a_dropped_delete_cas_never_deletes_a_later_version() {
    let lost = steps_losing_v2(|db, etag| {
        Box::pin(async move {
            let _ = db.delete_cas(KEY, &etag).await.unwrap();
        })
    });
    assert!(lost.is_empty(), "an acknowledged v2 was gone after a drop at {lost:?}");
}

#[test]
fn a_dropped_delete_never_deletes_a_later_version() {
    let lost = steps_losing_v2(|db, _| {
        Box::pin(async move {
            let _ = db.delete(KEY).await.unwrap();
        })
    });
    assert!(lost.is_empty(), "an acknowledged v2 was gone after a drop at {lost:?}");
}

/// Lets the abandoned step run once a transaction has committed, right before it writes
/// `key`.
#[derive(Debug)]
struct AtApply {
    inner: Arc<FilesBackend>,
    key: &'static str,
    abandoned: Mutex<Option<Abandoned>>,
}

#[async_trait::async_trait]
impl Backend for AtApply {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        if key == self.key
            && let Some(abandoned) = self.abandoned.lock().unwrap().take()
        {
            abandoned.let_it_run();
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
}

/// The directory of `data/a/b` would be where the transaction has to put `data/a`.
#[test]
fn a_dropped_creation_never_takes_the_place_of_a_committed_key() {
    let mut lost = Vec::new();
    let mut committed = 0;
    for step in 0..MAX_STEPS {
        let dir = tempfile::tempdir().unwrap();
        let (slow, other) = runtimes();
        let db = open(dir.path());
        let call = Box::pin(async move {
            let _ = db.put_cas("data/a/b", b"below".to_vec(), None).await.unwrap();
        });
        let done = Mutex::new(false);
        let cipher = Cipher::from_key(&[7; 32], CipherAlgorithm::default());
        let dropped = drop_at(&slow, call, step, |abandoned| {
            let racing = AtApply {
                inner: open(dir.path()),
                key: "data/a",
                abandoned: Mutex::new(Some(abandoned)),
            };
            let ops = vec![UpdateOp::create("data/a".into(), &2i64).unwrap()];
            let ran = other.block_on(run_update(&racing, &cipher, ops));
            *done.lock().unwrap() = ran.is_ok_and(|report| report.is_committed());
        });
        if !dropped {
            assert!(committed > 0, "the transaction never got through");
            assert!(lost.is_empty(), "a committed value was lost after a drop at {lost:?}");
            return;
        }
        if *done.lock().unwrap() {
            committed += 1;
            let read = other.block_on(get_json::<i64>(&*open(dir.path()), "data/a", &cipher));
            if !read.is_ok_and(|(value, _)| value == 2) {
                lost.push(step);
            }
        }
    }
    panic!("the call never ended");
}
