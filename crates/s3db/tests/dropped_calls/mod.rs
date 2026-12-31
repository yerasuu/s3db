//! Calls to the local engines whose future is dropped halfway.
//!
//! What runs on the blocking pool goes on after its future is dropped. One blocking
//! thread, taken by a gate, is what a busy pool looks like, and makes the interleaving the
//! same every time. A step that waits that long would be run on a thread of the library's own,
//! so those are taken as well, see [`take_all_rescue_threads`].

#![allow(deprecated)]

use s3db::{Backend, Cas, FilesBackend, LocalBackend, LocalEngine, LocalParams, RedbBackend};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Waker};
use std::time::{Duration, Instant};
use tokio::runtime::{Builder, Runtime};

pub const KEY: &str = "n/k";
pub const MAX_STEPS: usize = 200;
/// Long enough for another client to get its write done, if no lock is in its way.
const HEAD_START: Duration = Duration::from_millis(500);

pub trait Engine: Backend + Sized {
    /// Another client of the bucket in `dir`, which shares nothing with the rest.
    fn open(dir: &Path) -> Arc<Self>;
}

impl Engine for FilesBackend {
    fn open(dir: &Path) -> Arc<Self> {
        let root = dir.to_string_lossy().into_owned();
        Arc::new(FilesBackend::new(&LocalParams::new(root, LocalEngine::Files)))
    }
}

impl Engine for RedbBackend {
    fn open(dir: &Path) -> Arc<Self> {
        let root = dir.to_string_lossy().into_owned();
        Arc::new(RedbBackend::new(&LocalParams::new(root, LocalEngine::Redb)))
    }
}

pub type Call = Pin<Box<dyn Future<Output = ()>>>;

/// The step of a dropped call that is queued and has not begun.
#[derive(Debug)]
pub struct Abandoned {
    let_go: Sender<()>,
    ran: Receiver<()>,
}

impl Abandoned {
    pub fn let_it_run(&self) {
        let _ = self.let_go.send(());
        self.ran.recv().unwrap();
    }
}

/// Leaves the library no thread of its own to run what the pool doesn't get to, until this
/// process ends: each has a job that never ends.
fn take_all_rescue_threads() {
    /// More than there can be.
    const JOBS: usize = 64;
    static TAKEN: OnceLock<Runtime> = OnceLock::new();
    TAKEN.get_or_init(|| {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("bucket").to_string_lossy().into_owned();
        let db = Arc::new(LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb)));
        let full = Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        assert_eq!(full.block_on(db.put_cas(KEY, b"v".to_vec(), None)).unwrap(), Cas::Ok);
        full.spawn_blocking(|| {
            loop {
                std::thread::park();
            }
        });
        for _ in 0..JOBS {
            full.spawn(s3db_crypto::blocking::run(|| {
                loop {
                    std::thread::park();
                }
            }));
        }
        let deadline = Instant::now() + Duration::from_secs(60);
        // Until a call gets none any more.
        while full
            .block_on(async { tokio::time::timeout(Duration::from_secs(1), db.get(KEY)).await })
            .is_ok()
        {
            assert!(Instant::now() < deadline, "there is always another thread");
        }
        full
    });
}

/// Drops `call` when its `step`th blocking operation has been queued and not begun, and
/// hands that to `meanwhile`, which has [`HEAD_START`] to do something before it runs: it
/// may be waiting for a lock that the operation has. `false` if the call ended first.
pub fn drop_at(slow: &Runtime, mut call: Call, step: usize, meanwhile: impl FnOnce(Abandoned) + Send) -> bool {
    take_all_rescue_threads();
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

pub fn runtimes() -> (Runtime, Runtime) {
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
pub fn at_v1<B: Engine>(other: &Runtime, dir: &Path) -> String {
    let db = B::open(dir);
    other.block_on(async {
        assert_eq!(db.put_cas(KEY, b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
        db.get(KEY).await.unwrap().1.unwrap()
    })
}

/// Another client stores `v2` over whatever there is, and is told that it is stored.
pub fn store_v2<B: Engine>(other: &Runtime, dir: &Path) {
    let db = B::open(dir);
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
pub fn steps_losing_v2<B: Engine>(call: impl Fn(Arc<B>, String) -> Call) -> Vec<(usize, String)> {
    let mut lost = Vec::new();
    for step in 0..MAX_STEPS {
        let dir = tempfile::tempdir().unwrap();
        let (slow, other) = runtimes();
        let etag = at_v1::<B>(&other, dir.path());
        if !drop_at(&slow, call(B::open(dir.path()), etag), step, |abandoned| {
            store_v2::<B>(&other, dir.path());
            abandoned.let_it_run();
        }) {
            assert!(step > 0, "the call wasn't cut anywhere");
            return lost;
        }
        let (body, etag) = other.block_on(B::open(dir.path()).get(KEY)).unwrap();
        if body != b"v2" {
            lost.push((step, format!("{:?} {etag:?}", String::from_utf8_lossy(&body))));
        }
    }
    panic!("the call never ended");
}
