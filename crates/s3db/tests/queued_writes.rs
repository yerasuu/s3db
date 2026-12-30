//! Writes to the local disk that still wait for a thread when whoever asked for them, and whatever kept others out
//! meanwhile, are gone. In a process of its own, as it takes up the threads that all the runtimes of one share.

#![cfg(all(feature = "streaming", target_os = "linux"))]

use s3db::{
    Acknowledge, Backend, Cas, Cipher, CipherAlgorithm, ErrorKind, LocalBackend, LocalEngine, LocalParams, Table,
    TableConfig, WriterAccess,
};
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};
use tokio::runtime::{Builder, Runtime};

/// How many jobs that a pool doesn't begin are run elsewhere at once: `RESCUERS` in `src/blocking.rs`.
const RESCUERS: usize = 16;

/// The tests here would take the threads from each other.
fn alone() -> MutexGuard<'static, ()> {
    static ALONE: Mutex<()> = Mutex::new(());
    ALONE.lock().unwrap_or_else(PoisonError::into_inner)
}

fn runtime() -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

fn local(root: &Path) -> Arc<LocalBackend> {
    let root = root.to_string_lossy().into_owned();
    Arc::new(LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb)))
}

/// A runtime whose jobs for the disk stay queued: its thread for them is taken, and so are those that would step in.
struct Stuck {
    _gate: mpsc::Sender<()>,
    /// Nobody empties them, so each has a job that can't go on writing to it.
    _pipes: Vec<File>,
    // Declared last: dropping it waits for the jobs that the others hold up.
    runtime: Runtime,
}

impl Stuck {
    fn new(runtime: Runtime, dir: &Path) -> Self {
        let db = local(&dir.join("pipes.bucket"));
        // More than a pipe holds.
        let stored = runtime.block_on(db.put_cas("large", vec![1; 1024 * 1024], None));
        assert_eq!(stored.unwrap(), Cas::Ok);
        let (_gate, opened) = mpsc::channel::<()>();
        let (sender, taken) = mpsc::channel();
        runtime.spawn_blocking(move || {
            sender.send(()).unwrap();
            let _ = opened.recv();
        });
        taken.recv().unwrap();
        let paths: Vec<PathBuf> = (0..RESCUERS).map(|n| dir.join(format!("pipe-{n}"))).collect();
        assert!(Command::new("mkfifo").args(&paths).status().unwrap().success());
        for path in paths.clone() {
            let db = db.clone();
            // Ends with an error, once nobody has the pipe open to read it.
            runtime.spawn(async move { db.get_stream("large", &path).await });
        }
        let pipes = paths.iter().map(|path| {
            let mut pipe = File::open(path).unwrap();
            // By then the job is there, and not still to come.
            pipe.read_exact(&mut [0]).unwrap();
            pipe
        });
        Stuck {
            _gate,
            _pipes: pipes.collect(),
            runtime,
        }
    }

    /// Returns once all that was queued is done.
    fn release(self) {
        drop(self);
    }
}

#[test]
fn a_log_stays_locked_until_a_dropped_write_to_it_has_landed() {
    let _alone = alone();
    let dir = tempfile::tempdir().unwrap();
    let bucket = local(&dir.path().join("bucket"));
    let log = dir.path().join("t.wal");
    let open = async || {
        let cipher = Cipher::from_key(&[7; 32], CipherAlgorithm::default());
        let config = TableConfig::new(bucket.clone(), cipher, "t", log.clone());
        Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog).await
    };
    let (full, other) = (runtime(), runtime());
    let table = full.block_on(open()).unwrap();
    full.block_on(table.put(b"a".to_vec(), b"1".to_vec())).unwrap();
    let stuck = Stuck::new(full, dir.path());
    stuck.runtime.block_on(async {
        let mut put = Box::pin(table.put(b"b".to_vec(), b"2".to_vec()));
        assert!(futures::poll!(&mut put).is_pending());
    });
    drop(table);

    let refused = other.block_on(open()).map(drop);
    let refused = refused.expect_err("opened with a write to its log still to come");
    assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{refused:#}");

    stuck.release();
    let table = other.block_on(open()).unwrap();
    for (key, value) in [(b"a", b"1"), (b"b", b"2")] {
        assert_eq!(other.block_on(table.get(key)).unwrap(), Some(value.to_vec()));
    }
}
