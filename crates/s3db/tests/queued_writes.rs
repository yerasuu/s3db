//! Writes to the local disk that still wait for a thread when whoever asked for them, and whatever kept others out
//! meanwhile, are gone. In a process of its own, as it takes up the threads that all the runtimes of one share.

#![cfg(all(feature = "streaming", target_os = "linux"))]

use async_trait::async_trait;
use s3db::{
    Acknowledge, Backend, CacheBacking, CacheConfig, CachedBackend, Cas, Cipher, CipherAlgorithm, DeleteOutcome,
    ErrorKind, LocalBackend, LocalEngine, LocalParams, SpooledBackend, Table, TableConfig, WriterAccess,
};
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{Notify, Semaphore};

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

/// A store in which every key has the same value. Each read of one says that it is there, and waits for a permit.
#[derive(Debug)]
struct Fixed {
    reading: Notify,
    permits: Semaphore,
}

impl Fixed {
    fn new(permits: usize) -> Arc<Self> {
        Arc::new(Fixed {
            reading: Notify::new(),
            permits: Semaphore::new(permits),
        })
    }
}

#[async_trait]
impl Backend for Fixed {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, _key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.reading.notify_one();
        self.permits.acquire().await?.forget();
        Ok((b"already there".to_vec(), Some("\"1\"".to_string())))
    }

    async fn put_cas(&self, _key: &str, _body: Vec<u8>, _expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        Ok(Cas::Conflict)
    }

    async fn delete(&self, _key: &str) -> anyhow::Result<DeleteOutcome> {
        anyhow::bail!("nothing is deleted")
    }

    async fn delete_many(&self, _keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        anyhow::bail!("nothing is deleted")
    }

    async fn list_prefix(&self, _prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        Ok(Vec::new())
    }

    async fn get_range(&self, _key: &str, _offset: u64, _len: u64) -> anyhow::Result<Vec<u8>> {
        anyhow::bail!("nothing is read by range")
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

fn files_set_aside(spool: &Path) -> Vec<PathBuf> {
    let Ok(found) = std::fs::read_dir(spool.join("rejected")) else {
        return Vec::new();
    };
    found.map(|entry| entry.unwrap().path()).collect()
}

/// Were another sweep to set it aside meanwhile, the file would come back after somebody had dealt with it.
#[test]
fn a_dropped_sweep_has_a_write_until_it_is_set_aside() {
    let _alone = alone();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let store = Fixed::new(0);
    let db = SpooledBackend::new(store.clone(), &root);
    let (full, other) = (runtime(), runtime());
    full.block_on(db.enqueue("k", b"late".to_vec(), None)).unwrap();
    let mut sweep = Box::pin(db.recover_pending());
    full.block_on(async {
        tokio::select! {
            _ = &mut sweep => panic!("the sweep didn't read the key"),
            () = store.reading.notified() => {}
        }
    });
    let stuck = Stuck::new(full, dir.path());
    store.permits.add_permits(1);
    // The next job after the read is the one that sets the write aside.
    stuck
        .runtime
        .block_on(async { assert!(futures::poll!(&mut sweep).is_pending()) });
    assert_eq!(store.permits.available_permits(), 0);
    drop(sweep);

    store.permits.add_permits(8);
    let _ = other.block_on(db.recover_pending()).unwrap();
    for file in files_set_aside(&root) {
        std::fs::remove_file(file).unwrap();
    }
    stuck.release();
    let late = files_set_aside(&root).len();
    let swept = other.block_on(db.recover_pending()).unwrap();
    assert_eq!(late, swept.set_aside, "a write that was dealt with is back");
    assert_eq!(files_set_aside(&root).len(), 1);
}

#[test]
fn a_dropped_cache_leaves_no_directory_behind() {
    let _alone = alone();
    let dir = tempfile::tempdir().unwrap();
    let parent = dir.path().join("cache");
    let instances = || {
        let found = std::fs::read_dir(&parent).unwrap().map(|entry| entry.unwrap());
        found.filter(|entry| entry.path().is_dir()).count()
    };
    let config = CacheConfig::default().with_backing(CacheBacking::disk(&parent));
    let db = CachedBackend::new(Fixed::new(1), config);
    let stuck = Stuck::new(runtime(), dir.path());
    stuck.runtime.block_on(async {
        let mut get = db.get("k");
        assert!(futures::poll!(&mut get).is_pending());
    });
    assert_eq!(instances(), 1);
    drop(db);
    stuck.release();
    assert_eq!(instances(), 0);
}
