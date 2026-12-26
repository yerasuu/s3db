//! Waiting for a lock of the `files` engine takes no thread from the blocking pool, which
//! whoever has the lock needs to finish. With one that did, a full pool never emptied:
//! the writes were neither stored nor failed. A pool of one or two threads is one that is
//! easily full.
#![allow(deprecated)]

use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, LocalBackend, LocalEngine, LocalParams, UpdateOp, get_json, run_update,
};
use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::runtime::Builder;

const CALLERS: usize = 40;
const PATIENCE: Duration = Duration::from_secs(60);

fn open(dir: &Path, engine: LocalEngine) -> Arc<LocalBackend> {
    let root = dir.to_string_lossy().into_owned();
    Arc::new(LocalBackend::new(&LocalParams::new(root, engine)))
}

fn files(dir: &Path) -> Arc<LocalBackend> {
    open(dir, LocalEngine::Files)
}

/// Runs `work` with so many blocking threads, and fails if it doesn't end.
fn with_pool<T: Send + 'static>(threads: usize, work: impl Future<Output = T> + Send + 'static) -> T {
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(threads)
        .enable_all()
        .build()
        .unwrap();
    let ended = runtime.block_on(async { tokio::time::timeout(PATIENCE, tokio::spawn(work)).await });
    // Dropping it would wait for the threads that are stuck.
    runtime.shutdown_background();
    ended.expect("it hangs with a full pool").unwrap()
}

/// Counts up a number stored at `key`, from whatever it is.
async fn count_up(db: &dyn Backend, key: &str) {
    loop {
        let (body, etag) = db.get(key).await.unwrap();
        let count: u64 = String::from_utf8(body).unwrap().parse().unwrap_or(0);
        let next = (count + 1).to_string().into_bytes();
        if db.put_cas(key, next, etag.as_deref()).await.unwrap() == Cas::Ok {
            return;
        }
    }
}

fn counted_by_many(threads: usize, engine: LocalEngine, backends: usize) {
    let dir = tempfile::tempdir().unwrap();
    let dbs: Vec<_> = (0..backends).map(|_| open(dir.path(), engine)).collect();
    let body = with_pool(threads, async move {
        let calls: Vec<_> = (0..CALLERS)
            .map(|at| {
                let db = dbs[at % dbs.len()].clone();
                tokio::spawn(async move { count_up(&*db, "n/k").await })
            })
            .collect();
        for call in calls {
            call.await.unwrap();
        }
        dbs[0].get("n/k").await.unwrap().0
    });
    assert_eq!(body, CALLERS.to_string().into_bytes(), "{threads} threads");
}

#[test]
fn many_writers_of_one_key_all_get_to_write() {
    for threads in [1, 4] {
        counted_by_many(threads, LocalEngine::Files, 1);
    }
}

/// As several processes would, they only have the lock file in common.
#[test]
fn many_writers_of_one_key_through_several_backends_all_get_to_write() {
    for threads in [1, 4] {
        counted_by_many(threads, LocalEngine::Files, 4);
    }
}

/// It waits for its writers on that pool too, but whoever writes already has its thread.
#[test]
fn many_writers_of_one_key_of_the_redb_engine_all_get_to_write() {
    for threads in [1, 4] {
        counted_by_many(threads, LocalEngine::Redb, 1);
    }
}

/// Every delete takes the lock of its key and then the one of the whole bucket.
#[test]
fn many_deletes_at_once_all_end() {
    for threads in [1, 4] {
        let dir = tempfile::tempdir().unwrap();
        let db = files(dir.path());
        let left = with_pool(threads, async move {
            let calls: Vec<_> = (0..CALLERS)
                .map(|at| {
                    let db = db.clone();
                    tokio::spawn(async move {
                        let key = format!("d{at}/k");
                        assert_eq!(db.put_cas(&key, vec![1], None).await.unwrap(), Cas::Ok);
                        db.delete(&key).await.unwrap().ensure_complete().unwrap();
                    })
                })
                .collect();
            for call in calls {
                call.await.unwrap();
            }
            db.list_prefix("").await.unwrap().len()
        });
        assert_eq!(left, 0, "{threads} threads");
    }
}

#[test]
fn many_transactions_over_the_same_keys_all_end() {
    let dir = tempfile::tempdir().unwrap();
    let db = files(dir.path());
    let (committed, stored) = with_pool(1, async move {
        let calls: Vec<_> = (0..CALLERS)
            .map(|at| {
                let db = db.clone();
                tokio::spawn(async move {
                    let cipher = Cipher::from_key(&[7; 32], CipherAlgorithm::default());
                    let value = i64::try_from(at).unwrap() + 1;
                    let ops = ["t/a", "t/b", "u/c"].map(|key| UpdateOp::create(key.into(), &value).unwrap());
                    // The others find a key locked, or there already.
                    let ran = run_update(&*db, &cipher, ops.into()).await;
                    ran.is_ok_and(|report| report.is_committed()).then_some(value)
                })
            })
            .collect();
        let mut committed = Vec::new();
        for call in calls {
            committed.extend(call.await.unwrap());
        }
        let cipher = Cipher::from_key(&[7; 32], CipherAlgorithm::default());
        let mut stored = Vec::new();
        for key in ["t/a", "t/b", "u/c"] {
            stored.push(get_json::<i64>(&*db, key, &cipher).await.unwrap().0);
        }
        (committed, stored)
    });
    assert!(committed.len() <= 1, "{committed:?}");
    assert_eq!(stored, [committed.first().copied().unwrap_or(0); 3]);
}

/// Another process may keep its lock for long. Only the calls for that key wait.
#[test]
fn a_key_locked_by_another_process_only_holds_up_its_own_calls() {
    let dir = tempfile::tempdir().unwrap();
    let db = files(dir.path());
    let lock_path = dir.path().join("a/locked.s3dblock");
    with_pool(1, async move {
        assert_eq!(db.put_cas("a/locked", vec![1], None).await.unwrap(), Cas::Ok);
        let theirs = std::fs::File::options().write(true).open(lock_path).unwrap();
        theirs.lock().unwrap();
        let reads: Vec<_> = (0..CALLERS)
            .map(|_| {
                let db = db.clone();
                tokio::spawn(async move { db.get("a/locked").await.unwrap().0 })
            })
            .collect();
        for at in 0..5 {
            assert_eq!(db.put_cas(&format!("a/{at}"), vec![2], None).await.unwrap(), Cas::Ok);
        }
        assert!(reads.iter().all(|read| !read.is_finished()));
        drop(theirs);
        for read in reads {
            assert_eq!(read.await.unwrap(), [1]);
        }
    });
}

/// Readers share the lock, so together they could keep it for ever.
#[test]
fn a_writer_gets_its_turn_among_readers_that_never_stop() {
    let dir = tempfile::tempdir().unwrap();
    let db = files(dir.path());
    with_pool(4, async move {
        assert_eq!(db.put_cas("k", b"0".to_vec(), None).await.unwrap(), Cas::Ok);
        let done = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..CALLERS)
            .map(|_| {
                let (db, done) = (db.clone(), done.clone());
                tokio::spawn(async move {
                    while !done.load(Ordering::SeqCst) {
                        db.get("k").await.unwrap();
                    }
                })
            })
            .collect();
        for _ in 0..10 {
            count_up(&*db, "k").await;
        }
        done.store(true, Ordering::SeqCst);
        for reader in readers {
            reader.await.unwrap();
        }
    });
}

/// A runtime without a clock is enough for this engine.
#[test]
fn a_wait_needs_no_timer() {
    let dir = tempfile::tempdir().unwrap();
    let db = files(dir.path());
    let runtime = Builder::new_current_thread().build().unwrap();
    runtime.block_on(async {
        assert_eq!(db.put_cas("k", vec![1], None).await.unwrap(), Cas::Ok);
        let theirs = std::fs::File::options()
            .write(true)
            .open(dir.path().join("k.s3dblock"))
            .unwrap();
        theirs.lock().unwrap();
        let holder = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            drop(theirs);
        });
        assert_eq!(db.get("k").await.unwrap().0, [1]);
        holder.join().unwrap();
    });
}
