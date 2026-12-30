//! The queue of a spool. No write that was accepted is lost, nor one that was refused delivered, and
//! none is sent twice; and the file is nobody else's for as long as its owner lives, however long
//! its disk fails.

use crate::shim::{EIO, ENOSPC, FOREVER, Scratch, fail, failing_root, mend, run_failing};
use anyhow::Result;
use s3db::{
    Backend, Cas, DeleteOutcome, ErrorKind, LocalBackend, LocalEngine, LocalParams, RecoveryReport, SpooledBackend,
};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

const SPOOL: &str = "/bucket/spool/";
const KINDS: [(&str, i32); 5] = [
    ("write", ENOSPC),
    ("write", EIO),
    ("sync", EIO),
    ("resize", ENOSPC),
    ("full", ENOSPC),
];

/// A store that remembers what it was sent.
#[derive(Debug)]
struct Store {
    inner: LocalBackend,
    sent: Mutex<Vec<(String, Vec<u8>)>>,
}

impl Store {
    fn new(root: &Path) -> Arc<Self> {
        let params = LocalParams::new(root.join("store").to_string_lossy().into_owned(), LocalEngine::Redb);
        Arc::new(Store {
            inner: LocalBackend::new(&params),
            sent: Mutex::default(),
        })
    }

    fn times_sent(&self, key: &str) -> usize {
        self.sent.lock().unwrap().iter().filter(|(sent, _)| sent == key).count()
    }
}

#[async_trait::async_trait]
impl Backend for Store {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.sent.lock().unwrap().push((key.to_string(), body.clone()));
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

fn spooled(root: &Path, store: &Arc<Store>) -> SpooledBackend {
    SpooledBackend::new(store.clone(), root.join("spool"))
}

fn files(root: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(root.join("spool")) else {
        return Vec::new();
    };
    let paths = entries.map(|entry| entry.unwrap().path());
    paths
        .filter(|path| path.extension().is_some_and(|e| e == "redb"))
        .collect()
}

/// Makes the queues look old enough for others to adopt them.
fn age(root: &Path) {
    let old = SystemTime::now() - Duration::from_secs(120);
    for path in files(root) {
        let file = std::fs::File::options().write(true).open(path).unwrap();
        file.set_modified(old).unwrap();
    }
}

fn nothing_left(report: &RecoveryReport) -> bool {
    (report.still_pending, report.skipped_files, report.set_aside) == (0, 0, 0)
}

#[test]
fn a_write_is_accepted_or_refused_truly_and_the_next_one_works() {
    run_failing("spool::enqueue_child");
}

#[tokio::test]
#[ignore = "run by a_write_is_accepted_or_refused_truly_and_the_next_one_works"]
async fn enqueue_child() {
    let Some(root) = failing_root() else { return };
    let store = Store::new(&root);
    let (mut failures, mut unconfirmed) = (0, 0);
    for (kind, code) in KINDS {
        for lasts in [1, FOREVER] {
            for begun in [false, true] {
                for from in 0..60 {
                    let case = format!("{kind}{code}/{lasts}/{begun}/{from:02}");
                    let spool = spooled(&root, &store);
                    let name = |name: &str| format!("{case}/{name}");
                    // Otherwise it is the creation of its file that fails.
                    if begun {
                        spool.enqueue(&name("before"), b"1".to_vec(), None).await.unwrap();
                    }
                    fail(SPOOL, kind, code, from, from.saturating_add(lasts));
                    let error = spool.enqueue(&name("k"), vec![7; 100_000], None).await.err();
                    // Of a full disk, a small one may still find room.
                    let second = spool.enqueue(&name("second"), b"1".to_vec(), None).await.err();
                    mend();
                    let after = spool.enqueue(&name("after"), b"1".to_vec(), None).await;
                    after.unwrap_or_else(|e| panic!("{case}: {e:#}"));
                    let report = spool.recover_pending().await.unwrap();
                    assert!(nothing_left(&report), "{case}: {report:?}");

                    for (key, error, body) in [("k", &error, vec![7; 100_000]), ("second", &second, b"1".to_vec())] {
                        let (read, etag) = store.get(&name(key)).await.unwrap();
                        assert!(etag.is_none() || read == body, "{case}: {key}");
                        match error {
                            None => assert!(etag.is_some(), "{case}: {key}: accepted and lost"),
                            Some(e) if ErrorKind::of(e) == ErrorKind::Unconfirmed => unconfirmed += 1,
                            Some(e) => assert!(etag.is_none(), "{case}: {key}: queued, and denied: {e:#}"),
                        }
                        assert_eq!(
                            store.times_sent(&name(key)),
                            usize::from(etag.is_some()),
                            "{case}: {key}"
                        );
                    }
                    assert_eq!(store.times_sent(&name("before")), usize::from(begun), "{case}");
                    assert_eq!(store.times_sent(&name("after")), 1, "{case}");
                    drop(spool);
                    assert!(files(&root).is_empty(), "{case}: {:?}", files(&root));
                    if error.is_none() {
                        break;
                    }
                    failures += 1;
                }
            }
        }
    }
    assert!(failures > 40 && unconfirmed > 10, "{failures}, {unconfirmed}");
}

#[test]
fn a_sweep_that_fails_halfway_is_finished_by_the_next_one() {
    run_failing("spool::sweep_child");
}

/// Also over the file of a process that is gone.
#[tokio::test]
#[ignore = "run by a_sweep_that_fails_halfway_is_finished_by_the_next_one"]
async fn sweep_child() {
    let Some(root) = failing_root() else { return };
    let store = Store::new(&root);
    let mut failures = 0;
    for (kind, code) in [("read", EIO)].into_iter().chain(KINDS) {
        for lasts in [1, FOREVER] {
            for orphan in [false, true] {
                for from in [0, 1, 2, 3, 5, 8, 13, 21, 34, 55] {
                    let case = format!("{kind}{code}/{lasts}/{orphan}/{from:02}");
                    let name = |name: &str| format!("{case}/{name}");
                    let mut spool = spooled(&root, &store);
                    for i in 0..4 {
                        spool
                            .enqueue(&name(&i.to_string()), vec![i; 30_000], None)
                            .await
                            .unwrap();
                    }
                    // The last one stays, whichever fails.
                    let updated = name("updated");
                    assert_eq!(store.put_cas(&updated, b"0".to_vec(), None).await.unwrap(), Cas::Ok);
                    let etag = store.get(&updated).await.unwrap().1;
                    for i in 1..=3 {
                        spool.enqueue(&updated, vec![i], etag.as_deref()).await.unwrap();
                    }
                    if orphan {
                        drop(spool);
                        age(&root);
                        spool = spooled(&root, &store);
                    }

                    fail(SPOOL, kind, code, from, from.saturating_add(lasts));
                    let report = spool.recover_pending().await.unwrap();
                    mend();
                    let failed = report.still_pending > 0;
                    // Deleted by somebody who doesn't share the directory: what was delivered
                    // doesn't come back, though its record is still queued.
                    let first_was_sent = store.times_sent(&name("0")) == 1;
                    if first_was_sent {
                        store.delete(&name("0")).await.unwrap().ensure_complete().unwrap();
                    }
                    age(&root);
                    let report = spool.recover_pending().await.unwrap();
                    assert!(nothing_left(&report), "{case}: {report:?}");

                    for i in 0..4 {
                        assert_eq!(store.times_sent(&name(&i.to_string())), 1, "{case}: {i}");
                    }
                    let first = store.get(&name("0")).await.unwrap().1;
                    assert_eq!(first.is_none(), first_was_sent, "{case}");
                    assert_eq!(store.get(&updated).await.unwrap().0, [3], "{case}");
                    let sent = store.sent.lock().unwrap();
                    let updates: Vec<_> = sent
                        .iter()
                        .filter(|(key, _)| *key == updated)
                        .map(|(_, b)| b[0])
                        .collect();
                    assert_eq!(updates, [b'0', 1, 2, 3], "{case}");
                    drop(sent);
                    drop(spool);
                    assert!(files(&root).is_empty(), "{case}");
                    if !failed {
                        break;
                    }
                    failures += 1;
                }
            }
        }
    }
    assert!(failures > 40, "{failures}");
}

#[test]
fn nobody_else_takes_the_queue_while_its_disk_fails() {
    run_failing("spool::kept_child");
}

/// A sweep of another process would deliver what a sweep of this one has in hand.
#[tokio::test]
#[ignore = "run by nobody_else_takes_the_queue_while_its_disk_fails"]
async fn kept_child() {
    let Some(root) = failing_root() else { return };
    let store = Store::new(&root);
    let (spool, other) = (spooled(&root, &store), spooled(&root, &store));
    spool.enqueue("k", b"v".to_vec(), None).await.unwrap();
    let file = files(&root).remove(0);
    for (kind, code) in KINDS {
        fail(SPOOL, kind, code, 0, FOREVER);
        for _ in 0..3 {
            let _ = spool.enqueue("n", vec![1; 1 << 20], None).await;
            // The locks are what is looked at here, and no sweep opens a file that looks new.
            age(&root);
            let seen = redb::Database::open(&file);
            assert!(
                matches!(seen, Err(redb::DatabaseError::DatabaseAlreadyOpen)),
                "{seen:?}"
            );
            let report = other.recover_pending().await.unwrap();
            assert_eq!((report.skipped_files, report.resolved), (1, 0), "{report:?}");
        }
        mend();
    }
    let report = spool.recover_pending().await.unwrap();
    assert!(nothing_left(&report), "{report:?}");
    assert_eq!(store.get("k").await.unwrap().0, b"v");
    drop(spool);
    assert!(files(&root).is_empty());
}

#[test]
fn a_queue_with_writes_outlives_an_owner_whose_disk_failed() {
    run_failing("spool::outlives_child");
}

#[tokio::test]
#[ignore = "run by a_queue_with_writes_outlives_an_owner_whose_disk_failed"]
async fn outlives_child() {
    let Some(root) = failing_root() else { return };
    let store = Store::new(&root);
    for (at, (kind, code)) in KINDS.into_iter().enumerate() {
        let (spool, key) = (spooled(&root, &store), format!("k{at}"));
        spool.enqueue(&key, b"v".to_vec(), None).await.unwrap();
        fail(SPOOL, kind, code, 0, FOREVER);
        for _ in 0..2 {
            spool.enqueue("n", vec![1; 1 << 20], None).await.unwrap_err();
        }
        drop(spool);
        mend();
        age(&root);
        let report = spooled(&root, &store).recover_pending().await.unwrap();
        assert!(nothing_left(&report), "{report:?}");
        assert_eq!(store.get(&key).await.unwrap().0, b"v");
        assert!(files(&root).is_empty());
    }
}

#[test]
fn a_queue_whose_file_is_gone_accepts_nothing() {
    run_failing("spool::gone_child");
}

#[tokio::test]
#[ignore = "run by a_queue_whose_file_is_gone_accepts_nothing"]
async fn gone_child() {
    let Some(root) = failing_root() else { return };
    let store = Store::new(&root);
    let moved = root.join("moved");
    for fails in [false, true] {
        let spool = spooled(&root, &store);
        let key = format!("k{fails}");
        spool.enqueue(&key, b"v".to_vec(), None).await.unwrap();
        let file = files(&root).remove(0);
        if fails {
            fail(SPOOL, "sync", EIO, 0, FOREVER);
            spool.enqueue("n", b"v".to_vec(), None).await.unwrap_err();
            mend();
        }
        std::fs::rename(&file, &moved).unwrap();
        for _ in 0..2 {
            let error = spool.enqueue("lost", b"v".to_vec(), None).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
            assert!(files(&root).is_empty());
        }
        std::fs::rename(&moved, &file).unwrap();
        spool
            .enqueue(&format!("{key}/again"), b"v".to_vec(), None)
            .await
            .unwrap();
        assert!(nothing_left(&spool.recover_pending().await.unwrap()));
        assert_eq!(store.get(&key).await.unwrap().0, b"v");
        assert_eq!(store.get("lost").await.unwrap().1, None);
    }
}

#[test]
fn what_failed_takes_no_room_in_the_queue() {
    run_failing("spool::room_child");
}

#[tokio::test]
#[ignore = "run by what_failed_takes_no_room_in_the_queue"]
async fn room_child() {
    let Some(root) = failing_root() else { return };
    let store = Store::new(&root);
    let spool = spooled(&root, &store).with_max_queued_bytes(NonZeroU64::new(3500).unwrap());
    // Three of them fit.
    let body = vec![1; 1000];
    for from in 0..12 {
        let name = |i: usize| format!("{from}/{i}");
        fail(SPOOL, "sync", EIO, from, FOREVER);
        for i in 0..3 {
            let _ = spool.enqueue(&name(i), body.clone(), None).await;
        }
        let _ = spool.recover_pending().await.unwrap();
        mend();
        assert!(nothing_left(&spool.recover_pending().await.unwrap()));
        for i in 3..6 {
            spool.enqueue(&name(i), body.clone(), None).await.unwrap();
        }
        let full = spool.enqueue(&name(6), body.clone(), None).await.unwrap_err();
        assert_eq!(ErrorKind::of(&full), ErrorKind::Overloaded, "{full:#}");
        assert!(nothing_left(&spool.recover_pending().await.unwrap()));
    }
}

#[test]
fn many_calls_at_once_lose_nothing() {
    run_failing("spool::many_calls_child");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run by many_calls_at_once_lose_nothing"]
async fn many_calls_child() {
    let Some(root) = failing_root() else { return };
    let store = Store::new(&root);
    let spool = Arc::new(spooled(&root, &store));
    for round in 0..12 {
        fail(
            SPOOL,
            ["sync", "write"][round % 2],
            EIO,
            3 + round as u64,
            4 + round as u64,
        );
        let writes = (0..16).map(|i| {
            let (spool, key) = (Arc::clone(&spool), format!("{round}/{i}"));
            tokio::spawn(async move {
                let queued = spool.enqueue(&key, vec![i; 5000], None).await;
                (key, i, queued)
            })
        });
        let mut writes: Vec<_> = writes.collect();
        let sweeps = (0..3).map(|_| {
            let spool = Arc::clone(&spool);
            tokio::spawn(async move { spool.recover_pending().await.unwrap() })
        });
        let mut sweeps: Vec<_> = sweeps.collect();
        writes.remove(5).abort();
        sweeps.remove(1).abort();
        let mut ended = Vec::new();
        for write in writes {
            ended.push(write.await.unwrap());
        }
        for sweep in sweeps {
            let _ = sweep.await.unwrap();
        }
        mend();
        // What was given up may still be under way, and fail once more.
        let mut report = spool.recover_pending().await.unwrap();
        for _ in 0..100 {
            if nothing_left(&report) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            report = spool.recover_pending().await.unwrap();
        }
        assert!(nothing_left(&report), "{report:?}");
        for (key, i, queued) in ended {
            let (body, etag) = store.get(&key).await.unwrap();
            match queued {
                Ok(()) => assert_eq!(body, vec![i; 5000], "{key}: accepted and lost"),
                Err(e) if ErrorKind::of(&e) == ErrorKind::Unconfirmed => {}
                Err(e) => assert!(etag.is_none(), "{key}: queued, and the error denies it: {e:#}"),
            }
            assert_eq!(store.times_sent(&key), usize::from(etag.is_some()), "{key}");
        }
    }
}

/// What it leaves holds nothing, and would otherwise be reported by every sweep from then on.
#[tokio::test]
async fn a_process_killed_as_it_creates_its_queue_leaves_no_debt() {
    let scratch = Scratch::new();
    for kind in ["resize", "write", "sync"] {
        for at in 0.. {
            let root = format!("{kind}{at}");
            let is_killed = scratch.is_killed("spool::killed_child", &root, "/spool/", kind, at);
            let root = scratch.path(&root);
            let left: Vec<PathBuf> = std::fs::read_dir(root.join("spool"))
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.is_file())
                .collect();
            for path in &left {
                let file = std::fs::File::options().write(true).open(path).unwrap();
                file.set_modified(SystemTime::now() - Duration::from_secs(120)).unwrap();
            }
            let store = Store::new(&root);
            let report = spooled(&root, &store).recover_pending().await.unwrap();
            assert!(nothing_left(&report), "{kind} {at}: {report:?}");
            assert!(left.iter().all(|path| !path.exists()), "{kind} {at}: {left:?}");
            if !is_killed {
                assert_eq!(store.get("k").await.unwrap().0, b"value");
                assert!(at > 0, "{kind}: it wasn't killed even once");
                break;
            }
        }
    }
}

#[tokio::test]
#[ignore = "run by a_process_killed_as_it_creates_its_queue_leaves_no_debt"]
async fn killed_child() {
    let Some(root) = failing_root() else { return };
    let spool = spooled(&root, &Store::new(&root));
    spool.enqueue("k", b"value".to_vec(), None).await.unwrap();
}
