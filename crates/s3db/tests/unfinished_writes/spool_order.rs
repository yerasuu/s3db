//! In which order a spool delivers what was left queued: the last update asked for is the
//! one that stays, whoever shares the directory and whoever sweeps it first. A creation
//! never replaces anything: see `spool_creations`.

use crate::store::Store;
use s3db::{Backend, Cas, RecoveryReport, SpooledBackend};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

pub const KEY: &str = "k";

pub struct Setup {
    dir: tempfile::TempDir,
    pub store: Arc<Store>,
}

impl Setup {
    /// With `v1` at the key already if `has_first`.
    pub async fn new(has_first: bool) -> Setup {
        let setup = Setup {
            dir: tempfile::tempdir().unwrap(),
            store: Arc::new(Store::default()),
        };
        if has_first {
            assert_eq!(setup.store.put_cas(KEY, b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
        }
        setup
    }

    pub fn spool(&self) -> PathBuf {
        self.dir.path().join("spool")
    }

    /// As another process would open it: a queue of its own in the same directory.
    pub fn process(&self) -> SpooledBackend {
        SpooledBackend::new(self.store.clone(), self.spool())
    }

    pub async fn etag(&self) -> Option<String> {
        self.store.get(KEY).await.unwrap().1
    }

    pub async fn value(&self) -> Vec<u8> {
        self.store.get(KEY).await.unwrap().0
    }

    /// A write that waits in the queue.
    pub async fn enqueue(&self, process: &SpooledBackend, body: &[u8], etag: Option<&str>) {
        process.enqueue(KEY, body.to_vec(), etag).await.unwrap();
    }

    /// One that has landed, of which nobody heard, so that it is still queued.
    pub async fn land_unheard(&self, process: &SpooledBackend, body: &[u8], etag: Option<&str>) {
        self.enqueue(process, body, etag).await;
        self.store.deliver_unheard(process, KEY).await;
        assert_eq!(self.value().await, body);
    }

    /// Makes the files of processes that are gone old enough to be taken over.
    pub fn age(&self) {
        let old = SystemTime::now() - Duration::from_secs(120);
        for entry in std::fs::read_dir(self.spool()).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|extension| extension == "redb") {
                let file = std::fs::File::options().write(true).open(path).unwrap();
                file.set_modified(old).unwrap();
            }
        }
    }
}

pub async fn sweep(process: &SpooledBackend) -> RecoveryReport {
    process.recover_pending().await.unwrap()
}

#[tokio::test]
async fn the_last_of_the_updates_queued_by_one_process_stays() {
    for _ in 0..10 {
        let s = Setup::new(true).await;
        let etag = s.etag().await;
        let process = s.process();
        for body in [b"v2", b"v3", b"v4"] {
            s.enqueue(&process, body, etag.as_deref()).await;
        }
        let report = sweep(&process).await;
        assert_eq!((report.resolved, report.still_pending), (3, 0));
        assert_eq!(s.value().await, b"v4");
    }
}

/// Neither can see the queue of the other, which is running, and either may sweep first.
#[tokio::test]
async fn the_last_of_the_updates_queued_by_two_processes_stays() {
    for has_landed in [false, true] {
        for older_sweeps_first in [false, true] {
            let when = format!("{has_landed} {older_sweeps_first}");
            let s = Setup::new(true).await;
            let etag = s.etag().await;
            let (older, newer) = (s.process(), s.process());
            if has_landed {
                s.land_unheard(&older, b"v2", etag.as_deref()).await;
            } else {
                s.enqueue(&older, b"v2", etag.as_deref()).await;
            }
            s.enqueue(&newer, b"v3", etag.as_deref()).await;
            let mut order = [&newer, &older];
            if older_sweeps_first {
                order.reverse();
            }
            for process in order {
                let report = sweep(process).await;
                assert_eq!((report.resolved, report.still_pending), (1, 0), "{when}");
            }
            assert_eq!(s.value().await, b"v3", "{when}");
        }
    }
}

#[tokio::test]
async fn the_last_of_the_writes_queued_before_a_restart_stays() {
    for has_landed in [false, true] {
        // The files have random names, and are swept in any order.
        for _ in 0..10 {
            let s = Setup::new(true).await;
            let etag = s.etag().await;
            if has_landed {
                s.land_unheard(&s.process(), b"v2", etag.as_deref()).await;
            }
            for body in [b"v3", b"v4", b"v5"] {
                s.enqueue(&s.process(), body, etag.as_deref()).await;
            }
            s.age();
            let report = sweep(&s.process()).await;
            assert_eq!(report.still_pending + report.skipped_files, 0);
            assert_eq!(s.value().await, b"v5");
        }
    }
}

/// The second one was read from what the first left, and the third doesn't know of it.
#[tokio::test]
async fn a_write_that_follows_a_queued_one_keeps_its_place() {
    let s = Setup::new(true).await;
    let first = s.etag().await;
    let process = s.process();
    s.land_unheard(&process, b"v2", first.as_deref()).await;
    let second = s.etag().await;
    s.enqueue(&process, b"v3", first.as_deref()).await;
    s.enqueue(&process, b"v4", second.as_deref()).await;
    assert_eq!(sweep(&process).await.still_pending, 0);
    assert_eq!(s.value().await, b"v4");
}

/// A sweep that is dropped tells nobody how it went, so its write is owed as well.
#[tokio::test]
async fn a_delivery_cancelled_after_it_landed_leaves_the_write_queued() {
    let s = Setup::new(true).await;
    let etag = s.etag().await;
    let (older, newer) = (s.process(), s.process());
    s.enqueue(&older, b"v2", etag.as_deref()).await;
    s.store.hold_write(KEY, true);
    tokio::select! {
        _ = older.recover_pending() => unreachable!(),
        () = s.store.wait_held() => {}
    }
    s.enqueue(&newer, b"v3", etag.as_deref()).await;
    assert_eq!(sweep(&newer).await.still_pending, 0);
    assert_eq!(s.value().await, b"v3");
    let _ = sweep(&older).await;
    assert_eq!(s.value().await, b"v3");
}

/// Only what was queued earlier gives way. What was accepted isn't lost for it.
#[tokio::test]
async fn a_confirmed_write_of_somebody_else_is_not_replaced() {
    for has_first in [false, true] {
        let s = Setup::new(has_first).await;
        let etag = s.etag().await;
        let process = s.process();
        s.enqueue(&process, b"v2", etag.as_deref()).await;
        s.enqueue(&process, b"v3", etag.as_deref()).await;
        let theirs = s.store.put_cas(KEY, b"theirs".to_vec(), etag.as_deref()).await;
        assert_eq!(theirs.unwrap(), Cas::Ok);
        let report = sweep(&process).await;
        assert_eq!((report.resolved, report.set_aside, report.still_pending), (0, 2, 0));
        assert_eq!(s.value().await, b"theirs");
    }
}

/// Its caller was told that it had failed. Whatever is swept first, it doesn't stand in the
/// way of what was asked to be queued, and nobody loses it.
#[tokio::test]
async fn what_an_earlier_version_queued_is_set_aside_and_the_rest_delivered() {
    #[derive(serde::Serialize)]
    struct PendingWrite<'a> {
        key: &'a str,
        expected_etag: Option<&'a str>,
        body: &'a [u8],
    }
    let s = Setup::new(true).await;
    let etag = s.etag().await;
    let queue = |name: &str, writes: &[(&str, PendingWrite)]| {
        std::fs::create_dir_all(s.spool()).unwrap();
        let db = redb::Database::create(s.spool().join(name)).unwrap();
        let table: redb::TableDefinition<&str, &[u8]> = redb::TableDefinition::new("pending_writes");
        let txn = db.begin_write().unwrap();
        for (op_id, write) in writes {
            let write = rmp_serde::to_vec_named(write).unwrap();
            txn.open_table(table).unwrap().insert(op_id, write.as_slice()).unwrap();
        }
        txn.commit().unwrap();
    };
    let old = |key, etag| PendingWrite {
        key,
        expected_etag: etag,
        body: b"old",
    };
    queue(
        "ffffffffffffffffffffffffffffffff.redb",
        &[("f0", old(KEY, etag.as_deref())), ("f1", old("other", None))],
    );
    let process = s.process();
    s.enqueue(&process, b"new", etag.as_deref()).await;
    drop(process);
    s.age();
    let report = sweep(&s.process()).await;
    assert_eq!((report.resolved, report.set_aside, report.still_pending), (1, 2, 0));
    assert_eq!(s.value().await, b"new");
    assert_eq!(s.store.get("other").await.unwrap().1, None);
    assert_eq!(std::fs::read_dir(s.spool().join("rejected")).unwrap().count(), 2);
}

/// Nothing is numbered twice after a power cut in the middle of a write, and without a
/// number nothing is written.
#[tokio::test]
async fn a_damaged_counter_never_gives_an_older_number() {
    let s = Setup::new(true).await;
    let etag = s.etag().await;
    let (older, newer) = (s.process(), s.process());
    s.enqueue(&older, b"v2", etag.as_deref()).await;
    let counter = s.spool().join("order/counter");
    let whole = std::fs::read(&counter).unwrap();
    // The slot that the next number was going to.
    let mut torn = whole.clone();
    torn[..8].copy_from_slice(&[7; 8]);
    std::fs::write(&counter, torn).unwrap();
    s.enqueue(&newer, b"v3", etag.as_deref()).await;
    for process in [&newer, &older] {
        assert_eq!(sweep(process).await.still_pending, 0);
    }
    assert_eq!(s.value().await, b"v3");

    std::fs::write(&counter, [7; 32]).unwrap();
    let error = newer.enqueue("another", b"v1".to_vec(), None).await.unwrap_err();
    assert!(format!("{error:#}").contains("counter is damaged"), "{error:#}");
    let report = sweep(&newer).await;
    assert_eq!((report.resolved, report.still_pending), (0, 0), "nothing was queued");
}

/// What says the order goes once nothing is queued, or it would grow with every outage.
#[tokio::test]
async fn nothing_is_kept_about_delivered_writes() {
    let s = Setup::new(false).await;
    let process = s.process();
    s.enqueue(&process, b"v1", None).await;
    let logs = || std::fs::read_dir(s.spool().join("order")).unwrap().count() - 1;
    assert_eq!(logs(), 1);
    assert_eq!(sweep(&process).await.resolved, 1);
    assert_eq!(logs(), 0);
}
