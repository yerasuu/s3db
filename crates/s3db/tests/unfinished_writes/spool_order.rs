//! In which order a spool delivers what was left queued: the last write asked for is the
//! one that stays, whoever shares the directory and whoever sweeps it first.

use crate::store::Store;
use s3db::{Backend, Cas, RecoveryReport, SpooledBackend};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime};

const KEY: &str = "k";

struct Setup {
    dir: tempfile::TempDir,
    store: Arc<Store>,
}

impl Setup {
    /// With `v1` at the key already if `has_first`.
    async fn new(has_first: bool) -> Setup {
        let setup = Setup {
            dir: tempfile::tempdir().unwrap(),
            store: Arc::new(Store::default()),
        };
        if has_first {
            assert_eq!(setup.store.put_cas(KEY, b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
        }
        setup
    }

    fn spool(&self) -> PathBuf {
        self.dir.path().join("spool")
    }

    /// As another process would open it: a queue of its own in the same directory.
    fn process(&self) -> SpooledBackend {
        SpooledBackend::new(self.store.clone(), self.spool())
    }

    async fn etag(&self) -> Option<String> {
        self.store.get(KEY).await.unwrap().1
    }

    async fn value(&self) -> Vec<u8> {
        self.store.get(KEY).await.unwrap().0
    }

    /// A write that never reaches the store.
    async fn fail(&self, process: &SpooledBackend, body: &[u8], etag: Option<&str>) {
        self.store.down.store(true, Ordering::SeqCst);
        assert!(process.put_cas(KEY, body.to_vec(), etag).await.is_err());
        self.store.down.store(false, Ordering::SeqCst);
    }

    /// A write that lands, of which nobody hears.
    async fn land_unheard(&self, process: &SpooledBackend, body: &[u8], etag: Option<&str>) {
        self.store.hold_nth(0, true);
        let cut_off = async {
            self.store.wait_held().await;
            self.store.down.store(true, Ordering::SeqCst);
            self.store.let_go();
        };
        let (put, ()) = tokio::join!(process.put_cas(KEY, body.to_vec(), etag), cut_off);
        assert!(put.is_err());
        self.store.down.store(false, Ordering::SeqCst);
        assert_eq!(self.value().await, body);
    }

    /// Makes the files of processes that are gone old enough to be taken over.
    fn age(&self) {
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

async fn sweep(process: &SpooledBackend) -> RecoveryReport {
    process.recover_pending().await.unwrap()
}

#[tokio::test]
async fn the_last_of_the_writes_queued_by_one_process_stays() {
    for has_first in [false, true] {
        for _ in 0..10 {
            let s = Setup::new(has_first).await;
            let etag = s.etag().await;
            let process = s.process();
            for body in [b"v2", b"v3", b"v4"] {
                s.fail(&process, body, etag.as_deref()).await;
            }
            let report = sweep(&process).await;
            assert_eq!((report.resolved, report.still_pending), (3, 0));
            assert_eq!(s.value().await, b"v4", "{has_first}");
        }
    }
}

/// Neither can see the queue of the other, which is running, and either may sweep first.
#[tokio::test]
async fn the_last_of_the_writes_queued_by_two_processes_stays() {
    for has_first in [false, true] {
        for has_landed in [false, true] {
            for older_sweeps_first in [false, true] {
                let when = format!("{has_first} {has_landed} {older_sweeps_first}");
                let s = Setup::new(has_first).await;
                let etag = s.etag().await;
                let (older, newer) = (s.process(), s.process());
                if has_landed {
                    s.land_unheard(&older, b"v2", etag.as_deref()).await;
                } else {
                    s.fail(&older, b"v2", etag.as_deref()).await;
                }
                s.fail(&newer, b"v3", etag.as_deref()).await;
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
                s.fail(&s.process(), body, etag.as_deref()).await;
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
    s.fail(&process, b"v3", first.as_deref()).await;
    s.fail(&process, b"v4", second.as_deref()).await;
    assert_eq!(sweep(&process).await.still_pending, 0);
    assert_eq!(s.value().await, b"v4");
}

/// A call that is dropped tells nobody how it went, so its write is owed as well.
#[tokio::test]
async fn a_write_cancelled_after_it_landed_counts_as_queued() {
    let s = Setup::new(true).await;
    let etag = s.etag().await;
    let (older, newer) = (s.process(), s.process());
    s.store.hold_nth(0, true);
    tokio::select! {
        _ = older.put_cas(KEY, b"v2".to_vec(), etag.as_deref()) => unreachable!(),
        () = s.store.wait_held() => {}
    }
    s.fail(&newer, b"v3", etag.as_deref()).await;
    // It is recorded behind the cancelled call.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(sweep(&newer).await.still_pending, 0);
    assert_eq!(s.value().await, b"v3");
    let _ = sweep(&older).await;
    assert_eq!(s.value().await, b"v3");
}

/// Only what was queued earlier gives way.
#[tokio::test]
async fn a_confirmed_write_of_somebody_else_is_not_replaced() {
    for has_first in [false, true] {
        let s = Setup::new(has_first).await;
        let etag = s.etag().await;
        let process = s.process();
        s.fail(&process, b"v2", etag.as_deref()).await;
        s.fail(&process, b"v3", etag.as_deref()).await;
        let theirs = s.store.put_cas(KEY, b"theirs".to_vec(), etag.as_deref()).await;
        assert_eq!(theirs.unwrap(), Cas::Ok);
        assert_eq!(sweep(&process).await.still_pending, 0);
        assert_eq!(s.value().await, b"theirs");
    }
}

/// Up to now a queued write had no number.
#[tokio::test]
async fn what_an_earlier_version_queued_is_delivered_before_the_rest() {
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
    s.fail(&process, b"new", etag.as_deref()).await;
    drop(process);
    s.age();
    assert_eq!(sweep(&s.process()).await.still_pending, 0);
    assert_eq!(s.value().await, b"new");
    assert_eq!(s.store.get("other").await.unwrap().0, b"old");
}

/// Nothing is numbered twice after a power cut in the middle of a write, and without a
/// number nothing is written.
#[tokio::test]
async fn a_damaged_counter_never_gives_an_older_number() {
    let s = Setup::new(true).await;
    let etag = s.etag().await;
    let (older, newer) = (s.process(), s.process());
    s.fail(&older, b"v2", etag.as_deref()).await;
    let counter = s.spool().join("order/counter");
    let whole = std::fs::read(&counter).unwrap();
    // The slot that the next number was going to.
    let mut torn = whole.clone();
    torn[..8].copy_from_slice(&[7; 8]);
    std::fs::write(&counter, torn).unwrap();
    s.fail(&newer, b"v3", etag.as_deref()).await;
    for process in [&newer, &older] {
        assert_eq!(sweep(process).await.still_pending, 0);
    }
    assert_eq!(s.value().await, b"v3");

    std::fs::write(&counter, [7; 32]).unwrap();
    let error = newer.put_cas("another", b"v1".to_vec(), None).await.unwrap_err();
    assert!(format!("{error:#}").contains("counter is damaged"), "{error:#}");
    assert_eq!(s.store.get("another").await.unwrap().1, None);
}

/// What says the order goes once nothing is queued, or it would grow with every outage.
#[tokio::test]
async fn nothing_is_kept_about_delivered_writes() {
    let s = Setup::new(false).await;
    let process = s.process();
    s.fail(&process, b"v1", None).await;
    let logs = || std::fs::read_dir(s.spool().join("order")).unwrap().count() - 1;
    assert_eq!(logs(), 1);
    assert_eq!(sweep(&process).await.resolved, 1);
    assert_eq!(logs(), 0);
}
