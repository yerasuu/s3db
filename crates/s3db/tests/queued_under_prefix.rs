//! What [`SpooledBackend::enqueue`] accepted for a key isn't delivered once all there is under a prefix of that key was
//! removed, whoever queued it. No listing shows it, so nobody deletes its key.

use anyhow::Result;
use s3db::{
    Backend, Cas, ErrorKind, LocalBackend, LocalEngine, LocalParams, MultiIndex, Segment, SpooledBackend, SweepReport,
    delete_prefix,
};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

mod slow_store;

use slow_store::{Slow, cut_off, give_up, is_waiting, shut_down_with, spooled, undriven};

/// `crate::not_over_ballots!(why, test)`: a test that `s3_semantics`, which mounts this file over ballots, ignores. By
/// the path it is the one of that binary there, and this one where this file is the binary.
#[allow(unused_macros)]
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}
#[allow(unused_imports)]
pub(crate) use not_over_ballots;

static BY_TAG: MultiIndex = MultiIndex::new("idx", "tag", Segment::Raw);

/// What removes all there is under a prefix.
#[derive(Debug, Clone, Copy)]
enum Sweep {
    Prefix,
    Members,
}

const SWEEPS: [Sweep; 2] = [Sweep::Prefix, Sweep::Members];

impl Sweep {
    /// The keys of two things it removes, and of one that it doesn't.
    fn keys(self) -> [&'static str; 3] {
        match self {
            Sweep::Prefix => ["docs/a.json", "docs/b.json", "docs2/a.json"],
            Sweep::Members => ["idx/tag/t/a.json", "idx/tag/t/b.json", "idx/tag/t2/a.json"],
        }
    }

    async fn run(self, backend: &dyn Backend) -> Result<SweepReport> {
        match self {
            Sweep::Prefix => delete_prefix(backend, "docs/").await,
            Sweep::Members => BY_TAG.clear(backend, "t").await,
        }
    }

    async fn run_whole(self, backend: &dyn Backend) {
        let report = self.run(backend).await.unwrap();
        assert!(report.is_complete(), "{self:?}: {report:?}");
    }
}

fn local(dir: &Path) -> Arc<dyn Backend> {
    let root = dir.join("data").to_string_lossy().into_owned();
    Arc::new(LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb)))
}

/// As another process would open it.
fn process(store: &Arc<dyn Backend>, dir: &Path) -> SpooledBackend {
    SpooledBackend::new(store.clone(), dir.join("spool"))
}

async fn queue(process: &SpooledBackend, key: &str) {
    process.enqueue(key, b"queued".to_vec(), None).await.unwrap();
}

async fn is_there(store: &Arc<dyn Backend>, key: &str) -> bool {
    store.get(key).await.unwrap().1.is_some()
}

/// Has the files of processes that are gone looked into, which those less than a minute old aren't.
fn age(dir: &Path) {
    for entry in std::fs::read_dir(dir.join("spool")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|extension| extension == "redb") {
            let file = std::fs::File::options().write(true).open(path).unwrap();
            file.set_modified(SystemTime::now() - Duration::from_secs(120)).unwrap();
        }
    }
}

#[tokio::test]
async fn what_is_queued_under_a_removed_prefix_is_dropped() {
    for sweep in SWEEPS {
        for has_more in [false, true] {
            let [key, other, elsewhere] = sweep.keys();
            let dir = tempfile::tempdir().unwrap();
            let store = local(dir.path());
            let spool = process(&store, dir.path());
            if has_more {
                assert_eq!(spool.put_cas(other, b"v".to_vec(), None).await.unwrap(), Cas::Ok);
            }
            queue(&spool, key).await;
            queue(&spool, elsewhere).await;

            sweep.run_whole(&spool).await;

            // It is out of the queue at once, as with a delete of the key.
            let report = spool.recover_pending().await.unwrap();
            let counts = (report.resolved, report.set_aside, report.still_pending);
            assert_eq!(counts, (1, 0, 0), "{sweep:?}");
            assert!(!is_there(&store, key).await, "{sweep:?}");
            assert!(!is_there(&store, other).await, "{sweep:?}");
            assert!(is_there(&store, elsewhere).await, "{sweep:?}");
        }
    }
}

/// Nobody can look into the queue of a process that is running, nor, for a minute, into that of one that has just died.
#[tokio::test]
async fn what_another_process_queued_under_a_removed_prefix_is_never_delivered() {
    for sweep in SWEEPS {
        for is_gone in [false, true] {
            let [key, _, elsewhere] = sweep.keys();
            let dir = tempfile::tempdir().unwrap();
            let store = local(dir.path());
            let writer = process(&store, dir.path());
            queue(&writer, key).await;
            queue(&writer, elsewhere).await;
            let writer = (!is_gone).then_some(writer);

            let remover = process(&store, dir.path());
            sweep.run_whole(&remover).await;
            // What is queued after that counts, also for the same key.
            let [_, later, _] = sweep.keys();
            queue(&remover, later).await;
            drop(remover);

            age(dir.path());
            let last = writer.unwrap_or_else(|| process(&store, dir.path()));
            let report = last.recover_pending().await.unwrap();
            let counts = (report.resolved, report.set_aside, report.still_pending);
            assert_eq!(counts, (3, 0, 0), "{sweep:?}");
            assert!(!is_there(&store, key).await, "{sweep:?}, gone: {is_gone}");
            assert!(is_there(&store, later).await, "{sweep:?}, gone: {is_gone}");
            assert!(is_there(&store, elsewhere).await, "{sweep:?}, gone: {is_gone}");
        }
    }
}

/// One that was accepted isn't lost to a removal that failed.
#[test]
fn what_is_queued_stays_so_if_the_prefix_is_not_removed() {
    for sweep in SWEEPS {
        let [key, other, _] = sweep.keys();
        let driven = undriven();
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let spool = spooled(&store, dir.path());
        driven.block_on(queue(&spool, key));
        let writer = spool.clone();
        shut_down_with(&store, other, true, async move {
            writer.put_cas(other, b"v".to_vec(), None).await
        });
        driven.block_on(async {
            cut_off(sweep.run(spool.as_ref())).await;
            assert_eq!(spool.recover_pending().await.unwrap().resolved, 1);
            assert_eq!(store.value(key).await.unwrap(), b"queued", "{sweep:?}");
        });
    }
}

/// The delivery may land after the listing, which shows nothing yet.
#[tokio::test]
async fn a_delivery_on_its_way_is_waited_for() {
    for sweep in SWEEPS {
        for is_given_up in [false, true] {
            let [key, _, _] = sweep.keys();
            let dir = tempfile::tempdir().unwrap();
            let store = Slow::new(dir.path());
            let spool = spooled(&store, dir.path());
            queue(&spool, key).await;
            let sweeper = spool.clone();
            let delivery = async move { sweeper.recover_pending().await };
            let delivery = if is_given_up {
                give_up(&store, key, delivery).await;
                None
            } else {
                store.hold_next(key);
                let delivery = tokio::spawn(delivery);
                store.entered.notified().await;
                Some(delivery)
            };

            let mut removal = Box::pin(sweep.run(spool.as_ref()));
            assert!(is_waiting(&mut removal).await, "{sweep:?}");
            store.release.notify_one();
            assert!(removal.await.unwrap().is_complete(), "{sweep:?}");
            if let Some(delivery) = delivery {
                assert_eq!(delivery.await.unwrap().unwrap().still_pending, 0);
            }
            assert_eq!(spool.recover_pending().await.unwrap().still_pending, 0);
            assert_eq!(store.value(key).await, None, "{sweep:?}");
        }
    }
}

/// Numbers that go back must not make a write queued after the removal pass for one from before it.
#[tokio::test]
async fn an_older_counter_does_not_lose_what_is_queued_after_a_removal() {
    let dir = tempfile::tempdir().unwrap();
    let store = local(dir.path());
    let _live = process(&store, dir.path());
    queue(&_live, "other").await;
    let counter = dir.path().join("spool/order/counter");
    let older = std::fs::read(&counter).unwrap();
    let spool = process(&store, dir.path());
    for _ in 0..3 {
        Sweep::Prefix.run_whole(&spool).await;
    }
    std::fs::write(&counter, older).unwrap();
    queue(&spool, "docs/a.json").await;
    assert_eq!(spool.recover_pending().await.unwrap().resolved, 1);
    assert!(is_there(&store, "docs/a.json").await);
}

/// Without it the removal would say that all is gone, and a queued write could still bring something back.
#[tokio::test]
async fn a_removal_fails_if_it_cannot_drop_what_is_queued() {
    let dir = tempfile::tempdir().unwrap();
    let store = local(dir.path());
    let spool = process(&store, dir.path());
    let counter = dir.path().join("spool/order/counter");
    queue(&spool, "docs/a.json").await;
    let whole = std::fs::read(&counter).unwrap();
    std::fs::write(&counter, b"damaged").unwrap();
    let failed = Sweep::Prefix.run(&spool).await.unwrap_err();
    assert_eq!(ErrorKind::of(&failed), ErrorKind::Unconfirmed, "{failed:#}");
    std::fs::write(&counter, whole).unwrap();
    Sweep::Prefix.run_whole(&spool).await;
    assert_eq!(spool.recover_pending().await.unwrap().resolved, 0);
    assert!(!is_there(&store, "docs/a.json").await);
}

crate::not_over_ballots! {
    "a spool names what it keeps of an S3 store after the store, and the test looks for the names of a local one",
/// Next to a process that always has something queued, so that nothing is ever forgotten.
#[tokio::test]
async fn the_record_of_the_removals_does_not_grow_without_end() {
    let dir = tempfile::tempdir().unwrap();
    let store = local(dir.path());
    let swept = dir.path().join("spool/order/swept.log");
    let spool = process(&store, dir.path());
    // Nobody has anything queued, so there is nothing to record.
    Sweep::Prefix.run_whole(&spool).await;
    assert!(!dir.path().join("spool").exists());

    let live = process(&store, dir.path());
    queue(&live, "docs/a.json").await;
    let long = "x".repeat(200);
    for n in 0..200 {
        let report = delete_prefix(&spool, &format!("users/{long}/{n}/")).await.unwrap();
        assert!(report.is_complete());
        assert!(delete_prefix(&spool, "users/").await.unwrap().is_complete());
    }
    let len = std::fs::metadata(&swept).unwrap().len();
    assert!(len < 24 * 1024, "{len} bytes");
    Sweep::Prefix.run_whole(&spool).await;
    drop(spool);

    // As long as something is queued from before it.
    assert_eq!(live.recover_pending().await.unwrap().resolved, 1);
    assert!(!is_there(&store, "docs/a.json").await);
    assert!(!swept.exists());
}
}
