//! What a process that is gone left queued is delivered by the sweep of another one, and what is removed meanwhile
//! through the backend of that sweep stays removed.

use anyhow::Result;
use s3db::{
    Backend, BatchOp, Cas, Cipher, Collection, CompressionStrategy, ErrorKind, MultiIndex, Segment, SpooledBackend,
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

static DOCS: Collection = Collection::new("docs");
static BY_TAG: MultiIndex = MultiIndex::new("idx", "tag", Segment::Raw);

const ENTRY: &str = "docs/a.json";
const MEMBER: &str = "idx/tag/t/a.json";

#[derive(Debug, Clone, Copy)]
enum Removal {
    Object,
    Several,
    InBatch,
    Entry,
    EntryForGood,
    Member,
    Prefix,
    Members,
}

use Removal::*;

const ALL: [Removal; 8] = [Object, Several, InBatch, Entry, EntryForGood, Member, Prefix, Members];

impl Removal {
    fn key(self) -> &'static str {
        match self {
            Object | Several | InBatch | Entry | EntryForGood | Prefix => ENTRY,
            Member | Members => MEMBER,
        }
    }

    async fn run(self, backend: &dyn Backend) -> Result<()> {
        let cipher = &Cipher::disabled();
        match self {
            Object => backend.delete(ENTRY).await?.ensure_complete()?,
            Several => {
                let keys = ["docs/0.json", ENTRY].map(str::to_string);
                backend.delete_many(&keys).await?.ensure_complete()?;
            }
            InBatch => {
                let batch = vec![BatchOp::delete(ENTRY.to_string())];
                let _ = backend.as_atomic().unwrap().commit_batch(batch).await?;
            }
            Entry => drop(DOCS.delete(backend, cipher, "a").await?),
            EntryForGood => drop(DOCS.delete_without_archive(backend, cipher, "a").await?),
            Member => BY_TAG.remove(backend, "t", "a").await?,
            Prefix => assert!(delete_prefix(backend, "docs/").await?.is_complete()),
            Members => assert!(BY_TAG.clear(backend, "t").await?.is_complete()),
        }
        Ok(())
    }
}

/// Leaves a creation of `key` queued by a process that is gone, for long enough to be adopted.
async fn leave_queued(store: &Arc<Slow>, dir: &Path, key: &str) {
    let gone = spooled(store, dir);
    let body = Cipher::disabled().seal(key, b"1", CompressionStrategy::None).unwrap();
    gone.enqueue(key, body, None).await.unwrap();
    drop(gone);
    for entry in std::fs::read_dir(dir.join("spool")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|extension| extension == "redb") {
            let file = std::fs::File::options().write(true).open(path).unwrap();
            file.set_modified(SystemTime::now() - Duration::from_secs(120)).unwrap();
        }
    }
}

/// A sweep of `backend`, in a future of its own.
fn sweep(backend: &Arc<SpooledBackend>) -> impl Future<Output = Result<s3db::RecoveryReport>> + Send + 'static + use<> {
    let backend = backend.clone();
    async move { backend.recover_pending().await }
}

crate::not_over_ballots! {
    "its double says that it has transactions and passes them to the store, and S3 has no native transaction",
#[tokio::test]
async fn a_removal_waits_for_the_delivery_of_what_was_adopted() {
    for removal in ALL {
        for is_given_up in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = Slow::new(dir.path());
            leave_queued(&store, dir.path(), removal.key()).await;
            let backend = spooled(&store, dir.path());
            let delivery = if is_given_up {
                give_up(&store, removal.key(), sweep(&backend)).await;
                None
            } else {
                store.hold_next(removal.key());
                let delivery = tokio::spawn(sweep(&backend));
                store.entered.notified().await;
                Some(delivery)
            };

            let mut running = Box::pin(removal.run(backend.as_ref()));
            let waited = is_waiting(&mut running).await;
            store.release.notify_one();
            assert!(waited, "{removal:?}, given up: {is_given_up}");
            running.await.unwrap();
            if let Some(delivery) = delivery {
                let _ = delivery.await.unwrap().unwrap();
            }
            let _ = sweep(&backend).await.unwrap();
            assert_eq!(store.value(removal.key()).await, None, "{removal:?}");
        }
    }
}
}

#[tokio::test]
async fn a_conditional_delete_waits_for_the_delivery_of_what_was_adopted() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    leave_queued(&store, dir.path(), ENTRY).await;
    let backend = spooled(&store, dir.path());
    store.hold_next(ENTRY);
    let delivery = tokio::spawn(sweep(&backend));
    store.entered.notified().await;
    let mut removal = Box::pin(backend.delete_cas(ENTRY, "none"));
    let waited = is_waiting(&mut removal).await;
    store.release.notify_one();
    assert!(waited);
    assert_eq!(removal.await.unwrap(), Cas::Conflict);
    assert_eq!(delivery.await.unwrap().unwrap().resolved, 1);
}

/// The end of the runtime leaves nobody to tell how the delivery ended.
#[test]
fn a_removal_is_refused_while_an_adopted_delivery_cut_off_by_a_shutdown_may_land() {
    for removal in ALL {
        for is_given_up in [false, true] {
            let driven = undriven();
            let dir = tempfile::tempdir().unwrap();
            let store = Slow::new(dir.path());
            driven.block_on(leave_queued(&store, dir.path(), removal.key()));
            let backend = spooled(&store, dir.path());
            shut_down_with(&store, removal.key(), is_given_up, sweep(&backend));
            driven.block_on(cut_off(removal.run(backend.as_ref())));
        }
    }
}

/// It would wait for ever otherwise.
#[test]
fn a_removal_fails_if_nobody_goes_on_with_the_sweep_that_delivers_its_key() {
    for removal in [Object, Entry, Prefix] {
        let (driven, stopped) = (undriven(), undriven());
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        driven.block_on(leave_queued(&store, dir.path(), ENTRY));
        let backend = spooled(&store, dir.path());
        store.hold_next(ENTRY);
        let _sweep = stopped.spawn(sweep(&backend));
        stopped.block_on(store.entered.notified());
        driven.block_on(async {
            let answer = tokio::time::timeout(Duration::from_secs(60), removal.run(backend.as_ref())).await;
            let refused = answer.expect("it waits for ever").unwrap_err();
            assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{removal:?}: {refused:#}");
        });
    }
}

crate::not_over_ballots! {
    "its double says that it has transactions and passes them to the store, and S3 has no native transaction",
#[tokio::test]
async fn other_keys_are_removed_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    leave_queued(&store, dir.path(), "docs2/a.json").await;
    let backend = spooled(&store, dir.path());
    store.hold_next("docs2/a.json");
    let delivery = tokio::spawn(sweep(&backend));
    store.entered.notified().await;
    let removals = async {
        for removal in ALL {
            let body = Cipher::disabled().seal(removal.key(), b"1", CompressionStrategy::None);
            assert_eq!(
                backend.put_cas(removal.key(), body.unwrap(), None).await.unwrap(),
                Cas::Ok
            );
            removal.run(backend.as_ref()).await.unwrap();
            assert_eq!(store.value(removal.key()).await, None, "{removal:?}");
        }
    };
    let ended = tokio::time::timeout(Duration::from_secs(20), removals).await;
    store.release.notify_one();
    ended.expect("it waits");
    assert_eq!(delivery.await.unwrap().unwrap().resolved, 1);
}
}

crate::not_over_ballots! {
    "its double says that it has transactions and passes them to the store, and S3 has no native transaction",
/// The store may have deleted the key already, with nothing yet to tell a sweep that what is queued is older than that.
#[tokio::test]
async fn nothing_adopted_is_delivered_while_its_key_is_being_deleted() {
    for removal in [Object, Several, InBatch] {
        for is_given_up in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = Slow::new(dir.path());
            leave_queued(&store, dir.path(), ENTRY).await;
            let backend = spooled(&store, dir.path());
            let deleting = backend.clone();
            let deletion = async move { removal.run(deleting.as_ref()).await };
            let deletion = if is_given_up {
                give_up(&store, ENTRY, deletion).await;
                None
            } else {
                store.hold_next(ENTRY);
                let deletion = tokio::spawn(deletion);
                store.entered.notified().await;
                Some(deletion)
            };

            let report = sweep(&backend).await.unwrap();
            assert_eq!((report.resolved, report.still_pending), (0, 1), "{removal:?}");
            assert_eq!(store.value(ENTRY).await, None, "{removal:?}");

            store.release.notify_one();
            match deletion {
                Some(deletion) => deletion.await.unwrap().unwrap(),
                // Waits for the one that was given up.
                None => backend.delete(ENTRY).await.unwrap().ensure_complete().unwrap(),
            }
            leave_queued(&store, dir.path(), "docs/later.json").await;
            let report = sweep(&backend).await.unwrap();
            assert_eq!((report.resolved, report.still_pending), (2, 0), "{removal:?}");
            assert_eq!(store.value(ENTRY).await, None, "{removal:?}");
            assert!(store.value("docs/later.json").await.is_some(), "{removal:?}");
        }
    }
}
}
