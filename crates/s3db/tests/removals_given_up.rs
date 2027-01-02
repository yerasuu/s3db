//! What is removed through a [`SpooledBackend`] stays removed, though a creation of it was given up before that and the
//! store applies it later. Nobody waits for longer than that takes, and what a transaction takes back of its own not
//! even for that.

use anyhow::Result;
use s3db::backup::{abandon_restore, delete_backup};
use s3db::db::{Database, NewDatabase, Options};
use s3db::ttl::{clear_expiry, expire_due, expiry_of, set_expiry};
use s3db::txn::{TxnOp, run};
use s3db::{
    Backend, BatchOp, Blob, Cas, Cipher, Collection, ErrorKind, ExpiryConfig, MultiIndex, RestoreProgress,
    SecondaryIndex, Segment, ShardedIndex, SpooledBackend, UpdateOp, UpdateState, delete_object_cas, delete_prefix,
    put_json, recover_stale_updates, run_update,
};
use std::sync::{Arc, LazyLock};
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
static BLOBS: Blob = Blob::new("blobs");
static BY_EMAIL: SecondaryIndex = SecondaryIndex::new("idx", "email", Segment::Raw);
static BY_TAG: MultiIndex = MultiIndex::new("idx", "tag", Segment::Raw);
static SHARDED: LazyLock<ShardedIndex> = LazyLock::new(|| ShardedIndex::new("sharded", "email", Segment::Raw));

const ENTRY: &str = "docs/a.json";
/// Where the database `app` could have rows.
const ROWS: &str = "app/sst/00000000000000000001-0123456789abcdef0123456789abcdef.sst";

/// Something that can be created and removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Thing {
    Object,
    ObjectByCas,
    InBatch,
    Entry,
    EntryForGood,
    /// An entry that a sweep removes once it is due.
    Expired,
    Blob,
    Claim,
    ClaimOfHolder,
    ShardedClaim,
    Member,
    Restore,
}

use Thing::*;

const ALL: [Thing; 12] = [
    Object,
    ObjectByCas,
    InBatch,
    Entry,
    EntryForGood,
    Expired,
    Blob,
    Claim,
    ClaimOfHolder,
    ShardedClaim,
    Member,
    Restore,
];

impl Thing {
    /// Part of its key, and of no other that is written to create it.
    fn key(self) -> &'static str {
        match self {
            Object | ObjectByCas | InBatch | Entry | EntryForGood | Expired => ENTRY,
            Blob => "blobs/a.json",
            Claim | ClaimOfHolder => "idx/email/",
            ShardedClaim => "/a.json",
            Member => "idx/tag/",
            Restore => "docs/.restore.json",
        }
    }

    async fn create(self, backend: Arc<SpooledBackend>) -> Result<()> {
        let (backend, cipher) = (backend.as_ref(), &Cipher::disabled());
        let created = match self {
            Object | ObjectByCas | InBatch | Entry | EntryForGood | Expired => {
                DOCS.put(backend, cipher, "a", &1u32, None).await? == Cas::Ok
            }
            Blob => BLOBS.put(backend, cipher, "a", b"v", None).await? == Cas::Ok,
            Claim | ClaimOfHolder => BY_EMAIL.claim_once(backend, cipher, "a", &1u32).await?,
            ShardedClaim => SHARDED.claim_once(backend, cipher, "a", &1u32).await?,
            Member => {
                BY_TAG.add_member(backend, cipher, "t", "a").await?;
                true
            }
            Restore => {
                let record = RestoreProgress::default();
                put_json(backend, self.key(), &record, None, cipher).await? == Cas::Ok
            }
        };
        assert!(created, "{self:?}");
        Ok(())
    }

    async fn remove(self, backend: &dyn Backend) -> Result<()> {
        let cipher = &Cipher::disabled();
        match self {
            Object => backend.delete(ENTRY).await?.ensure_complete()?,
            ObjectByCas => {
                let etag = backend.get(ENTRY).await?.1.expect("it is there");
                assert_eq!(delete_object_cas(backend, ENTRY, &etag).await?, Cas::Ok);
            }
            InBatch => {
                let batch = vec![BatchOp::delete(ENTRY.to_string())];
                let _ = backend.as_atomic().unwrap().commit_batch(batch).await?;
            }
            Entry => drop(DOCS.delete(backend, cipher, "a").await?),
            EntryForGood => drop(DOCS.delete_without_archive(backend, cipher, "a").await?),
            Expired => {
                let later = SystemTime::now() + Duration::from_secs(60);
                let report = expire_due(backend, cipher, &DOCS, later, &ExpiryConfig::default()).await?;
                anyhow::ensure!(report.failures.is_empty(), "{report:?}");
            }
            Blob => drop(BLOBS.delete(backend, cipher, "a").await?),
            Claim => BY_EMAIL.release(backend, "a").await?,
            ClaimOfHolder => assert!(BY_EMAIL.release_if_held_by(backend, cipher, "a", &1u32).await?),
            ShardedClaim => SHARDED.release(backend, cipher, "a").await?,
            Member => BY_TAG.remove(backend, "t", "a").await?,
            Restore => drop(abandon_restore(backend, cipher, &DOCS).await?),
        }
        Ok(())
    }

    async fn is_there(self, store: &Slow) -> bool {
        let keys = store.inner.list_prefix("").await.unwrap();
        keys.iter().any(|(key, _)| key.contains(self.key()))
    }

    /// What has to be there before it, whether it is or not.
    async fn prepare(self, backend: &Arc<SpooledBackend>) {
        let cipher = &Cipher::disabled();
        match self {
            Expired => set_expiry(backend.as_ref(), cipher, &DOCS, "a", SystemTime::now())
                .await
                .unwrap(),
            // The first claim of an index also writes what is kept about it.
            ShardedClaim => assert!(SHARDED.claim_once(backend.as_ref(), cipher, "b", &1u32).await.unwrap()),
            _ => {}
        }
    }
}

crate::not_over_ballots! {
    "its double says that it has transactions and passes them to the store, and S3 has no native transaction",
/// The first creation is given up, a second one succeeds, and the store gets to the first one after the removal.
#[tokio::test]
async fn what_was_removed_does_not_come_back_with_a_creation_that_was_given_up() {
    for thing in ALL {
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let backend = spooled(&store, dir.path());
        thing.prepare(&backend).await;
        give_up(&store, thing.key(), thing.create(backend.clone())).await;
        thing.create(backend.clone()).await.unwrap();

        let mut removal = Box::pin(thing.remove(backend.as_ref()));
        assert!(is_waiting(&mut removal).await, "{thing:?}");
        store.release.notify_one();
        removal.await.unwrap();
        assert!(!thing.is_there(&store).await, "{thing:?}");
    }
}
}

crate::not_over_ballots! {
    "its double says that it has transactions and passes them to the store, and S3 has no native transaction",
/// There is nothing to delete yet, so no delete tells the store anything.
#[tokio::test]
async fn nothing_is_said_to_be_gone_while_its_creation_is_on_its_way() {
    for thing in ALL.into_iter().filter(|thing| *thing != ObjectByCas) {
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let backend = spooled(&store, dir.path());
        thing.prepare(&backend).await;
        give_up(&store, thing.key(), thing.create(backend.clone())).await;

        let mut removal = Box::pin(thing.remove(backend.as_ref()));
        assert!(is_waiting(&mut removal).await, "{thing:?}");
        store.release.notify_one();
        removal.await.unwrap();
        assert!(!thing.is_there(&store).await, "{thing:?}");
    }
}
}

/// The end of the runtime leaves nobody to tell how the creation ended, and it may be the one that is there.
#[test]
fn what_a_creation_cut_off_by_a_shutdown_could_bring_back_is_not_removed_yet() {
    for thing in ALL {
        for is_there in [false, true] {
            if thing == ObjectByCas && !is_there {
                continue;
            }
            let driven = undriven();
            let dir = tempfile::tempdir().unwrap();
            let store = Slow::new(dir.path());
            let backend = spooled(&store, dir.path());
            driven.block_on(thing.prepare(&backend));
            shut_down_with(&store, thing.key(), true, thing.create(backend.clone()));
            driven.block_on(async {
                if is_there {
                    thing.create(backend.clone()).await.unwrap();
                }
                if thing == Expired {
                    // It goes in the report, and the next sweep has it again.
                    let failed = format!("{:#}", thing.remove(backend.as_ref()).await.unwrap_err());
                    assert!(failed.contains("shut down"), "{failed}");
                } else {
                    cut_off(thing.remove(backend.as_ref())).await;
                }
                assert_eq!(thing.is_there(&store).await, is_there, "{thing:?}");
            });
        }
    }
}

/// A replacement names the version it replaces, and that is gone with the delete.
#[test]
fn a_replacement_cut_off_by_a_shutdown_keeps_nothing_from_being_removed() {
    for thing in [Object, ObjectByCas, Entry, EntryForGood] {
        let driven = undriven();
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let backend = spooled(&store, dir.path());
        driven.block_on(thing.create(backend.clone())).unwrap();
        let etag = driven.block_on(backend.get(ENTRY)).unwrap().1.unwrap();
        let writer = backend.clone();
        shut_down_with(&store, ENTRY, true, async move {
            writer.put_cas(ENTRY, b"2".to_vec(), Some(&etag)).await
        });
        driven.block_on(thing.remove(backend.as_ref())).unwrap();
        assert!(!driven.block_on(thing.is_there(&store)), "{thing:?}");
    }
}

/// Only what was given up keeps anybody waiting, and only at its key.
#[tokio::test]
async fn other_keys_are_removed_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    let cipher = &Cipher::disabled();
    assert_eq!(
        DOCS.put(backend.as_ref(), cipher, "b", &1u32, None).await.unwrap(),
        Cas::Ok
    );
    give_up(&store, ENTRY, Entry.create(backend.clone())).await;
    // Nor whoever finds the value with another holder: a creation can't take it from that one.
    give_up(&store, Claim.key(), Claim.create(backend.clone())).await;
    assert!(BY_EMAIL.claim_once(backend.as_ref(), cipher, "a", &2u32).await.unwrap());

    let removals = async {
        DOCS.delete(backend.as_ref(), cipher, "b").await.unwrap();
        DOCS.delete(backend.as_ref(), cipher, "never").await.unwrap();
        let released = BY_EMAIL.release_if_held_by(backend.as_ref(), cipher, "a", &1u32).await;
        assert!(!released.unwrap());
    };
    tokio::time::timeout(Duration::from_secs(20), removals).await.unwrap();
    assert_eq!(store.value("docs/b.json").await, None);
}

/// The lock that was cut off belongs to a transaction whose record leads to it, so it is no reason to keep the key locked.
#[test]
fn the_locks_of_a_transaction_go_though_another_one_was_cut_off_at_them() {
    let driven = undriven();
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::without_transactions(dir.path());
    let backend = spooled(&store, dir.path());
    let update = |backend: Arc<SpooledBackend>| async move {
        let ops = vec![UpdateOp::create(ENTRY.to_string(), &1u32)?];
        run_update(backend.as_ref(), &Cipher::disabled(), ops).await
    };
    shut_down_with(&store, "/.locks/", true, update(backend.clone()));
    let left = async || store.inner.list_prefix(".conf/").await.unwrap();
    driven.block_on(async {
        assert_eq!(update(backend.clone()).await.unwrap().state, UpdateState::Applied);
        // Only the record of the one that was cut off.
        assert_eq!(left().await.len(), 1);
        tokio::time::sleep(Duration::from_millis(5)).await;
        let recovered = recover_stale_updates(backend.as_ref(), &Cipher::disabled(), Duration::ZERO).await;
        assert_eq!(recovered.unwrap().recovered, 1);
        assert_eq!(left().await, []);
    });
}

/// What a transaction undoes is what it wrote itself, and whoever was cut off there didn't ask for the key to be gone.
#[test]
fn a_transaction_is_rolled_back_though_a_write_was_cut_off_at_its_keys() {
    let driven = undriven();
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::without_transactions(dir.path());
    let backend = spooled(&store, dir.path());
    shut_down_with(&store, ENTRY, true, Entry.create(backend.clone()));
    driven.block_on(async {
        let cipher = Cipher::disabled();
        let taken = DOCS.put(store.inner.as_ref(), &cipher, "b", &1u32, None).await;
        assert_eq!(taken.unwrap(), Cas::Ok);
        let ops = [ENTRY, "docs/b.json"].map(|key| TxnOp::create(key.to_string(), &2u32).unwrap());
        assert_eq!(
            run(backend.as_ref(), &cipher, ops.to_vec()).await.unwrap(),
            Cas::Conflict
        );
        assert_eq!(store.value(ENTRY).await, None);
        // The one that somebody does ask for has to wait.
        let refused = DOCS.delete(backend.as_ref(), &cipher, "a").await.unwrap_err();
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{refused:#}");
    });
}

/// What removes all there is under a prefix, and goes by a listing for it.
#[derive(Debug, Clone, Copy)]
enum Sweep {
    Prefix,
    Members,
    Backup,
    History,
}

impl Sweep {
    /// The key of something it removes, of the same next to that, and of something that it doesn't.
    fn keys(self) -> [&'static str; 3] {
        match self {
            Sweep::Prefix => ["docs/a.json", "docs/b.json", "docs2/a.json"],
            Sweep::Members => ["idx/tag/t/a.json", "idx/tag/t/b.json", "idx/tag/t2/a.json"],
            Sweep::Backup => [
                ".conf/backups/day/docs/a.json",
                ".conf/backups/day/docs.manifest.json",
                ".conf/backups/day2/docs/a.json",
            ],
            Sweep::History => [
                "docs/.history/a/1.json",
                "docs/.history/b/1.json",
                "docs/.created/a.json",
            ],
        }
    }

    async fn run(self, backend: &dyn Backend) -> Result<()> {
        let report = match self {
            Sweep::Prefix => delete_prefix(backend, "docs/").await?,
            Sweep::Members => BY_TAG.clear(backend, "t").await?,
            Sweep::Backup => return delete_backup(backend, "day").await,
            Sweep::History => return DOCS.forget_deleted_history(backend).await.map(drop),
        };
        assert!(report.is_complete(), "{self:?}: {report:?}");
        Ok(())
    }
}

const SWEEPS: [Sweep; 4] = [Sweep::Prefix, Sweep::Members, Sweep::Backup, Sweep::History];

/// Creates `key`.
fn creation(
    backend: &Arc<SpooledBackend>,
    key: &'static str,
) -> impl Future<Output = Result<Cas>> + Send + 'static + use<> {
    let backend = backend.clone();
    async move { backend.put_cas(key, b"v".to_vec(), None).await }
}

/// Nothing that is listed tells of the one on its way, whether there is anything else or not.
#[tokio::test]
async fn nothing_lands_under_a_prefix_that_was_removed() {
    for sweep in SWEEPS {
        for has_more in [false, true] {
            let [key, other, _] = sweep.keys();
            let dir = tempfile::tempdir().unwrap();
            let store = Slow::new(dir.path());
            let backend = spooled(&store, dir.path());
            if has_more {
                assert_eq!(creation(&backend, other).await.unwrap(), Cas::Ok);
            }
            give_up(&store, key, creation(&backend, key)).await;

            let mut removal = Box::pin(sweep.run(backend.as_ref()));
            assert!(is_waiting(&mut removal).await, "{sweep:?}");
            store.release.notify_one();
            removal.await.unwrap();
            for key in [key, other] {
                assert_eq!(store.value(key).await, None, "{sweep:?}");
            }
        }
    }
}

#[test]
fn a_prefix_is_not_said_to_be_removed_while_a_creation_cut_off_by_a_shutdown_may_land() {
    for sweep in SWEEPS {
        let [key, other, _] = sweep.keys();
        let driven = undriven();
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let backend = spooled(&store, dir.path());
        assert_eq!(driven.block_on(creation(&backend, other)).unwrap(), Cas::Ok);
        shut_down_with(&store, key, true, creation(&backend, key));
        driven.block_on(async {
            cut_off(sweep.run(backend.as_ref())).await;
            assert!(store.value(other).await.is_some(), "{sweep:?}");
        });
    }
}

/// Nor for a change under the same prefix that can't leave a value where there is none.
#[test]
fn a_prefix_is_removed_at_once_whatever_was_given_up_elsewhere() {
    for sweep in SWEEPS {
        let [key, other, elsewhere] = sweep.keys();
        let driven = undriven();
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let backend = spooled(&store, dir.path());
        for key in [key, other] {
            assert_eq!(driven.block_on(creation(&backend, key)).unwrap(), Cas::Ok);
        }
        let etag = driven.block_on(backend.get(key)).unwrap().1.unwrap();
        let writer = backend.clone();
        shut_down_with(&store, key, true, async move {
            writer.put_cas(key, b"2".to_vec(), Some(&etag)).await
        });
        shut_down_with(&store, elsewhere, true, creation(&backend, elsewhere));
        driven.block_on(async {
            give_up(&store, elsewhere, creation(&backend, elsewhere)).await;
            let removal = tokio::time::timeout(Duration::from_secs(20), sweep.run(backend.as_ref()));
            removal.await.expect("it waits").unwrap();
            for key in [key, other] {
                assert_eq!(store.value(key).await, None, "{sweep:?}");
            }
        });
    }
}

const DEADLINE: &str = "docs/.expiry-at/a.json";

/// Gives `docs/a.json` a deadline that has passed.
async fn set_deadline(backend: Arc<SpooledBackend>) -> Result<()> {
    set_expiry(backend.as_ref(), &Cipher::disabled(), &DOCS, "a", SystemTime::now()).await
}

async fn clear_deadline(backend: &SpooledBackend) {
    let cipher = Cipher::disabled();
    let clearing = clear_expiry(backend, &cipher, &DOCS, "a");
    let cleared = tokio::time::timeout(Duration::from_secs(20), clearing).await;
    cleared.expect("it waits").unwrap();
}

/// The entry of [`set_deadline`] has none, as another process sees it, and no sweep takes it.
async fn assert_never_expires(store: &Slow) {
    let (backend, cipher) = (store.inner.as_ref(), &Cipher::disabled());
    assert_eq!(expiry_of(backend, cipher, &DOCS, "a").await.unwrap(), None);
    let later = SystemTime::now() + Duration::from_secs(60);
    let report = expire_due(backend, cipher, &DOCS, later, &ExpiryConfig::default()).await;
    let report = report.unwrap();
    assert!(report.is_complete() && report.expired == 0, "{report:?}");
    assert!(store.value(ENTRY).await.is_some());
}

/// While it waited, the entry could expire. The deadline lands after that, over none or over another one.
#[tokio::test]
async fn a_deadline_that_was_given_up_is_cancelled_at_once() {
    for has_another in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let backend = spooled(&store, dir.path());
        Entry.create(backend.clone()).await.unwrap();
        give_up(&store, DEADLINE, set_deadline(backend.clone())).await;
        if has_another {
            set_deadline(backend.clone()).await.unwrap();
        }
        // The second time it finds what the first one left.
        for _ in 0..2 {
            clear_deadline(&backend).await;
        }
        store.release.notify_one();
        // It deletes nothing, but waits for the one that was given up.
        assert_eq!(backend.delete_cas(DEADLINE, "none").await.unwrap(), Cas::Conflict);
        assert_never_expires(&store).await;
    }
}

/// Another process, which knows nothing of that write, finds no record that it could remove either.
#[test]
fn a_deadline_cut_off_by_a_shutdown_is_cancelled_at_once() {
    for has_another in [false, true] {
        let driven = undriven();
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let backend = spooled(&store, dir.path());
        driven.block_on(Entry.create(backend.clone())).unwrap();
        shut_down_with(&store, DEADLINE, true, set_deadline(backend.clone()));
        driven.block_on(async {
            if has_another {
                set_deadline(backend.clone()).await.unwrap();
            }
            clear_deadline(&backend).await;
            let other = SpooledBackend::new(store.inner.clone(), dir.path().join("other"));
            clear_deadline(&other).await;
            assert!(store.value(DEADLINE).await.is_some(), "nothing keeps it from landing");
            assert_never_expires(&store).await;
            // And the name can have one again.
            set_deadline(backend.clone()).await.unwrap();
            let deadline = expiry_of(store.inner.as_ref(), &Cipher::disabled(), &DOCS, "a").await;
            assert!(deadline.unwrap().is_some());
        });
    }
}

/// Nothing is left where nothing can land.
#[tokio::test]
async fn a_deadline_that_nobody_gave_up_leaves_nothing_once_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    clear_deadline(&backend).await;
    set_deadline(backend.clone()).await.unwrap();
    clear_deadline(&backend).await;
    assert_eq!(store.inner.list_prefix("").await.unwrap(), []);
}

/// Its rows would stay there for good, with no database to clean up after.
#[tokio::test]
async fn no_rows_land_where_a_database_was_destroyed() {
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    let cipher = Arc::new(Cipher::disabled());
    let (new, options) = (NewDatabase::new(1), Options::default());
    let database = Database::open_or_create(backend.clone(), cipher.clone(), "app", new, options);
    let id = database.await.unwrap().id();
    give_up(&store, ROWS, creation(&backend, ROWS)).await;

    let mut removal = Box::pin(Database::destroy(backend.clone(), cipher, "app", id));
    assert!(is_waiting(&mut removal).await);
    store.release.notify_one();
    removal.await.unwrap();
    assert_eq!(store.value(ROWS).await, None);
}
