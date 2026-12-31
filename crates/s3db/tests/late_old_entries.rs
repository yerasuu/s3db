//! `clear_unhashed` and `complete_rebalance` don't take the old layout of an index for empty while a creation of an
//! entry there is on its way: once they end, nobody looks there any more.

use anyhow::Result;
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, ErrorKind, IndexHasher, MultiIndex, SecondaryIndex, Segment, ShardedIndex,
    SpooledBackend, UnhashedClearReport,
};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

mod slow_store;

use slow_store::{Slow, cut_off, give_up, is_waiting, shut_down_with, spooled, undriven};

const KNOWN: &str = "ana";

fn cipher() -> Cipher {
    Cipher::from_key(&[4; 32], CipherAlgorithm::default())
}

/// The indexes that are cleared.
#[derive(Debug, Clone, Copy)]
enum Index {
    Emails,
    Roles,
    Nicks,
}

const INDEXES: [Index; 3] = [Index::Emails, Index::Roles, Index::Nicks];

impl Index {
    /// The key of the old entry of `eve`.
    fn old_key(self) -> &'static str {
        match self {
            Index::Emails => "idx/email/eve.json",
            Index::Roles => "idx/role/eve/m.json",
            Index::Nicks => "idx/nick/0/eve.json",
        }
    }

    async fn claim(self, backend: &dyn Backend, segment: Segment, value: &str) -> Result<()> {
        let cipher = &cipher();
        let claimed = match self {
            Index::Emails => {
                let index = SecondaryIndex::new("idx", "email", segment);
                index.claim_once(backend, cipher, value, &1u32).await?
            }
            Index::Nicks => {
                let index = ShardedIndex::new("idx", "nick", segment);
                index.claim_once(backend, cipher, value, &1u32).await?
            }
            Index::Roles => {
                let index = MultiIndex::new("idx", "role", segment);
                index.add_member(backend, cipher, value, "m").await?;
                true
            }
        };
        assert!(claimed, "{self:?}");
        Ok(())
    }

    async fn clear(self, backend: &dyn Backend, segment: Segment) -> Result<UnhashedClearReport> {
        let (cipher, raw) = (&cipher(), Segment::Raw);
        match self {
            Index::Emails => {
                let index = SecondaryIndex::new("idx", "email", segment);
                index.clear_unhashed(backend, cipher, raw, KNOWN).await
            }
            Index::Roles => {
                let index = MultiIndex::new("idx", "role", segment);
                index.clear_unhashed(backend, cipher, raw, KNOWN).await
            }
            Index::Nicks => {
                let index = ShardedIndex::new("idx", "nick", segment);
                index.clear_unhashed(backend, cipher, raw, KNOWN).await
            }
        }
    }
}

/// An index that has the known value in both layouts, and the segment of the hashed one.
async fn hashed(backend: &dyn Backend, index: Index) -> Segment {
    let segment = Segment::Hashed(IndexHasher::get_or_create(backend, &cipher()).await.unwrap());
    index.claim(backend, Segment::Raw, KNOWN).await.unwrap();
    index.claim(backend, segment.clone(), KNOWN).await.unwrap();
    segment
}

/// Claims `eve` in the layout of `segment`.
fn claim(
    backend: &Arc<SpooledBackend>,
    index: Index,
    segment: Segment,
) -> impl Future<Output = Result<()>> + Send + 'static + use<> {
    let backend = backend.clone();
    async move { index.claim(backend.as_ref(), segment, "eve").await }
}

/// The hashed index doesn't have it, which is for the report to say.
#[tokio::test]
async fn an_old_entry_that_was_given_up_is_cleared_or_reported() {
    for index in INDEXES {
        for is_hashed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = Slow::new(dir.path());
            let backend = spooled(&store, dir.path());
            let segment = hashed(backend.as_ref(), index).await;
            if is_hashed {
                claim(&backend, index, segment.clone()).await.unwrap();
            }
            give_up(&store, index.old_key(), claim(&backend, index, Segment::Raw)).await;

            let mut clearing = Box::pin(index.clear(backend.as_ref(), segment));
            assert!(is_waiting(&mut clearing).await, "{index:?}");
            store.release.notify_one();
            let report = clearing.await.unwrap();
            assert_eq!(report.is_complete(), is_hashed, "{index:?}: {report:?}");
            assert_eq!(report.missing.kept().len(), usize::from(!is_hashed), "{index:?}");
            assert_eq!(store.value(index.old_key()).await.is_none(), is_hashed, "{index:?}");
        }
    }
}

#[test]
fn nothing_is_cleared_while_an_old_entry_cut_off_by_a_shutdown_may_land() {
    for index in INDEXES {
        let driven = undriven();
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let backend = spooled(&store, dir.path());
        let segment = driven.block_on(hashed(backend.as_ref(), index));
        let before = driven.block_on(store.inner.list_prefix("")).unwrap();
        shut_down_with(&store, index.old_key(), true, claim(&backend, index, Segment::Raw));
        driven.block_on(async {
            cut_off(index.clear(backend.as_ref(), segment)).await;
            assert_eq!(store.inner.list_prefix("").await.unwrap(), before, "{index:?}");
        });
    }
}

/// The application claims there all the time.
#[test]
fn a_hashed_entry_on_its_way_keeps_nobody_from_clearing() {
    for index in INDEXES {
        let driven = undriven();
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let backend = spooled(&store, dir.path());
        let segment = driven.block_on(hashed(backend.as_ref(), index));
        shut_down_with(&store, "/.h1/", true, claim(&backend, index, segment.clone()));
        driven.block_on(async {
            give_up(&store, "/.h1/", claim(&backend, index, segment.clone())).await;
            let clearing = tokio::time::timeout(Duration::from_secs(20), index.clear(backend.as_ref(), segment));
            let report = clearing.await.expect("it waits").unwrap();
            assert!(report.is_complete(), "{index:?}: {report:?}");
        });
    }
}

/// It isn't dropped, since the hashed index doesn't have it. Nor is it said that nothing is left.
#[tokio::test]
async fn an_old_entry_that_is_queued_keeps_a_clear_from_being_complete() {
    for index in INDEXES {
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let backend = spooled(&store, dir.path());
        let segment = hashed(backend.as_ref(), index).await;
        // What the application would have claimed.
        claim(&backend, index, Segment::Raw).await.unwrap();
        let sealed = store.value(index.old_key()).await.unwrap();
        backend
            .delete(index.old_key())
            .await
            .unwrap()
            .ensure_complete()
            .unwrap();
        backend.enqueue(index.old_key(), sealed, None).await.unwrap();
        backend
            .enqueue("idx/other/eve.json", b"v".to_vec(), None)
            .await
            .unwrap();

        let report = index.clear(backend.as_ref(), segment.clone()).await.unwrap();
        assert_eq!((report.unconfirmed, report.is_complete()), (1, false), "{index:?}");
        assert_eq!(backend.recover_pending().await.unwrap().resolved, 2);
        let report = index.clear(backend.as_ref(), segment.clone()).await.unwrap();
        assert_eq!(report.missing.kept(), [index.old_key()], "{index:?}: {report:?}");
        claim(&backend, index, segment.clone()).await.unwrap();
        let report = index.clear(backend.as_ref(), segment).await.unwrap();
        assert!(report.is_complete(), "{index:?}: {report:?}");
    }
}

static SHARDED: LazyLock<ShardedIndex> = LazyLock::new(sharded);

/// Without what another handle has cached of the layout.
fn sharded() -> ShardedIndex {
    ShardedIndex::new("sharded", "email", Segment::Raw)
}

fn old_key(value: &str) -> String {
    format!("sharded/email/0/{value}.json")
}

/// Two values that a rebalance from one shard to two moves, and leaves where they are.
async fn moved_and_not() -> [&'static str; 2] {
    let dir = tempfile::tempdir().unwrap();
    let (store, cipher) = (Slow::new(dir.path()), cipher());
    let (index, backend) = (sharded(), store.inner.as_ref());
    let values = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"];
    for value in values {
        assert!(index.claim_once(backend, &cipher, value, &1u32).await.unwrap());
    }
    index.begin_rebalance(backend, &cipher).await.unwrap();
    index.complete_rebalance(backend, &cipher).await.unwrap();
    let mut found = [None; 2];
    for value in values {
        let stays = store.value(&old_key(value)).await.is_some();
        found[usize::from(stays)] = Some(value);
    }
    found.map(|value| value.expect("both kinds are among them"))
}

/// Writes a claim as one does that goes by the layout from before a rebalance: it looks at that again only after.
fn old_claim(
    backend: &Arc<SpooledBackend>,
    value: &'static str,
) -> impl Future<Output = Result<Cas>> + Send + 'static + use<> {
    let backend = backend.clone();
    async move {
        let sealed = sealed_claim(value)?;
        backend.put_cas(&old_key(value), sealed, None).await
    }
}

fn sealed_claim(value: &str) -> Result<Vec<u8>> {
    cipher().seal(&old_key(value), &[1], s3db::CompressionStrategy::None)
}

async fn begin(backend: &SpooledBackend) {
    assert!(SHARDED.claim_once(backend, &cipher(), "known", &1u32).await.unwrap());
    sharded().begin_rebalance(backend, &cipher()).await.unwrap();
}

async fn is_in_flight(backend: &SpooledBackend) -> bool {
    let begun = sharded().begin_rebalance(backend, &cipher()).await;
    begun.is_err_and(|error| format!("{error:#}").contains("already in progress"))
}

#[tokio::test]
async fn a_claim_that_was_given_up_is_moved_with_the_others() {
    let [moved, _] = moved_and_not().await;
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    begin(&backend).await;
    give_up(&store, &old_key(moved), old_claim(&backend, moved)).await;

    let (index, cipher) = (sharded(), cipher());
    let mut completing = Box::pin(index.complete_rebalance(backend.as_ref(), &cipher));
    assert!(is_waiting(&mut completing).await);
    store.release.notify_one();
    completing.await.unwrap();
    assert_eq!(store.value(&old_key(moved)).await, None);
    let found = sharded().resolve::<u32>(backend.as_ref(), &cipher, moved).await;
    assert_eq!(found.unwrap().0, Some(1));
    assert!(!is_in_flight(&backend).await);
}

#[test]
fn a_rebalance_is_not_over_while_a_claim_cut_off_by_a_shutdown_may_land() {
    let driven = undriven();
    let [moved, _] = driven.block_on(moved_and_not());
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    driven.block_on(begin(&backend));
    shut_down_with(&store, &old_key(moved), true, old_claim(&backend, moved));
    driven.block_on(async {
        cut_off(sharded().complete_rebalance(backend.as_ref(), &cipher())).await;
        assert!(is_in_flight(&backend).await);
    });
}

#[test]
fn a_rebalance_does_not_wait_for_claims_of_the_new_layout() {
    let driven = undriven();
    let [_, stays] = driven.block_on(moved_and_not());
    let dir = tempfile::tempdir().unwrap();
    let store = Slow::new(dir.path());
    let backend = spooled(&store, dir.path());
    driven.block_on(begin(&backend));
    shut_down_with(&store, &old_key(stays), true, old_claim(&backend, stays));
    driven.block_on(async {
        give_up(&store, &old_key(stays), old_claim(&backend, stays)).await;
        let (index, cipher) = (sharded(), cipher());
        let completing = index.complete_rebalance(backend.as_ref(), &cipher);
        let completed = tokio::time::timeout(Duration::from_secs(20), completing).await;
        completed.expect("it waits").unwrap();
        assert!(!is_in_flight(&backend).await);
    });
}

/// Also after a restart, as the queue of the process that is gone can be looked into by then, and while the process that
/// queued it goes on, which has noted it for the others.
#[tokio::test]
async fn a_rebalance_is_not_over_while_a_claim_of_the_old_layout_is_queued() {
    let [moved, stays] = moved_and_not().await;
    for (is_restarted, is_of_another) in [(false, false), (true, false), (false, true)] {
        let dir = tempfile::tempdir().unwrap();
        let store = Slow::new(dir.path());
        let mut backend = spooled(&store, dir.path());
        begin(&backend).await;
        let other = is_of_another.then(|| std::mem::replace(&mut backend, spooled(&store, dir.path())));
        let queueing = other.as_ref().unwrap_or(&backend);
        for value in [moved, stays] {
            let sealed = sealed_claim(value).unwrap();
            queueing.enqueue(&old_key(value), sealed, None).await.unwrap();
        }
        if is_restarted {
            drop(backend);
            backend = spooled(&store, dir.path());
            // Nobody looks into its queue for a minute, but what it noted is there.
            let refused = sharded().complete_rebalance(backend.as_ref(), &cipher()).await;
            assert_eq!(ErrorKind::of(&refused.unwrap_err()), ErrorKind::Conflict);
            for entry in std::fs::read_dir(dir.path().join("spool")).unwrap() {
                let path = entry.unwrap().path();
                if path.is_file() {
                    let file = std::fs::File::options().write(true).open(path).unwrap();
                    let old = std::time::SystemTime::now() - Duration::from_secs(120);
                    file.set_modified(old).unwrap();
                }
            }
        }
        let refused = sharded().complete_rebalance(backend.as_ref(), &cipher()).await;
        let refused = refused.unwrap_err();
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{refused:#}");
        assert!(format!("{refused:#}").contains("recover_pending"), "{refused:#}");
        assert!(is_in_flight(&backend).await);

        let delivering = other.as_ref().unwrap_or(&backend);
        assert_eq!(delivering.recover_pending().await.unwrap().resolved, 2);
        sharded().complete_rebalance(backend.as_ref(), &cipher()).await.unwrap();
        assert!(!is_in_flight(&backend).await);
        assert_eq!(store.value(&old_key(moved)).await, None);
        let found = sharded().resolve::<u32>(backend.as_ref(), &cipher(), moved).await;
        assert_eq!(found.unwrap().0, Some(1));
    }
}
