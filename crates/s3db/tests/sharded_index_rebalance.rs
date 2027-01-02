//! What `ShardedIndex` promises while its shard layout is changing: a segment
//! has at most one owner, a release sticks, and an acknowledged claim can be
//! found -- whatever a rebalance, another process or a stale epoch cache is
//! doing at the time.

use anyhow::{Result, bail};
use futures::future::BoxFuture;
use s3db::ErrorKind;
use s3db::index_hash::HashedEntry;
use s3db::{
    Backend, CacheConfig, CachedBackend, Cas, Cipher, CipherAlgorithm, Collection, DeleteOutcome, LocalBackend,
    LocalEngine, LocalParams, NoopMetrics, Segment, ShardedIndex, get_json, put_json,
};
use std::path::Path;
use std::sync::{Arc, Mutex};

/// The rebalance state of an index as it is stored.
#[derive(Debug, Clone, Copy, Default, serde::Serialize, serde::Deserialize)]
struct ShardEpoch {
    epoch: u32,
    prefix_bits: u8,
    prev_prefix_bits: Option<u8>,
}

const EPOCH: &str = ".shard-epoch.json";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum At {
    AfterGet,
    BeforePut,
    AfterPut,
    /// Either kind of delete.
    BeforeDelete,
    AfterDelete,
}

struct Hook {
    at: At,
    key_ends_with: String,
    run: BoxFuture<'static, Result<()>>,
}

/// Runs a closure, once, at one exact point of somebody else's operation, which is
/// how these tests place a competing process inside a race window. An error
/// from the hook is reported as that storage call failing.
struct Hooked {
    inner: Arc<dyn Backend>,
    hooks: Mutex<Vec<Hook>>,
}

impl std::fmt::Debug for Hooked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hooked")
    }
}

impl Hooked {
    fn new(inner: Arc<dyn Backend>) -> Self {
        Hooked {
            inner,
            hooks: Mutex::default(),
        }
    }

    fn once(&self, at: At, key_ends_with: &str, run: impl Future<Output = Result<()>> + Send + 'static) {
        self.hooks.lock().unwrap().push(Hook {
            at,
            key_ends_with: key_ends_with.to_string(),
            run: Box::pin(run),
        });
    }

    async fn reach(&self, at: At, key: &str) -> Result<()> {
        let hook = {
            let mut hooks = self.hooks.lock().unwrap();
            let hit = hooks
                .iter()
                .position(|hook| hook.at == at && key.ends_with(&hook.key_ends_with));
            hit.map(|index| hooks.remove(index))
        };
        match hook {
            Some(hook) => hook.run.await,
            None => Ok(()),
        }
    }

    fn assert_hook_ran(&self) {
        assert!(self.hooks.lock().unwrap().is_empty(), "the race was never set up");
    }
}

#[async_trait::async_trait]
impl Backend for Hooked {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        let result = self.inner.get(key).await?;
        self.reach(At::AfterGet, key).await?;
        Ok(result)
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.reach(At::BeforePut, key).await?;
        let result = self.inner.put_cas(key, body, expected_etag).await?;
        self.reach(At::AfterPut, key).await?;
        Ok(result)
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.reach(At::BeforeDelete, key).await?;
        let result = self.inner.delete(key).await?;
        self.reach(At::AfterDelete, key).await?;
        Ok(result)
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.reach(At::BeforeDelete, key).await?;
        let result = self.inner.delete_cas(key, expected_etag).await?;
        self.reach(At::AfterDelete, key).await?;
        Ok(result)
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.inner.put_stream(key, source).await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

fn local(root: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    )))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7u8; 32], CipherAlgorithm::default())
}

/// A handle with its own epoch cache, as another process would have.
fn index() -> ShardedIndex {
    ShardedIndex::new("ns", "name", Segment::Raw)
}

fn owner(name: &str) -> String {
    name.to_string()
}

async fn resolve(backend: &dyn Backend, raw: &str) -> Option<String> {
    index().resolve::<String>(backend, &cipher(), raw).await.unwrap().0
}

async fn claim(backend: &dyn Backend, raw: &str, who: &str) -> bool {
    index().claim_once(backend, &cipher(), raw, &owner(who)).await.unwrap()
}

async fn rebalance(backend: &dyn Backend) -> Result<()> {
    index().begin_rebalance(backend, &cipher()).await?;
    index().complete_rebalance(backend, &cipher()).await
}

/// Names that the first rebalance (one shard to two) moves to another key.
async fn moving_names(count: usize) -> Vec<String> {
    let dir = tempfile::tempdir().unwrap();
    let backend = local(dir.path());
    for i in 0..count * 8 {
        assert!(claim(backend.as_ref(), &format!("user-{i}"), "x").await);
    }
    rebalance(backend.as_ref()).await.unwrap();
    let moved: Vec<String> = backend
        .list_prefix("ns/name/1/")
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(key, _)| Some(key.strip_prefix("ns/name/1/")?.strip_suffix(".json")?.to_string()))
        .take(count)
        .collect();
    assert_eq!(moved.len(), count);
    moved
}

/// Leaves a rebalance with every entry moved but the epoch still showing it
/// in flight -- where any normal run is between its passes.
async fn moved_but_in_flight(backend: &Hooked) {
    let idx = index();
    idx.begin_rebalance(backend, &cipher()).await.unwrap();
    backend.once(At::BeforePut, EPOCH, async { bail!("injected") });
    assert!(idx.complete_rebalance(backend, &cipher()).await.is_err());
    backend.assert_hook_ran();
}

#[tokio::test]
async fn a_claimed_name_cannot_be_claimed_again_while_rebalancing() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Hooked::new(local(dir.path()));
    let names = moving_names(8).await;
    for name in &names {
        assert!(claim(&backend, name, "first").await);
    }
    moved_but_in_flight(&backend).await;

    for name in &names {
        assert!(!claim(&backend, name, "second").await, "{name} was claimed twice");
    }
    index().complete_rebalance(&backend, &cipher()).await.unwrap();
    for name in &names {
        assert_eq!(resolve(&backend, name).await, Some(owner("first")), "{name}");
    }
}

#[tokio::test]
async fn a_release_while_rebalancing_frees_the_name() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Hooked::new(local(dir.path()));
    let names = moving_names(8).await;
    for name in &names {
        assert!(claim(&backend, name, "first").await);
    }
    moved_but_in_flight(&backend).await;

    for name in &names {
        index().release(&backend, &cipher(), name).await.unwrap();
        assert_eq!(resolve(&backend, name).await, None, "{name}");
    }
    index().complete_rebalance(&backend, &cipher()).await.unwrap();
    for name in &names {
        assert_eq!(resolve(&backend, name).await, None, "{name} came back");
        assert!(claim(&backend, name, "second").await, "{name} must be free");
    }
}

/// The release lands between the rebalance reading the entry and writing its
/// copy, so the copy must be taken back.
#[tokio::test]
async fn a_release_racing_the_move_of_its_entry_is_not_undone() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let backend = Hooked::new(inner.clone());
    let name = moving_names(1).await.remove(0);
    assert!(claim(&backend, &name, "first").await);
    index().begin_rebalance(&backend, &cipher()).await.unwrap();

    let released = name.clone();
    backend.once(At::AfterGet, &format!("{name}.json"), async move {
        index().release(inner.as_ref(), &cipher(), &released).await
    });
    index().complete_rebalance(&backend, &cipher()).await.unwrap();

    backend.assert_hook_ran();
    assert_eq!(resolve(&backend, &name).await, None);
    assert!(claim(&backend, &name, "second").await);
}

/// A handle that cached "no rebalance" before another process ran a whole one.
#[tokio::test]
async fn a_stale_epoch_cache_neither_misplaces_nor_misses_nor_keeps_an_entry() {
    let dir = tempfile::tempdir().unwrap();
    let backend = local(dir.path());
    let names = moving_names(3).await;
    let [claimed_late, resolved_late, released_late] = names.as_slice() else {
        unreachable!()
    };
    assert!(claim(backend.as_ref(), resolved_late, "first").await);
    assert!(claim(backend.as_ref(), released_late, "first").await);
    // One handle per operation: the first to notice would refresh its cache.
    let stale = [index(), index(), index()];
    for idx in &stale {
        idx.resolve::<String>(backend.as_ref(), &cipher(), resolved_late)
            .await
            .unwrap();
    }
    rebalance(backend.as_ref()).await.unwrap();

    assert!(
        stale[0]
            .claim_once(backend.as_ref(), &cipher(), claimed_late, &owner("first"))
            .await
            .unwrap()
    );
    assert_eq!(resolve(backend.as_ref(), claimed_late).await, Some(owner("first")));
    assert!(!claim(backend.as_ref(), claimed_late, "second").await);

    let (found, _) = stale[1]
        .resolve::<String>(backend.as_ref(), &cipher(), resolved_late)
        .await
        .unwrap();
    assert_eq!(found, Some(owner("first")));

    stale[2]
        .release(backend.as_ref(), &cipher(), released_late)
        .await
        .unwrap();
    assert_eq!(resolve(backend.as_ref(), released_late).await, None);
}

/// The epoch read was fresh, but a rival claimed the name and a rebalance
/// moved it before this claimant's write reached storage.
#[tokio::test]
async fn a_claim_delayed_past_a_rebalance_loses_to_the_one_already_moved() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let backend = Hooked::new(inner.clone());
    let name = moving_names(1).await.remove(0);

    let contested = name.clone();
    backend.once(At::BeforePut, &format!("{name}.json"), async move {
        assert!(claim(inner.as_ref(), &contested, "rival").await);
        rebalance(inner.as_ref()).await
    });
    assert!(!claim(&backend, &name, "delayed").await);

    backend.assert_hook_ran();
    assert_eq!(resolve(&backend, &name).await, Some(owner("rival")));
    let left_behind = backend.list_prefix("ns/name/0/").await.unwrap();
    assert!(
        left_behind.is_empty(),
        "the losing write must be withdrawn: {left_behind:?}"
    );
}

/// The rebalance moves the claim before its claimant gets to confirm it: it
/// still owns the name and must be told so, or nobody would ever release it.
#[tokio::test]
async fn a_claim_moved_before_it_is_confirmed_still_belongs_to_its_claimant() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let backend = Hooked::new(inner.clone());
    let name = moving_names(1).await.remove(0);

    backend.once(At::AfterPut, &format!("{name}.json"), async move {
        rebalance(inner.as_ref()).await
    });
    assert!(claim(&backend, &name, "first").await);

    backend.assert_hook_ran();
    assert_eq!(resolve(&backend, &name).await, Some(owner("first")));
}

/// A run that died between copying an entry and deleting the original.
#[tokio::test]
async fn an_interrupted_move_is_finished_by_the_next_run() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Hooked::new(local(dir.path()));
    let name = moving_names(1).await.remove(0);
    assert!(claim(&backend, &name, "first").await);
    index().begin_rebalance(&backend, &cipher()).await.unwrap();
    backend.once(At::AfterPut, &format!("{name}.json"), async { bail!("injected") });
    assert!(index().complete_rebalance(&backend, &cipher()).await.is_err());
    backend.assert_hook_ran();

    assert!(!claim(&backend, &name, "second").await);
    index().complete_rebalance(&backend, &cipher()).await.unwrap();
    assert_eq!(resolve(&backend, &name).await, Some(owner("first")));
    assert!(backend.list_prefix("ns/name/0/").await.unwrap().is_empty());
}

/// Everything at once: rivals with their own epoch caches fight over the same
/// names while the index is rebalanced by two runners.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_name_has_exactly_one_owner_under_concurrent_rebalances() {
    const NAMES: usize = 120;
    const RIVALS: usize = 4;
    let dir = tempfile::tempdir().unwrap();
    let backend = local(dir.path());

    let rivals = (0..RIVALS).map(|rival| {
        let backend = backend.clone();
        tokio::spawn(async move {
            let idx = index();
            let mut won = Vec::new();
            // Each starts elsewhere, so a name is fought over at different
            // moments of the rebalances instead of all at once.
            for i in (0..NAMES).map(|i| (i + rival * NAMES / RIVALS) % NAMES) {
                let name = format!("user-{i}");
                let who = format!("rival-{rival}");
                if idx.claim_once(backend.as_ref(), &cipher(), &name, &who).await.unwrap() {
                    won.push((name, who));
                }
            }
            won
        })
    });
    let rivals: Vec<_> = rivals.collect();
    for _ in 0..3 {
        // A run may stop before the old layout is empty, and the next
        // rebalance is refused until one has finished.
        while index().begin_rebalance(backend.as_ref(), &cipher()).await.is_err() {
            index().complete_rebalance(backend.as_ref(), &cipher()).await.unwrap();
        }
        let (one, other, cipher) = (index(), index(), cipher());
        let (a, b) = tokio::join!(
            one.complete_rebalance(backend.as_ref(), &cipher),
            other.complete_rebalance(backend.as_ref(), &cipher)
        );
        a.unwrap();
        b.unwrap();
    }

    let mut owners = std::collections::BTreeMap::new();
    for rival in rivals {
        for (name, who) in rival.await.unwrap() {
            assert_eq!(owners.insert(name.clone(), who), None, "{name} has two owners");
        }
    }
    for (name, who) in owners {
        assert_eq!(resolve(backend.as_ref(), &name).await, Some(who), "{name}");
    }
}

/// Another release of the same claim finishes first, and the freed name is
/// claimed before this one deletes what it read.
#[tokio::test]
async fn a_slow_release_does_not_free_the_next_claim() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let backend = Hooked::new(inner.clone());
    assert!(claim(&backend, "name", "first").await);
    backend.once(At::BeforeDelete, "name.json", async move {
        index().release(inner.as_ref(), &cipher(), "name").await?;
        assert!(claim(inner.as_ref(), "name", "second").await);
        Ok(())
    });
    index().release(&backend, &cipher(), "name").await.unwrap();

    backend.assert_hook_ran();
    assert_eq!(resolve(&backend, "name").await, Some(owner("second")));
}

/// Sets up a reader that looks at the new key before its entry is moved there,
/// and at the old one after a claimant that knows only the old layout wrote to
/// it. That claimant is about to be refused.
async fn overtaken_by_a_move_and_a_late_claim(backend: &Hooked, inner: Arc<dyn Backend>) -> String {
    let name = moving_names(1).await.remove(0);
    assert!(claim(backend, &name, "first").await);
    index().begin_rebalance(backend, &cipher()).await.unwrap();
    let moved = name.clone();
    backend.once(At::AfterGet, &format!("/1/{name}.json"), async move {
        index().complete_rebalance(inner.as_ref(), &cipher()).await?;
        late_claim_on_the_old_key(inner.as_ref(), &moved).await;
        Ok(())
    });
    name
}

#[tokio::test]
async fn a_moved_entry_is_resolved_instead_of_a_late_claim_on_its_old_key() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let backend = Hooked::new(inner.clone());
    let name = overtaken_by_a_move_and_a_late_claim(&backend, inner).await;

    assert_eq!(resolve(&backend, &name).await, Some(owner("first")));
    backend.assert_hook_ran();
}

#[tokio::test]
async fn a_moved_entry_is_released_instead_of_a_late_claim_on_its_old_key() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let backend = Hooked::new(inner.clone());
    let name = overtaken_by_a_move_and_a_late_claim(&backend, inner).await;

    index().release(&backend, &cipher(), &name).await.unwrap();
    backend.assert_hook_ran();
    assert_eq!(resolve(&backend, &name).await, None);
    assert!(claim(&backend, &name, "second").await);
}

/// What a claimant that knows only the old layout writes, before it finds out
/// that the claim is refused.
async fn late_claim_on_the_old_key(backend: &dyn Backend, name: &str) {
    let old_key = format!("ns/name/0/{name}.json");
    let written = put_json(backend, &old_key, &owner("late"), None, &cipher()).await;
    assert_eq!(written.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn a_stale_epoch_cache_does_not_resolve_a_claim_about_to_be_refused() {
    let dir = tempfile::tempdir().unwrap();
    let backend = local(dir.path());
    let backend = backend.as_ref();
    let name = moving_names(1).await.remove(0);
    assert!(claim(backend, &name, "first").await);
    let stale = index();
    stale.resolve::<String>(backend, &cipher(), &name).await.unwrap();
    rebalance(backend).await.unwrap();
    late_claim_on_the_old_key(backend, &name).await;

    let (found, _) = stale.resolve::<String>(backend, &cipher(), &name).await.unwrap();
    assert_eq!(found, Some(owner("first")));
}

#[tokio::test]
async fn a_release_overtaken_by_a_rebalance_frees_the_claim_and_not_a_refused_one() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let backend = Hooked::new(inner.clone());
    let name = moving_names(1).await.remove(0);
    assert!(claim(&backend, &name, "first").await);
    let moved = name.clone();
    backend.once(At::AfterGet, EPOCH, async move {
        rebalance(inner.as_ref()).await?;
        late_claim_on_the_old_key(inner.as_ref(), &moved).await;
        Ok(())
    });
    index().release(&backend, &cipher(), &name).await.unwrap();

    backend.assert_hook_ran();
    assert_eq!(resolve(&backend, &name).await, None);
}

/// Another process rebalances while this one's backend has the epoch cached.
#[tokio::test]
async fn a_cached_backend_does_not_acknowledge_a_second_claim() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    rebalance(inner.as_ref()).await.unwrap();
    let cached = CachedBackend::new(inner.clone(), CacheConfig::default());
    assert_eq!(resolve(&cached, "nobody").await, None);

    let names: Vec<String> = (0..16).map(|i| format!("user-{i}")).collect();
    for name in &names {
        assert!(claim(inner.as_ref(), name, "first").await);
    }
    rebalance(inner.as_ref()).await.unwrap();
    for name in &names {
        assert!(!claim(&cached, name, "second").await, "{name} was claimed twice");
    }
}

/// One rebalance begins between the claim's write and its check, and three more
/// are over before the claimant gets to withdraw it.
#[tokio::test]
async fn a_claim_overtaken_by_several_rebalances_is_held_by_its_claimant_or_by_nobody() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let backend = Hooked::new(inner.clone());
    for name in moving_names(8).await {
        let old_key = format!("/0/{name}.json");
        let stale = index();
        stale.resolve::<String>(&backend, &cipher(), "nobody").await.unwrap();
        let other = inner.clone();
        backend.once(At::AfterPut, &old_key, async move {
            index().begin_rebalance(other.as_ref(), &cipher()).await
        });
        let other = inner.clone();
        backend.once(At::BeforeDelete, &old_key, async move {
            index().complete_rebalance(other.as_ref(), &cipher()).await?;
            for _ in 0..3 {
                rebalance(other.as_ref()).await?;
            }
            Ok(())
        });
        let told = stale
            .claim_once(&backend, &cipher(), &name, &owner("first"))
            .await
            .unwrap();
        backend.assert_hook_ran();
        assert!(told, "{name}: nobody else wants it");
        assert_eq!(resolve(&backend, &name).await, Some(owner("first")), "{name}");
        // The next name starts from the unsharded layout again.
        index().release(&backend, &cipher(), &name).await.unwrap();
        inner
            .delete("ns/name/.shard-epoch.json")
            .await
            .unwrap()
            .ensure_complete()
            .unwrap();
    }
}

/// Wherever a rebalance stops, a claim released before or after that stays
/// released, and one nobody released stays held.
#[tokio::test]
async fn a_rebalance_that_dies_neither_revives_nor_loses_a_claim() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Released {
        Never,
        /// Once the rebalance has read the entry.
        AfterTheRead,
        /// By the time it stops.
        AtTheEnd,
    }
    let name = moving_names(1).await.remove(0);
    let (old_key, new_key) = (format!("/0/{name}.json"), format!("/1/{name}.json"));
    // The third is how many such requests go through before the one that fails.
    let new_key_points = [At::BeforePut, At::AfterPut, At::AfterGet]
        .into_iter()
        .flat_map(|at| (0..3).map(move |earlier| (at, earlier)))
        .map(|(at, earlier)| (at, &new_key, earlier));
    let old_key_points = [
        (At::AfterGet, &old_key, 1),
        (At::BeforeDelete, &old_key, 0),
        (At::AfterDelete, &old_key, 0),
    ];
    for (at, key, earlier) in new_key_points.chain(old_key_points) {
        for released in [Released::Never, Released::AfterTheRead, Released::AtTheEnd] {
            let context = format!("{at:?} {key} after {earlier}, released {released:?}");
            let dir = tempfile::tempdir().unwrap();
            let inner = local(dir.path());
            assert!(claim(inner.as_ref(), &name, "first").await);
            index().begin_rebalance(inner.as_ref(), &cipher()).await.unwrap();

            let backend = Hooked::new(inner.clone());
            if released == Released::AfterTheRead {
                let (other, name) = (inner.clone(), name.clone());
                backend.once(At::AfterGet, &old_key, async move {
                    index().release(other.as_ref(), &cipher(), &name).await
                });
            }
            for _ in 0..earlier {
                backend.once(at, key, async { Ok(()) });
            }
            let (other, freed) = (inner.clone(), name.clone());
            backend.once(at, key, async move {
                if released == Released::AtTheEnd {
                    index().release(other.as_ref(), &cipher(), &freed).await?;
                }
                bail!("injected")
            });
            // It may be over before that failure.
            let died = index().complete_rebalance(&backend, &cipher()).await.is_err();
            if released == Released::AtTheEnd && !died {
                index().release(inner.as_ref(), &cipher(), &name).await.unwrap();
            }

            let expected = (released == Released::Never).then(|| owner("first"));
            assert_eq!(resolve(inner.as_ref(), &name).await, expected, "{context}: at once");
            index().complete_rebalance(inner.as_ref(), &cipher()).await.unwrap();
            assert_eq!(
                resolve(inner.as_ref(), &name).await,
                expected,
                "{context}: once finished"
            );
            let free = claim(inner.as_ref(), &name, "second").await;
            assert_eq!(free, expected.is_none(), "{context}: claimed again");
            assert!(inner.list_prefix("ns/name/0/").await.unwrap().is_empty(), "{context}");
        }
    }
}

/// The claimant takes its write back while a rebalance is halfway through
/// moving it, so that both look for the entry in the new layout. A rival that
/// knows only the old one may write there in the meantime.
#[tokio::test]
async fn a_claim_withdrawn_while_it_is_being_moved_is_held_only_if_acknowledged() {
    let name = moving_names(1).await.remove(0);
    let (old_key, new_key) = (format!("/0/{name}.json"), format!("/1/{name}.json"));
    let points = [
        (At::BeforePut, &new_key),
        (At::AfterPut, &new_key),
        (At::AfterGet, &old_key),
        (At::BeforeDelete, &old_key),
    ];
    // The number is how many such requests go through before that one.
    for ((at, key), earlier, rival) in points
        .into_iter()
        .flat_map(|point| [(point, 0, false), (point, 0, true), (point, 1, false), (point, 1, true)])
    {
        let context = format!("{at:?} {key} after {earlier}, rival: {rival}");
        let dir = tempfile::tempdir().unwrap();
        let inner = local(dir.path());
        let (claimant, mover) = (Hooked::new(inner.clone()), Hooked::new(inner.clone()));
        let (landed, on_landed) = tokio::sync::oneshot::channel();
        let (go, on_go) = tokio::sync::oneshot::channel::<()>();
        claimant.once(At::AfterPut, &old_key, async move {
            landed.send(()).unwrap();
            on_go.await?;
            Ok(())
        });
        if rival {
            let (other, contested) = (inner.clone(), name.clone());
            claimant.once(At::AfterDelete, &old_key, async move {
                late_claim_on_the_old_key(other.as_ref(), &contested).await;
                Ok(())
            });
        }
        let claimed = name.clone();
        let mut claiming = tokio::spawn(async move { claim(&claimant, &claimed, "first").await });
        on_landed.await.unwrap();

        index().begin_rebalance(&mover, &cipher()).await.unwrap();
        let (result, on_result) = tokio::sync::oneshot::channel();
        for _ in 0..earlier {
            mover.once(at, key, async { Ok(()) });
        }
        mover.once(at, key, async move {
            go.send(()).unwrap();
            result.send((&mut claiming).await?).unwrap();
            Ok(())
        });
        index().complete_rebalance(&mover, &cipher()).await.unwrap();
        // With it goes a hook that never ran, which would keep the wait below open.
        drop(mover);
        let Ok(told) = on_result.await else {
            continue; // the entry never took that many requests
        };

        let held = resolve(inner.as_ref(), &name).await;
        assert_eq!(held == Some(owner("first")), told, "{context}: {held:?}");
        assert!(told || rival, "{context}: nobody else wants it");
    }
}

/// A rival that knows the new layout claims a name in it, for the same value. Then the claimant writes to the old one, and
/// the rebalance drops that before it is withdrawn. Returns the store where that happens, and the
/// claimant.
async fn dropped_for_an_equal_claim(inner: &Arc<dyn Backend>, name: &str) -> (Hooked, ShardedIndex) {
    let stale = index();
    stale
        .resolve::<String>(inner.as_ref(), &cipher(), "nobody")
        .await
        .unwrap();
    index().begin_rebalance(inner.as_ref(), &cipher()).await.unwrap();
    assert!(claim(inner.as_ref(), name, "same").await);
    let backend = Hooked::new(inner.clone());
    let other = inner.clone();
    backend.once(At::BeforeDelete, &stray("0", name), async move {
        index().complete_rebalance(other.as_ref(), &cipher()).await
    });
    (backend, stale)
}

/// By the value alone it can't be told from a claim of this call that the rebalance moved, so that both had it.
#[tokio::test]
async fn of_two_claims_with_the_same_value_only_one_is_acknowledged() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let name = moving_names(1).await.remove(0);
    let (backend, stale) = dropped_for_an_equal_claim(&inner, &name).await;

    let told = stale.claim_once(&backend, &cipher(), &name, &owner("same")).await;

    backend.assert_hook_ran();
    assert_eq!(ErrorKind::of(&told.unwrap_err()), ErrorKind::Unconfirmed);
    assert_eq!(resolve(inner.as_ref(), &name).await, Some(owner("same")));
}

/// It only asks for the value to be there, whoever wrote it.
#[tokio::test]
async fn a_reindex_takes_an_equal_claim_for_its_own() {
    const NAMES: Collection = Collection::new("names");
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let name = moving_names(1).await.remove(0);
    let stored = NAMES.put(inner.as_ref(), &cipher(), "entry", &name, None).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    let (backend, stale) = dropped_for_an_equal_claim(&inner, &name).await;

    let pointers = |_: &str, name: &String| [(name.clone(), owner("same"))];
    let report = stale.reindex(&backend, &cipher(), &NAMES, pointers).await.unwrap();

    backend.assert_hook_ran();
    assert!(report.conflicts.is_empty() && report.is_complete(), "{report:?}");
}

/// Whoever has the key of an entry reads it with these, also after a rebalance.
#[tokio::test]
async fn a_moved_entry_reads_like_any_other_by_its_key() {
    let dir = tempfile::tempdir().unwrap();
    let backend = local(dir.path());
    let name = moving_names(1).await.remove(0);
    assert!(claim(backend.as_ref(), &name, "first").await);
    rebalance(backend.as_ref()).await.unwrap();
    let key = stray("1", &name);

    let (read, _) = get_json::<String>(backend.as_ref(), &key, &cipher()).await.unwrap();
    assert_eq!(read, owner("first"));
    let plain = cipher().open(&key, &backend.get(&key).await.unwrap().0).unwrap();
    let entry = HashedEntry::parse(&plain).unwrap();
    assert!(entry.indexed.is_none());
    assert!(HashedEntry::parse(&[0xc1, 1, b'0']).is_err(), "cut short");
}

/// Layouts no rebalance writes. Taken at their word, some mean listing
/// billions of shards.
#[tokio::test]
async fn an_impossible_shard_layout_is_an_error() {
    for (prefix_bits, prev_prefix_bits) in [(31, None), (21, Some(20)), (2, Some(31)), (2, Some(2)), (0, Some(0))] {
        let context = format!("{prefix_bits} {prev_prefix_bits:?}");
        let dir = tempfile::tempdir().unwrap();
        let backend = local(dir.path());
        let backend = backend.as_ref();
        let epoch = ShardEpoch {
            epoch: 1,
            prefix_bits,
            prev_prefix_bits,
        };
        assert_eq!(
            put_json(backend, &format!("ns/name/{EPOCH}"), &epoch, None, &cipher())
                .await
                .unwrap(),
            Cas::Ok
        );
        let (idx, cipher) = (index(), cipher());

        let all = async {
            [
                idx.occupancy(backend, &cipher, &NoopMetrics).await.err(),
                idx.maybe_rebalance(backend, &cipher, &NoopMetrics, 1).await.err(),
                idx.complete_rebalance(backend, &cipher).await.err(),
                idx.begin_rebalance(backend, &cipher).await.err(),
                idx.claim_once(backend, &cipher, "a", &owner("a")).await.err(),
                idx.resolve::<String>(backend, &cipher, "a").await.err(),
                idx.release(backend, &cipher, "a").await.err(),
            ]
        };
        let errors = tokio::time::timeout(std::time::Duration::from_secs(20), all).await;
        for (call, error) in errors.expect(&context).into_iter().enumerate() {
            let error = error.unwrap_or_else(|| panic!("{context}: call {call} went ahead"));
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{:#}", error);
            assert!(error.to_string().contains("shard layout"), "{context}: {error:#}");
        }
    }
}

fn stray(shard: &str, name: &str) -> String {
    format!("ns/name/{shard}/{name}.json")
}

async fn is_stored(backend: &dyn Backend, key: &str) -> bool {
    backend.get(key).await.unwrap().1.is_some()
}

/// Its claimant wrote it after the last pass over the old layout, and died.
#[tokio::test]
async fn a_claim_left_in_the_old_layout_goes_with_the_end_of_the_rebalance() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let backend = Hooked::new(inner.clone());
    let names = moving_names(2).await;
    assert!(claim(&backend, &names[0], "first").await);
    index().begin_rebalance(&backend, &cipher()).await.unwrap();
    let late = names.clone();
    backend.once(At::BeforePut, EPOCH, async move {
        for name in &late {
            late_claim_on_the_old_key(inner.as_ref(), name).await;
        }
        Ok(())
    });
    index().complete_rebalance(&backend, &cipher()).await.unwrap();

    backend.assert_hook_ran();
    assert!(backend.list_prefix("ns/name/0/").await.unwrap().is_empty());
    assert_eq!(resolve(&backend, &names[0]).await, Some(owner("first")));
    assert_eq!(resolve(&backend, &names[1]).await, None);
}

#[tokio::test]
async fn a_claim_left_after_the_rebalance_goes_with_the_next_maintenance() {
    let dir = tempfile::tempdir().unwrap();
    let backend = local(dir.path());
    let backend = backend.as_ref();
    let names = moving_names(2).await;
    let staying = "another".to_string();
    for name in names.iter().chain([&staying]) {
        assert!(claim(backend, name, "first").await);
    }
    rebalance(backend).await.unwrap();
    late_claim_on_the_old_key(backend, &names[0]).await;
    // Not a claim: it isn't this index's to delete.
    let foreign = stray("0", &names[1]);
    assert_eq!(
        backend.put_cas(&foreign, b"mine".to_vec(), None).await.unwrap(),
        Cas::Ok
    );

    index().occupancy(backend, &cipher(), &NoopMetrics).await.unwrap();
    assert!(
        is_stored(backend, &stray("0", &names[0])).await,
        "counting deletes nothing"
    );
    let began = index().maybe_rebalance(backend, &cipher(), &NoopMetrics, 1000).await;
    assert!(!began.unwrap());
    assert!(!is_stored(backend, &stray("0", &names[0])).await);
    assert!(is_stored(backend, &foreign).await);
    for name in names.iter().chain([&staying]) {
        assert_eq!(resolve(backend, name).await, Some(owner("first")), "{name}");
    }
}

/// The names of the shards get longer with the fifth bit, and no rebalance lists the old ones after that.
#[tokio::test]
async fn a_claim_left_in_a_much_earlier_layout_goes_too() {
    let dir = tempfile::tempdir().unwrap();
    let backend = local(dir.path());
    let backend = backend.as_ref();
    let names: Vec<String> = (0..64).map(|i| format!("user-{i}")).collect();
    for name in &names {
        assert!(claim(backend, name, "first").await);
    }
    for _ in 0..5 {
        rebalance(backend).await.unwrap();
    }
    for name in &names {
        late_claim_on_the_old_key(backend, name).await;
    }
    rebalance(backend).await.unwrap();
    assert!(backend.list_prefix("ns/name/0/").await.unwrap().is_empty());
    let left = backend.list_prefix("ns/name/").await.unwrap();
    assert_eq!(left.len(), names.len() + 1, "{left:?}");
    for name in &names {
        assert_eq!(resolve(backend, name).await, Some(owner("first")), "{name}");
    }
}

/// Its reply was lost, and by then the layout was another one.
#[tokio::test]
async fn a_claim_without_an_answer_is_withdrawn_from_an_abandoned_layout() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let backend = Hooked::new(inner.clone());
    let name = moving_names(1).await.remove(0);
    let old_key = stray("0", &name);
    backend.once(At::BeforePut, &old_key, async move { rebalance(inner.as_ref()).await });
    backend.once(At::AfterPut, &old_key, async { bail!("injected") });
    let claimed = index().claim_once(&backend, &cipher(), &name, &owner("first")).await;

    assert!(claimed.is_err());
    backend.assert_hook_ran();
    assert!(!is_stored(&backend, &old_key).await);
    assert_eq!(resolve(&backend, &name).await, None);
}

/// The shard comes from the value, so another segment puts the same names elsewhere.
#[tokio::test]
async fn an_index_opened_with_another_segment_deletes_none_of_its_claims() {
    let dir = tempfile::tempdir().unwrap();
    let backend = local(dir.path());
    let backend = backend.as_ref();
    let encoded = || ShardedIndex::new("ns", "name", Segment::Base64);
    let names: Vec<String> = (0..40).map(|i| format!("user-{i}")).collect();
    for name in &names {
        let claimed = encoded().claim_once(backend, &cipher(), name, &owner("first")).await;
        assert!(claimed.unwrap());
    }
    encoded().begin_rebalance(backend, &cipher()).await.unwrap();
    encoded().complete_rebalance(backend, &cipher()).await.unwrap();
    let began = index().maybe_rebalance(backend, &cipher(), &NoopMetrics, 1000).await;
    assert!(!began.unwrap());
    for name in &names {
        let found = encoded().resolve::<String>(backend, &cipher(), name).await.unwrap().0;
        assert_eq!(found, Some(owner("first")), "{name}");
    }
}
