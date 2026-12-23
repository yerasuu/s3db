//! What `ShardedIndex` promises while its shard layout is changing: a segment
//! has at most one owner, a release sticks, and an acknowledged claim can be
//! found -- whatever a rebalance, another process or a stale epoch cache is
//! doing at the time.

use anyhow::{Result, bail};
use futures::future::BoxFuture;
use s3db::{
    Backend, CacheConfig, CachedBackend, Cas, Cipher, CipherAlgorithm, DeleteOutcome, LocalBackend, LocalEngine,
    LocalParams, Segment, ShardedIndex, put_json,
};
use std::path::Path;
use std::sync::{Arc, Mutex};

const EPOCH: &str = ".shard-epoch.json";

#[derive(Clone, Copy, PartialEq, Eq)]
enum At {
    AfterGet,
    BeforePut,
    AfterPut,
    /// Either kind of delete.
    BeforeDelete,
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
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.reach(At::BeforeDelete, key).await?;
        self.inner.delete_cas(key, expected_etag).await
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
    Arc::new(LocalBackend::new(&LocalParams {
        bucket: root.to_string_lossy().into_owned(),
        engine: LocalEngine::Redb,
    }))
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
        inner.delete("ns/name/.shard-epoch.json").await.unwrap();
    }
}
