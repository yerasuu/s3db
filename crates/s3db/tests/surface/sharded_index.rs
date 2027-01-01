use s3db::ErrorKind;
use s3db::cipher::Cipher;
use s3db::index::Segment;
use s3db::payload::get_json;
use s3db::sharded_index::*;

use super::LocalBackend;
use super::common;
use s3db::Backend;
use s3db::backend::{Cas, DeleteOutcome};
use s3db::metrics::NoopMetrics;
use s3db::resilience::RetryBackend;

use std::sync::Arc;

/// The rebalance state of an index as it is stored.
#[derive(Debug, Clone, Copy, Default, serde::Serialize, serde::Deserialize)]
struct ShardEpoch {
    epoch: u32,
    prefix_bits: u8,
    prev_prefix_bits: Option<u8>,
}
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// Where `ShardedIndex::new(".conf/index", "namespace", _)` keeps its epoch.
const EPOCH_KEY: &str = ".conf/index/namespace/.shard-epoch.json";

fn test_backend_and_cipher(root: &std::path::Path) -> (LocalBackend, Cipher) {
    let backend = common::files_backend(root);
    let cipher = Cipher::derive("test passphrase", &[13u8; s3db::cipher::SALT_LEN]).unwrap();
    (backend, cipher)
}

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
struct Pointer {
    owner: String,
}

#[tokio::test]
async fn claim_then_resolve_roundtrips_with_no_rebalance() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let idx = ShardedIndex::new(".conf/index", "pubkey", Segment::Base64);
    assert!(
        idx.claim_once(&backend, &cipher, "alice", &Pointer { owner: "alice".into() })
            .await
            .unwrap()
    );
    let (resolved, _etag) = idx.resolve::<Pointer>(&backend, &cipher, "alice").await.unwrap();
    assert_eq!(resolved, Some(Pointer { owner: "alice".into() }));
}

#[tokio::test]
async fn a_claim_nested_too_deeply_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let idx = ShardedIndex::new(".conf/index", "pubkey", Segment::Base64);
    let deep = (0..300).fold(serde_json::Value::Null, |inner, _| {
        serde_json::Value::Array(vec![inner])
    });

    let error = idx.claim_once(&backend, &cipher, "alice", &deep).await.unwrap_err();
    assert!(error.to_string().contains("nests"), "{error}");
    let (resolved, _) = idx.resolve::<Pointer>(&backend, &cipher, "alice").await.unwrap();
    assert_eq!(resolved, None);
}

#[tokio::test]
async fn rebalance_keeps_every_entry_resolvable_throughout() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let idx = ShardedIndex::new(".conf/index", "namespace", Segment::Raw);

    let names: Vec<String> = (0..50).map(|i| format!("user-{i}")).collect();
    for name in &names {
        assert!(
            idx.claim_once(&backend, &cipher, name, &Pointer { owner: name.clone() })
                .await
                .unwrap()
        );
    }

    idx.begin_rebalance(&backend, &cipher).await.unwrap();
    // Mid-rebalance: every entry (still under the old layout) must
    // still resolve.
    for name in &names {
        let (resolved, _) = idx.resolve::<Pointer>(&backend, &cipher, name).await.unwrap();
        assert_eq!(
            resolved,
            Some(Pointer { owner: name.clone() }),
            "{name} must resolve mid-rebalance"
        );
    }
    // And a claim on a brand-new name during the rebalance must survive
    // its completion like any other.
    assert!(
        idx.claim_once(
            &backend,
            &cipher,
            "new-during-rebalance",
            &Pointer { owner: "x".into() }
        )
        .await
        .unwrap()
    );

    idx.complete_rebalance(&backend, &cipher).await.unwrap();
    for name in &names {
        let (resolved, _) = idx.resolve::<Pointer>(&backend, &cipher, name).await.unwrap();
        assert_eq!(
            resolved,
            Some(Pointer { owner: name.clone() }),
            "{name} must resolve after rebalance completes"
        );
    }
    let (resolved, _) = idx
        .resolve::<Pointer>(&backend, &cipher, "new-during-rebalance")
        .await
        .unwrap();
    assert_eq!(resolved, Some(Pointer { owner: "x".into() }));

    // No rebalance left in flight.
    let (epoch, etag) = get_json::<ShardEpoch>(&backend, EPOCH_KEY, &cipher).await.unwrap();
    assert!(etag.is_some(), "the epoch is read from where the index stores it");
    assert!(epoch.prev_prefix_bits.is_none());
}

#[tokio::test]
async fn begin_rebalance_refuses_to_stack_a_second_one() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let idx = ShardedIndex::new(".conf/index", "namespace", Segment::Raw);
    idx.begin_rebalance(&backend, &cipher).await.unwrap();
    let error = idx.begin_rebalance(&backend, &cipher).await.err().unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{:#}", error);
}

#[tokio::test]
async fn release_removes_the_entry_from_whichever_layout_it_is_in() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let idx = ShardedIndex::new(".conf/index", "namespace", Segment::Raw);
    idx.claim_once(&backend, &cipher, "alice", &Pointer { owner: "alice".into() })
        .await
        .unwrap();
    idx.release(&backend, &cipher, "alice").await.unwrap();
    let (resolved, _) = idx.resolve::<Pointer>(&backend, &cipher, "alice").await.unwrap();
    assert_eq!(resolved, None);
}

#[tokio::test]
async fn maybe_rebalance_triggers_once_a_shard_crosses_the_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let idx = ShardedIndex::new(".conf/index", "namespace", Segment::Raw);
    for i in 0..20 {
        idx.claim_once(&backend, &cipher, &format!("user-{i}"), &Pointer { owner: "x".into() })
            .await
            .unwrap();
    }
    let triggered = idx.maybe_rebalance(&backend, &cipher, &NoopMetrics, 10).await.unwrap();
    assert!(triggered);
    let (epoch, etag) = get_json::<ShardEpoch>(&backend, EPOCH_KEY, &cipher).await.unwrap();
    assert!(etag.is_some(), "the epoch is read from where the index stores it");
    assert!(epoch.prev_prefix_bits.is_some());
}

#[tokio::test]
async fn maybe_rebalance_stays_put_under_the_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let idx = ShardedIndex::new(".conf/index", "namespace", Segment::Raw);
    idx.claim_once(&backend, &cipher, "alice", &Pointer { owner: "x".into() })
        .await
        .unwrap();
    let triggered = idx
        .maybe_rebalance(&backend, &cipher, &NoopMetrics, 1000)
        .await
        .unwrap();
    assert!(!triggered);
}

/// Taken for an index that was never rebalanced, it would offer every claim
/// outside shard 0 to the next claimant.
#[tokio::test]
async fn a_rebalanced_index_without_its_epoch_record_refuses_to_work() {
    // Five bits is the first layout whose shards take two digits.
    for bits in [1, 3, 5] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = test_backend_and_cipher(dir.path());
        let old_handle = ShardedIndex::new(".conf/index", "namespace", Segment::Raw);
        let names: Vec<String> = (0..40).map(|i| format!("user-{i}")).collect();
        for name in &names {
            assert!(old_handle.claim_once(&backend, &cipher, name, name).await.unwrap());
        }
        for _ in 0..bits {
            old_handle.begin_rebalance(&backend, &cipher).await.unwrap();
            old_handle.complete_rebalance(&backend, &cipher).await.unwrap();
        }
        let (record, _) = backend.get(EPOCH_KEY).await.unwrap();
        backend.delete(EPOCH_KEY).await.unwrap().ensure_complete().unwrap();

        let new_handle = ShardedIndex::new(".conf/index", "namespace", Segment::Raw);
        for idx in [&old_handle, &new_handle] {
            let errors = [
                idx.claim_once(&backend, &cipher, "user-1", &"thief").await.err(),
                idx.claim_once(&backend, &cipher, "new", &"new").await.err(),
                idx.resolve::<String>(&backend, &cipher, "new").await.err(),
                idx.release(&backend, &cipher, "user-1").await.err(),
                idx.complete_rebalance(&backend, &cipher).await.err(),
                idx.begin_rebalance(&backend, &cipher).await.err(),
            ];
            for (call, error) in errors.into_iter().enumerate() {
                let error = error.unwrap_or_else(|| panic!("{bits} bits: call {call} went ahead"));
                assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{:#}", error);
                assert!(error.to_string().contains(EPOCH_KEY), "{error:#}");
            }
        }

        assert_eq!(backend.put_cas(EPOCH_KEY, record, None).await.unwrap(), Cas::Ok);
        for name in &names {
            let (owner, _) = new_handle.resolve::<String>(&backend, &cipher, name).await.unwrap();
            assert_eq!(owner.as_ref(), Some(name));
        }
        let (free, _) = new_handle.resolve::<String>(&backend, &cipher, "new").await.unwrap();
        assert_eq!(free, None, "a refused claim leaves nothing behind");
    }
}

/// None of these is a claim of the index, however much its key looks like one.
#[tokio::test]
async fn an_index_never_rebalanced_works_next_to_other_objects() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let nested = ShardedIndex::new("ns/name", "1", Segment::Raw);
    assert!(nested.claim_once(&backend, &cipher, "a", &"a").await.unwrap());
    for key in ["ns/name/legacy.json", "ns/name/zz/a.json", "ns/name/7/notes.txt"] {
        assert_eq!(backend.put_cas(key, b"other".to_vec(), None).await.unwrap(), Cas::Ok);
    }
    let idx = ShardedIndex::new("ns", "name", Segment::Raw);
    assert!(idx.claim_once(&backend, &cipher, "a", &"b").await.unwrap());
    let (owner, _) = idx.resolve::<String>(&backend, &cipher, "a").await.unwrap();
    assert_eq!(owner.as_deref(), Some("b"));
    idx.begin_rebalance(&backend, &cipher).await.unwrap();
}

/// Has no conditional delete, so its `delete_cas` is the permanent error a
/// driver would raise.
#[derive(Debug)]
struct Unsupported;

#[async_trait::async_trait]
impl Backend for Unsupported {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, _: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        unimplemented!()
    }
    async fn put_cas(&self, _: &str, _: Vec<u8>, _: Option<&str>) -> anyhow::Result<Cas> {
        unimplemented!()
    }
    async fn delete(&self, _: &str) -> anyhow::Result<DeleteOutcome> {
        unimplemented!()
    }
    async fn delete_cas(&self, key: &str, _: &str) -> anyhow::Result<Cas> {
        Err(s3db::backend::permanent(anyhow::anyhow!(
            "{key}: this backend has no conditional delete"
        )))
    }
    async fn delete_many(&self, _: &[String]) -> anyhow::Result<DeleteOutcome> {
        unimplemented!()
    }
    async fn list_prefix(&self, _: &str) -> anyhow::Result<Vec<(String, u64)>> {
        unimplemented!()
    }
    async fn get_range(&self, _: &str, _: u64, _: u64) -> anyhow::Result<Vec<u8>> {
        unimplemented!()
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, _: &str, _: &std::path::Path) -> anyhow::Result<()> {
        unimplemented!()
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, _: &str, _: &std::path::Path) -> anyhow::Result<()> {
        unimplemented!()
    }
}

/// No `delete_cas` lands: the first loses its reply, the retry conflicts, and
/// the read that would tell why is turned down for good.
#[derive(Debug)]
struct ConflictThenPermanentRead {
    inner: LocalBackend,
    delete_cas_calls: AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for ConflictThenPermanentRead {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        if self.delete_cas_calls.load(Ordering::SeqCst) > 0 {
            return Err(Unsupported.delete_cas(key, "").await.unwrap_err());
        }
        self.inner.get(key).await
    }
    async fn get_uncached(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.inner.get_uncached(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete_cas(&self, _: &str, _: &str) -> anyhow::Result<Cas> {
        if self.delete_cas_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            anyhow::bail!("simulated dropped connection");
        }
        Ok(Cas::Conflict)
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &std::path::Path) -> anyhow::Result<()> {
        self.inner.put_stream(key, source).await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &std::path::Path) -> anyhow::Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

/// `release` fell back to an unconditional delete on a permanent error from
/// `delete_cas`, and took one from the confirming read for that.
#[tokio::test]
async fn an_unconfirmed_release_does_not_delete_unconditionally() {
    let dir = tempfile::tempdir().unwrap();
    let (inner, cipher) = test_backend_and_cipher(dir.path());
    let idx = ShardedIndex::new(".conf/index", "pubkey", Segment::Base64);
    let owner = Pointer { owner: "alice".into() };
    assert!(idx.claim_once(&inner, &cipher, "alice", &owner).await.unwrap());
    let flaky = Arc::new(ConflictThenPermanentRead {
        inner: common::files_backend(dir.path()),
        delete_cas_calls: AtomicUsize::new(0),
    });
    let retry = RetryBackend::new(flaky, 1, Duration::from_millis(1));

    let released = idx.release(&retry, &cipher, "alice").await;

    assert!(released.is_err(), "{released:?}");
    let (resolved, _) = idx.resolve::<Pointer>(&inner, &cipher, "alice").await.unwrap();
    assert_eq!(resolved, Some(owner));
}
