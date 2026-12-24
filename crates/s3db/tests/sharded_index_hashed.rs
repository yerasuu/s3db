//! A `ShardedIndex` over hashed segments: its shards say nothing about the
//! values either, and it rebalances without being able to read them back.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use s3db::{
    Backend, Cipher, CipherAlgorithm, IndexHasher, LocalBackend, LocalEngine, LocalParams, NoopMetrics, SecondaryIndex,
    Segment, ShardedIndex, list_all_keys,
};
use std::collections::HashMap;
use std::path::Path;

const VALUES: usize = 64;

fn local(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[5; 32], CipherAlgorithm::default())
}

fn value(n: usize) -> String {
    format!("user{n}@example.org")
}

async fn hashed(backend: &dyn Backend) -> ShardedIndex {
    let hasher = IndexHasher::get_or_create(backend, &cipher()).await.unwrap();
    ShardedIndex::new("users.index", "email", Segment::Hashed(hasher))
}

async fn rebalance(index: &ShardedIndex, backend: &dyn Backend) {
    index.begin_rebalance(backend, &cipher()).await.unwrap();
    index.complete_rebalance(backend, &cipher()).await.unwrap();
}

/// The shard directory each entry under `directory` is in, by entry name.
async fn shards(backend: &dyn Backend, directory: &str) -> HashMap<String, String> {
    list_all_keys(backend, directory)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|key| {
            let (shard, name) = key.strip_prefix(directory)?.split_once('/')?;
            Some((name.to_string(), shard.to_string()))
        })
        .collect()
}

#[tokio::test]
async fn a_hashed_sharded_index_survives_rebalances_with_no_value_in_a_key() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let index = hashed(&b).await;

    for n in 0..VALUES {
        assert!(index.claim_once(&b, &c, &value(n), &n).await.unwrap());
    }
    for _ in 0..3 {
        rebalance(&index, &b).await;
    }
    assert!(index.claim_once(&b, &c, "late@example.org", &VALUES).await.unwrap());
    assert!(!index.claim_once(&b, &c, &value(3), &0usize).await.unwrap());

    for n in 0..VALUES {
        assert_eq!(index.resolve::<usize>(&b, &c, &value(n)).await.unwrap().0, Some(n));
    }
    let keys = list_all_keys(&b, "users.index/").await.unwrap();
    assert_eq!(keys.len(), VALUES + 2, "one key per claim, and the epoch: {keys:?}");
    for key in &keys {
        let name = key.strip_prefix("users.index/email/.h1/").expect(key);
        assert!(!name.contains("example") && !name.contains("user"), "{key}");
    }
    let by_shard = shards(&b, "users.index/email/.h1/").await;
    let used: std::collections::HashSet<_> = by_shard.values().collect();
    assert!(used.len() > 1, "{used:?}");
    let counts = index.occupancy(&b, &c, &NoopMetrics).await.unwrap();
    assert_eq!(counts.iter().sum::<usize>(), VALUES + 1);

    index.release(&b, &c, &value(3)).await.unwrap();
    assert_eq!(index.resolve::<usize>(&b, &c, &value(3)).await.unwrap().0, None);
    assert!(index.claim_once(&b, &c, &value(3), &99usize).await.unwrap());
}

/// The shard of a plain entry is a public hash of its value. A hashed entry in
/// that same shard would give those bits of the value away.
#[tokio::test]
async fn the_shard_of_a_hashed_entry_does_not_come_from_its_value() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let plain = ShardedIndex::new("plain.index", "email", Segment::Base64);
    let index = hashed(&b).await;
    for _ in 0..4 {
        rebalance(&plain, &b).await;
        rebalance(&index, &b).await;
    }
    for n in 0..VALUES {
        assert!(plain.claim_once(&b, &c, &value(n), &n).await.unwrap());
        assert!(index.claim_once(&b, &c, &value(n), &n).await.unwrap());
    }

    let plain_shards = shards(&b, "plain.index/email/").await;
    let hashed_shards = shards(&b, "users.index/email/.h1/").await;
    assert_eq!(hashed_shards.len(), VALUES);
    // A unique index over the same values names them the same way.
    let hasher = IndexHasher::open(&b, &c).await.unwrap();
    let names = SecondaryIndex::new("users.index", "email", Segment::Hashed(hasher));
    let agree = (0..VALUES)
        .filter(|&n| {
            let plain_name = format!("{}.json", URL_SAFE_NO_PAD.encode(value(n)));
            let hashed_key = names.key(&value(n)).unwrap();
            let hashed_name = hashed_key.rsplit('/').next().unwrap();
            plain_shards[&plain_name] == hashed_shards[hashed_name]
        })
        .count();
    // Sixteen shards each: by chance they agree on one value in sixteen.
    assert!(
        agree < VALUES / 2,
        "{agree} of {VALUES} values are in the shard their value gives"
    );
}

#[tokio::test]
async fn a_hashed_index_shares_no_layout_with_the_plain_one_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let plain = ShardedIndex::new("users.index", "email", Segment::Raw);
    assert!(plain.claim_once(&b, &c, "ana", &1u32).await.unwrap());
    rebalance(&plain, &b).await;
    rebalance(&plain, &b).await;

    let index = hashed(&b).await;
    assert_eq!(index.resolve::<u32>(&b, &c, "ana").await.unwrap().0, None);
    assert!(index.claim_once(&b, &c, "ana", &2u32).await.unwrap());
    let keys = list_all_keys(&b, "users.index/email/.h1/").await.unwrap();
    let entries: Vec<_> = keys.iter().filter(|key| !key.ends_with("/.shard-epoch.json")).collect();
    assert_eq!(entries.len(), 1, "{keys:?}");
    assert!(
        entries[0].starts_with("users.index/email/.h1/0/"),
        "a hashed index starts unsharded: {keys:?}"
    );

    rebalance(&index, &b).await;
    assert_eq!(plain.resolve::<u32>(&b, &c, "ana").await.unwrap().0, Some(1));
    assert_eq!(index.resolve::<u32>(&b, &c, "ana").await.unwrap().0, Some(2));
    plain.release(&b, &c, "ana").await.unwrap();
    assert_eq!(index.resolve::<u32>(&b, &c, "ana").await.unwrap().0, Some(2));
}
