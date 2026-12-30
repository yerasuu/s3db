//! What `SpooledBackend::enqueue` promises, and what it refuses.

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use s3db::spool::DEFAULT_MAX_QUEUED_BYTES;
use s3db::{
    Backend, Cas, ErrorKind, LocalBackend, LocalEngine, LocalParams, NoopMetrics, RecoveryReport, RequestCache,
    ResilienceConfig, SpooledBackend, build_resilient_backend,
};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn spooled(dir: &Path) -> (Arc<dyn Backend>, SpooledBackend) {
    let root = dir.join("data").to_string_lossy().into_owned();
    let store: Arc<dyn Backend> = Arc::new(LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb)));
    (store.clone(), SpooledBackend::new(store, dir.join("spool")))
}

/// Those set aside, the one queued first before the rest.
fn set_aside(dir: &Path) -> Vec<serde_json::Value> {
    let files = std::fs::read_dir(dir.join("spool/rejected")).unwrap();
    let mut writes: Vec<serde_json::Value> = files
        .map(|file| serde_json::from_slice(&std::fs::read(file.unwrap().path()).unwrap()).unwrap())
        .collect();
    writes.sort_by_key(|write| write["order"].as_u64());
    writes
}

/// A file of the queue of somebody else that takes `len` bytes, though not on this disk.
fn file_of(dir: &Path, name: &str, len: u64) -> PathBuf {
    let path = dir.join("spool").join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::File::create(&path).unwrap().set_len(len).unwrap();
    path
}

#[tokio::test]
async fn a_queued_write_is_not_sent_until_it_is_delivered() {
    let dir = tempfile::tempdir().unwrap();
    let (store, spool) = spooled(dir.path());
    spool.enqueue("k", b"v".to_vec(), None).await.unwrap();
    assert_eq!(store.get("k").await.unwrap().1, None);
    assert_eq!(spool.get("k").await.unwrap().1, None);
    assert_eq!(spool.recover_pending().await.unwrap().resolved, 1);
    assert_eq!(store.get("k").await.unwrap().0, b"v");
}

/// It was accepted, so it can't just go when its version is no longer there.
#[tokio::test]
async fn an_update_whose_version_is_gone_is_set_aside() {
    let dir = tempfile::tempdir().unwrap();
    let (store, spool) = spooled(dir.path());
    // Replaced by another machine, deleted by another machine, and replaced through the
    // same directory.
    for (at, key) in ["replaced", "deleted", "own"].into_iter().enumerate() {
        assert_eq!(store.put_cas(key, b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
        let etag = store.get(key).await.unwrap().1;
        spool.enqueue(key, b"mine".to_vec(), etag.as_deref()).await.unwrap();
        match key {
            "deleted" => store.delete(key).await.unwrap().ensure_complete().unwrap(),
            "replaced" => assert_eq!(
                store.put_cas(key, b"theirs".to_vec(), etag.as_deref()).await.unwrap(),
                Cas::Ok
            ),
            _ => assert_eq!(
                spool.put_cas(key, b"theirs".to_vec(), etag.as_deref()).await.unwrap(),
                Cas::Ok
            ),
        }
        let before = store.get(key).await.unwrap();

        let report = spool.recover_pending().await.unwrap();

        assert_eq!(
            (report.resolved, report.set_aside, report.still_pending),
            (0, 1, 0),
            "{key}"
        );
        assert_eq!(store.get(key).await.unwrap(), before, "{key}");
        let kept = set_aside(dir.path());
        assert_eq!(kept.len(), at + 1);
        assert_eq!(kept[at]["key"], key);
        assert_eq!(kept[at]["expected_etag"], etag.unwrap());
        assert_eq!(kept[at]["body"], BASE64.encode(b"mine"));
    }
    assert_eq!(spool.recover_pending().await.unwrap(), RecoveryReport::default());
}

#[tokio::test]
async fn the_state_that_this_crate_keeps_is_not_queued() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, spool) = spooled(dir.path());
    for key in [
        ".conf/encryption.json",
        ".conf/index-hash.json",
        ".conf/backups/monday/notes.manifest.json",
        ".conf/snapshots/00ff.json",
        "notes/.schema.json",
        "notes/.restore.json",
        "index/owner/.shard-epoch.json",
        "notes/.deleted/a/0-1.json",
        "notes/.expiry/0000000000000001/ab-1.json",
        "notes/.expiry-at/a.json",
        // What is removed there is only looked for among what is listed.
        "notes/.history/a/1.json",
        "app/log/0000000000000000/0001",
        "app/ckpt/00000000000000000001",
        "app/sst/00000000000000000001-0123456789abcdef0123456789abcdef.sst",
    ] {
        let refused = spool.enqueue(key, b"v".to_vec(), None).await.unwrap_err();
        assert_eq!(ErrorKind::of(&refused), ErrorKind::InvalidInput, "{key}: {refused:#}");
    }
    assert!(!dir.path().join("spool").exists());
}

#[tokio::test]
async fn a_full_queue_accepts_nothing_until_it_is_delivered() {
    let dir = tempfile::tempdir().unwrap();
    let (store, spool) = spooled(dir.path());
    let limit = DEFAULT_MAX_QUEUED_BYTES.get();
    // Room for one of the writes below, but not for two.
    let theirs = file_of(dir.path(), "theirs.redb", limit - 1000);
    // Neither is part of the queue.
    file_of(dir.path(), "rejected/large.redb", limit);
    file_of(dir.path(), "notes.txt", limit);
    let refused = async |key: &str| {
        let refused = spool.enqueue(key, vec![1; 600], None).await.unwrap_err();
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Overloaded, "{refused:#}");
    };

    for round in 0..3 {
        let key = format!("k{round}");
        spool.enqueue(&key, vec![1; 600], None).await.unwrap();
        refused("refused").await;
        // What is dropped makes room as well.
        if round == 1 {
            spool.delete(&key).await.unwrap().ensure_complete().unwrap();
            continue;
        }
        assert_eq!(spool.recover_pending().await.unwrap().resolved, 1);
        assert_eq!(store.get(&key).await.unwrap().0, vec![1; 600]);
    }
    assert_eq!(
        store.get("refused").await.unwrap().1,
        None,
        "it said that it wasn't queued"
    );

    std::fs::File::options()
        .write(true)
        .open(&theirs)
        .unwrap()
        .set_len(limit)
        .unwrap();
    refused("k").await;
    std::fs::remove_file(theirs).unwrap();
    spool.enqueue("k", vec![1; 600], None).await.unwrap();
    // The store isn't held up by any of it.
    assert_eq!(spool.put_cas("direct", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
}

async fn assert_full(spool: &SpooledBackend, limit: u64) {
    let refused = spool.enqueue("refused", vec![1; 600], None).await.unwrap_err();
    assert_eq!(ErrorKind::of(&refused), ErrorKind::Overloaded, "{refused:#}");
    assert!(refused.to_string().contains(&format!("{limit} at most")), "{refused:#}");
}

#[tokio::test]
async fn the_limit_of_the_queue_can_be_lower_or_higher() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, spool) = spooled(dir.path());
    let spool = spool.with_max_queued_bytes(NonZeroU64::new(1000).unwrap());
    // Retrying wouldn't help one that doesn't fit an empty queue.
    let never = spool.enqueue("big", vec![1; 2000], None).await.unwrap_err();
    assert_eq!(ErrorKind::of(&never), ErrorKind::InvalidInput, "{never:#}");
    spool.enqueue("k", vec![1; 600], None).await.unwrap();
    assert_full(&spool, 1000).await;
    assert_eq!(spool.recover_pending().await.unwrap().resolved, 1);
    spool.enqueue("k2", vec![1; 600], None).await.unwrap();

    let dir = tempfile::tempdir().unwrap();
    let (_store, spool) = spooled(dir.path());
    let default = DEFAULT_MAX_QUEUED_BYTES.get();
    file_of(dir.path(), "theirs.redb", default);
    assert_full(&spool, default).await;
    let spool = spool.with_max_queued_bytes(NonZeroU64::MAX);
    spool.enqueue("k", vec![1; 600], None).await.unwrap();
}

/// The limit is of what goes to disk, so that is what a body takes there, whatever its bytes are.
#[tokio::test]
async fn a_body_takes_its_own_size_in_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let (store, spool) = spooled(dir.path());
    let spool = spool.with_max_queued_bytes(NonZeroU64::new(100_000).unwrap());
    let body: Vec<u8> = (0..=255).cycle().take(99_800).collect();
    spool.enqueue("k", body.clone(), None).await.unwrap();
    assert_eq!(spool.recover_pending().await.unwrap().resolved, 1);
    assert_eq!(store.get("k").await.unwrap().0, body);
}

/// Each goes by its own limit, over what they all have queued.
#[tokio::test]
async fn processes_with_different_limits_share_a_directory() {
    let dir = tempfile::tempdir().unwrap();
    let (store, high) = spooled(dir.path());
    // Less than the file of the other takes, whatever is in it.
    let low_limit = 10_000;
    let low =
        SpooledBackend::new(store, dir.path().join("spool")).with_max_queued_bytes(NonZeroU64::new(low_limit).unwrap());
    low.enqueue("low", vec![1; 600], None).await.unwrap();
    high.enqueue("high", vec![1; 600], None).await.unwrap();

    assert_full(&low, low_limit).await;
    high.enqueue("high2", vec![1; 600], None).await.unwrap();
    // What it had accepted is still delivered.
    assert_eq!(low.recover_pending().await.unwrap().resolved, 1);
}

#[tokio::test]
async fn the_stack_passes_its_limit_on_to_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = spooled(dir.path());
    // Wrapped, as the stack gives a bare local backend no queue.
    let inner = Arc::new(RequestCache::new(store));
    let config = ResilienceConfig::default()
        .with_local_dir(dir.path().join("local"))
        .with_max_queued_bytes(NonZeroU64::new(1000).unwrap());
    let spool = build_resilient_backend(inner, config, Arc::new(NoopMetrics))
        .spool
        .unwrap();
    spool.enqueue("k", vec![1; 600], None).await.unwrap();
    assert_full(&spool, 1000).await;
}
