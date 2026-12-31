//! Sweeps of the parts that no manifest of a blob names, with a manifest that is queued.

use s3db::{Backend, Blob, Cas, Cipher, CompressionStrategy, LocalBackend, MIN_ORPHAN_PART_AGE};
use std::sync::Arc;

mod queue_owner;

use queue_owner::{QUEUES, spooled, store};

static FILES: Blob = Blob::new("files");

const MANIFEST: &str = "files/a.json";

/// Stores in `store` the parts of a blob, old enough to be swept, and returns its manifest.
async fn old_parts(store: &LocalBackend) -> Vec<u8> {
    let cipher = Cipher::disabled();
    let dir = tempfile::tempdir().unwrap();
    let scratch = queue_owner::store(dir.path());
    let put = FILES.put(scratch.as_ref(), &cipher, "a", b"body", None).await.unwrap();
    assert_eq!(put, Cas::Ok);
    let (manifest, _) = FILES.head(scratch.as_ref(), &cipher, "a").await.unwrap();
    let new = manifest.unwrap().generation;
    let old = format!("{:013}{}", 1, &new[13..]);
    let mut manifest = Vec::new();
    for (key, _) in scratch.list_prefix("files/").await.unwrap() {
        let sealed = scratch.get(&key).await.unwrap().0;
        let mut plain = cipher.open(&key, &sealed).unwrap();
        let found = plain.windows(new.len()).position(|part| part == new.as_bytes());
        if let Some(at) = found {
            plain[at..at + old.len()].copy_from_slice(old.as_bytes());
        }
        let key = key.replace(&new, &old);
        let sealed = cipher.seal(&key, &plain, CompressionStrategy::None).unwrap();
        if key == MANIFEST {
            manifest = sealed;
        } else {
            assert_eq!(store.put_cas(&key, sealed, None).await.unwrap(), Cas::Ok);
        }
    }
    manifest
}

#[tokio::test]
async fn the_parts_of_a_queued_manifest_stay() {
    let cipher = Arc::new(Cipher::disabled());
    for queue in QUEUES {
        for is_whole in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = store(dir.path());
            let manifest = old_parts(&store).await;
            let [backend, other] = queue.with(&store, dir.path(), (MANIFEST, manifest, None)).await;
            let sweep = async || {
                let backend = backend.as_ref();
                if is_whole {
                    FILES
                        .sweep_all_orphan_parts(backend, &cipher, MIN_ORPHAN_PART_AGE)
                        .await
                } else {
                    FILES
                        .sweep_orphan_parts(backend, &cipher, "a", MIN_ORPHAN_PART_AGE)
                        .await
                }
            };
            assert_eq!(sweep().await.unwrap().confirmed, 0, "{queue:?}");
            assert_eq!(other.recover_pending().await.unwrap().resolved, 1, "{queue:?}");
            assert_eq!(sweep().await.unwrap().confirmed, 0, "{queue:?}");
            let whole: Arc<dyn Backend> = store.clone();
            let (body, _) = FILES.get(&whole, &cipher, "a").await.unwrap();
            assert_eq!(body.as_deref(), Some(b"body".as_slice()), "{queue:?}");
        }
    }
}

/// Of another blob, or that was dropped.
#[tokio::test]
async fn orphans_go_when_no_manifest_of_theirs_is_queued() {
    let cipher = Cipher::disabled();
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let manifest = old_parts(&store).await;
    let backend = spooled(&store, dir.path());
    backend.enqueue("files/b.json", manifest.clone(), None).await.unwrap();
    backend.enqueue(MANIFEST, manifest, None).await.unwrap();
    let _ = FILES.delete(backend.as_ref(), &cipher, "a").await.unwrap();
    let sweep = FILES.sweep_orphan_parts(backend.as_ref(), &cipher, "a", MIN_ORPHAN_PART_AGE);
    assert_eq!(sweep.await.unwrap().confirmed, 1);
}
