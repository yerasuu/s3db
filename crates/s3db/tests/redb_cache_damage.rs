//! What a cache in a `redb` file reads back from its disk is only served if it is what was stored.

use s3db::{Backend, CacheBacking, CacheConfig, CachedBackend, Cas, LocalBackend, LocalEngine, LocalParams};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// More than what `redb` keeps in memory of the file.
const OBJECTS: u8 = 40;
const LEN: usize = 1 << 20;
const PAGE: usize = 4096;

fn cache_file(dir: &Path) -> PathBuf {
    let paths = std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().path());
    let mut files = paths
        .map(|path| path.join("s3db-cache.redb"))
        .filter(|path| path.exists());
    files.next().unwrap()
}

/// Changes a byte in every page that is of a body.
fn damage(file: &Path) -> usize {
    let contents = std::fs::read(file).unwrap();
    let file = std::fs::File::options().write(true).open(file).unwrap();
    let mut damaged = 0;
    for (at, page) in contents.chunks(PAGE).enumerate() {
        if page[0] != 0 && page.iter().all(|byte| *byte == page[0]) {
            file.write_all_at(&[!page[0]], (at * PAGE + 100) as u64).unwrap();
            damaged += 1;
        }
    }
    damaged
}

#[tokio::test]
async fn damaged_bytes_are_read_from_the_store_again() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("store").to_string_lossy().into_owned();
    let store = Arc::new(LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb)));
    let config = CacheConfig::default()
        .with_ttl(Duration::from_secs(3600))
        .with_backing(CacheBacking::redb(dir.path().join("cache")));
    let cached = CachedBackend::new(store.clone(), config);
    for i in 1..=OBJECTS {
        let put = cached.put_cas(&format!("k{i}"), vec![i; LEN], None).await;
        assert_eq!(put.unwrap(), Cas::Ok);
    }
    assert!(damage(&cache_file(&dir.path().join("cache"))) > LEN / PAGE);

    for _ in 0..2 {
        for i in 1..=OBJECTS {
            assert!(cached.get(&format!("k{i}")).await.unwrap().0 == vec![i; LEN], "{i}");
        }
    }
    // It goes on caching: what the store has since isn't seen.
    store.delete("k1").await.unwrap().ensure_complete().unwrap();
    assert_eq!(cached.get("k1").await.unwrap().0, vec![1; LEN]);
}
