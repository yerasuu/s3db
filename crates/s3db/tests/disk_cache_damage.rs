//! What a [`CacheBacking::disk`] reads back from its files is only served if it is what was stored.

use s3db::{Backend, CacheBacking, CacheConfig, CachedBackend, Cas, LocalBackend, LocalEngine, LocalParams};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const VALUE: &[u8] = b"the value that was stored";

type Damage<'a> = &'a dyn Fn(&Path);

/// The only file of a cached object in `dir`.
fn cached_file(dir: &Path) -> PathBuf {
    let instance = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap();
    let mut files = std::fs::read_dir(instance)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.file_name().unwrap().to_string_lossy().starts_with("entry-"));
    let file = files.next().unwrap();
    assert_eq!(files.next(), None);
    file
}

/// The most memory the process has had, in MiB.
fn peak() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find_map(|line| line.strip_prefix("VmHWM:")).unwrap();
    line.trim().trim_end_matches(" kB").parse::<usize>().unwrap() / 1024
}

#[tokio::test]
async fn a_file_that_changed_is_read_from_the_store_again() {
    let same_length = |file: &Path| std::fs::write(file, b"the value that was STORED").unwrap();
    let shorter = |file: &Path| std::fs::write(file, b"the value").unwrap();
    let empty = |file: &Path| std::fs::write(file, b"").unwrap();
    // Without room on the disk for it, as nothing is written.
    let grown = |file: &Path| {
        let file = std::fs::File::options().write(true).open(file).unwrap();
        file.set_len(1 << 30).unwrap();
    };
    let gone = |file: &Path| std::fs::remove_file(file).unwrap();
    let damages: [(&str, Damage); 5] = [
        ("same length", &same_length),
        ("shorter", &shorter),
        ("empty", &empty),
        ("grown", &grown),
        ("gone", &gone),
    ];
    for (what, damage) in damages {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("store").to_string_lossy().into_owned();
        let store = Arc::new(LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb)));
        let cache = dir.path().join("cache");
        let config = CacheConfig::default()
            .with_ttl(Duration::from_secs(3600))
            .with_backing(CacheBacking::disk(&cache));
        let cached = CachedBackend::new(store.clone(), config);
        assert_eq!(cached.put_cas("k", VALUE.to_vec(), None).await.unwrap(), Cas::Ok);
        damage(&cached_file(&cache));

        let before = peak();
        assert!(cached.get("k").await.unwrap().0 == VALUE, "{what}");
        assert!(peak() - before < 256, "{what}: {} MiB", peak() - before);
        // It goes on caching: what the store has since isn't seen.
        store.delete("k").await.unwrap().ensure_complete().unwrap();
        assert_eq!(cached.get("k").await.unwrap().0, VALUE, "{what}");
    }
}
