//! On the `files` engine an object whose version counter (`.s3dbrev`) is damaged is
//! there and can't be read.

use s3db::cipher::SALT_LEN;
use s3db::metrics::NoopMetrics;
use s3db::{
    Backend, Cas, Cipher, Collection, ErrorKind, LocalBackend, LocalEngine, LocalParams, ResilienceConfig,
    build_resilient_backend,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

static NOTES: Collection = Collection::new("notes");

fn files(dir: &Path) -> LocalBackend {
    let root = dir.to_string_lossy().into_owned();
    LocalBackend::new(&LocalParams::new(root, LocalEngine::Files))
}

fn cipher() -> Cipher {
    Cipher::derive("test passphrase", &[11u8; SALT_LEN]).unwrap()
}

/// The file that says which version of the object `key` is the stored one.
fn counter(dir: &Path, key: &str) -> PathBuf {
    dir.join(format!("{key}.s3dbrev"))
}

/// Damages the counter of `key` and returns what it was.
fn damage(dir: &Path, key: &str) -> Vec<u8> {
    let counter = counter(dir, key);
    let was = std::fs::read(&counter).unwrap();
    std::fs::write(counter, b"garbage").unwrap();
    was
}

async fn put(backend: &dyn Backend, cipher: &Cipher, collection: &Collection, name: &str, value: u32) {
    let (_, etag) = collection.get::<u32>(backend, cipher, name).await.unwrap();
    let cas = collection.put(backend, cipher, name, &value, etag.as_deref()).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

/// Counted as failures of the store, the attempts at one object cut off all others.
#[tokio::test]
async fn one_object_does_not_cut_off_the_others() {
    let dir = tempfile::tempdir().unwrap();
    let cipher = cipher();
    let config = ResilienceConfig::default().with_base_backoff(Duration::from_millis(1));
    let backend = build_resilient_backend(Arc::new(files(dir.path())), config, Arc::new(NoopMetrics)).backend;
    put(&*backend, &cipher, &NOTES, "bad", 1).await;
    put(&*backend, &cipher, &NOTES, "good", 2).await;
    damage(dir.path(), "notes/bad.json");

    for _ in 0..3 {
        let error = backend.get_uncached("notes/bad.json").await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    }
    let (_, etag) = backend.get_uncached("notes/good.json").await.unwrap();
    assert!(etag.is_some());
}
