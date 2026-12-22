//! What `bootstrap` makes of a bucket it did not set up itself.

use s3db::bootstrap::{change_passphrase, get_or_create_cipher, migrate_unwrapped_meta, open_cipher};
use s3db::key_rotation::get_or_create_keyring;
use s3db::{Backend, Cas, CipherAlgorithm, DeleteOutcome, ListPage, LocalBackend, LocalEngine, LocalParams};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

const CONFIG_KEY: &str = ".conf/encryption.json";

fn backend(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams {
        bucket: root.to_string_lossy().into_owned(),
        engine: LocalEngine::Redb,
    })
}

/// It used to be reported as a bucket in an old format that needs every object
/// re-encrypted, which sends the operator off to do needless damage.
#[tokio::test]
async fn a_keyring_bucket_is_named_as_one() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    get_or_create_keyring(&backend, "pw", &HashMap::new()).await.unwrap();
    let before = backend.get(CONFIG_KEY).await.unwrap();

    for err in [
        open_cipher(&backend, "pw").await.unwrap_err(),
        get_or_create_cipher(&backend, "pw").await.unwrap_err(),
        change_passphrase(&backend, "pw", "new").await.unwrap_err(),
        migrate_unwrapped_meta(&backend, "pw", CipherAlgorithm::default())
            .await
            .unwrap_err(),
    ] {
        let msg = format!("{err:#}");
        assert!(msg.contains("get_or_create_keyring"), "{msg}");
        assert!(!msg.contains("migrat"), "{msg}");
    }
    assert_eq!(backend.get(CONFIG_KEY).await.unwrap(), before);
}

/// It used to be reported as `missing field active_key_id`, which reads as a
/// damaged config.
#[tokio::test]
async fn a_single_key_bucket_is_named_as_one() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    get_or_create_cipher(&backend, "pw").await.unwrap();
    let before = backend.get(CONFIG_KEY).await.unwrap();

    let err = get_or_create_keyring(&backend, "pw", &HashMap::new())
        .await
        .unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("get_or_create_cipher"), "{msg}");
    assert!(!msg.contains("missing field"), "{msg}");
    assert_eq!(backend.get(CONFIG_KEY).await.unwrap(), before);
}

/// Counts the entries its listings return, and refuses to list everything.
#[derive(Debug)]
struct BoundedListing {
    inner: LocalBackend,
    listed: AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for BoundedListing {
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        anyhow::bail!("listed all of {prefix:?}")
    }
    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> anyhow::Result<ListPage> {
        let page = self.inner.list_page(prefix, after, limit).await?;
        self.listed.fetch_add(page.entries.len(), Ordering::SeqCst);
        Ok(page)
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> anyhow::Result<()> {
        self.inner.put_stream(key, source).await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> anyhow::Result<()> {
        self.inner.get_stream(key, dest).await
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[tokio::test]
async fn refusing_a_populated_bucket_does_not_list_all_of_it() {
    let dir = tempfile::tempdir().unwrap();
    let backend = BoundedListing {
        inner: backend(dir.path()),
        listed: AtomicUsize::new(0),
    };
    for i in 0..20 {
        backend
            .put_cas(&format!("users/{i:02}"), b"sealed".to_vec(), None)
            .await
            .unwrap();
    }

    let err = get_or_create_cipher(&backend, "pw").await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("refusing to initialize"), "{msg}");
    assert!(msg.contains("users/00"), "{msg}");
    let listed = backend.listed.load(Ordering::SeqCst);
    assert!(listed <= 3, "listed {listed} objects to find out there is one");
}
