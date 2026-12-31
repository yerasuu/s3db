//! What `bootstrap` makes of a bucket it did not set up itself.

use s3db::ErrorKind;
use s3db::bootstrap::{change_passphrase, get_or_create_cipher, migrate_unwrapped_meta, open_cipher};
use s3db::key_rotation::get_or_create_keyring;
use s3db::{
    Backend, Cas, CipherAlgorithm, CompressionStrategy, DeleteOutcome, ListPage, LocalBackend, LocalEngine, LocalParams,
};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const CONFIG_KEY: &str = ".conf/encryption.json";

fn backend(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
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
        assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{:#}", err);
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
    assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{:#}", err);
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
    async fn delete_cas(&self, key: &str, etag: &str) -> anyhow::Result<Cas> {
        self.inner.delete_cas(key, etag).await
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
        assert_eq!(
            backend
                .put_cas(&format!("users/{i:02}"), b"sealed".to_vec(), None)
                .await
                .unwrap(),
            Cas::Ok
        );
    }

    let err = get_or_create_cipher(&backend, "pw").await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("refusing to initialize"), "{msg}");
    assert!(msg.contains("users/00"), "{msg}");
    let listed = backend.listed.load(Ordering::SeqCst);
    assert!(listed <= 3, "listed {listed} objects to find out there is one");
}

async fn store(backend: &dyn Backend, key: &str) {
    assert_eq!(backend.put_cas(key, b"x".to_vec(), None).await.unwrap(), Cas::Ok);
}

/// More than one listing page of what a probe leaves behind when its process dies
/// or may not delete.
async fn leave_probes(backend: &dyn Backend) {
    for i in 0..1005 {
        store(backend, &format!(".conf/s3-delete-probe/put-{i:032x}")).await;
    }
}

/// A probe object is also what an instance starting at the same time has in the
/// bucket before it stores the config.
#[tokio::test]
async fn probe_objects_do_not_stop_a_bucket_being_set_up() {
    let dir = tempfile::tempdir().unwrap();
    let single = backend(&dir.path().join("single"));
    leave_probes(&single).await;
    get_or_create_cipher(&single, "pw").await.unwrap();
    open_cipher(&single, "pw").await.unwrap();

    let keyring = backend(&dir.path().join("keyring"));
    leave_probes(&keyring).await;
    get_or_create_keyring(&keyring, "pw", &HashMap::new()).await.unwrap();
    assert!(keyring.get(CONFIG_KEY).await.unwrap().1.is_some());
}

#[tokio::test]
async fn an_object_next_to_probe_objects_is_still_refused() {
    for real in [".conf/s3-delete-probe", ".conf/s3-delete-probez", "users/alice.json"] {
        let dir = tempfile::tempdir().unwrap();
        let backend = backend(dir.path());
        // The redb engine holds a key and keys below it side by side.
        leave_probes(&backend).await;
        store(&backend, real).await;

        let err = get_or_create_cipher(&backend, "pw").await.unwrap_err();
        assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{err:#}");
        assert!(format!("{err:#}").contains(&format!("{real:?}")), "{err:#}");
        let err = get_or_create_keyring(&backend, "pw", &HashMap::new())
            .await
            .unwrap_err();
        assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{err:#}");
        assert!(backend.get(CONFIG_KEY).await.unwrap().1.is_none());
    }
}

#[derive(Debug, Clone, Copy)]
enum Setup {
    SingleKey,
    Keyring,
}

/// Another instance sets the bucket up, and stores its first object, between
/// this one finding no config and listing the bucket.
#[derive(Debug)]
struct Overtaken {
    inner: LocalBackend,
    winner: Setup,
    overtaken: AtomicBool,
}

impl Overtaken {
    fn new(root: &Path, winner: Setup) -> Self {
        Overtaken {
            inner: backend(root),
            winner,
            overtaken: AtomicBool::new(false),
        }
    }
}

#[async_trait::async_trait]
impl Backend for Overtaken {
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> anyhow::Result<Cas> {
        self.inner.delete_cas(key, etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> anyhow::Result<ListPage> {
        if !self.overtaken.swap(true, Ordering::SeqCst) {
            match self.winner {
                Setup::SingleKey => drop(get_or_create_cipher(&self.inner, "pw").await?),
                Setup::Keyring => drop(get_or_create_keyring(&self.inner, "pw", &HashMap::new()).await?),
            }
            assert_eq!(
                self.inner.put_cas("users/alice", b"sealed".to_vec(), None).await?,
                Cas::Ok
            );
        }
        self.inner.list_page(prefix, after, limit).await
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

/// The loser used to take the winner's objects for those of a bucket that lost
/// its config, and refuse to start.
#[tokio::test]
async fn losing_the_race_to_set_a_bucket_up_opens_the_winners() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Overtaken::new(dir.path(), Setup::SingleKey);

    let loser = get_or_create_cipher(&backend, "pw").await.unwrap();

    assert!(backend.overtaken.load(Ordering::SeqCst));
    let winner = open_cipher(&backend, "pw").await.unwrap();
    let sealed = winner.seal("k", b"value", CompressionStrategy::None).unwrap();
    assert_eq!(loser.open("k", &sealed).unwrap(), b"value");
}

#[tokio::test]
async fn losing_the_race_to_set_a_keyring_up_opens_the_winners() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Overtaken::new(dir.path(), Setup::Keyring);

    let loser = get_or_create_keyring(&backend, "pw", &HashMap::new()).await.unwrap();

    assert!(backend.overtaken.load(Ordering::SeqCst));
    let winner = get_or_create_keyring(&backend, "pw", &HashMap::new()).await.unwrap();
    assert_eq!(loser.fingerprint(), winner.fingerprint());
}

/// Losing the race is no way around the passphrase.
#[tokio::test]
async fn losing_the_race_with_another_passphrase_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Overtaken::new(dir.path(), Setup::SingleKey);

    let err = get_or_create_cipher(&backend, "other").await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("doesn't match the passphrase"), "{msg}");
}
