//! `rotate` and `forget_key` rewrite and re-sign `.conf/encryption.json`, so
//! they may only do it from a `KeyRing` that matches what is stored there.
//! They and `change_passphrase` also have to recognise their own write when it
//! is reported as a conflict.

use s3db::ErrorKind;
use s3db::bootstrap::{change_passphrase, get_or_create_cipher, open_cipher};
use s3db::key_rotation::{KeyRing, KeyUsageReport, forget_key, get_or_create_keyring, rotate, scan_key_usage};
use s3db::{Backend, Cas, DeleteOutcome, LocalBackend, LocalEngine, LocalParams};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};

const CONFIG_KEY: &str = ".conf/encryption.json";

fn backend(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn passphrases(retired: &[(&str, &str)]) -> HashMap<String, String> {
    retired.iter().map(|(id, p)| (id.to_string(), p.to_string())).collect()
}

/// A bucket on its third key generation: the ring that did the rotations,
/// one loaded before the last of them, and the key ids in order.
async fn three_generations(backend: &dyn Backend) -> (KeyRing, KeyRing, [String; 3]) {
    let mut current = get_or_create_keyring(backend, "p1", &HashMap::new()).await.unwrap();
    let k1 = current.active_key_id().to_string();
    let k2 = rotate(backend, &mut current, "p2").await.unwrap();
    let stale = get_or_create_keyring(backend, "p2", &passphrases(&[(&k1, "p1")]))
        .await
        .unwrap();
    let k3 = rotate(backend, &mut current, "p3").await.unwrap();
    (current, stale, [k1, k2, k3])
}

#[tokio::test]
async fn forget_key_refuses_a_ring_from_before_another_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let (current, stale, [k1, k2, _]) = three_generations(&backend).await;
    let before = backend.get(CONFIG_KEY).await.unwrap();

    let err = forget_key(&backend, &stale, &k1).await.unwrap_err();
    assert!(format!("{err:#}").contains("stale KeyRing"), "{err:#}");
    assert_eq!(backend.get(CONFIG_KEY).await.unwrap(), before);

    // The bucket still opens, and an up-to-date ring can do the cleanup.
    let retired = passphrases(&[(&k1, "p1"), (&k2, "p2")]);
    get_or_create_keyring(&backend, "p3", &retired).await.unwrap();
    forget_key(&backend, &current, &k1).await.unwrap();
    get_or_create_keyring(&backend, "p3", &passphrases(&[(&k2, "p2")]))
        .await
        .unwrap();
}

#[tokio::test]
async fn rotate_refuses_a_ring_from_before_another_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let (_, mut stale, [_, k2, _]) = three_generations(&backend).await;
    let before = backend.get(CONFIG_KEY).await.unwrap();

    let err = rotate(&backend, &mut stale, "p4").await.unwrap_err();
    assert!(format!("{err:#}").contains("stale KeyRing"), "{err:#}");
    assert_eq!(ErrorKind::of(&err), ErrorKind::Conflict, "{:#}", err);
    assert_eq!(backend.get(CONFIG_KEY).await.unwrap(), before);
    assert_eq!(
        stale.active_key_id(),
        k2,
        "a refused rotation leaves the ring as it was"
    );
}

/// Drops `key_id` from the stored config the way someone with bucket write
/// access but no passphrase would, returning what is stored afterwards.
async fn trim_key(backend: &dyn Backend, key_id: &str) -> (Vec<u8>, Option<String>) {
    let (raw, etag) = backend.get(CONFIG_KEY).await.unwrap();
    let mut config: serde_json::Value = serde_json::from_slice(&raw).unwrap();
    config["keys"]
        .as_array_mut()
        .unwrap()
        .retain(|key| key["key_id"] != key_id);
    let tampered = serde_json::to_vec(&config).unwrap();
    assert_eq!(
        backend.put_cas(CONFIG_KEY, tampered, etag.as_deref()).await.unwrap(),
        Cas::Ok
    );
    backend.get(CONFIG_KEY).await.unwrap()
}

#[tokio::test]
async fn rotate_does_not_sign_a_tampered_config() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let (mut current, _, [k1, _, k3]) = three_generations(&backend).await;
    let tampered = trim_key(&backend, &k1).await;

    assert!(rotate(&backend, &mut current, "p4").await.is_err());
    assert_eq!(backend.get(CONFIG_KEY).await.unwrap(), tampered);
    assert_eq!(current.active_key_id(), k3);
}

#[tokio::test]
async fn forget_key_does_not_sign_a_tampered_config() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let (current, _, [k1, k2, _]) = three_generations(&backend).await;
    let tampered = trim_key(&backend, &k1).await;

    assert!(forget_key(&backend, &current, &k2).await.is_err());
    // Nor is the trimmed key reported as already forgotten.
    assert!(forget_key(&backend, &current, &k1).await.is_err());
    assert_eq!(backend.get(CONFIG_KEY).await.unwrap(), tampered);
}

/// Reports `Cas::Conflict` for the config writes it counts down, the last of
/// which did land: what a driver returns when it loses the response to a
/// successful conditional write and its own retry then fails the condition.
#[derive(Debug)]
struct LostResponse {
    inner: LocalBackend,
    conflicts: AtomicU32,
}

#[async_trait::async_trait]
impl Backend for LostResponse {
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        let left = self.conflicts.load(Ordering::SeqCst);
        if left == 0 {
            return self.inner.put_cas(key, body, expected_etag).await;
        }
        self.conflicts.store(left - 1, Ordering::SeqCst);
        if left == 1 {
            assert_eq!(self.inner.put_cas(key, body, expected_etag).await?, Cas::Ok);
        }
        Ok(Cas::Conflict)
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
async fn rotate_recognises_its_own_write_reported_as_a_conflict() {
    // On the first attempt, and on the last one `rotate` makes.
    for conflicts in [1, 5] {
        let dir = tempfile::tempdir().unwrap();
        let backend = LostResponse {
            inner: backend(dir.path()),
            conflicts: AtomicU32::new(0),
        };
        let mut ring = get_or_create_keyring(&backend, "p1", &HashMap::new()).await.unwrap();
        let k1 = ring.active_key_id().to_string();
        let old = ring
            .active_only()
            .seal("k", b"old data", s3db::CompressionStrategy::None)
            .unwrap();

        backend.conflicts.store(conflicts, Ordering::SeqCst);
        let k2 = rotate(&backend, &mut ring, "p2").await.unwrap();

        assert_eq!(ring.active_key_id(), k2);
        assert_eq!(ring.open("k", &old).unwrap(), b"old data");
        let new = ring
            .active_only()
            .seal("k", b"new data", s3db::CompressionStrategy::None)
            .unwrap();
        let reloaded = get_or_create_keyring(&backend, "p2", &passphrases(&[(&k1, "p1")]))
            .await
            .unwrap();
        assert_eq!(reloaded.active_key_id(), k2, "rotated once, not once per attempt");
        assert_eq!(reloaded.open("k", &new).unwrap(), b"new data");

        // The ring kept the wrapper that signs the config, not just the key.
        forget_key(&backend, &ring, &k1).await.unwrap();
        get_or_create_keyring(&backend, "p2", &HashMap::new()).await.unwrap();
    }
}

#[tokio::test]
async fn change_passphrase_recognises_its_own_write_reported_as_a_conflict() {
    // On the first attempt, and on the last one `change_passphrase` makes.
    for conflicts in [1, 5] {
        let dir = tempfile::tempdir().unwrap();
        let backend = LostResponse {
            inner: backend(dir.path()),
            conflicts: AtomicU32::new(0),
        };
        let cipher = get_or_create_cipher(&backend, "p1").await.unwrap();
        let old = cipher.seal("k", b"old data", s3db::CompressionStrategy::None).unwrap();

        backend.conflicts.store(conflicts, Ordering::SeqCst);
        change_passphrase(&backend, "p1", "p2").await.unwrap();

        let reopened = open_cipher(&backend, "p2").await.unwrap();
        assert_eq!(reopened.open("k", &old).unwrap(), b"old data");
        assert!(open_cipher(&backend, "p1").await.is_err());
    }
}

/// Stores `plain` under `key` in the format `Cipher::seal_stream` writes.
async fn put_stream_sealed(backend: &dyn Backend, cipher: &s3db::Cipher, key: &str, plain: &[u8]) {
    let dir = tempfile::tempdir().unwrap();
    let (plain_path, sealed_path) = (dir.path().join("plain"), dir.path().join("sealed"));
    tokio::fs::write(&plain_path, plain).await.unwrap();
    cipher.seal_stream(key, &plain_path, &sealed_path).await.unwrap();
    let sealed = tokio::fs::read(&sealed_path).await.unwrap();
    assert_eq!(backend.put_cas(key, sealed, None).await.unwrap(), Cas::Ok);
}

/// A miss here is what makes `forget_key` look safe while it is not.
#[tokio::test]
async fn scan_key_usage_counts_stream_sealed_objects() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let mut ring = get_or_create_keyring(&backend, "p1", &HashMap::new()).await.unwrap();
    let k1 = ring.active_key_id().to_string();

    put_stream_sealed(&backend, ring.active_only(), "packs/empty", b"").await;
    put_stream_sealed(
        &backend,
        ring.active_only(),
        "packs/two-chunks",
        &vec![7; 4 * 1024 * 1024 + 1],
    )
    .await;
    rotate(&backend, &mut ring, "p2").await.unwrap();
    put_stream_sealed(&backend, ring.active_only(), "packs/new", b"new").await;

    let report = scan_key_usage(&backend, &ring, &k1, "packs/").await.unwrap();
    assert_eq!(report.checked, 3);
    assert_eq!(report.still_encrypted_under_this_key, 2);
}

/// Adds up what is read, per key; `get_range` fails when `ranges_fail`.
#[derive(Debug)]
struct Counting {
    inner: LocalBackend,
    read: Mutex<HashMap<String, usize>>,
    ranges_fail: bool,
}

impl Counting {
    fn new(root: &Path) -> Counting {
        Counting {
            inner: backend(root),
            read: Mutex::default(),
            ranges_fail: false,
        }
    }

    fn add(&self, key: &str, bytes: usize) {
        *self.read.lock().unwrap().entry(key.to_string()).or_default() += bytes;
    }
}

#[async_trait::async_trait]
impl Backend for Counting {
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        let (body, etag) = self.inner.get(key).await?;
        self.add(key, body.len());
        Ok((body, etag))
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
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        anyhow::ensure!(!self.ranges_fail, "no ranges today");
        let body = self.inner.get_range(key, offset, len).await?;
        self.add(key, body.len());
        Ok(body)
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
async fn scan_key_usage_reads_only_the_start_of_a_large_stream() {
    const CHUNK: usize = 4 * 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let mut backend = Counting::new(dir.path());
    let mut ring = get_or_create_keyring(&backend, "p1", &HashMap::new()).await.unwrap();
    let k1 = ring.active_key_id().to_string();

    put_stream_sealed(&backend, ring.active_only(), "data/old-stream", &vec![7; 3 * CHUNK]).await;
    put_stream_sealed(&backend, ring.active_only(), "data/one-chunk", &vec![7; CHUNK]).await;
    // As large as a stream, but only readable whole.
    let old = ring
        .active_only()
        .seal("data/old-object", &vec![7; 2 * CHUNK], s3db::CompressionStrategy::None)
        .unwrap();
    let object_len = old.len();
    assert_eq!(backend.put_cas("data/old-object", old, None).await.unwrap(), Cas::Ok);
    rotate(&backend, &mut ring, "p2").await.unwrap();
    put_stream_sealed(&backend, ring.active_only(), "data/new-stream", &vec![7; 3 * CHUNK]).await;

    let expected = {
        let mut built = KeyUsageReport::default();
        built.checked = 4;
        built.still_encrypted_under_this_key = 3;
        built
    };
    assert_eq!(scan_key_usage(&backend, &ring, &k1, "data/").await.unwrap(), expected);
    let read = std::mem::take(&mut *backend.read.lock().unwrap());
    for key in ["data/old-stream", "data/new-stream", "data/one-chunk"] {
        assert!(read[key] < CHUNK + 1024, "{key}: {} bytes", read[key]);
    }
    assert!(read["data/old-object"] < object_len + 1024);

    // A range that can't be read never turns into "not under this key".
    backend.ranges_fail = true;
    assert_eq!(scan_key_usage(&backend, &ring, &k1, "data/").await.unwrap(), expected);
}
