//! What `gc::sweep` may delete when it retries a purge: the generation the
//! tombstone recorded, never whatever has the name by then.
#![allow(deprecated)]

use anyhow::{Result, bail};
use s3db::cipher::SALT_LEN;
use s3db::gc::sweep;
use s3db::{
    Backend, Cas, Cipher, Collection, DeleteOutcome, GcConfig, LocalBackend, LocalEngine, LocalParams, PurgeState,
    Tombstone, put_json,
};
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

/// How the next delete goes wrong.
#[derive(Debug, Clone, Copy)]
enum Fault {
    /// The key is gone but the reply says it isn't, as an S3 timeout does.
    LandsUnconfirmed,
    /// Nothing was deleted.
    DoesNotLand,
}

#[derive(Debug)]
struct Flaky {
    inner: LocalBackend,
    next_delete: Mutex<Option<Fault>>,
}

#[async_trait::async_trait]
impl Backend for Flaky {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.inner.put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        let fault = self.next_delete.lock().unwrap().take();
        match fault {
            None => return self.inner.delete_cas(key, expected_etag).await,
            Some(Fault::LandsUnconfirmed) => {
                assert_eq!(self.inner.delete_cas(key, expected_etag).await?, Cas::Ok);
            }
            Some(Fault::DoesNotLand) => {}
        }
        bail!("{key}: injected delete failure")
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.inner.put_stream(key, source).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

const USERS: Collection = Collection::new("users");
const ENGINES: [LocalEngine; 2] = [LocalEngine::Files, LocalEngine::Redb];

fn setup(root: &Path, engine: LocalEngine) -> (Flaky, Cipher) {
    let inner = LocalBackend::new(&LocalParams::new(root.to_string_lossy().into_owned(), engine));
    let backend = Flaky {
        inner,
        next_delete: Mutex::new(None),
    };
    (backend, Cipher::derive("test passphrase", &[23u8; SALT_LEN]).unwrap())
}

async fn create(backend: &Flaky, cipher: &Cipher, value: u32) {
    assert_eq!(USERS.put(backend, cipher, "a", &value, None).await.unwrap(), Cas::Ok);
}

async fn delete_with(backend: &Flaky, cipher: &Cipher, fault: Fault) {
    *backend.next_delete.lock().unwrap() = Some(fault);
    assert!(USERS.delete(backend, cipher, "a").await.is_err());
}

/// Sweeps with every tombstone past its retry age; how many it purged.
async fn sweep_now(backend: &Flaky, cipher: &Cipher) -> usize {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = {
        let mut built = GcConfig::default();
        built.tombstone_retry_age = Duration::ZERO;
        built
    };
    let report = sweep(backend, cipher, &USERS, &config).await.unwrap();
    assert_eq!(report.tombstones_retried, 1);
    report.tombstones_purged_now
}

async fn value(backend: &Flaky, cipher: &Cipher) -> Option<u32> {
    USERS.get(backend, cipher, "a").await.unwrap().0
}

async fn purge_state(backend: &Flaky, cipher: &Cipher) -> PurgeState {
    USERS.list_tombstones(backend, cipher).await.unwrap()[0].1.purge_state
}

#[tokio::test]
async fn a_recreated_entry_survives_the_retry_and_settles_the_tombstone() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), engine);
        create(&backend, &cipher, 1).await;
        delete_with(&backend, &cipher, Fault::LandsUnconfirmed).await;
        create(&backend, &cipher, 2).await;

        // The generation it was owed is gone, so there is nothing to retry.
        assert_eq!(sweep_now(&backend, &cipher).await, 1, "{engine:?}");
        assert_eq!(value(&backend, &cipher).await, Some(2), "{engine:?}");
        assert_eq!(purge_state(&backend, &cipher).await, PurgeState::Purged, "{engine:?}");
    }
}

#[tokio::test]
async fn a_delete_that_never_landed_is_still_retried() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), engine);
        create(&backend, &cipher, 1).await;
        delete_with(&backend, &cipher, Fault::DoesNotLand).await;
        assert_eq!(value(&backend, &cipher).await, Some(1), "{engine:?}");

        assert_eq!(sweep_now(&backend, &cipher).await, 1, "{engine:?}");
        assert_eq!(value(&backend, &cipher).await, None, "{engine:?}");
        assert_eq!(purge_state(&backend, &cipher).await, PurgeState::Purged, "{engine:?}");
    }
}

#[tokio::test]
async fn a_delete_that_landed_unconfirmed_settles_on_the_retry() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), engine);
        create(&backend, &cipher, 1).await;
        delete_with(&backend, &cipher, Fault::LandsUnconfirmed).await;

        assert_eq!(sweep_now(&backend, &cipher).await, 1, "{engine:?}");
        assert_eq!(purge_state(&backend, &cipher).await, PurgeState::Purged, "{engine:?}");
    }
}

/// One bad record used to end the sweep before any retry.
#[tokio::test]
async fn an_unreadable_tombstone_does_not_keep_the_others_from_being_retried() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), engine);
        // Listed before the tombstone of "a".
        assert_eq!(
            backend
                .put_cas("users/.deleted/0.json", b"damaged".to_vec(), None)
                .await
                .unwrap(),
            Cas::Ok
        );
        create(&backend, &cipher, 1).await;
        delete_with(&backend, &cipher, Fault::DoesNotLand).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        let config = {
            let mut built = GcConfig::default();
            built.tombstone_retry_age = Duration::ZERO;
            built
        };

        let report = sweep(&backend, &cipher, &USERS, &config).await.unwrap();

        assert!(!report.is_complete(), "{engine:?}");
        assert_eq!(report.tombstones_purged_now, 1, "{engine:?}");
        assert_eq!(report.unreadable.total(), 1, "{engine:?}: {report:?}");
        assert_eq!(report.unreadable.kept()[0].key, "users/.deleted/0.json", "{engine:?}");
        assert!(
            report.unreadable.kept()[0].error.contains("tombstone of 0"),
            "{engine:?}: {report:?}"
        );
        assert_eq!(value(&backend, &cipher).await, None, "{engine:?}");
        assert!(USERS.list_tombstones(&backend, &cipher).await.is_err(), "{engine:?}");
    }
}

/// A tombstone without an etag (the entry couldn't be archived) can't tell its own generation from a later one.
#[tokio::test]
async fn a_tombstone_without_an_etag_deletes_nothing() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), engine);
        let pending = {
            let mut built = Tombstone::default();
            built.purge_state = PurgeState::Pending;
            built
        };
        assert_eq!(
            put_json(&backend, "users/.deleted/a.json", &pending, None, &cipher)
                .await
                .unwrap(),
            Cas::Ok
        );
        create(&backend, &cipher, 2).await;

        assert_eq!(sweep_now(&backend, &cipher).await, 0, "{engine:?}");
        assert_eq!(value(&backend, &cipher).await, Some(2), "{engine:?}");
        assert_eq!(purge_state(&backend, &cipher).await, PurgeState::Pending, "{engine:?}");

        // Once the name is free again there is nothing left to owe.
        let (_, etag) = USERS.get::<u32>(&backend, &cipher, "a").await.unwrap();
        assert_eq!(
            backend.delete_cas("users/a.json", &etag.unwrap()).await.unwrap(),
            Cas::Ok
        );
        assert_eq!(sweep_now(&backend, &cipher).await, 1, "{engine:?}");
        assert_eq!(purge_state(&backend, &cipher).await, PurgeState::Purged, "{engine:?}");
    }
}
