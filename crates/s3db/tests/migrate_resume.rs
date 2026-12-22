//! A migration that is interrupted, contended or raced must neither transform
//! an entry twice nor be recorded as applied while one is still in the old
//! shape.

use anyhow::{Result, bail};
use s3db::migrate::{baseline, migrate_entries, schema_state};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, DeleteOutcome, LocalBackend, LocalEngine, LocalParams,
    MigrationReport, Rewrite, SchemaState, put_json,
};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::{Arc, Mutex};

const PEOPLE: Collection = Collection::new("people");
const STATE_KEY: &str = "people/.schema.json";

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct Old {
    full_name: String,
}

/// `full_name` renamed: an already-migrated value decodes as an [`Old`] with
/// an empty name, which is how a second transform destroys it.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct New {
    display: String,
}

#[derive(Debug, Clone, Copy)]
enum Fault {
    Fail,
    Conflict,
    /// The write lands, then another runner's checkpoint replaces it.
    Overtaken,
}

/// Breaks the next `times` writes to one key.
#[derive(Debug)]
struct Faulty {
    inner: Arc<dyn Backend>,
    fault: Mutex<Option<(String, usize, Fault)>>,
}

impl Faulty {
    fn on_put(&self, key: &str, times: usize, fault: Fault) {
        *self.fault.lock().unwrap() = Some((key.to_string(), times, fault));
    }

    fn next_fault(&self, key: &str) -> Option<Fault> {
        let mut armed = self.fault.lock().unwrap();
        let (on, times, fault) = armed.as_mut()?;
        if on != key || *times == 0 {
            return None;
        }
        *times -= 1;
        Some(*fault)
    }
}

#[async_trait::async_trait]
impl Backend for Faulty {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        match self.next_fault(key) {
            Some(Fault::Fail) => bail!("injected failure writing {key}"),
            Some(Fault::Conflict) => Ok(Cas::Conflict),
            Some(Fault::Overtaken) => {
                let result = self.inner.put_cas(key, body, expected_etag).await?;
                let (_, etag) = self.inner.get(key).await?;
                let theirs = SchemaState::default();
                put_json(self.inner.as_ref(), key, &theirs, etag.as_deref(), &cipher()).await?;
                Ok(result)
            }
            None => self.inner.put_cas(key, body, expected_etag).await,
        }
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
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

fn cipher() -> Cipher {
    Cipher::from_key(&[7u8; 32], CipherAlgorithm::default())
}

/// A collection holding `a`, `b`, `c` and `d` in the old shape, each named
/// after itself in upper case.
async fn people(root: &Path) -> (Arc<Faulty>, Arc<dyn Backend>, Arc<Cipher>) {
    let faulty = Arc::new(Faulty {
        inner: Arc::new(LocalBackend::new(&LocalParams {
            bucket: root.to_string_lossy().into_owned(),
            engine: LocalEngine::Redb,
        })),
        fault: Mutex::new(None),
    });
    let backend: Arc<dyn Backend> = faulty.clone();
    let cipher = Arc::new(cipher());
    for name in ["a", "b", "c", "d"] {
        let old = Old {
            full_name: name.to_uppercase(),
        };
        PEOPLE.put(backend.as_ref(), &cipher, name, &old, None).await.unwrap();
    }
    (faulty, backend, cipher)
}

async fn rename(backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>) -> Result<MigrationReport> {
    migrate_entries::<Old, New, _>(backend, cipher, &PEOPLE, 1, "rename", |old| {
        Ok(Rewrite::Write(New { display: old.full_name }))
    })
    .await
}

async fn assert_all_migrated_once(backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>) {
    for name in ["a", "b", "c", "d"] {
        let (value, _) = PEOPLE.get::<New>(backend.as_ref(), cipher, name).await.unwrap();
        assert_eq!(value.unwrap().display, name.to_uppercase(), "{name}");
    }
    let state = schema_state(backend.as_ref(), cipher, &PEOPLE).await.unwrap();
    assert_eq!((state.version, state.in_progress), (1, None));
    assert_eq!(state.applied.len(), 1);
    assert_eq!(state.applied[0].entries_rewritten, 4);
}

#[tokio::test]
async fn a_run_that_dies_mid_page_does_not_transform_its_entries_again() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people(dir.path()).await;

    faulty.on_put("people/c.json", 1, Fault::Fail);
    assert!(rename(&backend, &cipher).await.is_err());

    let report = rename(&backend, &cipher).await.unwrap();
    assert_eq!((report.scanned, report.rewritten), (2, 2), "only c and d were left");
    assert_all_migrated_once(&backend, &cipher).await;
}

#[tokio::test]
async fn a_conflicted_entry_keeps_the_migration_open_until_it_is_rewritten() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people(dir.path()).await;

    faulty.on_put("people/b.json", 3, Fault::Conflict);
    let first = rename(&backend, &cipher).await.unwrap();
    assert_eq!(first.conflicted, ["b"]);
    let state = schema_state(backend.as_ref(), &cipher, &PEOPLE).await.unwrap();
    assert_eq!(state.version, 0, "not applied while b is in the old shape");
    assert_eq!(state.in_progress.unwrap().last_name.as_deref(), Some("a"));

    let second = rename(&backend, &cipher).await.unwrap();
    assert!(second.ran && second.is_clean(), "{second:?}");
    assert_all_migrated_once(&backend, &cipher).await;
}

/// Same, with nothing before the conflicted entry to leave a cursor at.
#[tokio::test]
async fn a_conflict_on_the_first_entry_keeps_the_migration_open() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people(dir.path()).await;

    faulty.on_put("people/a.json", 3, Fault::Conflict);
    assert_eq!(rename(&backend, &cipher).await.unwrap().conflicted, ["a"]);
    let state = schema_state(backend.as_ref(), &cipher, &PEOPLE).await.unwrap();
    assert_eq!((state.version, state.in_progress.unwrap().last_name), (0, None));

    assert!(rename(&backend, &cipher).await.unwrap().is_clean());
    assert_all_migrated_once(&backend, &cipher).await;
}

#[tokio::test]
async fn a_run_overtaken_by_another_runner_stops() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people(dir.path()).await;

    faulty.on_put(STATE_KEY, 1, Fault::Overtaken);
    let err = rename(&backend, &cipher).await.unwrap_err();
    assert!(err.to_string().contains("another migration runner"), "{err}");
}

#[tokio::test]
async fn a_baseline_that_lost_its_write_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people(dir.path()).await;

    faulty.on_put(STATE_KEY, 1, Fault::Conflict);
    let err = baseline(backend.as_ref(), &cipher, &PEOPLE, 3, "adopted")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("nothing was recorded"), "{err}");
    let state = schema_state(backend.as_ref(), &cipher, &PEOPLE).await.unwrap();
    assert_eq!(state, SchemaState::default());
}
