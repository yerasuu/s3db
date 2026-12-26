//! A migration that is interrupted, contended or raced must neither transform
//! an entry twice nor be recorded as applied while one is still in the old
//! shape. Same for the opt-in pass over archived versions.

use anyhow::{Result, bail};
use s3db::migrate::{abandon_migration, baseline, migrate_entries, migrate_history, schema_state};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, CompressionStrategy, DeleteOutcome, ErrorKind, LocalBackend,
    LocalEngine, LocalParams, MigrationReport, Rewrite, SchemaState, get_json, list_all_keys, put_json,
};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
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
    /// The write lands but its reply is lost.
    FailLanded,
    Conflict,
    /// The write lands, but what comes back is the conflict its own retry met.
    ConflictLanded,
    /// Reported as a conflict, and lands right before the next write to the key.
    ConflictLate,
    /// A concurrent writer stores the same value first, under a new etag.
    Beaten,
    /// The write lands, then another runner's checkpoint replaces it.
    Overtaken,
}

#[derive(Debug)]
struct LateWrite {
    key: String,
    body: Vec<u8>,
    etag: Option<String>,
}

/// Breaks the next writes to one key, or one write counted over all of them.
#[derive(Debug)]
struct Faulty {
    inner: Arc<dyn Backend>,
    by_key: Mutex<Option<(String, VecDeque<Fault>)>>,
    by_count: Mutex<Option<(usize, Fault)>>,
    late: Mutex<Option<LateWrite>>,
}

impl Faulty {
    fn on_put(&self, key: &str, times: usize, fault: Fault) {
        self.on_puts(key, &vec![fault; times]);
    }

    fn on_puts(&self, key: &str, faults: &[Fault]) {
        *self.by_key.lock().unwrap() = Some((key.to_string(), faults.iter().copied().collect()));
    }

    /// Breaks the write that comes after `skipped` more, whatever its key.
    fn after_puts(&self, skipped: usize, fault: Fault) {
        *self.by_count.lock().unwrap() = Some((skipped, fault));
    }

    /// Lands the write [`Fault::ConflictLate`] is holding.
    async fn land_late(&self) {
        let LateWrite { key, body, etag } = self.late.lock().unwrap().take().unwrap();
        let landed = self.inner.put_cas(&key, body, etag.as_deref()).await.unwrap();
        assert_eq!(landed, Cas::Ok);
    }

    /// Disarms [`Self::after_puts`]; `true` if it never fired.
    fn disarm(&self) -> bool {
        self.by_count.lock().unwrap().take().is_some()
    }

    fn next_fault(&self, key: &str) -> Option<Fault> {
        let mut counted = self.by_count.lock().unwrap();
        match counted.as_mut() {
            Some((0, _)) => return counted.take().map(|(_, fault)| fault),
            Some((skipped, _)) => *skipped -= 1,
            None => {}
        }
        let mut armed = self.by_key.lock().unwrap();
        let (on, faults) = armed.as_mut()?;
        if on == key { faults.pop_front() } else { None }
    }
}

#[async_trait::async_trait]
impl Backend for Faulty {
    /// So that what it tries isn't counted among the writes.
    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let late = self.late.lock().unwrap().take_if(|late| late.key == key);
        if let Some(LateWrite { body, etag, .. }) = late {
            assert_eq!(self.inner.put_cas(key, body, etag.as_deref()).await?, Cas::Ok);
        }
        match self.next_fault(key) {
            Some(Fault::Fail) => bail!("injected failure writing {key}"),
            Some(Fault::FailLanded) => {
                assert_eq!(self.inner.put_cas(key, body, expected_etag).await?, Cas::Ok);
                bail!("injected lost reply writing {key}")
            }
            Some(Fault::Conflict) => Ok(Cas::Conflict),
            Some(Fault::ConflictLanded) => {
                assert_eq!(self.inner.put_cas(key, body, expected_etag).await?, Cas::Ok);
                Ok(Cas::Conflict)
            }
            Some(Fault::ConflictLate) => {
                *self.late.lock().unwrap() = Some(LateWrite {
                    key: key.to_string(),
                    body,
                    etag: expected_etag.map(str::to_string),
                });
                Ok(Cas::Conflict)
            }
            Some(Fault::Beaten) => {
                let (value, etag) = get_json::<Old>(self.inner.as_ref(), key, &cipher()).await?;
                assert_eq!(
                    put_json(self.inner.as_ref(), key, &value, etag.as_deref(), &cipher()).await?,
                    Cas::Ok
                );
                Ok(Cas::Conflict)
            }
            Some(Fault::Overtaken) => {
                let result = self.inner.put_cas(key, body, expected_etag).await?;
                let (_, etag) = self.inner.get(key).await?;
                let theirs = SchemaState::default();
                assert_eq!(
                    put_json(self.inner.as_ref(), key, &theirs, etag.as_deref(), &cipher()).await?,
                    Cas::Ok
                );
                Ok(result)
            }
            None => self.inner.put_cas(key, body, expected_etag).await,
        }
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, expected_etag).await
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
        inner: Arc::new(LocalBackend::new(&LocalParams::new(
            root.to_string_lossy().into_owned(),
            LocalEngine::Redb,
        ))),
        by_key: Mutex::new(None),
        by_count: Mutex::new(None),
        late: Mutex::new(None),
    });
    let backend: Arc<dyn Backend> = faulty.clone();
    let cipher = Arc::new(cipher());
    for name in ["a", "b", "c", "d"] {
        let old = Old {
            full_name: name.to_uppercase(),
        };
        assert_eq!(
            PEOPLE.put(backend.as_ref(), &cipher, name, &old, None).await.unwrap(),
            Cas::Ok
        );
    }
    (faulty, backend, cipher)
}

async fn rename(backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>) -> Result<MigrationReport> {
    migrate_entries::<Old, New, _>(backend.as_ref(), cipher, &PEOPLE, 1, "rename", |old| {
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
async fn a_rewrite_that_landed_unrecorded_is_not_repeated() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people(dir.path()).await;

    faulty.on_put("people/c.json", 1, Fault::FailLanded);
    assert!(rename(&backend, &cipher).await.is_err());

    let report = rename(&backend, &cipher).await.unwrap();
    assert_eq!((report.scanned, report.rewritten), (1, 1), "only d was left");
    assert_all_migrated_once(&backend, &cipher).await;
}

/// Whichever write a run dies on, and whether or not that write landed.
#[tokio::test]
async fn a_run_that_dies_on_any_write_resumes_without_repeating_one() {
    for fault in [Fault::Fail, Fault::FailLanded] {
        let mut skipped = 0;
        loop {
            let dir = tempfile::tempdir().unwrap();
            let (faulty, backend, cipher) = people(dir.path()).await;
            faulty.after_puts(skipped, fault);
            let died = rename(&backend, &cipher).await.is_err();
            if faulty.disarm() {
                assert!(!died);
                break;
            }
            assert!(died, "{fault:?} after {skipped} writes went unnoticed");
            assert!(rename(&backend, &cipher).await.unwrap().is_clean());
            assert_all_migrated_once(&backend, &cipher).await;
            skipped += 1;
        }
        assert!(skipped > 4, "every entry's write was covered");
    }
}

/// S3 also answers a conflict while another conditional write to the key is in
/// flight, and that one may never land.
#[tokio::test]
async fn a_resume_does_not_take_a_conflict_that_changed_nothing_for_a_landed_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people(dir.path()).await;

    faulty.on_puts(
        "people/c.json",
        &[Fault::Fail, Fault::Conflict, Fault::Conflict, Fault::Conflict],
    );
    assert!(rename(&backend, &cipher).await.is_err());
    assert_eq!(rename(&backend, &cipher).await.unwrap().conflicted, ["c"]);

    let report = rename(&backend, &cipher).await.unwrap();
    assert_eq!((report.scanned, report.rewritten), (2, 2), "c and d were left");
    assert_all_migrated_once(&backend, &cipher).await;
}

/// Encrypts every object of the collection again, under a new key.
async fn reencrypt(backend: &Arc<dyn Backend>, cipher: &Cipher) -> Arc<Cipher> {
    let next = Cipher::from_key(&[8u8; 32], CipherAlgorithm::default());
    for key in list_all_keys(backend.as_ref(), "people/").await.unwrap() {
        let (sealed, etag) = backend.get(&key).await.unwrap();
        let plain = cipher.open(&key, &sealed).unwrap();
        let sealed = next.seal(&key, &plain, CompressionStrategy::None).unwrap();
        assert_eq!(backend.put_cas(&key, sealed, etag.as_deref()).await.unwrap(), Cas::Ok);
    }
    Arc::new(next)
}

/// Every etag changes, the one of the entry the run died on included, whether
/// its rewrite had landed or not.
#[tokio::test]
async fn a_migration_resumes_after_its_entries_were_encrypted_again() {
    for fault in [Fault::Fail, Fault::FailLanded] {
        let dir = tempfile::tempdir().unwrap();
        let (faulty, backend, cipher) = people(dir.path()).await;
        faulty.on_put("people/c.json", 1, fault);
        assert!(rename(&backend, &cipher).await.is_err());

        let cipher = reencrypt(&backend, &cipher).await;
        assert!(rename(&backend, &cipher).await.unwrap().is_clean());
        assert_all_migrated_once(&backend, &cipher).await;
    }
}

#[tokio::test]
async fn a_history_pass_resumes_after_its_archives_were_encrypted_again() {
    for fault in [Fault::Fail, Fault::FailLanded] {
        let dir = tempfile::tempdir().unwrap();
        let (faulty, backend, cipher) = people_with_history(dir.path()).await;
        faulty.on_put(&archives(&backend).await[1], 1, fault);
        assert!(rename_history(&backend, &cipher, 1).await.is_err());

        let cipher = reencrypt(&backend, &cipher).await;
        assert!(rename_history(&backend, &cipher, 1).await.unwrap().is_clean());
        assert_history_migrated_once(&backend, &cipher).await;
    }
}

#[tokio::test]
async fn an_entry_replaced_between_a_dead_run_and_its_resume_is_rewritten() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people(dir.path()).await;
    faulty.on_put("people/c.json", 1, Fault::Fail);
    assert!(rename(&backend, &cipher).await.is_err());

    let (_, etag) = PEOPLE.get::<Old>(backend.as_ref(), &cipher, "c").await.unwrap();
    let edited = Old {
        full_name: "C2".to_string(),
    };
    assert_eq!(
        PEOPLE
            .put(backend.as_ref(), &cipher, "c", &edited, etag.as_deref())
            .await
            .unwrap(),
        Cas::Ok
    );

    assert_eq!(rename(&backend, &cipher).await.unwrap().rewritten, 2);
    let (c, _) = PEOPLE.get::<New>(backend.as_ref(), &cipher, "c").await.unwrap();
    assert_eq!(c.unwrap().display, "C2");
}

/// Every attempt was answered with a conflict, and the last one lands once the
/// run has given up.
#[tokio::test]
async fn a_write_that_lands_after_the_run_gave_up_on_it_is_not_transformed_again() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people(dir.path()).await;
    faulty.on_puts(
        "people/b.json",
        &[Fault::Conflict, Fault::Conflict, Fault::ConflictLate],
    );
    assert_eq!(rename(&backend, &cipher).await.unwrap().conflicted, ["b"]);
    faulty.land_late().await;

    let report = rename(&backend, &cipher).await.unwrap();
    assert_eq!((report.scanned, report.rewritten), (2, 2), "c and d were left");
    assert_all_migrated_once(&backend, &cipher).await;
}

/// The same late write, landing under a resume whose own output is different.
#[tokio::test]
async fn a_resume_recognizes_what_the_run_before_it_sent() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people(dir.path()).await;
    faulty.on_puts(
        "people/b.json",
        &[Fault::Conflict, Fault::Conflict, Fault::ConflictLate],
    );
    assert_eq!(rename(&backend, &cipher).await.unwrap().conflicted, ["b"]);

    let report = migrate_entries::<Old, New, _>(backend.as_ref(), &cipher, &PEOPLE, 1, "rename", |old| {
        Ok(Rewrite::Write(New {
            display: format!("{}!", old.full_name),
        }))
    })
    .await
    .unwrap();
    assert!(report.is_clean(), "{report:?}");
    let (b, _) = PEOPLE.get::<New>(backend.as_ref(), &cipher, "b").await.unwrap();
    assert_eq!(b.unwrap().display, "B");
}

/// The write that beat this run's changed the etag without migrating the
/// entry, so the etag seen before it must not be what a resume compares with.
#[tokio::test]
async fn an_entry_a_writer_changed_before_the_run_died_is_still_rewritten() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people(dir.path()).await;

    faulty.on_puts("people/b.json", &[Fault::Beaten, Fault::Fail]);
    assert!(rename(&backend, &cipher).await.is_err());

    let report = rename(&backend, &cipher).await.unwrap();
    assert_eq!((report.scanned, report.rewritten), (3, 3), "b, c and d were left");
    assert_all_migrated_once(&backend, &cipher).await;
}

/// The bookkeeping as 0.6.3 left it: a cursor moved once per page, with no
/// `pending` field.
async fn store_page_cursor(backend: &dyn Backend, cipher: &Cipher, version: u32, last_name: &str) {
    #[derive(Serialize)]
    struct StoredProgress {
        version: u32,
        name: String,
        started_at_ms: u64,
        last_name: Option<String>,
        entries_rewritten: u64,
    }
    #[derive(Serialize)]
    struct StoredState {
        version: u32,
        applied: Vec<()>,
        in_progress: Option<StoredProgress>,
    }

    let stored = StoredState {
        version: version - 1,
        applied: Vec::new(),
        in_progress: Some(StoredProgress {
            version,
            name: "rename".to_string(),
            started_at_ms: 1,
            last_name: Some(last_name.to_string()),
            entries_rewritten: 4,
        }),
    };
    assert_eq!(
        put_json(backend, STATE_KEY, &stored, None, cipher).await.unwrap(),
        Cas::Ok
    );
}

/// Every object of the collection, as stored.
async fn raw_people(backend: &Arc<dyn Backend>) -> Vec<(String, Vec<u8>)> {
    let mut objects = Vec::new();
    for key in list_all_keys(backend.as_ref(), "people/").await.unwrap() {
        let body = backend.get(&key).await.unwrap().0;
        objects.push((key, body));
    }
    objects
}

/// The old run rewrote `b` after storing its cursor at `a`, and died.
#[tokio::test]
async fn a_cursor_that_may_be_behind_its_rewrites_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (_faulty, backend, cipher) = people(dir.path()).await;
    let (_, etag) = PEOPLE.get::<Old>(backend.as_ref(), &cipher, "b").await.unwrap();
    let migrated = New {
        display: "B".to_string(),
    };
    assert_eq!(
        PEOPLE
            .put(backend.as_ref(), &cipher, "b", &migrated, etag.as_deref())
            .await
            .unwrap(),
        Cas::Ok
    );
    store_page_cursor(backend.as_ref(), &cipher, 1, "a").await;
    let before = raw_people(&backend).await;

    let err = rename(&backend, &cipher).await.unwrap_err().to_string();
    assert!(
        err.contains("0.6.3") && err.contains("version that started it"),
        "{err}"
    );
    assert_eq!(raw_people(&backend).await, before);
}

/// The old run died between its last page and recording itself as applied.
#[tokio::test]
async fn an_old_cursor_with_nothing_after_it_is_finished() {
    let dir = tempfile::tempdir().unwrap();
    let (_faulty, backend, cipher) = people(dir.path()).await;
    assert!(rename(&backend, &cipher).await.unwrap().is_clean());
    let (_, etag) = backend.get(STATE_KEY).await.unwrap();
    assert_eq!(backend.delete_cas(STATE_KEY, &etag.unwrap()).await.unwrap(), Cas::Ok);
    store_page_cursor(backend.as_ref(), &cipher, 1, "d").await;

    let report = rename(&backend, &cipher).await.unwrap();
    assert_eq!((report.ran, report.scanned), (true, 0));
    assert_all_migrated_once(&backend, &cipher).await;
}

/// Saving the record for the history of version 1 would store the old cursor
/// of version 2 in the current format, and the next run would trust it.
#[tokio::test]
async fn a_history_pass_does_not_pass_an_old_cursor_off_as_a_new_one() {
    let dir = tempfile::tempdir().unwrap();
    let (_faulty, backend, cipher) = people(dir.path()).await;
    PEOPLE.delete(backend.as_ref(), &cipher, "d").await.unwrap();
    store_page_cursor(backend.as_ref(), &cipher, 2, "a").await;
    let before = raw_people(&backend).await;

    let err = rename_history(&backend, &cipher, 1).await.unwrap_err().to_string();
    assert!(err.contains("0.6.3"), "{err}");
    assert_eq!(raw_people(&backend).await, before);
}

/// On any attempt, the last one included, and even if it lands after the entry
/// was read again.
#[tokio::test]
async fn a_conflict_with_this_runs_own_write_is_not_transformed_again() {
    for faults in [
        &[Fault::ConflictLanded][..],
        &[Fault::Conflict, Fault::Conflict, Fault::ConflictLanded],
        &[Fault::ConflictLate],
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (faulty, backend, cipher) = people(dir.path()).await;
        faulty.on_puts("people/b.json", faults);
        let report = rename(&backend, &cipher).await.unwrap();
        assert!(report.is_clean(), "{faults:?}: {report:?}");
        assert_eq!((report.scanned, report.rewritten), (4, 4), "{faults:?}");
        assert_all_migrated_once(&backend, &cipher).await;
    }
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
    assert_eq!(ErrorKind::of(&err), ErrorKind::Conflict, "{:#}", err);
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
    assert_eq!(ErrorKind::of(&err), ErrorKind::Conflict, "{:#}", err);
    assert!(err.to_string().contains("nothing was recorded"), "{err}");
    let state = schema_state(backend.as_ref(), &cipher, &PEOPLE).await.unwrap();
    assert_eq!(state, SchemaState::default());
}

const HISTORY: &str = "people/.history/";

/// [`people`] with two archived versions of `a`, one of `b` and one of a
/// deleted `d`, and the live entries already migrated.
async fn people_with_history(root: &Path) -> (Arc<Faulty>, Arc<dyn Backend>, Arc<Cipher>) {
    let (faulty, backend, cipher) = people(root).await;
    for (name, next) in [("a", "A2"), ("a", "A3"), ("b", "B2")] {
        let (_, etag) = PEOPLE.get::<Old>(backend.as_ref(), &cipher, name).await.unwrap();
        let next = Old {
            full_name: next.to_string(),
        };
        let cas = PEOPLE
            .put(backend.as_ref(), &cipher, name, &next, etag.as_deref())
            .await
            .unwrap();
        assert_eq!(cas, Cas::Ok);
    }
    PEOPLE.delete(backend.as_ref(), &cipher, "d").await.unwrap();
    assert!(rename(&backend, &cipher).await.unwrap().is_clean());
    (faulty, backend, cipher)
}

async fn rename_history(backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>, version: u32) -> Result<MigrationReport> {
    migrate_history::<Old, New, _>(backend.as_ref(), cipher, &PEOPLE, version, "rename", |old| {
        Ok(Rewrite::Write(New { display: old.full_name }))
    })
    .await
}

/// The archives' keys, without their timestamps.
async fn archives(backend: &Arc<dyn Backend>) -> Vec<String> {
    let mut keys = list_all_keys(backend.as_ref(), HISTORY).await.unwrap();
    keys.retain(|key| !key.ends_with(".meta.json"));
    keys.sort();
    keys
}

/// Every object under `.history/`, timestamps included.
async fn raw_history(backend: &Arc<dyn Backend>) -> Vec<(String, Vec<u8>)> {
    let mut objects = Vec::new();
    for key in list_all_keys(backend.as_ref(), HISTORY).await.unwrap() {
        let body = backend.get(&key).await.unwrap().0;
        objects.push((key, body));
    }
    objects.sort();
    objects
}

async fn assert_history_migrated_once(backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>) {
    let mut values = Vec::new();
    for key in archives(backend).await {
        let (value, _) = get_json::<New>(backend.as_ref(), &key, cipher).await.unwrap();
        values.push(value.display);
    }
    values.sort();
    assert_eq!(values, ["A", "A2", "B", "D"]);
    let state = schema_state(backend.as_ref(), cipher, &PEOPLE).await.unwrap();
    assert_eq!((state.version, state.applied.len()), (1, 1));
    assert_eq!(state.history_in_progress, None);
    assert_eq!(state.history_applied.len(), 1);
    assert_eq!(state.history_applied[0].entries_rewritten, 4);
}

#[tokio::test]
async fn a_rewritten_history_restores_in_the_new_shape() {
    let dir = tempfile::tempdir().unwrap();
    let (_faulty, backend, cipher) = people_with_history(dir.path()).await;
    let before = raw_history(&backend).await;

    let report = rename_history(&backend, &cipher, 1).await.unwrap();
    assert!(report.ran && report.is_clean(), "{report:?}");
    assert_eq!((report.scanned, report.rewritten), (4, 4));
    assert_history_migrated_once(&backend, &cipher).await;

    let after = raw_history(&backend).await;
    for ((key, old), (_, new)) in before.iter().zip(&after) {
        assert_eq!(old == new, key.ends_with(".meta.json"), "{key}");
    }
    PEOPLE.restore::<New>(backend.as_ref(), &cipher, "d").await.unwrap();
    let (restored, _) = PEOPLE.get::<New>(backend.as_ref(), &cipher, "d").await.unwrap();
    assert_eq!(restored.unwrap().display, "D");
}

#[tokio::test]
async fn a_second_history_pass_does_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (_faulty, backend, cipher) = people_with_history(dir.path()).await;
    assert!(rename_history(&backend, &cipher, 1).await.unwrap().is_clean());

    let before = raw_history(&backend).await;
    let second = rename_history(&backend, &cipher, 1).await.unwrap();
    assert_eq!(second, MigrationReport::default());
    assert_eq!(raw_history(&backend).await, before);
    assert_history_migrated_once(&backend, &cipher).await;
}

/// Whichever write a history pass dies on, and whether or not it landed.
#[tokio::test]
async fn a_history_pass_that_dies_on_any_write_resumes_without_repeating_one() {
    for fault in [Fault::Fail, Fault::FailLanded] {
        let mut skipped = 0;
        loop {
            let dir = tempfile::tempdir().unwrap();
            let (faulty, backend, cipher) = people_with_history(dir.path()).await;
            faulty.after_puts(skipped, fault);
            let died = rename_history(&backend, &cipher, 1).await.is_err();
            if faulty.disarm() {
                assert!(!died);
                break;
            }
            assert!(died, "{fault:?} after {skipped} writes went unnoticed");
            assert!(rename_history(&backend, &cipher, 1).await.unwrap().is_clean());
            assert_history_migrated_once(&backend, &cipher).await;
            skipped += 1;
        }
        assert!(skipped > 4, "every archive's write was covered");
    }
}

#[tokio::test]
async fn a_conflicted_archive_keeps_the_history_pass_open() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people_with_history(dir.path()).await;
    let second = archives(&backend).await.swap_remove(1);

    faulty.on_put(&second, 3, Fault::Conflict);
    let first = rename_history(&backend, &cipher, 1).await.unwrap();
    assert_eq!(first.conflicted, [second]);
    let state = schema_state(backend.as_ref(), &cipher, &PEOPLE).await.unwrap();
    assert!(state.history_applied.is_empty() && state.history_in_progress.is_some());

    assert!(rename_history(&backend, &cipher, 1).await.unwrap().is_clean());
    assert_history_migrated_once(&backend, &cipher).await;
}

/// More timestamps and archives than one listing page holds.
#[tokio::test]
async fn a_history_spanning_several_pages_is_rewritten_whole() {
    let dir = tempfile::tempdir().unwrap();
    let (_faulty, backend, cipher) = people(dir.path()).await;
    for n in 0..110 {
        let (_, etag) = PEOPLE.get::<Old>(backend.as_ref(), &cipher, "a").await.unwrap();
        let next = Old {
            full_name: format!("A{n}"),
        };
        assert_eq!(
            PEOPLE
                .put(backend.as_ref(), &cipher, "a", &next, etag.as_deref())
                .await
                .unwrap(),
            Cas::Ok
        );
    }
    assert!(rename(&backend, &cipher).await.unwrap().is_clean());

    let report = rename_history(&backend, &cipher, 1).await.unwrap();
    assert_eq!((report.scanned, report.rewritten), (110, 110));
    for key in archives(&backend).await {
        let (value, _) = get_json::<New>(backend.as_ref(), &key, &cipher).await.unwrap();
        assert!(value.display.starts_with('A'), "{key}");
    }
}

#[tokio::test]
async fn migrating_the_entries_alone_leaves_their_history_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let (_faulty, backend, cipher) = people(dir.path()).await;
    PEOPLE.delete(backend.as_ref(), &cipher, "d").await.unwrap();
    let before = raw_history(&backend).await;
    assert!(!before.is_empty());

    assert!(rename(&backend, &cipher).await.unwrap().is_clean());
    assert_eq!(raw_history(&backend).await, before);
    let state = schema_state(backend.as_ref(), &cipher, &PEOPLE).await.unwrap();
    assert!(state.history_applied.is_empty() && state.history_in_progress.is_none());
}

#[tokio::test]
async fn a_history_pass_out_of_order_is_refused_with_nothing_rewritten() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people_with_history(dir.path()).await;
    let before = raw_history(&backend).await;

    let err = rename_history(&backend, &cipher, 0).await.unwrap_err();
    assert_eq!(ErrorKind::of(&err), ErrorKind::InvalidInput, "{:#}", err);
    assert!(err.to_string().contains("version 0"), "{err}");
    let err = rename_history(&backend, &cipher, 2).await.unwrap_err();
    assert!(err.to_string().contains("run migrate_entries"), "{err}");

    baseline(backend.as_ref(), &cipher, &PEOPLE, 3, "adopted")
        .await
        .unwrap();
    faulty.on_put(&archives(&backend).await[0], 1, Fault::Fail);
    assert!(rename_history(&backend, &cipher, 1).await.is_err());
    let err = rename_history(&backend, &cipher, 3).await.unwrap_err();
    assert_eq!(ErrorKind::of(&err), ErrorKind::Conflict, "{:#}", err);
    assert!(err.to_string().contains("unfinished history pass"), "{err}");
    assert_eq!(raw_history(&backend).await, before);

    assert!(rename_history(&backend, &cipher, 1).await.unwrap().is_clean());
    assert!(label_history(&backend, &cipher, 3).await.unwrap().is_clean());
    let before = raw_history(&backend).await;
    let err = label_history(&backend, &cipher, 2).await.unwrap_err();
    assert!(err.to_string().contains("past version 2"), "{err}");
    assert_eq!(raw_history(&backend).await, before);
}

/// `display` renamed again.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct Newer {
    label: String,
}

fn label(new: New) -> Result<Rewrite<Newer>> {
    Ok(Rewrite::Write(Newer { label: new.display }))
}

async fn label_history(backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>, version: u32) -> Result<MigrationReport> {
    migrate_history::<New, Newer, _>(backend.as_ref(), cipher, &PEOPLE, version, "label", label).await
}

async fn restored_label(backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>, name: &str) -> String {
    PEOPLE.restore::<Newer>(backend.as_ref(), cipher, name).await.unwrap();
    let (value, _) = PEOPLE.get::<Newer>(backend.as_ref(), cipher, name).await.unwrap();
    value.unwrap().label
}

/// What was archived before version 1 is in neither shape version 2 knows.
#[tokio::test]
async fn a_history_pass_over_archives_an_earlier_one_skipped_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (_faulty, backend, cipher) = people_with_history(dir.path()).await;
    assert!(
        migrate_entries::<New, Newer, _>(backend.as_ref(), &cipher, &PEOPLE, 2, "label", label)
            .await
            .unwrap()
            .is_clean()
    );
    let before = raw_history(&backend).await;

    let err = label_history(&backend, &cipher, 2).await.unwrap_err().to_string();
    assert!(err.contains("Run migrate_history for version 1 first"), "{err}");
    assert_eq!(raw_history(&backend).await, before);

    assert!(rename_history(&backend, &cipher, 1).await.unwrap().is_clean());
    assert_eq!(label_history(&backend, &cipher, 2).await.unwrap().rewritten, 4);
    assert_eq!(restored_label(&backend, &cipher, "d").await, "D");
}

/// With nothing archived before version 1, its history pass had nothing to do.
#[tokio::test]
async fn an_earlier_migration_without_a_history_pass_only_matters_to_older_archives() {
    let dir = tempfile::tempdir().unwrap();
    let (_faulty, backend, cipher) = people(dir.path()).await;
    assert!(rename(&backend, &cipher).await.unwrap().is_clean());
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    PEOPLE.delete(backend.as_ref(), &cipher, "d").await.unwrap();
    assert!(
        migrate_entries::<New, Newer, _>(backend.as_ref(), &cipher, &PEOPLE, 2, "label", label)
            .await
            .unwrap()
            .is_clean()
    );

    assert_eq!(label_history(&backend, &cipher, 2).await.unwrap().rewritten, 1);
    assert_eq!(restored_label(&backend, &cipher, "d").await, "D");
}

/// Nothing tells which shape such an archive is in, and a wrong guess would destroy
/// it. The history pass that was skipped needs no dates.
#[tokio::test]
async fn an_archive_whose_time_cannot_be_read_needs_the_history_pass_that_was_skipped() {
    for (newer, kind) in [(false, ErrorKind::Corrupt), (true, ErrorKind::Config)] {
        let dir = tempfile::tempdir().unwrap();
        let (_faulty, backend, cipher) = people(dir.path()).await;
        assert!(rename(&backend, &cipher).await.unwrap().is_clean());
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        PEOPLE.delete(backend.as_ref(), &cipher, "d").await.unwrap();
        assert!(
            migrate_entries::<New, Newer, _>(backend.as_ref(), &cipher, &PEOPLE, 2, "label", label)
                .await
                .unwrap()
                .is_clean()
        );
        let mut times = list_all_keys(backend.as_ref(), HISTORY).await.unwrap();
        times.retain(|key| key.ends_with(".meta.json"));
        let [time] = times.try_into().unwrap();
        let (_, etag) = backend.get(&time).await.unwrap();
        let record = serde_json::json!({ "format": 2, "archived_at_ms": 1 });
        let replaced = if newer {
            put_json(backend.as_ref(), &time, &record, etag.as_deref(), &cipher).await
        } else {
            backend.put_cas(&time, b"damaged".to_vec(), etag.as_deref()).await
        };
        assert_eq!(replaced.unwrap(), Cas::Ok);
        let before = raw_history(&backend).await;

        let error = label_history(&backend, &cipher, 2).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), kind, "{error:#}");
        let told = error.to_string();
        assert!(told.contains("Run migrate_history for version 1 first"), "{told}");
        assert_eq!(raw_history(&backend).await, before);

        // It was archived after version 1, so it is in that shape already.
        let kept = migrate_history::<Old, New, _>(backend.as_ref(), &cipher, &PEOPLE, 1, "rename", |old| {
            assert_eq!(old.full_name, "");
            Ok(Rewrite::Keep)
        })
        .await;
        assert!(kept.unwrap().is_clean());
        assert_eq!(raw_history(&backend).await, before);
        assert_eq!(label_history(&backend, &cipher, 2).await.unwrap().rewritten, 1);
        assert_eq!(restored_label(&backend, &cipher, "d").await, "D");
    }
}

/// An unfinished history pass and a later migration of the entries share the
/// record, and neither may drop the other's part of it.
#[tokio::test]
async fn an_unfinished_history_pass_survives_the_next_migration() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people_with_history(dir.path()).await;
    faulty.on_put(&archives(&backend).await[2], 1, Fault::FailLanded);
    assert!(rename_history(&backend, &cipher, 1).await.is_err());

    assert!(
        migrate_entries::<New, New, _>(backend.as_ref(), &cipher, &PEOPLE, 2, "upper", |new| {
            Ok(Rewrite::Write(new))
        })
        .await
        .unwrap()
        .is_clean()
    );

    let report = rename_history(&backend, &cipher, 1).await.unwrap();
    assert_eq!((report.scanned, report.rewritten), (1, 1), "only the last was left");
    let state = schema_state(backend.as_ref(), &cipher, &PEOPLE).await.unwrap();
    assert_eq!((state.version, state.history_applied[0].version), (2, 1));
    assert_eq!(state.history_applied[0].entries_rewritten, 4);
}

/// Forgetting the cursor would make the next run transform `a` and `b` again,
/// so only asking for that by name does it.
#[tokio::test]
async fn an_unfinished_migration_is_only_dropped_by_abandoning_it() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, backend, cipher) = people(dir.path()).await;
    faulty.on_put("people/c.json", 1, Fault::Fail);
    rename(&backend, &cipher).await.unwrap_err();
    let before = schema_state(backend.as_ref(), &cipher, &PEOPLE).await.unwrap();

    let err = baseline(backend.as_ref(), &cipher, &PEOPLE, 3, "adopted")
        .await
        .unwrap_err();
    assert_eq!(ErrorKind::of(&err), ErrorKind::Conflict, "{:#}", err);
    assert!(err.to_string().contains("abandon_migration"), "{err:#}");
    assert_eq!(schema_state(backend.as_ref(), &cipher, &PEOPLE).await.unwrap(), before);

    let err = abandon_migration(backend.as_ref(), &cipher, &PEOPLE, 2)
        .await
        .unwrap_err();
    assert_eq!(ErrorKind::of(&err), ErrorKind::NotFound, "{:#}", err);
    let abandoned = abandon_migration(backend.as_ref(), &cipher, &PEOPLE, 1).await.unwrap();
    assert_eq!(Some(abandoned), before.in_progress);
    let state = schema_state(backend.as_ref(), &cipher, &PEOPLE).await.unwrap();
    assert_eq!((state.version, state.in_progress), (0, None));

    baseline(backend.as_ref(), &cipher, &PEOPLE, 3, "adopted")
        .await
        .unwrap();
}
