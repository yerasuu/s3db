//! Object keys and entry names can be personal data or secrets, so nothing
//! logged at info level or above may carry one (CWE-532).

#![allow(deprecated)]

mod log_capture;

use anyhow::Result;
use s3db::backend::permanent;
use s3db::backup::{
    BackupOptions, Destination, OnExisting, RestoreOptions, Source, backup_collection, restore_collection,
};
use s3db::{Backend, Cas, Cipher, DeleteOutcome, LocalBackend, LocalEngine, LocalParams, SpooledBackend};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

/// `crate::not_over_ballots!(why, test)`: a test that `s3_semantics`, which mounts this file over ballots, ignores. By
/// the path it is the one of that binary there, and this one where this file is the binary.
#[allow(unused_macros)]
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}
#[allow(unused_imports)]
pub(crate) use not_over_ballots;

/// Every event as its level and its fields in one line.
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<(Level, String)>>>);

struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        write!(self.0, "{}={value:?} ", field.name()).unwrap();
    }
}

impl Subscriber for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut line = Line(String::new());
        event.record(&mut line);
        self.0.lock().unwrap().push((*event.metadata().level(), line.0));
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// Refuses every write with an error that quotes the key twice, as the real
/// drivers do: in the context and in the I/O failure under it.
#[derive(Debug)]
struct Refusing;

#[async_trait::async_trait]
impl Backend for Refusing {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, _: &str) -> Result<(Vec<u8>, Option<String>)> {
        Ok((Vec::new(), None))
    }
    async fn put_cas(&self, key: &str, _: Vec<u8>, _: Option<&str>) -> Result<Cas> {
        let io = std::io::Error::new(std::io::ErrorKind::PermissionDenied, format!("{key} refused"));
        Err(permanent(anyhow::Error::from(io).context(format!("writing {key}"))))
    }
    async fn delete(&self, _: &str) -> Result<DeleteOutcome> {
        unimplemented!("not used")
    }
    async fn delete_cas(&self, _: &str, _: &str) -> Result<Cas> {
        unimplemented!("not used")
    }
    async fn delete_many(&self, _: &[String]) -> Result<DeleteOutcome> {
        unimplemented!("not used")
    }
    async fn list_prefix(&self, _: &str) -> Result<Vec<(String, u64)>> {
        unimplemented!("not used")
    }
    async fn get_range(&self, _: &str, _: u64, _: u64) -> Result<Vec<u8>> {
        unimplemented!("not used")
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, _: &str, _: &std::path::Path) -> Result<()> {
        unimplemented!("not used")
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, _: &str, _: &std::path::Path) -> Result<()> {
        unimplemented!("not used")
    }
}

crate::not_over_ballots! {
    "it breaks an object of the files engine on disk",
#[tokio::test]
async fn warnings_name_the_area_of_a_key_but_never_the_key() {
    let capture = Capture::default();
    let _guard = log_capture::set_default(capture.clone());

    // A queued write that the store turns down again.
    let spool = tempfile::tempdir().unwrap();
    let spooled = SpooledBackend::new(Arc::new(Refusing), spool.path());
    let key = "people/alice@example.com";
    spooled.enqueue(key, b"v".to_vec(), None).await.unwrap();
    assert_eq!(spooled.recover_pending().await.unwrap().still_pending, 1);

    // A delete the local driver can only report as unconfirmed: a directory
    // sits where the object's file was.
    let dir = tempfile::tempdir().unwrap();
    let local = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Files,
    ));
    let key = "repos/alice-secret-project";
    assert_eq!(local.put_cas(key, b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    std::fs::remove_file(dir.path().join(key)).unwrap();
    std::fs::create_dir(dir.path().join(key)).unwrap();
    assert_eq!(local.delete(key).await.unwrap().confirmed, 0);

    let events = capture.0.lock().unwrap();
    let reported: Vec<&str> = events
        .iter()
        .filter(|(level, _)| *level <= Level::INFO)
        .map(|(_, line)| line.as_str())
        .collect();
    for line in &reported {
        assert!(!line.contains("alice"), "a key reached the log: {line}");
    }
    let has = |parts: [&str; 2]| reported.iter().any(|line| parts.iter().all(|part| line.contains(part)));
    assert!(has(["pending write rejected", "people/#"]), "{reported:?}");
    assert!(has(["pending write rejected", "permission denied"]), "{reported:?}");
    assert!(has(["couldn't delete key", "key=repos/#"]), "{reported:?}");
    // Debug level is opted into, and keeps what is needed to find the cause.
    assert!(
        events
            .iter()
            .any(|(level, line)| *level == Level::DEBUG && line.contains("writing people/alice@example.com")),
        "the full error must still be available at debug level"
    );
}
}

crate::not_over_ballots! {
    "what refuses the write is a local directory that holds the other engine",
/// Nobody finds out otherwise that a queued write waits for somebody to act.
#[tokio::test]
async fn a_queued_write_that_retrying_will_not_fix_is_a_warning() {
    let capture = Capture::default();
    let _guard = log_capture::set_default(capture.clone());
    let dir = tempfile::tempdir().unwrap();
    let params = |engine| LocalParams::new(dir.path().join("data").to_string_lossy().into_owned(), engine);
    // Data of the other engine makes this one refuse until the configuration
    // changes, which keeps the write queued: one to a key it could
    // never hold is set aside.
    let redb = LocalBackend::new(&params(LocalEngine::Redb));
    assert_eq!(redb.put_cas("seed", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    drop(redb);
    let local = LocalBackend::new(&params(LocalEngine::Files));
    let spooled = SpooledBackend::new(Arc::new(local), dir.path().join("spool"));
    spooled.enqueue("people/alice", b"v".to_vec(), None).await.unwrap();

    assert_eq!(spooled.recover_pending().await.unwrap().still_pending, 1);

    let events = capture.0.lock().unwrap();
    let warnings: Vec<_> = events.iter().filter(|(level, _)| *level == Level::WARN).collect();
    assert!(
        warnings
            .iter()
            .any(|(_, line)| line.contains("pending write rejected") && line.contains("people/#")),
        "{warnings:?}"
    );
    assert!(!warnings.iter().any(|(_, line)| line.contains("alice")), "{warnings:?}");
}
}

/// Its keys stay and its record goes, so the log is what tells the owner that
/// there may be half a batch to clean up.
#[tokio::test]
async fn an_old_transaction_that_is_given_up_is_a_warning() {
    let capture = Capture::default();
    let _guard = log_capture::set_default(capture.clone());
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::from_key(&[7; 32], s3db::CipherAlgorithm::default());
    let record = serde_json::json!({
        "txn_id": "old",
        "status": "Preparing",
        "started_at_ms": 1,
        "ops": [{ "key": "people/alice", "value": 1 }],
    });
    assert_eq!(
        s3db::put_json(&backend, ".conf/txn/old.json", &record, None, &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );

    s3db::txn::recover_stale(&backend, &cipher, Duration::ZERO)
        .await
        .unwrap();

    let events = capture.0.lock().unwrap();
    let logged = |at: Level, part: &str| events.iter().any(|(level, line)| *level == at && line.contains(part));
    assert!(logged(Level::WARN, "may be half applied"), "{events:?}");
    assert!(!logged(Level::WARN, "alice"), "{events:?}");
    assert!(logged(Level::DEBUG, "people/alice"), "{events:?}");
}

/// The version it belongs to is kept forever, which nothing else tells.
#[tokio::test]
async fn a_history_time_that_cannot_be_read_is_a_warning() {
    let capture = Capture::default();
    let _guard = log_capture::set_default(capture.clone());
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::from_key(&[7; 32], s3db::CipherAlgorithm::default());
    for file in ["v1.json", "v1.meta.json", "v2.meta.json"] {
        let key = format!("people/.history/alice/{file}");
        assert_eq!(backend.put_cas(&key, b"damaged".to_vec(), None).await.unwrap(), Cas::Ok);
    }
    let newer = "people/.history/alice/v3.meta.json";
    let record = serde_json::json!({ "format": 2, "archived_at_ms": 1 });
    assert_eq!(
        s3db::put_json(&backend, newer, &record, None, &cipher).await.unwrap(),
        Cas::Ok
    );
    let mut config = s3db::GcConfig::default();
    config.history_max_age = Some(Duration::ZERO);

    let people = s3db::Collection::new("people");
    let report = s3db::gc::sweep(&backend, &cipher, &people, &config).await.unwrap();

    assert_eq!(
        (report.history_times_unreadable, report.history_times_newer_format),
        (2, 1)
    );
    let events = capture.0.lock().unwrap();
    let warnings: Vec<_> = events.iter().filter(|(level, _)| *level == Level::WARN).collect();
    let reported = |(_, line): &&&(Level, String)| line.contains("couldn't read the time of an archived version");
    assert_eq!(warnings.iter().filter(reported).count(), 2, "{warnings:?}");
    let newer = |(_, line): &&&(Level, String)| line.contains("a newer version of s3db wrote the time");
    assert_eq!(warnings.iter().filter(newer).count(), 1, "{warnings:?}");
    assert!(!warnings.iter().any(|(_, line)| line.contains("alice")), "{warnings:?}");
    for version in ["v1", "v2", "v3"] {
        let key = format!("people/.history/alice/{version}.meta.json");
        assert!(
            events
                .iter()
                .any(|(level, line)| *level == Level::DEBUG && line.contains(&key)),
            "{events:?}"
        );
    }
}

/// The parts of its blob are kept forever, and a caller may not look at the report.
#[tokio::test]
async fn a_blob_that_an_orphan_sweep_cannot_judge_is_a_warning() {
    let capture = Capture::default();
    let _guard = log_capture::set_default(capture.clone());
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ));
    let cipher = Cipher::from_key(&[7; 32], s3db::CipherAlgorithm::default());
    let (manifest, stray) = ("people/alice.json", "people/.parts/.alice/g/0000");
    for key in [manifest, "people/.parts/alice/0000000000001-deadbeef/0000", stray] {
        assert_eq!(backend.put_cas(key, b"damaged".to_vec(), None).await.unwrap(), Cas::Ok);
    }

    let report = s3db::Blob::new("people")
        .sweep_all_orphan_parts(&backend, &cipher, s3db::MIN_ORPHAN_PART_AGE)
        .await
        .unwrap();

    assert_eq!(report.unreadable.total(), 2, "{report:?}");
    let events = capture.0.lock().unwrap();
    let warnings: Vec<_> = events.iter().filter(|(level, _)| *level == Level::WARN).collect();
    let reported = |(_, line): &&&(Level, String)| line.contains("couldn't tell which parts of a blob are in use");
    assert_eq!(warnings.iter().filter(reported).count(), 2, "{warnings:?}");
    assert!(!warnings.iter().any(|(_, line)| line.contains("alice")), "{warnings:?}");
    for key in [manifest, stray] {
        assert!(
            events
                .iter()
                .any(|(level, line)| *level == Level::DEBUG && line.contains(key)),
            "{events:?}"
        );
    }
}

/// Whoever is to remove one needs its key, which the debug log has.
#[tokio::test]
async fn a_snapshot_lease_that_cannot_be_read_is_a_warning() {
    let capture = Capture::default();
    let _guard = log_capture::set_default(capture.clone());
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::from_key(&[7; 32], s3db::CipherAlgorithm::default());
    let key = ".conf/snapshots/alice.json";
    assert_eq!(backend.put_cas(key, b"damaged".to_vec(), None).await.unwrap(), Cas::Ok);
    let people = s3db::Collection::new("people");

    for (max_age, message) in [
        (Duration::from_secs(60), "keeping the archived versions it may need"),
        (Duration::ZERO, "too old by now to protect archived versions"),
    ] {
        let config = s3db::GcConfig::default().with_unreadable_lease_max_age(max_age);
        let report = s3db::gc::sweep(&backend, &cipher, &people, &config).await.unwrap();
        assert!(!report.is_complete(), "the lease is unreadable: {report:?}");

        let events = std::mem::take(&mut *capture.0.lock().unwrap());
        let warnings: Vec<_> = events
            .iter()
            .filter(|(level, line)| *level == Level::WARN && line.contains("snapshot lease"))
            .collect();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].1.contains(message), "{warnings:?}");
        assert!(!warnings[0].1.contains("alice"), "{warnings:?}");
        assert!(
            events
                .iter()
                .any(|(level, line)| *level == Level::DEBUG && line.contains(key)),
            "{events:?}"
        );
    }
}

crate::not_over_ballots! {
    "S3 can store the key that the files engine cannot, so nothing is set aside",
/// The object is what has to be found, and its name says nothing of the key.
#[tokio::test]
async fn a_value_set_aside_is_a_warning_naming_its_object() {
    let capture = Capture::default();
    let _guard = log_capture::set_default(capture.clone());
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::from_key(&[7; 32], s3db::CipherAlgorithm::default());
    let key = "people//alice";
    let record = serde_json::json!({
        "txn_id": "00",
        "status": "Committed",
        "started_at_ms": 1,
        "ops": [{ "key": key, "value": 1, "expected_etag": null }],
    });
    let lock = serde_json::json!({ "txn_id": "00", "acquired_at_ms": 1 });
    let encoded = base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, key);
    for (key, value) in [
        (".conf/txn-update/00.json", record),
        (&format!(".conf/txn-update/.locks/{encoded}.json"), lock),
    ] {
        assert_eq!(
            s3db::put_json(&backend, key, &value, None, &cipher).await.unwrap(),
            Cas::Ok
        );
    }

    s3db::recover_stale_updates(&backend, &cipher, Duration::ZERO)
        .await
        .unwrap();

    let events = capture.0.lock().unwrap();
    let logged = |part: &str| {
        events
            .iter()
            .any(|(level, line)| *level == Level::WARN && line.contains(part))
    };
    assert!(logged(".conf/txn-update-aborted/00-0.json"), "{events:?}");
    assert!(logged("people/#"), "{events:?}");
    assert!(!logged("alice"), "{events:?}");
}
}

/// If a process dies there, the log is what says that it happened.
#[tokio::test]
async fn overwriting_a_plain_write_is_logged_without_its_name() {
    let capture = Capture::default();
    let _guard = log_capture::set_default(capture.clone());
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::from_key(&[7; 32], s3db::CipherAlgorithm::default());
    let key = "people/alice";
    let record = serde_json::json!({
        "txn_id": "00",
        "status": "Committed",
        "started_at_ms": 1,
        "ops": [{ "key": key, "value": 1, "expected_etag": null }],
    });
    let lock = serde_json::json!({ "txn_id": "00", "acquired_at_ms": 1 });
    let encoded = base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, key);
    for (key, value) in [
        (".conf/txn-update/00.json", record),
        (&format!(".conf/txn-update/.locks/{encoded}.json"), lock),
        (key, serde_json::json!(99)),
    ] {
        let stored = s3db::put_json(&backend, key, &value, None, &cipher).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
    }

    let report = s3db::recover_stale_updates(&backend, &cipher, Duration::ZERO)
        .await
        .unwrap();

    let copy = &report.kept_copies.kept()[0];
    let events = capture.0.lock().unwrap();
    let logged = events
        .iter()
        .find(|(level, line)| *level == Level::WARN && line.contains(copy.as_str()));
    let (_, line) = logged.unwrap();
    assert!(line.contains("people/#") && !line.contains("alice"), "{line}");
}

/// Each goes on over a record it can't read, so the warning is all that says why: the
/// cause has to be in it, and the name still not.
#[tokio::test]
async fn going_on_over_an_unreadable_record_says_why() {
    let capture = Capture::default();
    let _guard = log_capture::set_default(capture.clone());
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::from_key(&[7; 32], s3db::CipherAlgorithm::default());
    let people = s3db::Collection::new("people");
    assert_eq!(
        people.put(&backend, &cipher, "alice", &1u32, None).await.unwrap(),
        Cas::Ok
    );
    let _ = backup_collection(
        Source::new(&backend, &cipher),
        Destination::new(&backend, &cipher),
        &people,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap();

    // A deadline, and the tombstone of a delete made since the backup, both damaged.
    people.delete(&backend, &cipher, "alice").await.unwrap();
    let (tombstone, _) = backend.list_prefix("people/.deleted/").await.unwrap().remove(0);
    for key in [&tombstone, "people/.expiry-at/alice.json", "files/alice.json"] {
        let (_, etag) = backend.get(key).await.unwrap();
        let damaged = backend.put_cas(key, b"damaged".to_vec(), etag.as_deref()).await;
        assert_eq!(damaged.unwrap(), Cas::Ok);
    }
    capture.0.lock().unwrap().clear();

    let _ = restore_collection(
        Source::new(&backend, &cipher),
        Destination::new(&backend, &cipher),
        &people,
        "daily",
        RestoreOptions::default().on_existing(OnExisting::Overwrite),
    )
    .await
    .unwrap();
    assert!(
        s3db::Blob::new("files")
            .delete(&backend, &cipher, "alice")
            .await
            .unwrap()
            .is_complete()
    );

    let events = capture.0.lock().unwrap();
    for message in [
        "replacing a deadline that can't be read",
        "couldn't read the tombstone of a restored entry",
        "deleting a blob whose manifest can't be read",
    ] {
        let warnings: Vec<_> = events
            .iter()
            .filter(|(level, line)| *level == Level::WARN && line.contains(message))
            .collect();
        assert!(!warnings.is_empty(), "{message}: {events:?}");
        for (_, line) in warnings {
            assert!(line.contains("cause=see the debug log"), "{line}");
            assert!(!line.contains("alice"), "{line}");
        }
    }
    for key in [&tombstone, "people/.expiry-at/alice.json", "files/alice.json"] {
        let explained = |(level, line): &(Level, String)| {
            *level == Level::DEBUG && line.contains("full error") && line.contains(key)
        };
        assert!(events.iter().any(explained), "{key}: {events:?}");
    }
}
