//! What is stored is encrypted because it may be personal data or a secret, so
//! an error about not decoding it must say what is wrong without quoting it
//! (CWE-209, CWE-532).

mod log_capture;

use s3db::bootstrap::get_or_create_cipher;
use s3db::key_rotation::get_or_create_keyring;
use s3db::migrate::{migrate_entries, migrate_history};
use s3db::{
    Acknowledge, Backend, Cas, Cipher, CipherAlgorithm, Collection, ColumnDef, CompressionStrategy, ErrorKind,
    LocalBackend, LocalEngine, LocalParams, Rewrite, Schema, SecondaryIndex, SecondaryLsmIndex, Segment, ShardedIndex,
    Table, TableConfig, ValueKind, WriterAccess, get_json, put_json,
};
use serde::de::{DeserializeOwned, Error as _};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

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

const NOTES: Collection = Collection::new("notes");
const KEY: &str = "notes/a.json";
const META: &str = ".conf/encryption.json";

fn backend(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7u8; 32], CipherAlgorithm::default())
}

/// Everything a caller can print of `error`.
fn shown(error: &anyhow::Error) -> String {
    let mut text = format!("{error}\n{error:#}\n{error:?}\n{error:#?}\n");
    for cause in error.chain() {
        writeln!(text, "{cause}\n{cause:?}\n{cause:#?}").unwrap();
    }
    text
}

#[track_caller]
fn assert_hides(error: &anyhow::Error, secret: &str) {
    let text = shown(error);
    assert!(!text.contains(secret), "{secret} is in the error: {text}");
}

/// The error of reading `stored` as a `T`.
async fn misread<T: DeserializeOwned + Default>(stored: &impl Serialize) -> anyhow::Error {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let written = put_json(&backend, KEY, stored, None, &cipher()).await.unwrap();
    assert_eq!(written, Cas::Ok);
    let Err(error) = get_json::<T>(&backend, KEY, &cipher()).await else {
        panic!("it was read")
    };
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert!(error.to_string().contains(KEY), "which object? {error:#}");
    error
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Account {
    owner: String,
    balance: u32,
}

#[derive(Debug, Default, Deserialize)]
enum Plan {
    #[default]
    Free,
    #[serde(untagged)]
    Paid { _seats: u32 },
}

#[derive(Debug, Default, Deserialize)]
enum Closed {
    #[default]
    Open,
}

/// A type of the caller's whose own error quotes what it was given.
#[derive(Debug, Default)]
struct Checked;

impl<'de> Deserialize<'de> for Checked {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Err(D::Error::custom(format!("missing field `{text}`")))
    }
}

#[tokio::test]
async fn a_value_of_another_type_is_not_quoted() {
    const SECRET: &str = "hunter2, expected hunter2";
    assert_hides(&misread::<u64>(&SECRET).await, "hunter2");
    assert_hides(&misread::<Vec<u32>>(&SECRET).await, "hunter2");
    assert_hides(&misread::<Closed>(&SECRET).await, "hunter2");
    assert_hides(&misread::<Plan>(&SECRET).await, "hunter2");
    assert_hides(&misread::<Checked>(&SECRET).await, "hunter2");
    assert_hides(&misread::<String>(&987_654_321u64).await, "987654321");
    assert_hides(&misread::<String>(&-987_654_321i64).await, "987654321");
    assert_hides(&misread::<String>(&98765.4321f64).await, "98765.4321");
    // One byte, which the decoder names as a marker in some places and not others.
    assert_hides(&misread::<String>(&93u8).await, "93");
    assert_hides(&misread::<Account>(&93u8).await, "93");
    assert_hides(&misread::<Closed>(&93u8).await, "93");
    assert_hides(&misread::<Closed>(&-27i8).await, "27");
    assert_hides(&misread::<Closed>(&true).await, "rue");
    assert_hides(&misread::<String>(&true).await, "true");
}

#[tokio::test]
async fn a_stored_field_name_is_not_quoted() {
    let error = misread::<Account>(&json!({"hunter2": 1})).await;
    assert_hides(&error, "hunter2");
    assert!(format!("{error:#}").contains("unknown field"), "{error:#}");
}

#[tokio::test]
async fn what_is_wrong_is_still_said() {
    let error = format!("{:#}", misread::<Account>(&json!({"owner": "ana"})).await);
    assert!(error.contains("missing field `balance`"), "{error}");
    let error = format!("{:#}", misread::<Account>(&"hunter2").await);
    assert!(error.contains("invalid type: string"), "{error}");
    let error = format!("{:#}", misread::<Account>(&json!({"owner": 5, "balance": 1})).await);
    assert!(error.contains("invalid type: integer"), "{error}");
}

#[tokio::test]
async fn a_migration_does_not_quote_the_entry_or_its_own_record() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (backend(dir.path()), cipher());
    let keep = |value: u32| Ok(Rewrite::Write(value));
    let of_account = |account: Account| Ok(Rewrite::Write(account.balance));
    let etag = |found: (Vec<u8>, Option<String>)| found.1;

    assert_eq!(
        NOTES.put(&backend, &cipher, "a", &"hunter2", None).await.unwrap(),
        Cas::Ok
    );
    let current = etag(backend.get(KEY).await.unwrap());
    let written = NOTES.put(&backend, &cipher, "a", &1u32, current.as_deref()).await;
    assert_eq!(written.unwrap(), Cas::Ok);
    let report = migrate_entries::<u32, u32, _>(&backend, &cipher, &NOTES, 1, "v1", keep).await;
    assert!(report.unwrap().is_clean());
    // The archived version is the one in another shape.
    let error = migrate_history::<Account, u32, _>(&backend, &cipher, &NOTES, 1, "v1", of_account)
        .await
        .unwrap_err();
    assert_hides(&error, "hunter2");

    let current = etag(backend.get(KEY).await.unwrap());
    let written = put_json(&backend, KEY, &"hunter2", current.as_deref(), &cipher).await;
    assert_eq!(written.unwrap(), Cas::Ok);
    let error = migrate_entries::<Account, u32, _>(&backend, &cipher, &NOTES, 2, "v2", of_account)
        .await
        .unwrap_err();
    assert_hides(&error, "hunter2");
    assert!(format!("{error:#}").contains("invalid type: string"), "{error:#}");

    let state = "notes/.schema.json";
    let current = etag(backend.get(state).await.unwrap());
    let written = put_json(&backend, state, &"hunter2", current.as_deref(), &cipher).await;
    assert_eq!(written.unwrap(), Cas::Ok);
    let error = migrate_entries::<u32, u32, _>(&backend, &cipher, &NOTES, 2, "v2", keep)
        .await
        .unwrap_err();
    assert_hides(&error, "hunter2");
    assert!(error.downcast_ref::<serde_json::Error>().is_some(), "{error:?}");
}

/// The error of opening a bucket whose encryption config is `config`.
async fn unopened(config: &str, with_rotation: bool) -> anyhow::Error {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let written = backend.put_cas(META, config.as_bytes().to_vec(), None).await;
    assert_eq!(written.unwrap(), Cas::Ok);
    let error = if with_rotation {
        get_or_create_keyring(&backend, "pw", &HashMap::new()).await.err()
    } else {
        get_or_create_cipher(&backend, "pw").await.err()
    };
    error.expect("it was opened")
}

#[tokio::test]
async fn the_encryption_config_is_not_quoted() {
    let error = unopened("{\n  \"wrapped_key\": 987654321\n}", false).await;
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{:#}", error);
    assert_hides(&error, "987654321");
    let text = format!("{error:#}");
    assert!(text.contains("invalid type: integer at line 2 column"), "{text}");

    let error = unopened(r#"{"active_key_id": "k", "keys": "hunter2"}"#, true).await;
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{:#}", error);
    assert_hides(&error, "hunter2");

    // Not JSON at all: what the parser says of it is only where.
    let text = format!("{:#}", unopened("{\n  hunter2", false).await);
    assert!(text.contains("at line 2 column"), "{text}");
    assert!(!text.contains("hunter2"), "{text}");
}

/// A character outside base64 is named by its number, as is one of too many bits.
#[tokio::test]
async fn text_that_is_not_base64_is_not_quoted() {
    let error = unopened(
        r#"{"kdf_version": 1, "wrapped_key": "AAAA", "salt": "AAAA~AAA"}"#,
        false,
    )
    .await;
    assert_hides(&error, &b'~'.to_string());
    assert!(format!("{error:#}").contains("offset 4"), "{error:#}");
    let error = unopened(
        r#"{"kdf_version": 1, "wrapped_key": "AAAA", "salt": "AAAAAAZ="}"#,
        false,
    )
    .await;
    assert_hides(&error, "'Z'");
}

#[tokio::test]
async fn an_index_value_that_does_not_decode_is_not_quoted() {
    // Listed names that aren't base64 of a text, as another program could leave.
    // "aHVudGVy_w" is "hunter" and a 0xFF.
    for (name, secret) in [("aHVudGVy_w", "104"), ("aHVu~GVy", "126")] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = (backend(dir.path()), cipher());
        let index = || ShardedIndex::new("users", "email", Segment::Base64);
        assert!(index().claim_once(&backend, &cipher, "ana", &1u32).await.unwrap());
        let claimed = backend.list_prefix("users/email/").await.unwrap();
        let (sibling, _) = claimed.iter().find(|(key, _)| !key.contains("/.")).unwrap();
        let shard = sibling.rsplit_once('/').unwrap().0;
        let stray = format!("{shard}/{name}.json");
        assert_eq!(put_json(&backend, &stray, &1u32, None, &cipher).await.unwrap(), Cas::Ok);
        index().begin_rebalance(&backend, &cipher).await.unwrap();
        let error = index().complete_rebalance(&backend, &cipher).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
        assert_hides(&error, secret);
    }
}

fn table(bucket: &Arc<dyn Backend>, dir: &Path, wal: &str) -> TableConfig {
    TableConfig::new(bucket.clone(), cipher(), "rows/by_email", dir.join(wal))
}

/// Its keys hold the indexed values, sealed like any other value.
#[tokio::test]
async fn an_lsm_index_does_not_quote_a_key_it_cannot_split() {
    let dir = tempfile::tempdir().unwrap();
    let bucket: Arc<dyn Backend> = Arc::new(backend(&dir.path().join("bucket")));
    let rows = Table::open(
        table(&bucket, dir.path(), "a.wal"),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    rows.put(b"hunter2".to_vec(), Vec::new()).await.unwrap();
    rows.flush().await.unwrap().unwrap();

    let index = SecondaryLsmIndex::open_read_only(table(&bucket, dir.path(), "b.wal"))
        .await
        .unwrap();
    let error = index.scan(None, None).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert_hides(&error, "hunter2");
    assert_hides(&error, &format!("{:?}", b"hunter2"));
}

#[tokio::test]
async fn a_typed_row_is_not_quoted() {
    let dir = tempfile::tempdir().unwrap();
    let bucket: Arc<dyn Backend> = Arc::new(backend(&dir.path().join("bucket")));
    let schema = Schema::new(vec![ColumnDef::new("n", ValueKind::Int64)]);
    let rows = Table::open(
        table(&bucket, dir.path(), "a.wal"),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    let row = rmp_serde::to_vec_named(&["hunter2"]).unwrap();
    rows.put(b"row".to_vec(), row).await.unwrap();
    drop(rows);

    let config = table(&bucket, dir.path(), "a.wal").with_schema(schema);
    let typed = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    let error = typed.get_typed(b"row").await.unwrap_err();
    assert_hides(&error, "hunter2");
    assert!(format!("{error:#}").contains("unknown variant"), "{error:#}");
}

/// Every field of every event, at any level.
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<String>>);

impl Visit for Capture {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        writeln!(self.0.lock().unwrap(), "{}={value:?}", field.name()).unwrap();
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
        event.record(&mut self.clone());
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// The debug level names keys, for whoever turns it on, but not values.
#[tokio::test]
async fn no_level_of_the_log_quotes_a_value() {
    let capture = Capture::default();
    let _guard = log_capture::set_default(capture.clone());
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (backend(dir.path()), cipher());
    assert_eq!(
        NOTES.put(&backend, &cipher, "a", &"hunter2", None).await.unwrap(),
        Cas::Ok
    );
    let by_owner = SecondaryIndex::new("notes.index", "owner", Segment::Base64);
    let pointers = |_: &str, _: &Account| [(String::from("ana"), 1u32)];
    let report = by_owner.reindex(&backend, &cipher, &NOTES, pointers).await.unwrap();
    assert!(!report.is_complete(), "{report:?}");
    assert!(!format!("{report:?}").contains("hunter2"), "{report:?}");

    let log = capture.0.lock().unwrap();
    assert!(log.contains("full error of the next report"), "nothing logged: {log}");
    assert!(log.contains("notes/a.json is invalid"), "{log}");
    assert!(!log.contains("hunter2"), "{log}");
}

fn inspect(args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_s3db-inspect")).args(args).output();
    String::from_utf8(out.unwrap().stderr).unwrap()
}

#[test]
fn inspect_does_not_quote_a_credential_of_the_config_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bucket.json");
    let run = |config: serde_json::Value| {
        std::fs::write(&path, config.to_string()).unwrap();
        inspect(&["--config", path.to_str().unwrap(), "ls", ""])
    };
    let error = run(json!({
        "driver": "s3", "bucket": "b", "access_key_id": "id", "secret_access_key": 987_654_321,
    }));
    assert!(!error.contains("987654321"), "{error}");
    assert!(error.contains("invalid type: integer"), "{error}");

    // The name of a key isn't one, and is what has to be corrected.
    let error = run(json!({"driver": "local", "rot": "/tmp"}));
    assert!(error.contains("unknown field `rot`"), "{error}");
}

crate::not_over_ballots! {
    "s3db-inspect opens the directory as a local bucket, and the data is not in it",
#[test]
fn inspect_shows_an_entry_that_is_not_json_without_quoting_it_in_the_note() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let backend = backend(dir.path());
        let cipher = get_or_create_cipher(&backend, "pw").await.unwrap();
        // A map with a number for a key: JSON has none.
        let plain = rmp_serde::to_vec(&HashMap::from([(987_654_321u64, 1u8)])).unwrap();
        let sealed = cipher.seal(KEY, &plain, CompressionStrategy::None).unwrap();
        assert_eq!(backend.put_cas(KEY, sealed, None).await.unwrap(), Cas::Ok);
    });
    let out = Command::new(env!("CARGO_BIN_EXE_s3db-inspect"))
        .args(["--local", dir.path().to_str().unwrap(), "get", KEY])
        .env("S3DB_PASSPHRASE", "pw")
        .output()
        .unwrap();
    let note = String::from_utf8(out.stderr).unwrap();
    assert!(note.contains("not JSON-representable"), "{note}");
    assert!(!note.contains("987654321"), "{note}");
}
}
