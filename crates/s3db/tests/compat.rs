//! Buckets written by released tags are read, told apart and brought up to
//! date by `s3db::compat`.
//!
//! The buckets under `tests/fixtures/compat/<tag>/` were written by the code of
//! each tag (`fixtures/compat/generate/`), which also left there what a process
//! that dies leaves: half a transaction, a `run_update` past its commit point,
//! a delete that isn't confirmed, a migration with its cursor, an entry claimed
//! by an expiry sweep and a `.conf/wal/` record. Those with a `spool/` next to
//! the bucket also have a write that never reached it. Each test works on a copy.

use s3db::backup::{Destination, RestoreOptions, Source, restore_collection};
use s3db::bootstrap::{MigrationOutcome, get_or_create_cipher_for, migrate_unwrapped_meta};
use s3db::cipher::{SealedLayout, SealedWith};
use s3db::compat::config::{Section, upgrade_section, upgrade_tree};
use s3db::compat::{
    ApplyOptions, CheckOptions, CheckReport, Era, Family, HashedIndex, Issue, MAX_EXAMPLES, Release, Severity, Step,
    StepOutcome, apply, check,
};
use s3db::index::Segment;
use s3db::migrate::{abandon_migration, baseline, migrate_entries, schema_state};
use s3db::{
    Acknowledge, Backend, BackendConfig, Blob, Cas, Cipher, CipherAlgorithm, Collection, CompressionStrategy,
    DeleteOutcome, EncryptionMode, ErrorKind, ExpiryConfig, LocalEngine, LocalParams, MultiIndex, ReadSnapshot,
    RecoveryReport, Rewrite, SecondaryIndex, Singleton, SpooledBackend, Table, TableConfig, WriterAccess,
    build_backend,
};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tempfile::TempDir;

const PASSPHRASE: &str = "compat fixture passphrase";

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct User {
    email: String,
    age: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct ItemV1 {
    title: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct ItemV2 {
    title: String,
    stock: u32,
}

static USERS: Collection = Collection::new("users");
static ITEMS: Collection = Collection::new("items");
static SESSIONS: Collection = Collection::new("sessions");
const BY_EMAIL: SecondaryIndex = SecondaryIndex::new("idx", "email", Segment::Base64);
const BY_AGE: MultiIndex = MultiIndex::new("idx", "age", Segment::Base64);
const SETTINGS: Singleton = Singleton::new("settings.json");
const FILES: Blob = Blob::new("files");

const XCHACHA: EncryptionMode = EncryptionMode::enabled(CipherAlgorithm::XChaCha20Poly1305);
const AES: EncryptionMode = EncryptionMode::enabled(CipherAlgorithm::Aes256Gcm);

/// Buckets of releases that wrapped the data key and recorded no format number.
const V0_4_TO_V0_6: [(&str, EncryptionMode); 11] = [
    ("v0.4.0/redb-aes", AES),
    ("v0.4.0/files-xchacha", XCHACHA),
    ("v0.4.11/redb-aes", AES),
    ("v0.4.11/files-xchacha", XCHACHA),
    ("v0.5.0/redb-aes", AES),
    ("v0.6.0/redb-aes", AES),
    ("v0.6.0/files-xchacha", XCHACHA),
    ("v0.6.1/redb-aes", AES),
    ("v0.6.2/redb-aes", AES),
    ("v0.6.3/redb-aes", AES),
    ("v0.6.3/files-xchacha", XCHACHA),
];

const V0_7_0: [(&str, EncryptionMode); 3] = [
    ("v0.7.0/files-xchacha", XCHACHA),
    ("v0.7.0/redb-aes", AES),
    ("v0.7.0/redb-plain", EncryptionMode::Disabled),
];

/// Every step but the one that is a choice, not an upgrade.
const STEPS_OF_AN_UPGRADE: [Step; 6] = [
    Step::RecoverTransactions,
    Step::RecoverUpdates,
    Step::SettleDeletes,
    Step::MoveTombstones,
    Step::ResealOlderFormats,
    Step::RemoveWalRecords,
];

/// A copy of a fixture bucket, gone with the value.
struct Bucket {
    db: Arc<dyn Backend>,
    dir: TempDir,
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn fixture_path(fixture: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/compat")
        .join(fixture)
}

/// `fixture` is `<tag>/<engine>-<cipher>`.
fn bucket(fixture: &str) -> Bucket {
    let source = fixture_path(fixture);
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("bucket");
    copy_dir(&source, &root);
    #[allow(deprecated)]
    let engine = if fixture.contains("/files-") {
        LocalEngine::Files
    } else {
        LocalEngine::Redb
    };
    let params = LocalParams::new(root.to_str().unwrap(), engine);
    let db = build_backend(&BackendConfig::Local(params)).unwrap();
    Bucket { db, dir }
}

async fn open(fixture: &str, mode: EncryptionMode) -> (Bucket, Cipher) {
    let bucket = bucket(fixture);
    let cipher = get_or_create_cipher_for(bucket.db.as_ref(), mode, PASSPHRASE)
        .await
        .unwrap();
    (bucket, cipher)
}

fn user(email: &str, age: u32) -> User {
    User {
        email: email.to_string(),
        age,
    }
}

type Found<'a> = Vec<(Issue, &'a str, u64)>;

fn sorted(mut issues: Found<'_>) -> Found<'_> {
    issues.sort_by_key(|(issue, scope, _)| (format!("{issue:?}"), scope.to_string()));
    issues
}

fn issues(report: &CheckReport) -> Found<'_> {
    sorted(
        report
            .findings
            .iter()
            .map(|finding| (finding.issue, finding.scope.as_str(), finding.count))
            .collect(),
    )
}

fn eras(report: &CheckReport, family: Family) -> Vec<Era> {
    report.detection.of(family).map(|evidence| evidence.era).collect()
}

fn between(since: (u8, u8), until: (u8, u8)) -> Era {
    Era::new(Release::new(since.0, since.1), Some(Release::new(until.0, until.1)))
}

async fn full_check(bucket: &Bucket, cipher: &Cipher) -> CheckReport {
    check(bucket.db.as_ref(), Some(cipher), &CheckOptions::default())
        .await
        .unwrap()
}

/// Everything every generation since v0.4.0 wrote that isn't unfinished.
async fn assert_data_reads(bucket: &Bucket, cipher: &Cipher) {
    let db = bucket.db.as_ref();
    let (ana, _) = USERS.get::<User>(db, cipher, "ana").await.unwrap();
    assert_eq!(ana, Some(user("ana@x.org", 32)));
    let versions = USERS.list_versions(db, "ana").await.unwrap();
    assert_eq!(versions.len(), 2);
    let mut ages = Vec::new();
    for version in &versions {
        let old: User = USERS.get_version(db, cipher, "ana", version).await.unwrap().unwrap();
        ages.push(old.age);
    }
    ages.sort_unstable();
    assert_eq!(ages, [30, 31]);

    let (name, _) = BY_EMAIL.resolve::<String>(db, cipher, "carl@x.org").await.unwrap();
    assert_eq!(name.as_deref(), Some("carl"));
    assert_eq!(BY_AGE.members(db, cipher, "52").await.unwrap(), ["carl"]);
    assert_eq!(
        SETTINGS.get::<User>(db, cipher).await.unwrap().0,
        user("settings@x.org", 1)
    );
    let (report, _) = FILES
        .get(&bucket.db, &Arc::new(cipher.clone()), "report.bin")
        .await
        .unwrap();
    assert_eq!(report, Some(vec![7u8; 3000]));

    let deadline = s3db::ttl::expiry_of(db, cipher, &SESSIONS, "s-future").await.unwrap();
    assert_eq!(deadline, Some(UNIX_EPOCH + Duration::from_millis(4_102_444_800_000)));

    assert_stream_and_table_read(bucket, cipher).await;
}

async fn assert_stream_and_table_read(bucket: &Bucket, cipher: &Cipher) {
    let (sealed, _) = bucket.db.get("streams/pack.bin").await.unwrap();
    let (sealed_path, plain_path) = (bucket.dir.path().join("sealed"), bucket.dir.path().join("plain"));
    std::fs::write(&sealed_path, sealed).unwrap();
    cipher
        .open_stream("streams/pack.bin", &sealed_path, &plain_path)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&plain_path).unwrap(), vec![3u8; 5000]);

    if bucket.db.get("tables/events/MANIFEST.json").await.unwrap().1.is_some() {
        let config = TableConfig::new(
            bucket.db.clone(),
            cipher.clone(),
            "tables/events",
            bucket.dir.path().join("events.wal"),
        );
        let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .unwrap();
        assert_eq!(table.get(b"row-07").await.unwrap(), Some(7u32.to_le_bytes().to_vec()));
    }
}

/// What the generator leaves unfinished in every bucket since v0.4.0.
fn unfinished_since_v0_4(transactions: Issue, transaction_count: u64) -> Found<'static> {
    vec![
        (Issue::HistoryBehindSchema, "items", 1),
        (Issue::PendingDeletes, "users", 1),
        (Issue::SharedTombstones, "users", 2),
        (transactions, "", transaction_count),
        (Issue::UnfinishedUpdates, "", 1),
        (Issue::WriteAheadRecords, "", 1),
    ]
}

#[tokio::test]
async fn v0_7_1_data_is_read_as_it_is() {
    for (fixture, mode) in [
        ("v0.7.1/files-xchacha", XCHACHA),
        ("v0.7.1/redb-aes", AES),
        ("v0.7.1/redb-plain", EncryptionMode::Disabled),
    ] {
        let (bucket, cipher) = open(fixture, mode).await;
        assert_data_reads(&bucket, &cipher).await;
    }
}

#[tokio::test]
async fn data_of_v0_4_to_v0_6_is_read_as_it_is() {
    for (fixture, mode) in V0_4_TO_V0_6 {
        let (bucket, cipher) = open(fixture, mode).await;
        assert_data_reads(&bucket, &cipher).await;
    }
}

#[tokio::test]
async fn data_of_v0_7_0_is_read_as_it_is() {
    for (fixture, mode) in V0_7_0 {
        let (bucket, cipher) = open(fixture, mode).await;
        assert_data_reads(&bucket, &cipher).await;
    }
}

/// v0.7.0 wrote what v0.7.1 did, so it is found, blocks and is brought up to date
/// the same way.
#[tokio::test]
async fn buckets_of_v0_7_0_are_told_apart_and_brought_up_to_date() {
    for (fixture, mode) in V0_7_0 {
        let (bucket, cipher) = open(fixture, mode).await;
        let db = bucket.db.as_ref();
        let report = full_check(&bucket, &cipher).await;

        // A bucket without encryption has no config to date it by.
        let config = match mode {
            EncryptionMode::Disabled => vec![],
            _ => vec![Era::new(Release::new(7, 0), None)],
        };
        assert_eq!(eras(&report, Family::EncryptionConfig), config, "{fixture}");
        assert_eq!(eras(&report, Family::Transactions), [between((7, 0), (7, 1))]);
        assert_eq!(eras(&report, Family::SchemaState), [between((7, 0), (7, 1))]);
        assert_eq!(eras(&report, Family::LsmManifests), [between((7, 0), (7, 1))]);
        assert_eq!(eras(&report, Family::Tombstones), [between((1, 0), (7, 1))]);

        let mut found = issues(&report);
        found.retain(|(issue, _, _)| *issue != Issue::OlderSealedFormats);
        let mut expected = unfinished_since_v0_4(Issue::UnfinishedTransactions, 1);
        expected.push((Issue::ClaimedExpiries, "sessions", 1));
        expected.push((Issue::UnfinishedMigration, "items", 1));
        assert_eq!(found, sorted(expected), "{fixture}");
        let resealing = report.of(Issue::OlderSealedFormats).count();
        assert_eq!(resealing, usize::from(mode == AES), "{fixture}");
        if mode == AES {
            assert_eq!(eras(&report, Family::SealedObjects), [between((2, 1), (7, 1))]);
            assert_eq!(eras(&report, Family::Streams), [between((7, 0), (7, 1))]);
        }

        let options = ApplyOptions::default()
            .with_transaction_max_age(Duration::ZERO)
            .with_collections([&USERS, &ITEMS, &SESSIONS])
            .with_allow_delete(true)
            .with_steps(STEPS_OF_AN_UPGRADE);
        let blocked = apply(db, &cipher, &options).await.unwrap();
        let blockers: Vec<_> = blocked.blocked_by.iter().map(|finding| finding.issue).collect();
        assert_eq!(blockers, [Issue::UnfinishedMigration], "{fixture}");

        abandon_migration(db, &cipher, &ITEMS, 2).await.unwrap();
        let expired = s3db::ttl::expire_due(db, &cipher, &SESSIONS, SystemTime::now(), &ExpiryConfig::default())
            .await
            .unwrap();
        assert!(expired.failures.is_empty(), "{expired:?}");
        let applied = apply(db, &cipher, &options).await.unwrap();
        assert!(applied.is_complete(), "{fixture}: {applied:?}");
        let after = full_check(&bucket, &cipher).await;
        assert_eq!(issues(&after), [(Issue::HistoryBehindSchema, "items", 1)], "{fixture}");
        assert!(
            after
                .detection
                .of(Family::SealedObjects)
                .chain(after.detection.of(Family::Streams))
                .all(|evidence| evidence.era.is_current())
        );
        assert_data_reads(&bucket, &cipher).await;
    }
}

/// The spool of each release since there is one: what it still owed the bucket is
/// told, left in its file by `apply`, and set aside by this release, which `apply` seals again.
#[tokio::test]
async fn writes_queued_by_older_releases_are_reported_and_set_aside() {
    for tag in ["v0.4.11", "v0.6.0", "v0.6.1", "v0.6.2", "v0.7.0"] {
        let (bucket, cipher) = open(&format!("{tag}/redb-aes"), AES).await;
        let spool = bucket.dir.path().join("spool");
        copy_dir(&fixture_path(&format!("{tag}/spool")), &spool);
        let files: Vec<_> = std::fs::read_dir(&spool)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(files.len(), 1, "{tag}: {files:?}");
        // One changed in the last minute is taken for one in use.
        let handle = std::fs::File::options().write(true).open(&files[0]).unwrap();
        handle
            .set_modified(SystemTime::now() - Duration::from_secs(120))
            .unwrap();
        drop(handle);
        let file = files[0].display().to_string();
        let db = SpooledBackend::new(bucket.db.clone(), &spool);
        if schema_state(&db, &cipher, &ITEMS).await.unwrap().in_progress.is_some() {
            abandon_migration(&db, &cipher, &ITEMS, 2).await.unwrap();
        }

        let count = async |db: &dyn Backend| {
            let report = check(db, Some(&cipher), &CheckOptions::default()).await.unwrap();
            report
                .of(Issue::OlderSealedFormats)
                .map(|finding| finding.count)
                .sum::<u64>()
        };
        assert_eq!(count(&db).await, count(bucket.db.as_ref()).await + 1, "{tag}");

        let options = ApplyOptions::default()
            .with_transaction_max_age(Duration::ZERO)
            .with_collections([&USERS, &ITEMS, &SESSIONS]);
        let applied = apply(&db, &cipher, &options).await.unwrap();
        assert!(applied.blocked_by.is_empty(), "{tag}: {applied:?}");
        assert!(
            applied
                .unmigrated
                .iter()
                .any(|left| left.key == file && left.reason.contains("recover_pending")),
            "{tag}: {applied:?}"
        );

        assert_eq!(db.recover_pending().await.unwrap().set_aside, 1, "{tag}");
        assert_eq!(USERS.get::<User>(&db, &cipher, "eve").await.unwrap().0, None, "{tag}");
        let expired = s3db::ttl::expire_due(&db, &cipher, &SESSIONS, SystemTime::now(), &ExpiryConfig::default())
            .await
            .unwrap();
        assert!(expired.failures.is_empty(), "{expired:?}");
        let again = apply(&db, &cipher, &options).await.unwrap();
        assert!(again.is_complete(), "{tag}: {again:?}");
        assert_eq!(count(&db).await, 0, "{tag}");

        // Whoever finds that it is still wanted stores it as it is.
        let kept = std::fs::read_dir(spool.join("rejected")).unwrap().next().unwrap();
        let kept: serde_json::Value = serde_json::from_slice(&std::fs::read(kept.unwrap().path()).unwrap()).unwrap();
        let body = base64::Engine::decode(
            &base64::engine::general_purpose::STANDARD,
            kept["body"].as_str().unwrap(),
        );
        let put = db.put_cas(kept["key"].as_str().unwrap(), body.unwrap(), None).await;
        assert_eq!(put.unwrap(), Cas::Ok, "{tag}");
        let (eve, _) = USERS.get::<User>(&db, &cipher, "eve").await.unwrap();
        assert_eq!(eve, Some(user("eve@x.org", 27)), "{tag}");
    }
}

#[tokio::test]
async fn check_tells_what_v0_7_1_left_and_writes_nothing() {
    let (bucket, cipher) = open("v0.7.1/redb-aes", AES).await;
    let before = bucket.db.list_prefix("").await.unwrap();
    let (ana_before, _) = bucket.db.get("users/ana.json").await.unwrap();

    let report = full_check(&bucket, &cipher).await;

    let mut expected = unfinished_since_v0_4(Issue::UnfinishedTransactions, 1);
    expected.push((Issue::ClaimedExpiries, "sessions", 1));
    expected.push((Issue::UnfinishedMigration, "items", 1));
    let older = report.of(Issue::OlderSealedFormats).next().expect("AES of v0.7.1");
    assert_eq!(older.fixed_by, Some(Step::ResealOlderFormats));
    // Everything but the encryption config, which isn't sealed.
    assert_eq!(older.count, before.len() as u64 - 1);
    expected.push((Issue::OlderSealedFormats, "", older.count));
    assert_eq!(issues(&report), sorted(expected));

    assert_eq!(
        eras(&report, Family::EncryptionConfig),
        [Era::new(Release::new(7, 0), None)]
    );
    assert_eq!(eras(&report, Family::SealedObjects), [between((2, 1), (7, 1))]);
    assert_eq!(eras(&report, Family::Streams), [between((7, 0), (7, 1))]);
    assert_eq!(eras(&report, Family::Transactions), [between((7, 0), (7, 1))]);
    assert_eq!(eras(&report, Family::SchemaState), [between((7, 0), (7, 1))]);
    assert_eq!(eras(&report, Family::LsmManifests), [between((7, 0), (7, 1))]);
    assert_eq!(eras(&report, Family::Tombstones), [between((1, 0), (7, 1))]);
    assert_eq!(report.detection.written_at_or_before(), Some(Release::new(7, 1)));
    assert_eq!(report.detection.written_at_or_after(), Some(Release::new(7, 0)));
    assert!(!report.detection.is_mixed());
    assert!(!report.detection.is_current());
    // The long lock name that v0.7.1 stored where the backend took it.
    assert!(
        report
            .detection
            .of(Family::UpdateTransactions)
            .any(|evidence| evidence.mark == "lock name over 255 bytes")
    );
    assert_eq!(report.plan(), STEPS_OF_AN_UPGRADE);

    assert_eq!(bucket.db.list_prefix("").await.unwrap(), before);
    assert_eq!(bucket.db.get("users/ana.json").await.unwrap().0, ana_before);
}

#[tokio::test]
async fn check_without_a_cipher_still_tells_formats_and_leftovers() {
    let bucket = bucket("v0.7.1/redb-aes");
    let report = check(bucket.db.as_ref(), None, &CheckOptions::default()).await.unwrap();
    assert!(!report.detection.records_read);
    assert_eq!(eras(&report, Family::SealedObjects), [between((2, 1), (7, 1))]);
    for issue in [
        Issue::UnfinishedTransactions,
        Issue::UnfinishedUpdates,
        Issue::WriteAheadRecords,
    ] {
        assert_eq!(report.of(issue).count(), 1, "{issue:?}");
    }
}

/// Recovery refuses these, so advising to run it would lead nowhere.
#[tokio::test]
async fn an_update_record_that_recovery_refuses_is_reported_as_unreadable() {
    let (bucket, cipher) = open("v0.7.1/redb-aes", AES).await;
    let db = bucket.db.as_ref();
    let another = serde_json::json!({ "txn_id": "another", "status": "Committed", "started_at_ms": 1, "ops": [] });
    let halved = serde_json::json!({ "txn_id": "halved" });
    let forged = [
        (".conf/txn-update/forged.json", another),
        (".conf/txn-update/halved.json", halved),
    ];
    for (key, record) in &forged {
        assert_eq!(s3db::put_json(db, key, record, None, &cipher).await.unwrap(), Cas::Ok);
    }

    let report = full_check(&bucket, &cipher).await;
    let unreadable: Vec<_> = report
        .of(Issue::UnreadableRecords)
        .flat_map(|finding| &finding.examples)
        .collect();
    assert_eq!(unreadable, [forged[0].0, forged[1].0]);
    let unfinished: Vec<_> = report.of(Issue::UnfinishedUpdates).collect();
    assert_eq!(unfinished.len(), 1);
    assert_eq!(unfinished[0].count, 1, "{unfinished:?}");
}

#[tokio::test]
async fn buckets_that_need_no_reseal_say_so() {
    for (fixture, mode) in [
        ("v0.7.1/files-xchacha", XCHACHA),
        ("v0.7.1/redb-plain", EncryptionMode::Disabled),
    ] {
        let (bucket, cipher) = open(fixture, mode).await;
        let report = full_check(&bucket, &cipher).await;
        assert_eq!(report.of(Issue::OlderSealedFormats).count(), 0, "{fixture}");
        assert!(
            report
                .detection
                .of(Family::SealedObjects)
                .all(|evidence| evidence.era.is_current())
        );
    }
}

#[tokio::test]
async fn apply_refuses_to_rewrite_over_an_unfinished_migration() {
    let (bucket, cipher) = open("v0.7.1/redb-aes", AES).await;
    let options = ApplyOptions::default().with_transaction_max_age(Duration::ZERO);
    let report = apply(bucket.db.as_ref(), &cipher, &options).await.unwrap();

    assert_eq!(report.outcome(Step::RecoverTransactions), Some(&StepOutcome::done(1)));
    assert_eq!(report.outcome(Step::RecoverUpdates), Some(&StepOutcome::done(1)));
    for step in [Step::SettleDeletes, Step::ResealOlderFormats] {
        assert!(
            matches!(report.outcome(step), Some(StepOutcome::Refused { .. })),
            "{step:?}"
        );
    }
    let blockers: Vec<_> = report.blocked_by.iter().map(|finding| finding.issue).collect();
    assert_eq!(blockers, [Issue::UnfinishedMigration]);
    assert!(!report.is_complete());

    // The entries are still as v0.7.1 sealed them.
    let (ana, _) = bucket.db.get("users/ana.json").await.unwrap();
    assert_eq!(
        Cipher::sealed_format(&ana).unwrap().sealed_with,
        SealedWith::Aes256GcmLooseNonce
    );
}

/// Its reseal can't be done there, and the other steps would be done by the time it is refused.
#[tokio::test]
async fn apply_changes_nothing_next_to_a_database_of_the_new_engine() {
    let (bucket, cipher) = open("v0.7.1/redb-aes", AES).await;
    let db = bucket.db.as_ref();
    abandon_migration(db, &cipher, &ITEMS, 2).await.unwrap();
    // These only finish what was decided, and run whatever else there is.
    let options = ApplyOptions::default()
        .with_transaction_max_age(Duration::ZERO)
        .with_collections([&USERS, &ITEMS, &SESSIONS])
        .with_allow_delete(true);
    let recovery = [Step::RecoverTransactions, Step::RecoverUpdates];
    let recovered = apply(db, &cipher, &options.clone().with_steps(recovery)).await.unwrap();
    assert!(recovered.is_complete(), "{recovered:?}");
    let (new, chosen) = (
        s3db::db::NewDatabase::new(10).with_retention(10),
        s3db::db::Options::default(),
    );
    let sealing = Arc::new(cipher.clone());
    s3db::db::Database::open_or_create(Arc::clone(&bucket.db), sealing, "app/main", new, chosen)
        .await
        .unwrap();
    let before = all_objects(db).await;

    let report = apply(db, &cipher, &options.with_steps(STEPS_OF_AN_UPGRADE))
        .await
        .unwrap();
    assert_eq!(all_objects(db).await, before);
    for step in &STEPS_OF_AN_UPGRADE[2..] {
        let outcome = report.outcome(*step);
        assert!(
            matches!(outcome, Some(StepOutcome::Refused { .. })),
            "{step:?}: {outcome:?}"
        );
    }
    let blockers: Vec<_> = report.blocked_by.iter().map(|finding| finding.issue).collect();
    assert_eq!(blockers, [Issue::NewEngineDatabase]);
    assert_eq!(report.blocked_by[0].examples, ["app/main/FORMAT"]);
}

async fn all_objects(db: &dyn Backend) -> Vec<(String, Vec<u8>, Option<String>)> {
    let mut found = Vec::new();
    for (key, _) in db.list_prefix("").await.unwrap() {
        let (body, etag) = db.get(&key).await.unwrap();
        found.push((key, body, etag));
    }
    found
}

#[tokio::test]
async fn apply_leaves_young_transactions_and_says_what_blocks_it() {
    let (bucket, cipher) = open("v0.7.1/redb-aes", AES).await;
    abandon_migration(bucket.db.as_ref(), &cipher, &ITEMS, 2).await.unwrap();
    // No transaction of the fixture is this old.
    let options = ApplyOptions::default().with_transaction_max_age(Duration::from_secs(3600 * 24 * 365 * 100));
    let report = apply(bucket.db.as_ref(), &cipher, &options).await.unwrap();
    assert_eq!(report.outcome(Step::RecoverTransactions), Some(&StepOutcome::done(0)));
    let mut blockers: Vec<_> = report.blocked_by.iter().map(|finding| finding.issue).collect();
    blockers.sort_by_key(|issue| format!("{issue:?}"));
    assert_eq!(blockers, [Issue::UnfinishedTransactions, Issue::UnfinishedUpdates]);
}

#[tokio::test]
async fn apply_brings_a_v0_7_1_bucket_up_to_date() {
    let (bucket, cipher) = open("v0.7.1/redb-aes", AES).await;
    let db = bucket.db.as_ref();
    abandon_migration(db, &cipher, &ITEMS, 2).await.unwrap();

    let options = ApplyOptions::default()
        .with_transaction_max_age(Duration::ZERO)
        .with_collections([&USERS, &ITEMS, &SESSIONS]);
    let report = apply(db, &cipher, &options).await.unwrap();
    // All that is left is the entry an expiry sweep of v0.7.1 was deleting
    // when it died, with the records next to it: sealed again, the entry
    // would be taken for a new one and never expire.
    assert!(!report.unmigrated.is_empty());
    for left in &report.unmigrated {
        assert_eq!(left.step, Step::ResealOlderFormats);
        assert!(
            left.key.starts_with("sessions/") && left.key.contains("s-claimed"),
            "{left:?}"
        );
        assert!(left.reason.contains("expire_due"), "{left:?}");
    }
    assert_eq!(report.outcome(Step::SettleDeletes), Some(&StepOutcome::done(1)));
    assert_eq!(report.outcome(Step::MoveTombstones), Some(&StepOutcome::done(2)));
    assert_eq!(report.outcome(Step::RemoveWalRecords), None);
    assert_eq!(report.outcome(Step::HashIndexes), None);
    let Some(StepOutcome::Done { changed: resealed, .. }) = report.outcome(Step::ResealOlderFormats) else {
        panic!("{report:?}");
    };
    assert!(*resealed > 40, "{resealed}");

    let after = full_check(&bucket, &cipher).await;
    assert_eq!(
        issues(&after),
        [
            (Issue::ClaimedExpiries, "sessions", 1),
            (Issue::HistoryBehindSchema, "items", 1),
            (Issue::OlderSealedFormats, "", report.unmigrated.total() as u64),
            (Issue::WriteAheadRecords, "", 1)
        ]
    );
    // What the reseal recorded of its rewrites says this release wrote here.
    let records = after.detection.of(Family::RewriteRecords).next().expect("records");
    assert!(records.era.is_current() && records.examples[0].starts_with(".conf/reencrypted/"));
    assert!(after.detection.is_mixed());
    // The next expiry sweep finishes it, as the finding says, and then
    // nothing is left in an older format.
    let expired = s3db::ttl::expire_due(db, &cipher, &SESSIONS, SystemTime::now(), &ExpiryConfig::default())
        .await
        .unwrap();
    assert!(expired.failures.is_empty(), "{expired:?}");
    let again = apply(db, &cipher, &options).await.unwrap();
    assert!(again.is_complete(), "{again:?}");
    let swept = full_check(&bucket, &cipher).await;
    assert_eq!(swept.of(Issue::ClaimedExpiries).count(), 0);
    assert!(
        swept
            .detection
            .of(Family::SealedObjects)
            .chain(swept.detection.of(Family::Streams))
            .all(|evidence| evidence.era.is_current()),
        "{:?}",
        swept.detection
    );
    for (name, left) in [("s-claimed", false), ("s-past", false), ("s-future", true)] {
        let (session, _) = SESSIONS.get::<User>(db, &cipher, name).await.unwrap();
        assert_eq!(session.is_some(), left, "{name}");
    }
    // The data is what it was, and the committed `run_update` was finished
    // under its long lock name too.
    assert_data_reads(&bucket, &cipher).await;
    let long = format!("upd/{}.json", "k".repeat(200));
    for key in ["upd/a.json", "upd/b.json", long.as_str()] {
        let (value, etag) = s3db::get_json::<u32>(db, key, &cipher).await.unwrap();
        assert_eq!((value, etag.is_some()), (9, true), "{key}");
    }
    assert_eq!(db.get("txn/half-a.json").await.unwrap().1, None);
    assert_eq!(USERS.get::<User>(db, &cipher, "dan").await.unwrap().0, None);
    // A deleted entry is still restorable: settling a delete forgets nothing.
    USERS.restore::<User>(db, &cipher, "bea").await.unwrap();
    assert_eq!(
        USERS.get::<User>(db, &cipher, "bea").await.unwrap().0,
        Some(user("bea@x.org", 41))
    );

    // Running it again finds nothing to do.
    let again = apply(db, &cipher, &options).await.unwrap();
    assert!(again.is_complete());
    assert_eq!(again.outcome(Step::ResealOlderFormats), Some(&StepOutcome::done(0)));
}

/// It may hold the only copy of a value and wait for long, so it needs the current
/// protection as much as what is in the bucket.
#[tokio::test]
async fn writes_set_aside_are_checked_and_sealed_again() {
    let (bucket, cipher) = open("v0.7.1/redb-aes", AES).await;
    abandon_migration(bucket.db.as_ref(), &cipher, &ITEMS, 2).await.unwrap();
    let key = "users/ana.json";
    let old = bucket.db.get(key).await.unwrap().0;
    let value = cipher.open(key, &old).unwrap();
    let current = cipher.seal("b", b"v", CompressionStrategy::None).unwrap();
    let spool = bucket.dir.path().join("spool");
    let rejected = spool.join("rejected");
    std::fs::create_dir_all(&rejected).unwrap();
    let base64 = &base64::engine::general_purpose::STANDARD;
    let set_aside = |file: &str, key: &str, body: &[u8]| {
        let body = base64::Engine::encode(base64, body);
        let write = serde_json::json!({ "key": key, "expected_etag": null, "body": body });
        let path = rejected.join(file);
        std::fs::write(&path, write.to_string()).unwrap();
        path
    };
    let older = set_aside("0a.json", key, &old);
    let newer = set_aside("0b.json", "b", &current);
    let newer_before = std::fs::read(&newer).unwrap();
    let db = SpooledBackend::new(bucket.db.clone(), &spool);

    let count = async |db: &dyn Backend| {
        let report = check(db, Some(&cipher), &CheckOptions::default()).await.unwrap();
        report
            .of(Issue::OlderSealedFormats)
            .map(|finding| finding.count)
            .sum::<u64>()
    };
    assert_eq!(count(&db).await, count(bucket.db.as_ref()).await + 1);

    let options = ApplyOptions::default()
        .with_transaction_max_age(Duration::ZERO)
        .with_collections([&USERS, &ITEMS, &SESSIONS]);
    let name = older.display().to_string();
    let too_small = apply(&db, &cipher, &options.clone().with_max_object_bytes(10)).await;
    assert!(too_small.unwrap().unmigrated.iter().any(|left| left.key == name));
    let report = apply(&db, &cipher, &options).await.unwrap();
    assert!(
        report.unmigrated.iter().all(|left| left.key.contains("s-claimed")),
        "{report:?}"
    );

    assert_eq!(count(&db).await, count(bucket.db.as_ref()).await);
    let write: serde_json::Value = serde_json::from_slice(&std::fs::read(&older).unwrap()).unwrap();
    let resealed = base64::Engine::decode(base64, write["body"].as_str().unwrap()).unwrap();
    assert_ne!(resealed, old);
    assert_eq!(cipher.open(key, &resealed).unwrap(), value);
    assert_eq!(std::fs::read(&newer).unwrap(), newer_before);
}

/// A store whose writes fail, so that a spool keeps them.
#[derive(Debug)]
struct Unreachable(Arc<dyn Backend>);

#[async_trait::async_trait]
impl Backend for Unreachable {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }
    async fn put_cas(&self, _key: &str, _body: Vec<u8>, _expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        anyhow::bail!("remote unreachable")
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> anyhow::Result<Cas> {
        self.0.delete_cas(key, etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.0.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }
}

fn set_age(file: &Path, age: Duration) {
    let handle = std::fs::File::options().write(true).open(file).unwrap();
    handle.set_modified(SystemTime::now() - age).unwrap();
}

/// Leaves a write in the queue of `spool`, as a process that is long gone.
async fn queue_a_write(db: &Arc<dyn Backend>, spool: &Path, key: &str, body: Vec<u8>) -> String {
    let files = || -> std::collections::BTreeSet<_> {
        let listed = std::fs::read_dir(spool).into_iter().flatten();
        listed.map(|entry| entry.unwrap().path()).collect()
    };
    let before = files();
    let dead = SpooledBackend::new(Arc::new(Unreachable(db.clone())), spool);
    dead.enqueue(key, body, None).await.unwrap();
    drop(dead);
    let file = files().difference(&before).next().unwrap().clone();
    set_age(&file, Duration::from_secs(120));
    file.display().to_string()
}

/// A store to which another process delivers what is queued in `file` while the bucket is
/// gone over: right after it is listed for the `at`th time.
#[derive(Debug)]
struct DeliveredMeanwhile {
    store: Arc<dyn Backend>,
    file: PathBuf,
    at: usize,
    listings: AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for DeliveredMeanwhile {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.store.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        self.store.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.store.delete(key).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> anyhow::Result<Cas> {
        self.store.delete_cas(key, etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.store.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        let listing = self.store.list_prefix(prefix).await;
        if prefix.is_empty() && self.listings.fetch_add(1, Ordering::SeqCst) + 1 == self.at {
            set_age(&self.file, Duration::from_secs(120));
            let other = SpooledBackend::new(self.store.clone(), self.file.parent().unwrap());
            assert_eq!(other.recover_pending().await.unwrap().resolved, 1);
        }
        listing
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.store.get_range(key, offset, len).await
    }
}

const LATE_KEY: &str = "users/ana.json";

/// A bucket with everything in the current format, and a write in an older one queued in a
/// file too recent to be looked into, delivered as [`DeliveredMeanwhile`] says.
async fn with_a_late_delivery(at: usize) -> (Bucket, Cipher, SpooledBackend) {
    let (bucket, cipher) = open("v0.7.1/redb-aes", AES).await;
    abandon_migration(bucket.db.as_ref(), &cipher, &ITEMS, 2).await.unwrap();
    let old = bucket.db.get(LATE_KEY).await.unwrap().0;
    bucket.db.delete(LATE_KEY).await.unwrap().ensure_complete().unwrap();
    // An entry that an expiry claimed can't be brought up to date.
    for (key, _) in bucket.db.list_prefix("sessions/").await.unwrap() {
        bucket.db.delete(&key).await.unwrap().ensure_complete().unwrap();
    }
    let options = ApplyOptions::default()
        .with_transaction_max_age(Duration::ZERO)
        .with_collections([&USERS, &ITEMS]);
    let applied = apply(bucket.db.as_ref(), &cipher, &options).await.unwrap();
    assert!(applied.is_complete(), "{applied:?}");

    let spool = bucket.dir.path().join("spool");
    let file = PathBuf::from(queue_a_write(&bucket.db, &spool, LATE_KEY, old).await);
    set_age(&file, Duration::ZERO);
    let store = DeliveredMeanwhile {
        store: bucket.db.clone(),
        file,
        at,
        listings: AtomicUsize::new(0),
    };
    let db = SpooledBackend::new(Arc::new(store), spool);
    (bucket, cipher, db)
}

/// Neither in the listing nor in the queue any more: only a second look finds it.
#[tokio::test]
async fn a_write_delivered_during_a_check_is_found() {
    let (_bucket, cipher, db) = with_a_late_delivery(1).await;
    let report = check(&db, Some(&cipher), &CheckOptions::default()).await.unwrap();
    let found: Vec<_> = report.of(Issue::OlderSealedFormats).collect();
    assert_eq!(found.len(), 1, "{report:?}");
    assert_eq!(
        (found[0].count, &found[0].examples[..]),
        (1, &[LATE_KEY.to_string()][..])
    );
    // The file is gone, so nobody has to wait for it.
    assert_eq!(report.of(Issue::UnseenSpoolFiles).count(), 0);
}

/// The step goes over the bucket after the preflight has: what lands behind it there takes
/// a second time.
#[tokio::test]
async fn a_write_delivered_while_the_others_are_sealed_again_is_too() {
    let (bucket, cipher, db) = with_a_late_delivery(2).await;
    let options = ApplyOptions::default().with_steps([Step::ResealOlderFormats]);
    let report = apply(&db, &cipher, &options).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    // Of both times.
    let done = StepOutcome::done(1);
    assert_eq!(report.outcome(Step::ResealOlderFormats), Some(&done));
    let (sealed, _) = bucket.db.get(LATE_KEY).await.unwrap();
    assert!(Cipher::sealed_format(&sealed).unwrap().is_current());
    assert!(cipher.open(LATE_KEY, &sealed).is_ok());
}

/// It says that it failed and is run again. Queued, what it couldn't write would land
/// whenever the spool is swept, maybe under what a later run has done.
#[tokio::test]
async fn what_apply_fails_to_write_is_not_queued() {
    let (bucket, cipher) = open("v0.7.1/redb-aes", AES).await;
    abandon_migration(bucket.db.as_ref(), &cipher, &ITEMS, 2).await.unwrap();
    let recovery = ApplyOptions::default()
        .with_transaction_max_age(Duration::ZERO)
        .with_steps([Step::RecoverTransactions, Step::RecoverUpdates]);
    assert!(
        apply(bucket.db.as_ref(), &cipher, &recovery)
            .await
            .unwrap()
            .is_complete()
    );
    let spool = bucket.dir.path().join("spool");
    let db = SpooledBackend::new(Arc::new(Unreachable(bucket.db.clone())), &spool);
    let options = ApplyOptions::default().with_collections([&USERS, &ITEMS]);
    let report = apply(&db, &cipher, &options).await.unwrap();
    assert_eq!(report.blocked_by, []);
    for step in [Step::MoveTombstones, Step::ResealOlderFormats] {
        let outcome = report.outcome(step);
        assert!(matches!(outcome, Some(StepOutcome::Failed { .. })), "{outcome:?}");
    }
    assert_eq!(db.recover_pending().await.unwrap(), RecoveryReport::default());
}

/// Once delivered it is an object in the older format, after `apply` said that there
/// was none left.
#[tokio::test]
async fn queued_writes_in_an_older_format_are_reported() {
    let (bucket, cipher) = open("v0.7.1/redb-aes", AES).await;
    abandon_migration(bucket.db.as_ref(), &cipher, &ITEMS, 2).await.unwrap();
    let key = "users/ana.json";
    let old = bucket.db.get(key).await.unwrap().0;
    let value = cipher.open(key, &old).unwrap();
    bucket.db.delete(key).await.unwrap().ensure_complete().unwrap();
    let current = cipher.seal("b", b"v", CompressionStrategy::None).unwrap();
    let spool = bucket.dir.path().join("spool");
    let older = queue_a_write(&bucket.db, &spool, key, old).await;
    let newer = queue_a_write(&bucket.db, &spool, "b", current).await;
    let db = SpooledBackend::new(bucket.db.clone(), &spool);
    let options = ApplyOptions::default()
        .with_transaction_max_age(Duration::ZERO)
        .with_collections([&USERS, &ITEMS, &SESSIONS]);

    let left = apply(&db, &cipher, &options).await.unwrap().unmigrated;
    let of = |file: &str| left.iter().find(|left| left.key == file);
    assert!(of(&older).unwrap().reason.contains("recover_pending"), "{left:?}");
    assert!(of(&newer).is_none(), "{left:?}");
    let examples = async || {
        let report = check(&db, Some(&cipher), &CheckOptions::default()).await.unwrap();
        let found: Vec<_> = report.of(Issue::OlderSealedFormats).cloned().collect();
        found
            .into_iter()
            .flat_map(|finding| finding.examples)
            .collect::<Vec<_>>()
    };
    let found = examples().await;
    assert!(found.contains(&older) && !found.contains(&newer), "{found:?}");
    assert_eq!(bucket.db.get(key).await.unwrap().1, None, "looking delivers nothing");

    assert_eq!(db.recover_pending().await.unwrap().resolved, 2);
    let report = apply(&db, &cipher, &options).await.unwrap();
    assert!(
        report.unmigrated.iter().all(|left| left.key.contains("s-claimed")),
        "{report:?}"
    );
    assert!(!examples().await.contains(&key.to_string()));
    assert_eq!(cipher.open(key, &db.get(key).await.unwrap().0).unwrap(), value);
}

/// Nothing tells whether they hold writes in an older format, so neither `check` nor
/// `apply` may say that the bucket is done.
#[tokio::test]
async fn spool_files_that_can_not_be_looked_into_are_reported() {
    let (bucket, cipher) = open("v0.7.1/redb-aes", AES).await;
    abandon_migration(bucket.db.as_ref(), &cipher, &ITEMS, 2).await.unwrap();
    let spool = bucket.dir.path().join("spool");
    // Of the same directory, and with its file open for as long as it lives.
    let server = SpooledBackend::new(bucket.db.clone(), &spool);
    let body = cipher.seal("b", b"v", CompressionStrategy::None).unwrap();
    server.enqueue("b", body, None).await.unwrap();
    assert_eq!(server.recover_pending().await.unwrap().resolved, 1);
    let mut files = std::fs::read_dir(&spool).unwrap().map(|entry| entry.unwrap().path());
    let in_use = files.find(|path| path.is_file()).unwrap();
    let old = SystemTime::now() - Duration::from_secs(120);
    let handle = std::fs::File::options().write(true).open(&in_use).unwrap();
    handle.set_modified(old).unwrap();
    let recent = spool.join("recent.redb");
    std::fs::write(&recent, "just created").unwrap();
    let mut files = [in_use, recent].map(|file| file.display().to_string());
    files.sort();
    let db = SpooledBackend::new(bucket.db.clone(), &spool);

    let report = check(&db, Some(&cipher), &CheckOptions::default()).await.unwrap();
    let found: Vec<_> = report.of(Issue::UnseenSpoolFiles).cloned().collect();
    assert_eq!(found.len(), 1, "{found:?}");
    let mut examples = found[0].examples.clone();
    examples.sort();
    assert_eq!((found[0].count, examples), (2, files.to_vec()));
    assert_eq!((found[0].severity, found[0].fixed_by), (Severity::Action, None));
    assert!(!report.is_clean());

    let options = ApplyOptions::default()
        .with_transaction_max_age(Duration::ZERO)
        .with_steps([
            Step::RecoverTransactions,
            Step::RecoverUpdates,
            Step::ResealOlderFormats,
        ]);
    let applied = apply(&db, &cipher, &options).await.unwrap();
    assert!(applied.blocked_by.is_empty(), "{applied:?}");
    assert!(!applied.is_complete());
    let mut left: Vec<_> = applied.unmigrated.iter().map(|left| left.key.clone()).collect();
    left.retain(|key| files.contains(key));
    left.sort();
    assert_eq!(left, files);

    drop(server);
    std::fs::remove_file(spool.join("recent.redb")).unwrap();
    let report = check(&db, Some(&cipher), &CheckOptions::default()).await.unwrap();
    assert_eq!(report.of(Issue::UnseenSpoolFiles).count(), 0);
}

async fn tombstone_keys(db: &dyn Backend) -> Vec<String> {
    let listed = db.list_prefix("users/.deleted/").await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

/// Whatever `apply` is stopped at, running it again leaves one tombstone for each
/// delete, at its own key.
#[tokio::test]
async fn moving_the_tombstones_of_v0_7_1_can_be_interrupted() {
    let (bucket, cipher) = open("v0.7.1/files-xchacha", XCHACHA).await;
    let db = bucket.db.as_ref();
    abandon_migration(db, &cipher, &ITEMS, 2).await.unwrap();
    let options = ApplyOptions::default()
        .with_transaction_max_age(Duration::ZERO)
        .with_steps([Step::RecoverTransactions, Step::RecoverUpdates, Step::MoveTombstones]);
    let shared = ["users/.deleted/bea.json", "users/.deleted/dan.json"];
    assert_eq!(tombstone_keys(db).await, shared);
    let before = USERS.list_tombstones(db, &cipher).await.unwrap();
    let (bea, _) = db.get(shared[0]).await.unwrap();

    for changed in [2, 1, 0] {
        let applied = apply(db, &cipher, &options).await.unwrap();
        assert!(applied.is_complete(), "{applied:?}");
        assert_eq!(applied.outcome(Step::MoveTombstones), Some(&StepOutcome::done(changed)));
        let moved = tombstone_keys(db).await;
        assert_eq!(moved.len(), 2, "{moved:?}");
        assert!(moved.iter().all(|key| !shared.contains(&key.as_str())), "{moved:?}");
        let report = full_check(&bucket, &cipher).await;
        assert_eq!(report.of(Issue::SharedTombstones).count(), 0);
        assert!(
            report
                .detection
                .of(Family::Tombstones)
                .all(|found| found.era.is_current())
        );
        // As if it had died between storing the copy and deleting the original.
        if changed == 2 {
            assert_eq!(db.put_cas(shared[0], bea.clone(), None).await.unwrap(), s3db::Cas::Ok);
        }
    }

    let after = USERS.list_tombstones(db, &cipher).await.unwrap();
    let told = |all: &[(String, s3db::Tombstone)]| -> Vec<_> {
        let of_one = |(name, found): &(String, s3db::Tombstone)| {
            (
                name.clone(),
                found.deleted_at_ms,
                found.purge_state,
                found.restore_etag.clone(),
            )
        };
        all.iter().map(of_one).collect()
    };
    assert_eq!(told(&after), told(&before));
    USERS.restore::<User>(db, &cipher, "bea").await.unwrap();
    assert_eq!(
        USERS.get::<User>(db, &cipher, "bea").await.unwrap().0,
        Some(user("bea@x.org", 41))
    );
    assert_eq!(tombstone_keys(db).await.len(), 1);
}

/// Everything under `from`, as the release that wrote it would have stored it under
/// `to`.
async fn store_also_under(db: &dyn Backend, cipher: &Cipher, from: &str, to: &str) {
    for (key, _) in db.list_prefix(&format!("{from}/")).await.unwrap() {
        let copy = key.replacen(from, to, 1);
        let plain = cipher.open(&key, &db.get(&key).await.unwrap().0).unwrap();
        let sealed = cipher.seal(&copy, &plain, CompressionStrategy::None).unwrap();
        assert_eq!(db.put_cas(&copy, sealed, None).await.unwrap(), s3db::Cas::Ok);
    }
}

/// An application may keep its collections next to what this crate has there.
#[tokio::test]
async fn collections_under_conf_are_checked_and_upgraded() {
    static MEMBERS: Collection = Collection::new(".conf/members");
    static PARTS: Collection = Collection::new(".conf/txn-parts");
    let (bucket, cipher) = open("v0.7.1/files-xchacha", XCHACHA).await;
    let db = bucket.db.as_ref();
    store_also_under(db, &cipher, "users", ".conf/members").await;
    store_also_under(db, &cipher, "items", ".conf/txn-parts").await;
    // Its pending delete names the original by its etag, and the copy has another: as
    // it is, nothing would tell whether that is the deleted entry. This one landed.
    for (name, tombstone) in MEMBERS.list_tombstones(db, &cipher).await.unwrap() {
        if tombstone.purge_state == s3db::PurgeState::Pending {
            db.delete(&MEMBERS.key(&name).unwrap())
                .await
                .unwrap()
                .ensure_complete()
                .unwrap();
        }
    }
    let backed_up = db.list_prefix(".conf/backups/").await.unwrap();
    assert!(backed_up.iter().any(|(key, _)| key.contains("/.deleted/")));

    let report = full_check(&bucket, &cipher).await;
    let mut expected = unfinished_since_v0_4(Issue::UnfinishedTransactions, 1);
    expected.extend([
        (Issue::ClaimedExpiries, "sessions", 1),
        (Issue::UnfinishedMigration, "items", 1),
        (Issue::PendingDeletes, ".conf/members", 1),
        (Issue::SharedTombstones, ".conf/members", 2),
        (Issue::HistoryBehindSchema, ".conf/txn-parts", 1),
        (Issue::UnfinishedMigration, ".conf/txn-parts", 1),
    ]);
    assert_eq!(issues(&report), sorted(expected));

    abandon_migration(db, &cipher, &ITEMS, 2).await.unwrap();
    let options = ApplyOptions::default()
        .with_transaction_max_age(Duration::ZERO)
        .with_collections([&USERS, &MEMBERS]);
    let blocked = apply(db, &cipher, &options).await.unwrap();
    let blockers: Vec<_> = blocked.blocked_by.iter().map(|found| found.scope.as_str()).collect();
    assert_eq!(blockers, [".conf/txn-parts"]);

    abandon_migration(db, &cipher, &PARTS, 2).await.unwrap();
    let applied = apply(db, &cipher, &options).await.unwrap();
    assert_eq!(applied.outcome(Step::SettleDeletes), Some(&StepOutcome::done(2)));
    assert_eq!(applied.outcome(Step::MoveTombstones), Some(&StepOutcome::done(4)));
    let after = full_check(&bucket, &cipher).await;
    assert_eq!(after.of(Issue::SharedTombstones).count(), 0);
    assert_eq!(after.of(Issue::PendingDeletes).count(), 0);
    MEMBERS.restore::<User>(db, &cipher, "bea").await.unwrap();
    assert_eq!(
        MEMBERS.get::<User>(db, &cipher, "bea").await.unwrap().0,
        Some(user("bea@x.org", 41))
    );
    // A backup looks like a collection and isn't one.
    assert_eq!(db.list_prefix(".conf/backups/").await.unwrap(), backed_up);
}

/// A tombstone that was moved is still older than one of this release.
#[tokio::test]
async fn a_moved_tombstone_does_not_undo_a_later_delete() {
    let (bucket, cipher) = open("v0.7.1/files-xchacha", XCHACHA).await;
    let db = bucket.db.as_ref();
    abandon_migration(db, &cipher, &ITEMS, 2).await.unwrap();
    let options = ApplyOptions::default()
        .with_transaction_max_age(Duration::ZERO)
        .with_steps([Step::RecoverTransactions, Step::RecoverUpdates, Step::MoveTombstones]);
    assert_eq!(
        USERS
            .put(db, &cipher, "bea", &user("new@x.org", 1), None)
            .await
            .unwrap(),
        Cas::Ok
    );
    USERS.delete_without_archive(db, &cipher, "bea").await.unwrap();

    let applied = apply(db, &cipher, &options).await.unwrap();
    assert!(applied.is_complete(), "{applied:?}");
    assert!(USERS.restore::<User>(db, &cipher, "bea").await.is_err());
    assert_eq!(USERS.get::<User>(db, &cipher, "bea").await.unwrap().0, None);
}

#[tokio::test]
async fn wal_records_are_only_deleted_when_allowed() {
    let (bucket, cipher) = open("v0.7.1/files-xchacha", XCHACHA).await;
    let db = bucket.db.as_ref();
    abandon_migration(db, &cipher, &ITEMS, 2).await.unwrap();
    let options = ApplyOptions::default()
        .with_transaction_max_age(Duration::ZERO)
        .with_steps([Step::RecoverTransactions, Step::RecoverUpdates, Step::RemoveWalRecords]);

    let refused = apply(db, &cipher, &options).await.unwrap();
    assert!(matches!(
        refused.outcome(Step::RemoveWalRecords),
        Some(StepOutcome::Refused { .. })
    ));
    assert_eq!(db.list_prefix(".conf/wal/").await.unwrap().len(), 1);

    let allowed = apply(db, &cipher, &options.clone().with_allow_delete(true))
        .await
        .unwrap();
    assert_eq!(allowed.outcome(Step::RemoveWalRecords), Some(&StepOutcome::done(1)));
    assert!(db.list_prefix(".conf/wal/").await.unwrap().is_empty());
    assert!(db.get(".conf/encryption.json").await.unwrap().1.is_some());
}

#[tokio::test]
async fn a_v0_7_1_backup_is_restored_after_the_upgrade() {
    let (bucket, cipher) = open("v0.7.1/redb-aes", AES).await;
    let fresh = tempfile::tempdir().unwrap();
    let params = LocalParams::new(fresh.path().to_str().unwrap(), LocalEngine::Redb);
    let live = build_backend(&BackendConfig::Local(params)).unwrap();
    let live_cipher = get_or_create_cipher_for(live.as_ref(), AES, "another passphrase")
        .await
        .unwrap();

    let report = restore_collection(
        Source::new(bucket.db.as_ref(), &cipher),
        Destination::new(live.as_ref(), &live_cipher),
        &USERS,
        "daily",
        RestoreOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(report.manifest.kind, None);
    let (ana, _) = USERS.get::<User>(live.as_ref(), &live_cipher, "ana").await.unwrap();
    assert_eq!(ana, Some(user("ana@x.org", 32)));
}

#[tokio::test]
async fn buckets_of_v0_4_to_v0_6_are_told_apart_and_brought_up_to_date() {
    for (fixture, mode) in V0_4_TO_V0_6 {
        let (bucket, cipher) = open(fixture, mode).await;
        let db = bucket.db.as_ref();
        let report = full_check(&bucket, &cipher).await;

        assert_eq!(eras(&report, Family::EncryptionConfig), [between((4, 0), (6, 3))]);
        // XChaCha20 objects are still sealed that way: only the streams, whose
        // chunks weren't bound yet, date them.
        let (objects, streams) = if mode == AES {
            (between((2, 1), (7, 1)), between((2, 1), (6, 3)))
        } else {
            (Era::new(Release::new(1, 0), None), between((1, 0), (6, 3)))
        };
        assert_eq!(eras(&report, Family::SealedObjects), [objects], "{fixture}");
        assert_eq!(eras(&report, Family::Streams), [streams], "{fixture}");
        assert_eq!(eras(&report, Family::Transactions), [between((1, 0), (6, 3))]);
        assert_eq!(eras(&report, Family::SchemaState), [between((4, 0), (6, 3))]);
        assert_eq!(eras(&report, Family::LsmManifests), [between((3, 0), (6, 3))]);
        assert_eq!(report.detection.written_at_or_before(), Some(Release::new(6, 3)));

        let mut found = issues(&report);
        found.retain(|(issue, _, _)| *issue != Issue::OlderSealedFormats);
        // Both keys of the batch that died: its record doesn't say which of
        // them it had created. These releases stored a migration's cursor once
        // every 200 entries, so the one that died here left none.
        let mut expected = unfinished_since_v0_4(Issue::LegacyUnfinishedTransactions, 2);
        // v0.6.x did mark the entry, with a deadline that never comes.
        let claimed = (Issue::ClaimedExpiries, "sessions", 1);
        if fixture.starts_with("v0.6.") {
            expected.push(claimed);
        }
        assert_eq!(found, sorted(expected), "{fixture}");
        let legacy = report.of(Issue::LegacyUnfinishedTransactions).next().unwrap();
        assert_eq!(legacy.examples, ["txn/half-a.json", "txn/half-b.json"]);

        // What an expiry sweep of v0.6.3 was deleting when it died.
        let expired = s3db::ttl::expire_due(db, &cipher, &SESSIONS, SystemTime::now(), &ExpiryConfig::default())
            .await
            .unwrap();
        assert!(expired.failures.is_empty(), "{expired:?}");
        let options = ApplyOptions::default()
            .with_transaction_max_age(Duration::ZERO)
            .with_collections([&USERS, &ITEMS, &SESSIONS])
            .with_allow_delete(true)
            .with_steps(STEPS_OF_AN_UPGRADE);
        let applied = apply(db, &cipher, &options).await.unwrap();
        assert!(applied.is_complete(), "{fixture}: {applied:?}");

        let after = full_check(&bucket, &cipher).await;
        assert_eq!(issues(&after), [(Issue::HistoryBehindSchema, "items", 1)], "{fixture}");
        assert!(
            after
                .detection
                .of(Family::SealedObjects)
                .chain(after.detection.of(Family::Streams))
                .all(|evidence| evidence.era.is_current())
        );
        // The encryption config keeps the shape it had, so the release that
        // created the bucket still shows next to this one.
        assert!(after.detection.is_mixed());
        assert_data_reads(&bucket, &cipher).await;
        // The key that the half transaction of an old release created stays.
        assert!(db.get("txn/half-a.json").await.unwrap().1.is_some());
    }
}

/// v0.4.0 and older wrote the local log of a table in the clear. Its first bytes
/// read as the length of a sealed frame longer than a small log, which is what a
/// write cut short looks like: taken for one, the rows would be gone at the next
/// write.
#[tokio::test]
async fn a_log_v0_4_0_left_in_the_clear_is_refused_and_kept() {
    let (bucket, cipher) = open("v0.4.0/redb-aes", AES).await;
    let left = std::fs::read(fixture_path("v0.4.0/events.wal")).unwrap();
    // As the log of the table, and as what an interrupted flush set aside.
    for name in ["events.wal", "events.wal.rotating"] {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(name);
        std::fs::write(&file, &left).unwrap();
        let config = || {
            TableConfig::new(
                bucket.db.clone(),
                cipher.clone(),
                "tables/events",
                dir.path().join("events.wal"),
            )
        };
        let refused = [
            Table::open(config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
                .await
                .map(drop),
            Table::read_log(&config()).await.map(drop),
        ];
        for result in refused {
            let error = result.expect_err(name);
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
            assert!(format!("{error:#}").contains("in the clear"), "{error:#}");
        }
        assert_eq!(std::fs::read(&file).unwrap(), left, "{name}");
    }
}

#[tokio::test]
async fn a_bucket_of_v0_3_or_older_opens_once_its_data_key_is_wrapped() {
    for (fixture, mode, algorithm) in [
        ("v0.1.0/files-xchacha", XCHACHA, CipherAlgorithm::XChaCha20Poly1305),
        ("v0.2.1/files-aes", AES, CipherAlgorithm::Aes256Gcm),
        ("v0.3.0/redb-aes", AES, CipherAlgorithm::Aes256Gcm),
    ] {
        let bucket = bucket(fixture);
        let db = bucket.db.as_ref();
        let report = check(db, None, &CheckOptions::default()).await.unwrap();
        let unwrapped = report.of(Issue::UnwrappedEncryptionConfig).next().expect(fixture);
        assert_eq!(unwrapped.severity, Severity::Blocker);
        assert_eq!(eras(&report, Family::EncryptionConfig), [between((1, 0), (3, 0))]);
        assert!(get_or_create_cipher_for(db, mode, PASSPHRASE).await.is_err());

        let outcome = migrate_unwrapped_meta(db, PASSPHRASE, algorithm).await.unwrap();
        assert_eq!(outcome, MigrationOutcome::Migrated);
        let cipher = get_or_create_cipher_for(db, mode, PASSPHRASE).await.unwrap();

        let (ana, _) = USERS.get::<User>(db, &cipher, "ana").await.unwrap();
        assert_eq!(ana, Some(user("ana@x.org", 32)));
        assert_eq!(USERS.list_versions(db, "ana").await.unwrap().len(), 2);
        let (name, _) = BY_EMAIL.resolve::<String>(db, &cipher, "carl@x.org").await.unwrap();
        assert_eq!(name.as_deref(), Some("carl"));
        assert_stream_and_table_read(&bucket, &cipher).await;

        let report = full_check(&bucket, &cipher).await;
        assert_eq!(report.of(Issue::UnwrappedEncryptionConfig).count(), 0);
        assert_eq!(report.of(Issue::UnreadableRecords).count(), 0, "{:?}", report.findings);
        assert_eq!(report.of(Issue::LegacyUnfinishedTransactions).next().unwrap().count, 2);
        if mode == AES {
            // Not the only one: reading the table has this release write to it.
            assert!(
                eras(&report, Family::SealedObjects).contains(&between((2, 1), (7, 1))),
                "{fixture}"
            );
            assert!(report.of(Issue::OlderSealedFormats).next().is_some(), "{fixture}");
        }
        let stream = report.detection.of(Family::Streams).next().unwrap();
        assert_eq!(stream.era.until, Some(Release::new(6, 3)));

        let options = ApplyOptions::default()
            .with_transaction_max_age(Duration::ZERO)
            .with_collections([&USERS])
            .with_allow_delete(true)
            .with_steps(STEPS_OF_AN_UPGRADE);
        let applied = apply(db, &cipher, &options).await.unwrap();
        assert!(applied.is_complete(), "{fixture}: {applied:?}");
        let after = full_check(&bucket, &cipher).await;
        assert!(after.is_clean(), "{fixture}: {:?}", after.findings);
        let (ana, _) = USERS.get::<User>(db, &cipher, "ana").await.unwrap();
        assert_eq!(ana, Some(user("ana@x.org", 32)));
        assert_stream_and_table_read(&bucket, &cipher).await;

        let (sealed, _) = db.get("streams/pack.bin").await.unwrap();
        let format = Cipher::sealed_format(&sealed).unwrap();
        assert_eq!(format.layout, SealedLayout::BoundStream);
        assert_ne!(format.sealed_with, SealedWith::Aes256GcmLooseNonce);
    }
}

#[tokio::test]
async fn the_migration_v0_7_1_left_halfway_goes_on() {
    let (bucket, cipher) = open("v0.7.1/redb-aes", AES).await;
    let db = bucket.db.as_ref();
    let state = schema_state(db, &cipher, &ITEMS).await.unwrap();
    assert_eq!(state.version, 1);
    assert!(state.in_progress.is_some());

    let report = s3db::migrate::migrate_entries(db, &cipher, &ITEMS, 2, "add stock", |old: ItemV1| {
        Ok(s3db::Rewrite::Write(ItemV2 {
            title: old.title,
            stock: 1,
        }))
    })
    .await
    .unwrap();
    assert!(report.is_clean(), "{report:?}");
    for n in 0..5 {
        let (item, _) = ITEMS.get::<ItemV2>(db, &cipher, &format!("item-{n}")).await.unwrap();
        assert_eq!(item.map(|item| item.stock), Some(1), "item-{n}");
    }
    let after = full_check(&bucket, &cipher).await;
    assert_eq!(after.of(Issue::UnfinishedMigration).count(), 0);
}

#[test]
fn old_config_keys_are_renamed_where_they_are_found() {
    let mut config = serde_json::json!({
        "driver": "local",
        "bucket": "/data",
        "gc": { "tombstone_retry_age": 1000, "tombstone_purge_age": 2000, "history_max_age": 3000 },
        "resilience": { "base_backoff": 50, "circuit_breaker": { "open_duration": 9000 } },
        "caches": [{ "max_entries": 10, "ttl": 500 }],
        "session": { "ttl": 60 },
    });
    let upgrade = upgrade_tree(&mut config);

    assert_eq!(upgrade.changes.len(), 6);
    assert_eq!(upgrade.ambiguous, ["session.ttl"]);
    assert!(upgrade.conflicts.is_empty() && upgrade.dropped_drivers.is_empty());
    assert_eq!(config["session"]["ttl"], 60);
    assert_eq!(
        config["caches"][0],
        serde_json::json!({ "max_entries": 10, "ttl_ms": 500 })
    );

    let gc: s3db::GcConfig = serde_json::from_value(config["gc"].clone()).unwrap();
    assert_eq!(gc.history_max_age, Some(Duration::from_secs(3)));
    let resilience: s3db::ResilienceConfig = serde_json::from_value(config["resilience"].clone()).unwrap();
    assert_eq!(resilience.base_backoff, Duration::from_millis(50));
    let cache: s3db::CacheConfig = serde_json::from_value(config["caches"][0].clone()).unwrap();
    assert_eq!(cache.ttl, Duration::from_millis(500));

    // Nothing left to rename.
    assert!(upgrade_tree(&mut config).changes.is_empty());
}

#[test]
fn a_config_section_keeps_what_it_meant() {
    let mut cache = serde_json::json!({ "ttl": 500 });
    assert_eq!(upgrade_section(Section::Cache, &mut cache).changes.len(), 1);
    assert_eq!(cache, serde_json::json!({ "ttl_ms": 500 }));

    // `soft` was `false` where a file of v0.7.1 left it out.
    let mut expiry = serde_json::json!({});
    upgrade_section(Section::Expiry, &mut expiry);
    let expiry: s3db::ExpiryConfig = serde_json::from_value(expiry).unwrap();
    assert!(!expiry.soft);
    let mut kept = serde_json::json!({ "soft": true });
    assert!(upgrade_section(Section::Expiry, &mut kept).changes.is_empty());

    let mut both = serde_json::json!({ "history_max_age": 1, "history_max_age_ms": 2 });
    let upgrade = upgrade_section(Section::Gc, &mut both);
    assert_eq!(upgrade.conflicts, ["history_max_age"]);
    assert!(!upgrade.is_clean());

    let mut dropped = serde_json::json!({ "store": { "driver": "azure", "bucket": "x" } });
    assert_eq!(upgrade_tree(&mut dropped).dropped_drivers, ["store"]);
}

/// The cursor of v0.6.3 and older: where the run had got to, and nothing about
/// the rewrite it was making.
#[derive(Serialize)]
struct OldCursor {
    version: u32,
    name: String,
    started_at_ms: u64,
    last_name: Option<String>,
    entries_rewritten: u64,
}

#[derive(Serialize)]
struct OldSchemaState {
    version: u32,
    applied: Vec<()>,
    in_progress: Option<OldCursor>,
}

#[tokio::test]
async fn a_migration_v0_6_3_left_past_its_first_page_blocks() {
    let (bucket, cipher) = open("v0.6.3/redb-aes", AES).await;
    let db = bucket.db.as_ref();
    // The generator's collections are too small for v0.6.3 to have stored a
    // cursor, so this is the record it stores after 200 entries.
    let state = OldSchemaState {
        version: 1,
        applied: Vec::new(),
        in_progress: Some(OldCursor {
            version: 2,
            name: "add stock".to_string(),
            started_at_ms: 1,
            last_name: Some("item-1".to_string()),
            entries_rewritten: 200,
        }),
    };
    let (_, etag) = db.get("items/.schema.json").await.unwrap();
    assert_eq!(
        s3db::put_json(db, "items/.schema.json", &state, etag.as_deref(), &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );

    let report = full_check(&bucket, &cipher).await;
    let legacy = report.of(Issue::LegacyUnfinishedMigration).next().expect("a finding");
    assert_eq!((legacy.severity, legacy.scope.as_str()), (Severity::Blocker, "items"));
    assert_eq!(report.of(Issue::UnfinishedMigration).count(), 0);

    let options = ApplyOptions::default().with_transaction_max_age(Duration::ZERO);
    let applied = apply(db, &cipher, &options).await.unwrap();
    assert!(matches!(
        applied.outcome(Step::ResealOlderFormats),
        Some(StepOutcome::Refused { .. })
    ));
    assert!(
        applied
            .blocked_by
            .iter()
            .any(|finding| finding.issue == Issue::LegacyUnfinishedMigration)
    );
}

/// Stores in `prefix` the record v0.6.3 leaves mid-migration, with the cursor at `last_name`.
async fn store_old_cursor(db: &dyn Backend, cipher: &Cipher, prefix: &str, last_name: Option<&str>) {
    let state = OldSchemaState {
        version: 1,
        applied: Vec::new(),
        in_progress: Some(OldCursor {
            version: 2,
            name: "add stock".to_string(),
            started_at_ms: 1,
            last_name: last_name.map(str::to_string),
            entries_rewritten: 0,
        }),
    };
    let key = format!("{prefix}/.schema.json");
    let (_, etag) = db.get(&key).await.unwrap();
    let stored = s3db::put_json(db, &key, &state, etag.as_deref(), cipher).await.unwrap();
    assert_eq!(stored, s3db::Cas::Ok);
}

/// Whether this release goes on with an old cursor depends on whether entries are
/// left after it, which `check` can't tell: it reports every one the same way, and
/// the advice has to hold both times.
#[tokio::test]
async fn an_old_cursor_is_reported_as_what_migrate_makes_of_it() {
    static EMPTY: Collection = Collection::new("empty");
    for (collection, last_name, goes_on) in [
        // Past every entry there is.
        (&ITEMS, Some("zzz"), true),
        (&ITEMS, Some("item-1"), false),
        // Stored without a name, and entries there now.
        (&ITEMS, None, false),
        (&EMPTY, None, true),
    ] {
        let (bucket, cipher) = open("v0.6.3/redb-aes", AES).await;
        let db = bucket.db.as_ref();
        let prefix = collection.prefix.as_ref();
        store_old_cursor(db, &cipher, prefix, last_name).await;

        let report = full_check(&bucket, &cipher).await;
        assert_eq!(report.of(Issue::UnfinishedMigration).count(), 0, "{last_name:?}");
        let legacy = report.of(Issue::LegacyUnfinishedMigration).next().expect("a finding");
        assert_eq!((legacy.severity, legacy.scope.as_str()), (Severity::Blocker, prefix));
        assert!(
            legacy.advice.contains("no entry is left after its cursor"),
            "{}",
            legacy.advice
        );
        let options = ApplyOptions::default().with_transaction_max_age(Duration::ZERO);
        let applied = apply(db, &cipher, &options).await.unwrap();
        assert!(matches!(
            applied.outcome(Step::ResealOlderFormats),
            Some(StepOutcome::Refused { .. })
        ));

        let migrated = migrate_entries(db, &cipher, collection, 2, "add stock", |old: ItemV1| {
            Ok(Rewrite::Write(ItemV2 {
                title: old.title,
                stock: 1,
            }))
        })
        .await;
        match migrated {
            Ok(_) => {
                assert!(goes_on, "{last_name:?}");
                let after = full_check(&bucket, &cipher).await;
                assert_eq!(after.of(Issue::LegacyUnfinishedMigration).count(), 0);
            }
            Err(error) => assert!(!goes_on && format!("{error:#}").contains("0.6.3"), "{error:#}"),
        }
    }
}

/// Stores entries as v0.6.3 did, archiving nothing.
async fn store_entries<T: Serialize>(db: &dyn Backend, cipher: &Cipher, entries: &[(&str, T)]) {
    for (key, value) in entries {
        let (_, etag) = db.get(key).await.unwrap();
        let stored = s3db::put_json(db, key, value, etag.as_deref(), cipher).await.unwrap();
        assert_eq!(stored, s3db::Cas::Ok);
    }
}

fn v1(title: &str) -> ItemV1 {
    ItemV1 {
        title: title.to_string(),
    }
}

/// The migration of the fixture had rewritten its five entries when it died, which
/// nothing shows. This takes three of them back to where one that died after two
/// would have left them.
#[tokio::test]
async fn a_migration_v0_6_3_left_in_its_first_page_is_found_by_the_fields() {
    let (bucket, cipher) = open("v0.6.3/redb-aes", AES).await;
    let db = bucket.db.as_ref();
    assert_eq!(schema_state(db, &cipher, &ITEMS).await.unwrap().in_progress, None);
    let left = ["items/item-2.json", "items/item-3.json", "items/item-4.json"];
    store_entries(db, &cipher, &left.map(|key| (key, v1("label")))).await;

    let report = full_check(&bucket, &cipher).await;
    let mixed = report.of(Issue::MixedEntryFields).next().expect("a finding");
    assert_eq!((mixed.severity, mixed.scope.as_str()), (Severity::Action, "items"));
    assert_eq!(mixed.count, 2);
    assert_eq!(mixed.examples, ["items/item-0.json", "items/item-1.json"]);
    assert!(!report.is_clean());

    // It blocks nothing: no step depends on what shape an entry has.
    let options = ApplyOptions::default()
        .with_transaction_max_age(Duration::ZERO)
        .with_collections([&USERS]);
    let applied = apply(db, &cipher, &options).await.unwrap();
    assert!(applied.blocked_by.is_empty(), "{applied:?}");
    assert_eq!(
        full_check(&bucket, &cipher).await.of(Issue::MixedEntryFields).count(),
        1
    );

    // As the finding says: the transform leaves alone what was rewritten.
    #[derive(Default, Deserialize)]
    struct Either {
        title: String,
        stock: Option<u32>,
    }
    let migrated = migrate_entries(db, &cipher, &ITEMS, 2, "add stock", |old: Either| {
        Ok(match old.stock {
            Some(_) => Rewrite::Keep,
            None => Rewrite::Write(ItemV2 {
                title: old.title,
                stock: 1,
            }),
        })
    })
    .await
    .unwrap();
    assert_eq!((migrated.unchanged, migrated.rewritten), (2, 3));
    let after = full_check(&bucket, &cipher).await;
    assert_eq!(after.of(Issue::MixedEntryFields).count(), 0);
}

/// No record tells of a collection that was only written with `put`, so it has to
/// be given, with the layout of its keys.
#[tokio::test]
async fn a_collection_never_migrated_is_looked_at_when_given() {
    static PLAIN: Collection = Collection::new("plain");
    static REPOS: Collection = Collection::new_with_suffix("repos", "/.conf/config.json");
    let (bucket, cipher) = open("v0.6.3/redb-aes", AES).await;
    let db = bucket.db.as_ref();
    let migrated = ItemV2::default();
    store_entries(
        db,
        &cipher,
        &[
            ("plain/a.json", &migrated),
            ("repos/acme/a/.conf/config.json", &migrated),
        ],
    )
    .await;
    store_entries(
        db,
        &cipher,
        &[("plain/b.json", v1("b")), ("repos/acme/b/.conf/config.json", v1("b"))],
    )
    .await;
    let unasked = full_check(&bucket, &cipher).await;
    assert_eq!(unasked.of(Issue::MixedEntryFields).count(), 0);

    let options = CheckOptions::default().with_collections([&PLAIN, &REPOS, &USERS]);
    let mixed_of = |report: &CheckReport| -> Vec<_> {
        report
            .of(Issue::MixedEntryFields)
            .map(|found| (found.scope.clone(), found.examples.clone()))
            .collect()
    };
    let report = check(db, Some(&cipher), &options).await.unwrap();
    let plain = ("plain".to_string(), vec!["plain/a.json".to_string()]);
    let repos = ("repos".to_string(), vec!["repos/acme/a/.conf/config.json".to_string()]);
    assert_eq!(mixed_of(&report), [plain, repos.clone()]);

    // The way to say that the fields are meant to differ.
    baseline(db, &cipher, &PLAIN, 0, "entries looked at").await.unwrap();
    let report = check(db, Some(&cipher), &options).await.unwrap();
    assert_eq!(mixed_of(&report), [repos]);
}

/// v0.6.3 stored its first cursor after 200 entries, so it can have rewritten that
/// many without one.
#[tokio::test]
async fn a_whole_page_rewritten_without_a_cursor_is_found() {
    let (bucket, cipher) = open("v0.6.3/redb-aes", AES).await;
    let db = bucket.db.as_ref();
    let keys: Vec<String> = (0..203).map(|n| format!("many/{n:03}.json")).collect();
    let (rewritten, left) = keys.split_at(200);
    let rewritten: Vec<_> = rewritten.iter().map(|key| (key.as_str(), ItemV2::default())).collect();
    let left: Vec<_> = left.iter().map(|key| (key.as_str(), v1("left"))).collect();
    store_entries(db, &cipher, &rewritten).await;
    store_entries(db, &cipher, &left).await;

    let many = Collection::new("many");
    let options = CheckOptions::default().with_collections([&many]);
    let report = check(db, Some(&cipher), &options).await.unwrap();
    let mixed = report.of(Issue::MixedEntryFields).next().expect("a finding");
    assert_eq!((mixed.count, mixed.examples.len()), (200, MAX_EXAMPLES));
}

/// v0.6.3 can't open a bucket created since, so it can't have left anything there.
#[tokio::test]
async fn entries_of_a_newer_bucket_may_have_different_fields() {
    let (bucket, cipher) = open("v0.7.1/files-xchacha", XCHACHA).await;
    let db = bucket.db.as_ref();
    store_entries(db, &cipher, &[("plain/a.json", ItemV2::default())]).await;
    store_entries(db, &cipher, &[("plain/b.json", v1("b"))]).await;
    let plain = Collection::new("plain");
    let options = CheckOptions::default().with_collections([&plain]);
    let report = check(db, Some(&cipher), &options).await.unwrap();
    assert_eq!(report.of(Issue::MixedEntryFields).count(), 0);
}

#[tokio::test]
async fn hashed_copies_of_an_index_of_v0_7_1_are_made_only_when_asked() {
    let (bucket, cipher) = open("v0.7.1/files-xchacha", XCHACHA).await;
    let db = bucket.db.as_ref();
    abandon_migration(db, &cipher, &ITEMS, 2).await.unwrap();
    let hasher = s3db::IndexHasher::get_or_create(db, &cipher).await.unwrap();
    let by_email = SecondaryIndex::new("idx", "email", Segment::Hashed(hasher.clone()));
    let by_age = MultiIndex::new_owned("idx".to_string(), "age".to_string(), Segment::Hashed(hasher));
    let recover = [Step::RecoverTransactions, Step::RecoverUpdates];

    let refused = ApplyOptions::default()
        .with_transaction_max_age(Duration::ZERO)
        .with_steps(recover.into_iter().chain([Step::HashIndexes]));
    let report = apply(db, &cipher, &refused).await.unwrap();
    assert!(matches!(
        report.outcome(Step::HashIndexes),
        Some(StepOutcome::Refused { .. })
    ));

    let options = refused.clone().with_hashed_indexes([
        HashedIndex::secondary(&by_email, Segment::Base64, b"carl@x.org"),
        HashedIndex::multi(&by_age, Segment::Base64, b"52"),
    ]);
    let report = apply(db, &cipher, &options).await.unwrap();
    // Four addresses and four ages.
    assert_eq!(report.outcome(Step::HashIndexes), Some(&StepOutcome::done(8)));
    assert!(report.is_complete(), "{report:?}");

    let (name, _) = by_email.resolve::<String>(db, &cipher, "carl@x.org").await.unwrap();
    assert_eq!(name.as_deref(), Some("carl"));
    assert_eq!(by_age.members(db, &cipher, "52").await.unwrap(), ["carl"]);
    // The old layout still answers: nothing was deleted.
    let (name, _) = BY_EMAIL.resolve::<String>(db, &cipher, "carl@x.org").await.unwrap();
    assert_eq!(name.as_deref(), Some("carl"));

    let after = full_check(&bucket, &cipher).await;
    let hashed = after.detection.of(Family::IndexEntries).next().expect("hashed entries");
    assert_eq!((hashed.count, hashed.era.is_current()), (8, true));
    let again = apply(db, &cipher, &options).await.unwrap();
    assert_eq!(again.outcome(Step::HashIndexes), Some(&StepOutcome::done(0)));
}

/// Whatever release named them, and also when they can't be read.
#[tokio::test]
async fn snapshot_leases_are_told_apart_by_their_key() {
    let (bucket, cipher) = open("v0.7.1/files-xchacha", XCHACHA).await;
    let db = bucket.db.as_ref();
    let before = full_check(&bucket, &cipher).await;
    let old = ".conf/snapshots/0123456789abcdef0123456789abcdef.json";
    assert_eq!(db.put_cas(old, b"damaged".to_vec(), None).await.unwrap(), Cas::Ok);
    let snapshot = ReadSnapshot::open(db, &cipher, Duration::from_secs(300)).await.unwrap();
    let new = format!(".conf/snapshots/{}.json", snapshot.snapshot_id());
    let report = s3db::gc::sweep(db, &cipher, &USERS, &s3db::GcConfig::default())
        .await
        .unwrap();
    assert_eq!(report.snapshot_leases_unreadable, 1);

    let after = full_check(&bucket, &cipher).await;
    let unreadable = |report: &CheckReport| {
        report
            .of(Issue::UnreadableRecords)
            .map(|found| found.count)
            .sum::<u64>()
    };
    assert_eq!(unreadable(&after), unreadable(&before) + 1, "the damaged one only");

    // By their keys alone.
    let named = check(db, None, &CheckOptions::default()).await.unwrap();
    for report in [&after, &named] {
        let current: Vec<_> = report
            .detection
            .of(Family::SnapshotLeases)
            .filter(|evidence| evidence.era.is_current())
            .flat_map(|evidence| &evidence.examples)
            .collect();
        assert_eq!(current.len(), 2, "{current:?}");
        assert!(current.contains(&&new), "{current:?}");
        assert!(
            current.iter().any(|key| key.starts_with(".conf/snapshots-unreadable/")),
            "{current:?}"
        );
    }
}

/// A process that died while checking a listing, or credentials that can't delete there, leave
/// the witness in an index directory for good, and no key has anything to do with it.
#[tokio::test]
async fn a_leftover_listing_witness_in_a_hashed_index_is_not_a_record() {
    let (bucket, cipher) = open("v0.7.1/files-xchacha", XCHACHA).await;
    let db = bucket.db.as_ref();
    let (_other_bucket, other_cipher) = open("v0.7.1/redb-aes", AES).await;
    let before = full_check(&bucket, &cipher).await;

    let name = |id: u8| format!("\u{10fffd}s3db-listing-witness-{id:032x}");
    let left = [
        format!("idx/email/.h1/{}", name(1)),
        format!("idx/age/.h1/digest/{}", name(2)),
    ];
    for key in &left {
        let stored = db.put_cas(key, b"s3db listing witness".to_vec(), None).await.unwrap();
        assert_eq!(stored, Cas::Ok);
    }
    let report = full_check(&bucket, &cipher).await;
    assert_eq!(issues(&report), issues(&before), "{:?}", report.findings);
    let entries =
        |report: &CheckReport| -> u64 { report.detection.of(Family::IndexEntries).map(|found| found.count).sum() };
    assert_eq!(entries(&report), entries(&before), "{:?}", report.detection);

    // The name alone says nothing: these have to be looked at.
    let sealed = format!("idx/age/.h1/digest/{}", name(3));
    let record = other_cipher
        .seal(&sealed, b"s3db listing witness", CompressionStrategy::None)
        .unwrap();
    let longer = format!("idx/email/.h1/{}", name(4));
    let foreign = [(sealed, record), (longer, b"s3db listing witness.".to_vec())];
    for (key, body) in &foreign {
        assert_eq!(db.put_cas(key, body.clone(), None).await.unwrap(), Cas::Ok);
    }
    let report = full_check(&bucket, &cipher).await;
    let mut unreadable: Vec<_> = report
        .of(Issue::UnreadableRecords)
        .flat_map(|finding| &finding.examples)
        .collect();
    unreadable.sort();
    let mut expected: Vec<_> = foreign.iter().map(|(key, _)| key).collect();
    expected.sort();
    assert_eq!(unreadable, expected);
    assert_eq!(
        entries(&report),
        entries(&before) + foreign.len() as u64,
        "{:?}",
        report.detection
    );
}

#[tokio::test]
async fn the_epoch_of_a_hashed_sharded_index_is_not_counted_as_an_entry() {
    let (bucket, cipher) = open("v0.7.1/files-xchacha", XCHACHA).await;
    let db = bucket.db.as_ref();
    let entries =
        |report: &CheckReport| -> u64 { report.detection.of(Family::IndexEntries).map(|found| found.count).sum() };
    // With the entries read, and with their keys alone to go by.
    let by_keys = CheckOptions::default().with_sealed_formats(false);
    let read = full_check(&bucket, &cipher).await;
    let unread = check(db, Some(&cipher), &by_keys).await.unwrap();
    let named = check(db, None, &CheckOptions::default()).await.unwrap();

    for (at, directory) in ["idx/email/.h1", "idx/age/.h1-0123456789abcdef"].iter().enumerate() {
        let key = format!("{directory}/.shard-epoch.json");
        let epoch = cipher.seal(&key, b"epoch", CompressionStrategy::None).unwrap();
        assert_eq!(db.put_cas(&key, epoch, None).await.unwrap(), Cas::Ok);

        let after_read = full_check(&bucket, &cipher).await;
        let after_unread = check(db, Some(&cipher), &by_keys).await.unwrap();
        let after_named = check(db, None, &CheckOptions::default()).await.unwrap();
        for (before, after) in [(&read, &after_read), (&unread, &after_unread), (&named, &after_named)] {
            assert_eq!(entries(after), entries(before), "{at}: {:?}", after.detection);
            assert_eq!(issues(after), issues(before), "{at}: {:?}", after.findings);
        }
    }
}
