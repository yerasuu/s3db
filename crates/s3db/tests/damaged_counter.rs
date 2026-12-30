//! On the `files` engine an object whose version counter (`.s3dbrev`) is damaged is
//! there and can't be read. The passes that go over many objects report it and go
//! on with the rest, and none takes it for one that is done with.
#![allow(deprecated)]

use s3db::backup::{
    BackupOptions, Destination, OnExisting, RestoreOptions, Source, backup_collection, restore_collection,
};
use s3db::cipher::SALT_LEN;
use s3db::compat::{
    ApplyOptions, CheckOptions, CheckReport, HashedIndex, Issue, Severity, Step, StepOutcome, apply, check,
};
use s3db::gc::sweep;
use s3db::key_rotation::{KeyRing, forget_key, get_or_create_keyring, reencrypt, rotate, scan_key_usage};
use s3db::maintenance::MaintenanceScanner;
use s3db::metrics::NoopMetrics;
use s3db::migrate::{migrate_entries, migrate_history, schema_state};
use s3db::ttl::{expiry_of, set_expiry};
use s3db::{
    Backend, Blob, Cas, Cipher, Collection, CompressionStrategy, ErrorKind, GcConfig, IndexHasher, LocalBackend,
    LocalEngine, LocalParams, MIN_ORPHAN_PART_AGE, MultiIndex, PurgeState, ResilienceConfig, Rewrite, SecondaryIndex,
    Segment, ShardedIndex, UnreadableObject, Update, build_resilient_backend, put_json,
};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static NOTES: Collection = Collection::new("notes");
static OTHERS: Collection = Collection::new("others");
const NO_LIMIT: u64 = u64::MAX;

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

fn unreadable_keys(unreadable: &[UnreadableObject]) -> Vec<&str> {
    unreadable.iter().map(|left| left.key.as_str()).collect()
}

async fn put(backend: &dyn Backend, cipher: &Cipher, collection: &Collection, name: &str, value: u32) {
    let (_, etag) = collection.get::<u32>(backend, cipher, name).await.unwrap();
    let cas = collection.put(backend, cipher, name, &value, etag.as_deref()).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

async fn get(backend: &dyn Backend, cipher: &Cipher, name: &str) -> Option<u32> {
    NOTES.get(backend, cipher, name).await.unwrap().0
}

async fn keys(backend: &dyn Backend, prefix: &str) -> Vec<String> {
    let listed = backend.list_prefix(prefix).await.unwrap();
    listed.into_iter().map(|(key, _size)| key).collect()
}

/// `names` under a key that has been retired since, each with its creation time.
async fn rotated(backend: &dyn Backend, names: &[&str]) -> (KeyRing, String) {
    let mut ring = get_or_create_keyring(backend, "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    for name in names {
        put(backend, &ring.cipher().unwrap(), &NOTES, name, 1).await;
    }
    rotate(backend, &mut ring, "p2").await.unwrap();
    (ring, old)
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

#[tokio::test]
async fn a_rotation_reports_it_and_never_forgets_its_key() {
    for wrapped in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut backend: Arc<dyn Backend> = Arc::new(files(dir.path()));
        if wrapped {
            backend = build_resilient_backend(backend, ResilienceConfig::default(), Arc::new(NoopMetrics)).backend;
        }
        let backend = &*backend;
        let (ring, old) = rotated(backend, &["a", "b", "c"]).await;
        let was = damage(dir.path(), "notes/b.json");

        let usage = scan_key_usage(backend, &ring, &old, "").await.unwrap();
        assert_eq!(usage.unreadable, ["notes/b.json"]);
        assert_eq!(usage.still_encrypted_under_this_key, 5);
        assert!(!usage.is_unused());

        let started = Instant::now();
        let report = reencrypt(backend, &ring, NO_LIMIT).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(10), "{:?}", started.elapsed());
        assert_eq!(report.unreadable, ["notes/b.json"]);
        assert_eq!((report.rewritten, report.skipped.total()), (5, 0));
        assert!(!report.is_complete());

        let usage = scan_key_usage(backend, &ring, &old, "").await.unwrap();
        assert_eq!(usage.still_encrypted_under_this_key, 0);
        assert!(!usage.is_unused());
        let refused = forget_key(backend, &ring, &old).await.unwrap_err();
        assert!(format!("{refused:#}").contains("notes/b.json"), "{refused:#}");

        std::fs::write(counter(dir.path(), "notes/b.json"), was).unwrap();
        let report = reencrypt(backend, &ring, NO_LIMIT).await.unwrap();
        assert!(report.is_complete(), "{report:?}");
        assert_eq!(report.rewritten, 1);
        forget_key(backend, &ring, &old).await.unwrap();
        assert_eq!(get(backend, ring.active_only(), "b").await, Some(1));
    }
}

/// It read as absent, so its key was let go of.
#[tokio::test]
async fn a_rotation_rewrites_an_object_without_its_counter() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let (ring, old) = rotated(&backend, &["a", "b"]).await;
    std::fs::remove_file(counter(dir.path(), "notes/b.json")).unwrap();

    let usage = scan_key_usage(&backend, &ring, &old, "").await.unwrap();
    assert_eq!(usage.still_encrypted_under_this_key, 4);
    let report = reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.rewritten, 4);
    forget_key(&backend, &ring, &old).await.unwrap();
    assert_eq!(get(&backend, ring.active_only(), "b").await, Some(1));
}

/// What the record names is recognised by its bytes when it is rolled back.
#[tokio::test]
async fn the_objects_of_a_damaged_transaction_record_are_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let mut ring = get_or_create_keyring(&backend, "p1", &HashMap::new()).await.unwrap();
    let old = ring.cipher().unwrap();
    put(&backend, &old, &NOTES, "a", 1).await;
    put(&backend, &old, &NOTES, "b", 1).await;
    #[derive(serde::Serialize)]
    struct Op {
        key: String,
        value: Vec<u8>,
    }
    #[derive(serde::Serialize)]
    struct Record {
        status: &'static str,
        ops: Vec<Op>,
        started_at_ms: u64,
        sealed_hashes: Vec<String>,
    }
    let key = "notes/a.json".to_string();
    let record = Record {
        status: "Preparing",
        ops: vec![Op { key, value: vec![1] }],
        started_at_ms: 1,
        sealed_hashes: vec![String::new()],
    };
    let record_key = ".conf/txn/0123.json";
    assert_eq!(
        put_json(&backend, record_key, &record, None, &old).await.unwrap(),
        Cas::Ok
    );
    rotate(&backend, &mut ring, "p2").await.unwrap();
    damage(dir.path(), record_key);

    let report = reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
    let skipped: Vec<_> = report.skipped.iter().map(|(key, _)| key.as_str()).collect();
    assert_eq!(skipped, ["notes/a.json"]);
    assert_eq!(report.unreadable, [record_key]);

    // The recovery can't read it either, and nothing is rewritten over it.
    let cipher = ring.cipher().unwrap();
    let options = ApplyOptions::default().with_transaction_max_age(Duration::ZERO);
    let applied = apply(&backend, &cipher, &options).await.unwrap();
    assert!(!applied.is_complete());
    let blocked: Vec<_> = applied.blocked_by.iter().map(|finding| finding.issue).collect();
    assert_eq!(blocked, [Issue::UnfinishedTransactions]);
}

fn unreadable(report: &CheckReport) -> Vec<&str> {
    let found = report.of(Issue::UnreadableRecords);
    found
        .flat_map(|finding| finding.examples.iter().map(String::as_str))
        .collect()
}

#[tokio::test]
async fn a_check_reports_each_record_once_and_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let ring = get_or_create_keyring(&backend, "p1", &HashMap::new()).await.unwrap();
    let cipher = &ring.cipher().unwrap();
    for name in ["a", "b"] {
        put(&backend, cipher, &NOTES, name, 1).await;
        NOTES.delete(&backend, cipher, name).await.unwrap();
    }
    put(&backend, cipher, &OTHERS, "a", 1).await;
    put(&backend, cipher, &OTHERS, "b", 1).await;
    let clean = check(&backend, Some(cipher), &CheckOptions::default()).await.unwrap();
    assert!(clean.is_clean(), "{clean:?}");

    let tombstones = keys(&backend, "notes/.deleted/").await;
    let config = ".conf/encryption.json";
    damage(dir.path(), config);
    damage(dir.path(), &tombstones[0]);
    std::fs::remove_file(counter(dir.path(), &tombstones[1])).unwrap();
    let report = check(&backend, Some(cipher), &CheckOptions::default()).await.unwrap();
    assert_eq!(
        unreadable(&report),
        [config, &tombstones[0]],
        "the other one is readable"
    );
    let finding = report.of(Issue::UnreadableRecords).next().unwrap();
    assert_eq!((finding.count, finding.severity), (2, Severity::Action));
    assert!(!report.is_clean());
    assert_eq!(report.detection.evidence, clean.detection.evidence);

    // Looked into only when the collection is given, with no release before v0.7.0
    // ruled out.
    let mut plain: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join(config)).unwrap()).unwrap();
    plain.as_object_mut().unwrap().remove("format");
    std::fs::write(dir.path().join(config), serde_json::to_vec(&plain).unwrap()).unwrap();
    damage(dir.path(), "others/a.json");
    let options = CheckOptions::default().with_collections([&OTHERS]);
    let report = check(&backend, Some(cipher), &options).await.unwrap();
    assert!(unreadable(&report).contains(&"others/a.json"), "{report:?}");
}

#[tokio::test]
async fn an_upgrade_goes_on_past_it_and_is_not_complete() {
    let dir = tempfile::tempdir().unwrap();
    // No fixture is both of this engine and in an older sealed format.
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/compat/v0.7.1/redb-aes");
    let redb_dir = tempfile::tempdir().unwrap();
    copy_dir(&fixture, redb_dir.path());
    let root = redb_dir.path().to_string_lossy().into_owned();
    let redb = LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb));
    let backend = files(dir.path());
    // The rest is locks of names that this engine has no room for.
    let fits = |key: &String| key.split('/').all(|part| part.len() < 200);
    for key in keys(&redb, "").await.into_iter().filter(fits) {
        let (body, _) = redb.get(&key).await.unwrap();
        assert_eq!(backend.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
    }
    let aes = s3db::EncryptionMode::enabled(s3db::CipherAlgorithm::Aes256Gcm);
    let cipher = s3db::bootstrap::get_or_create_cipher_for(&backend, aes, "compat fixture passphrase")
        .await
        .unwrap();
    s3db::migrate::abandon_migration(&backend, &cipher, &Collection::new("items"), 2)
        .await
        .unwrap();
    let settle = ApplyOptions::default()
        .with_transaction_max_age(Duration::ZERO)
        .with_steps([Step::RecoverTransactions, Step::RecoverUpdates]);
    assert!(apply(&backend, &cipher, &settle).await.unwrap().is_complete());
    let before = check(&backend, Some(&cipher), &CheckOptions::default()).await.unwrap();
    let shared: u64 = before.of(Issue::SharedTombstones).map(|finding| finding.count).sum();
    let tombstone = before.of(Issue::SharedTombstones).next().unwrap().examples[0].clone();
    let sealed: u64 = before.of(Issue::OlderSealedFormats).map(|finding| finding.count).sum();
    assert!(shared > 1 && sealed > 2, "{before:?}");
    let entry = "users/ana.json";
    damage(dir.path(), &tombstone);
    damage(dir.path(), entry);

    let steps = [Step::MoveTombstones, Step::ResealOlderFormats];
    let applied = apply(&backend, &cipher, &ApplyOptions::default().with_steps(steps))
        .await
        .unwrap();
    let moved = StepOutcome::done(shared - 1);
    assert_eq!(applied.outcome(Step::MoveTombstones), Some(&moved), "{applied:?}");
    assert!(
        matches!(applied.outcome(Step::ResealOlderFormats), Some(StepOutcome::Done { changed, .. }) if *changed > 0),
        "{applied:?}"
    );
    assert!(!applied.is_complete());
    let left = |step| {
        let left = applied.unmigrated.iter().filter(move |left| left.step == step);
        left.map(|left| left.key.as_str()).collect::<Vec<_>>()
    };
    assert_eq!(left(Step::MoveTombstones), [&tombstone]);
    assert!(left(Step::ResealOlderFormats).contains(&entry));
    assert!(left(Step::ResealOlderFormats).contains(&tombstone.as_str()));
    assert!(dir.path().join(&tombstone).exists());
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

#[tokio::test]
async fn deletes_of_the_other_collections_are_settled() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    for collection in [&NOTES, &OTHERS] {
        put(&backend, &cipher, collection, "a", 1).await;
        collection.delete(&backend, &cipher, "a").await.unwrap();
    }
    let (_, mut owed) = OTHERS.list_tombstones(&backend, &cipher).await.unwrap().remove(0);
    owed.purge_state = PurgeState::Pending;
    let key = keys(&backend, "others/.deleted/").await.remove(0);
    let (_, etag) = backend.get(&key).await.unwrap();
    let stored = put_json(&backend, &key, &owed, etag.as_deref(), &cipher).await.unwrap();
    assert_eq!(stored, Cas::Ok);
    let damaged = keys(&backend, "notes/.deleted/").await.remove(0);
    damage(dir.path(), &damaged);

    let options = ApplyOptions::default()
        .with_steps([Step::SettleDeletes])
        .with_collections([&NOTES, &OTHERS]);
    let applied = apply(&backend, &cipher, &options).await.unwrap();
    assert!(!applied.is_complete());
    assert_eq!(applied.outcome(Step::SettleDeletes), Some(&StepOutcome::done(1)));
    assert_eq!(applied.unmigrated.total(), 1, "{applied:?}");
    assert_eq!(
        (
            applied.unmigrated.kept()[0].step,
            applied.unmigrated.kept()[0].key.as_str()
        ),
        (Step::SettleDeletes, damaged.as_str())
    );
    let (_, settled) = OTHERS.list_tombstones(&backend, &cipher).await.unwrap().remove(0);
    assert_eq!(settled.purge_state, PurgeState::Purged);
}

#[tokio::test]
async fn an_index_copy_reports_an_entry_it_cannot_read() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    let old = SecondaryIndex::new("idx", "email", Segment::Raw);
    for value in ["ana@x", "bo@x"] {
        old.claim_once(&backend, &cipher, value, &value).await.unwrap();
    }
    damage(dir.path(), "idx/email/ana@x.json");
    let hasher = IndexHasher::get_or_create(&backend, &cipher).await.unwrap();
    let hashed = SecondaryIndex::new("idx", "email", Segment::Hashed(hasher));
    let index = HashedIndex::secondary(&hashed, Segment::Raw, b"bo@x");
    let options = ApplyOptions::default()
        .with_steps([Step::HashIndexes])
        .with_hashed_indexes([index]);
    let applied = apply(&backend, &cipher, &options).await.unwrap();
    assert_eq!(
        applied.outcome(Step::HashIndexes),
        Some(&StepOutcome::done(1)),
        "{applied:?}"
    );
    assert_eq!(applied.unmigrated.kept()[0].key, "idx/email/ana@x.json");
}

/// Two entries with an old version each, and the keys of what is stored of those.
async fn with_history(backend: &dyn Backend, cipher: &Cipher) -> Vec<String> {
    for value in [1, 2] {
        put(backend, cipher, &NOTES, "a", value).await;
        put(backend, cipher, &NOTES, "b", value).await;
    }
    tokio::time::sleep(Duration::from_millis(5)).await;
    keys(backend, "notes/.history/").await
}

fn prune() -> GcConfig {
    GcConfig::default().with_history_max_age(Some(Duration::ZERO))
}

#[tokio::test]
async fn a_sweep_keeps_the_history_of_an_entry_it_cannot_read() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    let history = with_history(&backend, &cipher).await;
    let was = damage(dir.path(), "notes/a.json");

    let report = sweep(&backend, &cipher, &NOTES, &prune()).await.unwrap();
    assert!(!report.is_complete());
    assert_eq!(report.history_versions_pruned, 1);
    assert_eq!(unreadable_keys(report.unreadable.kept()), ["notes/a.json"]);
    assert_eq!(report.unreadable.kept()[0].kind, ErrorKind::Corrupt);
    let left = keys(&backend, "notes/.history/").await;
    assert_eq!(left, history[..2], "that of `a` stays, that of `b` goes");

    std::fs::write(counter(dir.path(), "notes/a.json"), was).unwrap();
    let report = sweep(&backend, &cipher, &NOTES, &prune()).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.history_versions_pruned, 1);
    assert_eq!(get(&backend, &cipher, "a").await, Some(2));
}

#[tokio::test]
async fn a_sweep_counts_a_time_it_cannot_read_and_keeps_its_version() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    let history = with_history(&backend, &cipher).await;
    let time = history.iter().find(|key| key.ends_with(".meta.json")).unwrap();
    damage(dir.path(), time);

    let report = sweep(&backend, &cipher, &NOTES, &prune()).await.unwrap();
    assert_eq!(
        (report.history_times_unreadable, report.history_versions_pruned),
        (1, 1)
    );
    assert!(!report.is_complete());
    assert_eq!(keys(&backend, "notes/.history/").await, history[..2]);

    let version = NOTES.list_versions(&backend, "a").await.unwrap().remove(0);
    assert!(NOTES.forget_history_version(&backend, "a", &version).await.unwrap());
    assert!(keys(&backend, "notes/.history/").await.is_empty());
}

/// The version is there, though the store can't give it.
#[tokio::test]
async fn an_archived_version_the_store_cannot_give_is_dated() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    let history = with_history(&backend, &cipher).await;
    assert_eq!(backend.delete(&history[1]).await.unwrap().confirmed, 1);
    assert!(history[1].ends_with(".meta.json"), "{history:?}");
    damage(dir.path(), &history[0]);

    let config = GcConfig::default().with_history_max_age(Some(Duration::from_secs(3600)));
    let report = sweep(&backend, &cipher, &NOTES, &config).await.unwrap();

    assert_eq!(
        (report.history_versions_dated, report.history_versions_date_failed),
        (1, 0)
    );
}

#[tokio::test]
async fn a_tombstone_that_cannot_be_read_only_stops_what_needs_it() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let (ring, _) = rotated(&backend, &["a", "b", "c"]).await;
    let cipher = ring.cipher().unwrap();
    NOTES.delete(&backend, &cipher, "a").await.unwrap();
    let tombstone = keys(&backend, "notes/.deleted/").await.remove(0);
    damage(dir.path(), &tombstone);

    let report = reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
    assert_eq!(report.unreadable, [tombstone.as_str()]);
    assert_eq!(report.rewritten, 5);
    // Its history is the only copy of a deleted entry.
    let history = keys(&backend, "notes/.history/a/").await;
    assert!(!history.is_empty());
    tokio::time::sleep(Duration::from_millis(5)).await;
    let report = sweep(&backend, &cipher, &NOTES, &prune()).await.unwrap();
    assert!(!report.is_complete());
    assert_eq!(unreadable_keys(report.unreadable.kept()), [tombstone.as_str()]);
    assert_eq!(keys(&backend, "notes/.history/a/").await, history);
    assert!(dir.path().join(&tombstone).exists());
    NOTES.restore::<u32>(&backend, &cipher, "a").await.unwrap_err();
}

/// The cursor is a single position, so an entry can't be left for later.
#[tokio::test]
async fn a_migration_stops_at_an_entry_it_cannot_read_and_goes_on_later() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    for name in ["a", "b", "c"] {
        put(&backend, &cipher, &NOTES, name, 1).await;
    }
    let was = damage(dir.path(), "notes/b.json");
    let add_ten = |old: u32| Ok(Rewrite::Write(old + 10));
    let error = migrate_entries(&backend, &cipher, &NOTES, 1, "add ten", add_ten)
        .await
        .unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    let state = schema_state(&backend, &cipher, &NOTES).await.unwrap();
    assert!(state.version == 0 && state.in_progress.is_some());

    std::fs::write(counter(dir.path(), "notes/b.json"), was).unwrap();
    let report = migrate_entries(&backend, &cipher, &NOTES, 1, "add ten", add_ten)
        .await
        .unwrap();
    assert!(report.is_clean());
    for name in ["a", "b", "c"] {
        assert_eq!(get(&backend, &cipher, name).await, Some(11), "{name}");
    }
}

#[tokio::test]
async fn a_history_pass_says_which_date_it_cannot_read() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    put(&backend, &cipher, &NOTES, "a", 1).await;
    let add_ten = |old: u32| Ok(Rewrite::Write(old + 10));
    for version in [1, 2] {
        let migrated = migrate_entries(&backend, &cipher, &NOTES, version, "add ten", add_ten).await;
        assert!(migrated.unwrap().is_clean());
    }
    put(&backend, &cipher, &NOTES, "a", 5).await;
    let history = keys(&backend, "notes/.history/").await;
    damage(
        dir.path(),
        history.iter().find(|key| key.ends_with(".meta.json")).unwrap(),
    );

    let error = migrate_history(&backend, &cipher, &NOTES, 2, "add ten", add_ten)
        .await
        .unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert!(format!("{error:#}").contains("whose date can't be read"), "{error:#}");
}

#[tokio::test]
async fn a_backup_is_only_restored_if_what_matters_can_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(&dir.path().join("bucket"));
    let (backups_dir, cipher) = (dir.path().join("backups"), cipher());
    let backups = files(&backups_dir);
    with_history(&backend, &cipher).await;
    let source = || Source::new(&backend, &cipher);
    let destination = || Destination::new(&backups, &cipher);
    backup_collection(source(), destination(), &NOTES, "monday", BackupOptions::default())
        .await
        .unwrap();
    let copies = keys(&backups, "").await;
    let copy = |suffix: &str| copies.iter().find(|key| key.ends_with(suffix)).unwrap();

    for (at, (key, is_restored)) in [(copy(".meta.json"), true), (copy("/b.json"), false)]
        .into_iter()
        .enumerate()
    {
        damage(&backups_dir, key);
        let to = files(&dir.path().join(format!("restored{at}")));
        let restored = restore_collection(
            Source::new(&backups, &cipher),
            Destination::new(&to, &cipher),
            &NOTES,
            "monday",
            RestoreOptions::default(),
        )
        .await;
        assert_eq!(restored.is_ok(), is_restored, "{key}: {restored:?}");
        assert_eq!(keys(&to, "notes/").await.is_empty(), !is_restored);
    }
}

/// The original of a deadline may have the claim of a sweep. It can't be written over like that,
/// and the sweep would go on once it is repaired.
#[tokio::test]
async fn a_restore_waits_for_the_original_of_a_damaged_deadline_to_be_repaired() {
    const NAME: &str = "a.json/b";
    const USUAL: &str = "notes/.expiry-at/a.json/b.json";
    let dir = tempfile::tempdir().unwrap();
    let cipher = cipher();
    let later = UNIX_EPOCH + Duration::from_secs(8_000_000_000);
    // With the deadline of `a` in its way, that of the other one is at its hashed key.
    let clashing = files(&dir.path().join("clashing"));
    for name in ["a", NAME] {
        set_expiry(&clashing, &cipher, &NOTES, name, later).await.unwrap();
    }
    let hashed = keys(&clashing, "notes/.expiry-at/.by-hash/").await.remove(0);

    let bucket = dir.path().join("bucket");
    let (backend, backups) = (files(&bucket), files(&dir.path().join("backups")));
    put(&backend, &cipher, &NOTES, NAME, 1).await;
    set_expiry(&backend, &cipher, &NOTES, NAME, later).await.unwrap();
    let (from, to) = (Source::new(&backend, &cipher), Destination::new(&backups, &cipher));
    let backed_up = backup_collection(from, to, &NOTES, "monday", BackupOptions::default()).await;
    backed_up.unwrap();
    put(&backend, &cipher, &NOTES, NAME, 2).await;
    for key in [USUAL, &hashed] {
        let etag = backend.get(key).await.unwrap().1;
        let put = backend.put_cas(key, b"damaged".to_vec(), etag.as_deref()).await;
        assert_eq!(put.unwrap(), Cas::Ok);
    }
    damage(&bucket, &hashed);
    let restore = async || {
        let (from, to) = (Source::new(&backups, &cipher), Destination::new(&backend, &cipher));
        let options = RestoreOptions::default().on_existing(OnExisting::Overwrite);
        restore_collection(from, to, &NOTES, "monday", options).await
    };

    let error = restore().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert!(format!("{error:#}").contains(&hashed), "{error:#}");
    assert_eq!(get(&backend, &cipher, NAME).await, Some(2));

    let _ = backend.repair_counters().await.unwrap();
    restore().await.unwrap();
    assert_eq!(get(&backend, &cipher, NAME).await, Some(1));
    let deadline = expiry_of(&backend, &cipher, &NOTES, NAME).await.unwrap();
    assert_eq!(deadline, Some(later));
}

/// It was taken for deleted, and the backup said that it was whole.
#[tokio::test]
async fn a_backup_has_the_entries_that_lost_their_counter() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    put(&backend, &cipher, &NOTES, "a", 1).await;
    put(&backend, &cipher, &NOTES, "b", 2).await;
    std::fs::remove_file(counter(dir.path(), "notes/a.json")).unwrap();
    let (source, destination) = (Source::new(&backend, &cipher), Destination::new(&backend, &cipher));
    let manifest = backup_collection(source, destination, &NOTES, "monday", BackupOptions::default())
        .await
        .unwrap();
    assert_eq!(manifest.entity_count, 2);
}

/// The usual record counts, unless it is damaged and the short one isn't.
#[tokio::test]
async fn the_other_time_of_a_version_serves_when_the_usual_one_cannot_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = Cipher::disabled();
    with_history(&backend, &cipher).await;
    let version = NOTES.list_versions(&backend, "a").await.unwrap().remove(0);
    let archived_at = NOTES.version_timestamp(&backend, &cipher, "a", &version).await.unwrap();
    assert!(archived_at.is_some());
    let usual = format!("notes/.history/a/{version}.meta.json");
    let short = format!("notes/.history/a/{version}.time");
    let (body, _) = backend.get(&usual).await.unwrap();
    assert_eq!(backend.put_cas(&short, body, None).await.unwrap(), Cas::Ok);
    damage(dir.path(), &usual);

    let found = NOTES.version_timestamp(&backend, &cipher, "a", &version).await;
    assert_eq!(found.unwrap(), archived_at);
    damage(dir.path(), &short);
    let found = NOTES.version_timestamp(&backend, &cipher, "a", &version).await;
    assert_eq!(found.unwrap(), None);
}

#[tokio::test]
async fn a_reindex_goes_on_past_it_and_reports_it() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    for (value, name) in ["a", "b", "c"].into_iter().enumerate() {
        put(&backend, &cipher, &NOTES, name, value as u32).await;
    }
    let was = damage(dir.path(), "notes/a.json");
    let unique = SecondaryIndex::new("idx", "value", Segment::Raw);
    let shared = MultiIndex::new("idx", "all", Segment::Raw);
    let sharded = ShardedIndex::new("idx", "sharded", Segment::Raw);
    let pointer = |name: &str, value: &u32| Some((value.to_string(), name.to_string()));
    let member = |name: &str, _: &u32| [("all".to_string(), name.to_string(), ())];
    let sharded_place = "idx/sharded/0/1.json";

    // The second time the place of `b` in each index can't be read either.
    for is_index_damaged in [false, true] {
        let places = ["idx/value/1.json", "idx/all/all/b.json", sharded_place];
        if is_index_damaged {
            for place in places {
                damage(dir.path(), place);
            }
        }
        let reports = [
            unique.reindex(&backend, &cipher, &NOTES, pointer).await,
            shared.reindex(&backend, &cipher, &NOTES, member).await,
            sharded.reindex(&backend, &cipher, &NOTES, pointer).await,
        ];
        for (report, place) in reports.into_iter().zip(places) {
            let report = report.unwrap();
            assert!(!report.is_complete());
            assert_eq!(report.entities, 2);
            assert_eq!(report.indexed, 2 - u64::from(is_index_damaged));
            let expected = &["notes/a.json", place][..1 + usize::from(is_index_damaged)];
            assert_eq!(unreadable_keys(report.unreadable.kept()), expected);
            assert!(report.unreadable.iter().all(|left| left.kind == ErrorKind::Corrupt));
            if is_index_damaged {
                let error = &report.unreadable.kept()[1].error;
                assert!(error.contains("couldn't index entry \"b\""), "{error}");
            }
        }
    }
    let (found, _) = unique.resolve::<String>(&backend, &cipher, "2").await.unwrap();
    assert_eq!(found.as_deref(), Some("c"));
    let (found, _) = sharded.resolve::<String>(&backend, &cipher, "2").await.unwrap();
    assert_eq!(found.as_deref(), Some("c"));

    std::fs::write(counter(dir.path(), "notes/a.json"), was).unwrap();
    backend
        .delete("idx/value/1.json")
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    let report = unique.reindex(&backend, &cipher, &NOTES, pointer).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!((report.entities, report.indexed), (3, 3));
}

/// Without its layout no value has a place, so there is no index to report on.
#[tokio::test]
async fn a_reindex_fails_if_the_index_has_lost_its_layout() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    put(&backend, &cipher, &NOTES, "a", 1).await;
    let sharded = || ShardedIndex::new("idx", "sharded", Segment::Raw);
    sharded().begin_rebalance(&backend, &cipher).await.unwrap();
    sharded().complete_rebalance(&backend, &cipher).await.unwrap();
    damage(dir.path(), "idx/sharded/.shard-epoch.json");

    let pointer = |name: &str, value: &u32| Some((value.to_string(), name.to_string()));
    let failed = sharded().reindex(&backend, &cipher, &NOTES, pointer).await;
    let error = failed.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert!(format!("{error:#}").contains(".shard-epoch"), "{error:#}");
}

/// While a rebalance is halfway a value has two places, and the report has to say which
/// of them to repair or delete.
#[tokio::test]
async fn a_reindex_during_a_rebalance_says_which_place_is_damaged() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    put(&backend, &cipher, &NOTES, "a", 1).await;
    let sharded = || ShardedIndex::new("idx", "sharded", Segment::Raw);
    let pointer = |name: &str, value: &u32| Some((value.to_string(), name.to_string()));
    let report = sharded().reindex(&backend, &cipher, &NOTES, pointer).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    let place = keys(&backend, "idx/sharded/").await.remove(0);
    sharded().begin_rebalance(&backend, &cipher).await.unwrap();
    damage(dir.path(), &place);

    let report = sharded().reindex(&backend, &cipher, &NOTES, pointer).await.unwrap();
    assert_eq!(unreadable_keys(report.unreadable.kept()), [place.as_str()]);
}

#[tokio::test]
async fn the_maintenance_of_the_other_collections_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    for collection in [&NOTES, &OTHERS] {
        for name in ["a", "b"] {
            put(&backend, &cipher, collection, name, 1).await;
        }
        collection.delete(&backend, &cipher, "a").await.unwrap();
        set_expiry(&backend, &cipher, collection, "b", UNIX_EPOCH)
            .await
            .unwrap();
    }
    let damaged = keys(&backend, "notes/.deleted/").await.remove(0);
    damage(dir.path(), &damaged);
    tokio::time::sleep(Duration::from_millis(5)).await;

    let scanner = MaintenanceScanner::new(GcConfig::default().with_tombstone_purge_age(Duration::ZERO));
    let reports = scanner.run(&backend, &cipher, &[&NOTES, &OTHERS]).await.unwrap();
    assert_eq!(unreadable_keys(reports[0].gc.unreadable.kept()), [damaged.as_str()]);
    assert_eq!([reports[0].is_complete(), reports[1].is_complete()], [false, true]);
    // What was done with the damaged collection isn't lost.
    assert_eq!([reports[0].expiry.expired, reports[1].expiry.expired], [1, 1]);
    for collection in [&NOTES, &OTHERS] {
        assert!(collection.list_names(&backend).await.unwrap().is_empty());
    }
    let left = OTHERS.list_tombstones(&backend, &cipher).await.unwrap();
    assert!(left.iter().all(|(name, _)| name != "a"), "{left:?}");
}

/// A write that didn't land leaves the time of the version it was to replace. With that
/// one damaged, the entry could never be written again.
#[tokio::test]
async fn an_entry_can_be_replaced_whatever_the_time_of_its_version_is_like() {
    for is_deleted in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let backend = files(dir.path());
        let cipher = cipher();
        put(&backend, &cipher, &NOTES, "a", 1).await;
        put(&backend, &cipher, &NOTES, "a", 2).await;
        let (_, etag) = NOTES.get::<u32>(&backend, &cipher, "a").await.unwrap();
        let version = etag.unwrap();
        let time = format!("notes/.history/a/{version}.meta.json");
        // Of any other version, moved to where that write would have left it.
        assert_eq!(
            backend.put_cas(&time, b"cut off".to_vec(), None).await.unwrap(),
            Cas::Ok
        );
        damage(dir.path(), &time);

        let before = now_ms();
        if is_deleted {
            NOTES.delete(&backend, &cipher, "a").await.unwrap();
        } else {
            put(&backend, &cipher, &NOTES, "a", 3).await;
            assert_eq!(get(&backend, &cipher, "a").await, Some(3));
        }
        let archived = NOTES.get_version::<u32>(&backend, &cipher, "a", &version).await;
        assert_eq!(archived.unwrap(), Some(2));
        let archived_at = NOTES.version_timestamp(&backend, &cipher, "a", &version).await.unwrap();
        assert!(archived_at.is_some_and(|at| at >= before), "{archived_at:?}");
    }
}

/// What was known of its creation is no reason to keep an entry from being written.
#[tokio::test]
async fn an_entry_can_be_replaced_and_deleted_without_its_creation_time() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    put(&backend, &cipher, &NOTES, "a", 1).await;
    damage(dir.path(), "notes/.created/a.json");

    put(&backend, &cipher, &NOTES, "a", 2).await;
    let updated = NOTES.update(&backend, &cipher, "a", |value: &mut u32| {
        *value += 1;
        Ok(Update::Write)
    });
    assert_eq!(updated.await.unwrap(), 3);
    let versions = NOTES.list_versions(&backend, "a").await.unwrap();
    assert_eq!(versions.len(), 2);
    for version in &versions {
        let archived_at = NOTES.version_timestamp(&backend, &cipher, "a", version).await.unwrap();
        assert!(archived_at.is_some());
    }
    let deleted = NOTES.delete(&backend, &cipher, "a").await.unwrap();
    assert_eq!(deleted, PurgeState::Purged);
    NOTES.restore::<u32>(&backend, &cipher, "a").await.unwrap();
    assert_eq!(get(&backend, &cipher, "a").await, Some(3));
}

/// Archives `archived` as what `a` holds now, as a write that didn't land does with the
/// value it was to replace, and damages the counter of that. Returns the version.
async fn archive_damaged(dir: &Path, backend: &dyn Backend, cipher: &Cipher, archived: Option<u32>) -> String {
    let (sealed, etag) = backend.get("notes/a.json").await.unwrap();
    let version = etag.unwrap();
    let key = format!("notes/.history/a/{version}.json");
    let stored = if let Some(other) = archived {
        put_json(backend, &key, &other, None, cipher).await
    } else {
        let plain = cipher.open("notes/a.json", &sealed).unwrap();
        let sealed = cipher.seal(&key, &plain, CompressionStrategy::None).unwrap();
        backend.put_cas(&key, sealed, None).await
    };
    assert_eq!(stored.unwrap(), Cas::Ok);
    damage(dir, &key);
    version
}

#[tokio::test]
async fn an_entry_can_be_replaced_and_deleted_with_its_copy_archived_already() {
    for is_deleted in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let backend = &*resilient(dir.path());
        let cipher = cipher();
        put(backend, &cipher, &NOTES, "a", 1).await;
        let version = archive_damaged(dir.path(), backend, &cipher, None).await;
        if is_deleted {
            let deleted = NOTES.delete(backend, &cipher, "a").await.unwrap();
            assert_eq!(deleted, PurgeState::Purged);
        } else {
            put(backend, &cipher, &NOTES, "a", 2).await;
        }

        // It is still the only copy of that value, and comes back with its counter.
        let files = files(dir.path());
        let archived = NOTES.get_version::<u32>(&files, &cipher, "a", &version).await;
        assert_eq!(ErrorKind::of(&archived.unwrap_err()), ErrorKind::Corrupt);
        assert_eq!(files.repair_counters().await.unwrap().damaged.total(), 1);
        let archived = NOTES.get_version::<u32>(&files, &cipher, "a", &version).await;
        assert_eq!(archived.unwrap(), Some(1));
        if is_deleted {
            NOTES.restore::<u32>(&files, &cipher, "a").await.unwrap();
            assert_eq!(get(&files, &cipher, "a").await, Some(1));
        }
    }
}

/// Another value than the one about to go is no copy of it.
#[tokio::test]
async fn an_entry_stays_if_what_is_archived_under_its_version_is_another_value() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    put(&backend, &cipher, &NOTES, "a", 1).await;
    archive_damaged(dir.path(), &backend, &cipher, Some(7)).await;
    let error = NOTES.delete(&backend, &cipher, "a").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert_eq!(get(&backend, &cipher, "a").await, Some(1));
}

/// Makes the delete of `a` that has just been made one that wasn't confirmed.
async fn owe_delete(backend: &dyn Backend, cipher: &Cipher) {
    let (_, mut owed) = NOTES.list_tombstones(backend, cipher).await.unwrap().remove(0);
    owed.purge_state = PurgeState::Pending;
    let key = keys(backend, "notes/.deleted/").await.remove(0);
    let (_, etag) = backend.get(&key).await.unwrap();
    let stored = put_json(backend, &key, &owed, etag.as_deref(), cipher).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
}

/// Neither the creation time nor the archived copy is needed to finish it.
#[tokio::test]
async fn a_delete_does_not_stay_pending_over_a_record_it_can_do_without() {
    for is_created_again in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let backend = files(dir.path());
        let cipher = cipher();
        put(&backend, &cipher, &NOTES, "a", 1).await;
        NOTES.delete(&backend, &cipher, "a").await.unwrap();
        owe_delete(&backend, &cipher).await;
        if is_created_again {
            tokio::time::sleep(Duration::from_millis(5)).await;
            put(&backend, &cipher, &NOTES, "a", 2).await;
            let copy = keys(&backend, "notes/.history/a/").await.remove(0);
            damage(dir.path(), &copy);
        } else {
            damage(dir.path(), "notes/.created/a.json");
        }
        let is_settled = NOTES.retry_pending_purge(&backend, &cipher, "a").await.unwrap();
        assert!(is_settled, "created again: {is_created_again}");
        assert_eq!(get(&backend, &cipher, "a").await, is_created_again.then_some(2));
    }
}

/// Nothing tells a wrong key or type from damage, so every entry is read and reported, and
/// the index isn't touched.
#[tokio::test]
async fn a_reindex_with_another_key_or_type_reports_every_entry() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    for name in ["a", "b", "c"] {
        put(&backend, &cipher, &NOTES, name, 1).await;
    }
    let index = SecondaryIndex::new("idx", "value", Segment::Raw);
    let other = Cipher::derive("another passphrase", &[7; SALT_LEN]).unwrap();
    let by_key = index.reindex(&backend, &other, &NOTES, |name: &str, value: &u32| {
        Some((value.to_string(), name.to_string()))
    });
    let by_type = index.reindex(&backend, &cipher, &NOTES, |name: &str, value: &Vec<String>| {
        Some((value.join(""), name.to_string()))
    });
    for report in [by_key.await.unwrap(), by_type.await.unwrap()] {
        assert!(!report.is_complete());
        assert_eq!((report.entities, report.indexed), (0, 0));
        let all = ["notes/a.json", "notes/b.json", "notes/c.json"];
        assert_eq!(unreadable_keys(report.unreadable.kept()), all);
    }
    assert!(keys(&backend, "idx/").await.is_empty());
}

fn now_ms() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    now.as_millis().try_into().unwrap()
}

/// `files` behind everything that an application puts in front of it.
fn resilient(dir: &Path) -> Arc<dyn Backend> {
    let config = ResilienceConfig::default().with_base_backoff(Duration::from_millis(1));
    build_resilient_backend(Arc::new(files(dir)), config, Arc::new(NoopMetrics)).backend
}

#[tokio::test]
async fn clearing_an_old_index_leaves_what_it_cannot_read() {
    let dir = tempfile::tempdir().unwrap();
    let backend = &*resilient(dir.path());
    let cipher = cipher();
    let old = SecondaryIndex::new("idx", "email", Segment::Raw);
    for value in ["ana@x", "bo@x", "cai@x", "dan@x"] {
        old.claim_once(backend, &cipher, value, &value).await.unwrap();
    }
    let hasher = IndexHasher::get_or_create(backend, &cipher).await.unwrap();
    let new = SecondaryIndex::new("idx", "email", Segment::Hashed(hasher));
    let copied = new
        .copy_to_hashed(backend, &cipher, Segment::Raw, "ana@x")
        .await
        .unwrap();
    assert!(copied.is_complete(), "{copied:?}");
    let was = damage(dir.path(), "idx/email/bo@x.json");
    // The copy of the other one: nothing shows any more that the index has it.
    let hashed = new.key("cai@x").unwrap();
    let hashed_was = damage(dir.path(), &hashed);

    let cleared = new
        .clear_unhashed(backend, &cipher, Segment::Raw, "ana@x")
        .await
        .unwrap();
    assert!(!cleared.is_complete(), "{cleared:?}");
    assert_eq!((cleared.checked, cleared.deleted), (4, 2), "{cleared:?}");
    let left = keys(backend, "idx/email/").await;
    for key in ["idx/email/bo@x.json", "idx/email/cai@x.json"] {
        assert!(left.iter().any(|left| left == key), "{key}: {left:?}");
    }

    std::fs::write(counter(dir.path(), "idx/email/bo@x.json"), was).unwrap();
    std::fs::write(counter(dir.path(), &hashed), hashed_was).unwrap();
    let cleared = new
        .clear_unhashed(backend, &cipher, Segment::Raw, "ana@x")
        .await
        .unwrap();
    assert!(cleared.is_complete(), "{cleared:?}");
    assert_eq!(cleared.deleted, 2);
}

#[tokio::test]
async fn an_upgrade_through_the_whole_stack_goes_on_past_it() {
    let dir = tempfile::tempdir().unwrap();
    let backend = &*resilient(dir.path());
    let cipher = cipher();
    let old = SecondaryIndex::new("idx", "email", Segment::Raw);
    let values: Vec<String> = (0..20).map(|n| format!("user{n:02}@x")).collect();
    for value in &values {
        old.claim_once(backend, &cipher, value, value).await.unwrap();
    }
    // More of them than the failures that open the circuit breaker.
    let damaged: Vec<String> = values[..10]
        .iter()
        .map(|value| format!("idx/email/{value}.json"))
        .collect();
    for key in &damaged {
        damage(dir.path(), key);
    }
    let hasher = IndexHasher::get_or_create(backend, &cipher).await.unwrap();
    let hashed = SecondaryIndex::new("idx", "email", Segment::Hashed(hasher));
    let index = HashedIndex::secondary(&hashed, Segment::Raw, values[19].as_bytes());
    let options = ApplyOptions::default()
        .with_steps([Step::HashIndexes])
        .with_hashed_indexes([index]);
    let applied = apply(backend, &cipher, &options).await.unwrap();
    assert_eq!(
        applied.outcome(Step::HashIndexes),
        Some(&StepOutcome::done(10)),
        "{applied:?}"
    );
    let mut left: Vec<_> = applied.unmigrated.iter().map(|left| left.key.clone()).collect();
    left.sort();
    assert_eq!(left, damaged);
}

/// Nor does the sweep stop at a blob whose manifest the engine can't give: one with a
/// damaged counter, or whose name has room for its parts and not for its manifest.
#[tokio::test]
async fn an_orphan_sweep_reports_manifests_that_cannot_be_read_and_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (files(dir.path()), cipher());
    let blobs = Blob::new("docs");
    assert_eq!(blobs.put(&backend, &cipher, "a", b"a", None).await.unwrap(), Cas::Ok);
    let too_long = "n".repeat(250);
    for name in ["a", &too_long, "z"] {
        let orphan = format!("docs/.parts/{name}/0000000000001-deadbeef/0000");
        assert_eq!(
            backend.put_cas(&orphan, b"orphan".to_vec(), None).await.unwrap(),
            Cas::Ok
        );
    }
    let was = damage(dir.path(), "docs/a.json");
    let sweep = || blobs.sweep_all_orphan_parts(&backend, &cipher, MIN_ORPHAN_PART_AGE);

    let report = sweep().await.unwrap();

    assert_eq!(report.confirmed, 1, "{report:?}");
    assert!(!report.is_complete());
    let long_manifest = format!("docs/{too_long}.json");
    assert_eq!(
        unreadable_keys(report.unreadable.kept()),
        ["docs/a.json", &long_manifest]
    );
    let kinds: Vec<_> = report.unreadable.iter().map(|left| left.kind).collect();
    assert_eq!(kinds, [ErrorKind::Corrupt, ErrorKind::Refused]);
    assert!(keys(&backend, "docs/.parts/z/").await.is_empty());
    assert_eq!(keys(&backend, "docs/.parts/a/").await.len(), 2);

    std::fs::write(counter(dir.path(), "docs/a.json"), was).unwrap();
    let report = sweep().await.unwrap();
    assert_eq!(report.confirmed, 1, "{report:?}");
    assert_eq!(unreadable_keys(report.unreadable.kept()), [&long_manifest]);
    assert_eq!(keys(&backend, "docs/.parts/a/").await.len(), 1);
}

/// Without `history_max_age`, so that only the delete that is owed comes to the entry.
#[tokio::test]
async fn a_sweep_reports_the_entry_that_keeps_a_delete_unconfirmed() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    put(&backend, &cipher, &NOTES, "a", 1).await;
    NOTES.delete(&backend, &cipher, "a").await.unwrap();
    owe_delete(&backend, &cipher).await;
    put(&backend, &cipher, &NOTES, "a", 2).await;
    let was = damage(dir.path(), "notes/a.json");
    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = GcConfig::default().with_tombstone_retry_age(Duration::ZERO);

    let report = sweep(&backend, &cipher, &NOTES, &config).await.unwrap();
    assert_eq!((report.tombstones_retried, report.tombstones_purged_now), (1, 0));
    assert_eq!(unreadable_keys(report.unreadable.kept()), ["notes/a.json"]);
    assert_eq!(report.unreadable.kept()[0].kind, ErrorKind::Corrupt);

    // Once, although the history asks for it too.
    let both = config.with_history_max_age(Some(Duration::ZERO));
    let report = sweep(&backend, &cipher, &NOTES, &both).await.unwrap();
    assert_eq!(unreadable_keys(report.unreadable.kept()), ["notes/a.json"]);

    std::fs::write(counter(dir.path(), "notes/a.json"), was).unwrap();
    let report = sweep(&backend, &cipher, &NOTES, &config).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.tombstones_purged_now, 1);
    assert_eq!(get(&backend, &cipher, "a").await, Some(2));
}

/// The last delete decides, and nothing is wrong with that one.
#[tokio::test]
async fn a_sweep_reports_the_damaged_tombstone_of_an_earlier_delete() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    put(&backend, &cipher, &NOTES, "a", 1).await;
    NOTES.delete(&backend, &cipher, "a").await.unwrap();
    let earlier = keys(&backend, "notes/.deleted/").await.remove(0);
    let (body, _) = backend.get(&earlier).await.unwrap();
    put(&backend, &cipher, &NOTES, "a", 2).await;
    NOTES.delete(&backend, &cipher, "a").await.unwrap();
    // The later delete removed it once it was done, unless it died right before.
    assert_eq!(backend.put_cas(&earlier, body, None).await.unwrap(), Cas::Ok);
    assert_eq!(keys(&backend, "notes/.deleted/").await.len(), 2);
    let was = damage(dir.path(), &earlier);

    let report = sweep(&backend, &cipher, &NOTES, &GcConfig::default()).await.unwrap();
    assert!(!report.is_complete());
    assert_eq!(unreadable_keys(report.unreadable.kept()), [earlier.as_str()]);
    assert_eq!(report.unreadable.kept()[0].kind, ErrorKind::Corrupt);
    let error = &report.unreadable.kept()[0].error;
    assert!(error.contains("an earlier delete of a:"), "{error}");

    std::fs::write(counter(dir.path(), &earlier), was).unwrap();
    let report = sweep(&backend, &cipher, &NOTES, &GcConfig::default()).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.tombstones_replaced, 1);
}

/// Then nothing says whose they are.
#[tokio::test]
async fn a_sweep_reports_every_tombstone_of_a_name_that_none_of_them_tells() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let cipher = cipher();
    put(&backend, &cipher, &NOTES, "a", 1).await;
    NOTES.delete(&backend, &cipher, "a").await.unwrap();
    let last = keys(&backend, "notes/.deleted/").await.remove(0);
    let (dir_key, _) = last.rsplit_once('/').unwrap();
    let earlier = format!("{dir_key}/{:016x}-{:016x}.json", 1, 1);
    let (body, _) = backend.get(&last).await.unwrap();
    assert_eq!(backend.put_cas(&earlier, body, None).await.unwrap(), Cas::Ok);
    damage(dir.path(), &earlier);
    damage(dir.path(), &last);

    let report = sweep(&backend, &cipher, &NOTES, &GcConfig::default()).await.unwrap();
    assert_eq!(unreadable_keys(report.unreadable.kept()), [&earlier, &last]);
}
