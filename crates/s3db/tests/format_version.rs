//! The `format` number of this crate's own records: the ones v0.7.x wrote have
//! none and still read, and one written by a later version is refused and left
//! exactly as it is, never taken for a damaged or missing record.
#![allow(deprecated)] // both local engines are exercised

use s3db::backup::{
    BackupOptions, BlobSource, Destination, RestoreOptions, Source, abandon_restore, backup_blobs, backup_collection,
    restore_blobs, restore_collection,
};
use s3db::cipher::SALT_LEN;
use s3db::migrate::{abandon_migration, baseline, schema_state};
use s3db::snapshot::list_leases;
use s3db::ttl::{clear_expiry, expiry_of, set_expiry};
use s3db::txn::recover_stale;
use s3db::{
    Backend, BackupManifest, Blob, BlobManifest, Cas, Cipher, Collection, ErrorKind, GcConfig, INDEX_HASH_KEY,
    IndexHasher, LocalBackend, LocalEngine, LocalParams, PurgeState, ReadSnapshot, RestoreProgress, SchemaState,
    Segment, ShardedIndex, SnapshotLease, Table, TableConfig, Tombstone, WriterLease, get_json, list_all_keys,
    put_json, recover_stale_updates,
};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const USERS: Collection = Collection::new("users");
const FILES: Blob = Blob::new("files");
const ENGINES: [LocalEngine; 2] = [LocalEngine::Files, LocalEngine::Redb];

const TOMBSTONE: &str = "users/.deleted/a.json";
const TXN_RECORD: &str = ".conf/txn/0123456789abcdef.json";
const UPDATE_RECORD: &str = ".conf/txn-update/0123456789abcdef.json";
const UPDATE_LOCK: &str = ".conf/txn-update/.locks/dXNlcnMvYS5qc29u.json";
const WRITER_LEASE: &str = "tables/t/WRITER-LEASE.json";
const SNAPSHOT_LEASE: &str = ".conf/snapshots/0123456789abcdef.json";
const SCHEMA: &str = "users/.schema.json";
const DEADLINE: &str = "users/.expiry-at/a.json";
const BLOB_MANIFEST: &str = "files/a.json";

fn setup(root: &Path, engine: LocalEngine) -> (LocalBackend, Cipher) {
    let backend = LocalBackend::new(&LocalParams::new(root.to_string_lossy().into_owned(), engine));
    (backend, Cipher::derive("test passphrase", &[23u8; SALT_LEN]).unwrap())
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

/// Stores `record` as written by hand, field by field.
async fn store(backend: &LocalBackend, cipher: &Cipher, key: &str, record: Value) -> (Vec<u8>, Option<String>) {
    assert_eq!(put_json(backend, key, &record, None, cipher).await.unwrap(), Cas::Ok);
    backend.get(key).await.unwrap()
}

/// `record` as a later version might store it: a higher `format`, and a field
/// this version has never heard of.
fn newer(mut record: Value) -> Value {
    record["format"] = json!(2);
    record["added_later"] = json!("x");
    record
}

async fn stored(backend: &LocalBackend, cipher: &Cipher, key: &str) -> Value {
    let (value, etag) = get_json::<Value>(backend, key, cipher).await.unwrap();
    assert!(etag.is_some(), "{key} is missing");
    value
}

/// Refused as what a newer version wrote, not as damage.
fn assert_config<T: std::fmt::Debug>(result: anyhow::Result<T>, what: &str) {
    let error = result.expect_err(what);
    assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{what}: {error:#}");
    assert!(
        format!("{error:#}").contains("newer version of s3db"),
        "{what}: {error:#}"
    );
}

fn old_tombstone() -> Value {
    json!({"deleted_at_ms": 5, "purge_state": "Purged", "restore_etag": null})
}

fn old_txn_record(status: &str) -> Value {
    json!({"txn_id": "0123456789abcdef", "status": status, "started_at_ms": 1, "ops": []})
}

fn old_lock() -> Value {
    json!({"txn_id": "0123456789abcdef", "acquired_at_ms": 1})
}

fn old_writer_lease(renewed_at_ms: u64) -> Value {
    json!({"holder_id": "old", "acquired_at_ms": renewed_at_ms, "renewed_at_ms": renewed_at_ms, "ttl_ms": 60_000})
}

fn old_snapshot_lease(timestamp_ms: u64) -> Value {
    json!({"snapshot_id": "0123456789abcdef", "timestamp_ms": timestamp_ms, "max_duration_ms": 60_000})
}

fn old_schema() -> Value {
    json!({
        "version": 3,
        "applied": [{"version": 3, "name": "third", "applied_at_ms": 1, "entries_rewritten": 2}],
        "in_progress": null,
    })
}

#[tokio::test]
async fn records_without_a_format_still_read() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), engine);

        store(&backend, &cipher, TOMBSTONE, old_tombstone()).await;
        let tombstones = USERS.list_tombstones(&backend, &cipher).await.unwrap();
        assert_eq!(tombstones.len(), 1, "{engine:?}");
        assert_eq!(tombstones[0].1.deleted_at_ms, 5, "{engine:?}");
        assert_eq!(tombstones[0].1.purge_state, PurgeState::Purged, "{engine:?}");

        // A committed record that outlived its own delete is removed by the sweep.
        store(&backend, &cipher, TXN_RECORD, old_txn_record("Committed")).await;
        assert_eq!(recover_stale(&backend, &cipher, Duration::ZERO).await.unwrap(), 0);
        assert!(backend.get(TXN_RECORD).await.unwrap().1.is_none(), "{engine:?}");

        // So is a lock whose transaction has no record.
        store(&backend, &cipher, UPDATE_LOCK, old_lock()).await;
        recover_stale_updates(&backend, &cipher, Duration::ZERO).await.unwrap();
        assert!(backend.get(UPDATE_LOCK).await.unwrap().1.is_none(), "{engine:?}");

        store(&backend, &cipher, WRITER_LEASE, old_writer_lease(now_ms())).await;
        let lease = WriterLease::current(&backend, &cipher, "tables/t").await.unwrap();
        assert_eq!(lease.unwrap().holder_id, "old", "{engine:?}");

        let opened_at = now_ms();
        store(&backend, &cipher, SNAPSHOT_LEASE, old_snapshot_lease(opened_at)).await;
        let leases = list_leases(&backend, &cipher).await.unwrap();
        assert_eq!(leases.len(), 1, "{engine:?}");
        assert_eq!(leases[0].timestamp_ms, opened_at, "{engine:?}");

        store(&backend, &cipher, SCHEMA, old_schema()).await;
        let state = schema_state(&backend, &cipher, &USERS).await.unwrap();
        assert_eq!((state.version, state.applied.len()), (3, 1), "{engine:?}");

        store(&backend, &cipher, DEADLINE, json!({"expires_at_ms": 86_400_000u64})).await;
        let deadline = expiry_of(&backend, &cipher, &USERS, "a").await.unwrap();
        assert_eq!(deadline, Some(UNIX_EPOCH + Duration::from_secs(86_400)), "{engine:?}");
    }
}

#[tokio::test]
async fn what_is_written_carries_the_format() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), engine);

        assert_eq!(USERS.put(&backend, &cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
        let in_a_day = SystemTime::now() + Duration::from_secs(86_400);
        set_expiry(&backend, &cipher, &USERS, "a", in_a_day).await.unwrap();
        assert_eq!(
            stored(&backend, &cipher, DEADLINE).await["format"],
            json!(1),
            "{engine:?}"
        );

        USERS.delete(&backend, &cipher, "a").await.unwrap();
        let (tombstone, _) = backend.list_prefix("users/.deleted/").await.unwrap().remove(0);
        assert_eq!(
            stored(&backend, &cipher, &tombstone).await["format"],
            json!(1),
            "{engine:?}"
        );

        baseline(&backend, &cipher, &USERS, 2, "adopted").await.unwrap();
        assert_eq!(
            stored(&backend, &cipher, SCHEMA).await["format"],
            json!(1),
            "{engine:?}"
        );

        let lease = WriterLease::acquire(&backend, &cipher, "tables/t", "me", Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(
            stored(&backend, &cipher, WRITER_LEASE).await["format"],
            json!(1),
            "{engine:?}"
        );
        lease.release(&backend, &cipher).await;
    }
}

#[tokio::test]
async fn a_newer_tombstone_is_refused_and_left() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), engine);
        let mut tombstone = old_tombstone();
        tombstone["purge_state"] = json!("Pending");
        let before = store(&backend, &cipher, TOMBSTONE, newer(tombstone)).await;

        assert_config(USERS.list_tombstones(&backend, &cipher).await, "list_tombstones");
        assert_config(
            USERS.retry_pending_purge(&backend, &cipher, "a").await,
            "retry_pending_purge",
        );
        assert_config(USERS.forget_tombstone(&backend, &cipher, "a").await, "forget_tombstone");
        assert_config(USERS.restore::<u32>(&backend, &cipher, "a").await, "restore");
        let mut config = GcConfig::default();
        config.tombstone_retry_age = Duration::ZERO;
        config.tombstone_purge_age = Duration::ZERO;
        let report = s3db::gc::sweep(&backend, &cipher, &USERS, &config).await.unwrap();
        assert!(!report.is_complete(), "{engine:?}");
        assert_eq!(report.unreadable.total(), 1, "{engine:?}: {report:?}");
        assert_eq!(report.unreadable.kept()[0].key, TOMBSTONE, "{engine:?}");
        // Not `Corrupt`, for which the remedy is to delete it.
        assert_eq!(report.unreadable.kept()[0].kind, ErrorKind::Config, "{engine:?}");

        assert_eq!(backend.get(TOMBSTONE).await.unwrap(), before, "{engine:?}");
    }
}

#[tokio::test]
async fn newer_transaction_records_and_locks_are_refused_and_left() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), engine);
        // Each one stale, in a state the sweep of this version would undo or delete.
        let record = store(&backend, &cipher, TXN_RECORD, newer(old_txn_record("Preparing"))).await;
        let update = store(&backend, &cipher, UPDATE_RECORD, newer(old_txn_record("Applied"))).await;
        let lock = store(&backend, &cipher, UPDATE_LOCK, newer(old_lock())).await;

        assert_config(recover_stale(&backend, &cipher, Duration::ZERO).await, "recover_stale");
        assert_config(
            recover_stale_updates(&backend, &cipher, Duration::ZERO).await,
            "recover_stale_updates",
        );

        assert_eq!(backend.get(TXN_RECORD).await.unwrap(), record, "{engine:?}");
        assert_eq!(backend.get(UPDATE_RECORD).await.unwrap(), update, "{engine:?}");
        assert_eq!(backend.get(UPDATE_LOCK).await.unwrap(), lock, "{engine:?}");
    }
}

#[tokio::test]
async fn a_newer_orphan_lock_is_left() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), engine);
        let lock = store(&backend, &cipher, UPDATE_LOCK, newer(old_lock())).await;

        // No record names it, so one this version could read would be deleted.
        recover_stale_updates(&backend, &cipher, Duration::ZERO).await.unwrap();

        assert_eq!(backend.get(UPDATE_LOCK).await.unwrap(), lock, "{engine:?}");
    }
}

#[tokio::test]
async fn newer_leases_are_refused_and_left() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), engine);
        // Both long expired: this version would take the first over and delete
        // the second.
        let writer = store(&backend, &cipher, WRITER_LEASE, newer(old_writer_lease(1))).await;
        let snapshot = store(&backend, &cipher, SNAPSHOT_LEASE, newer(old_snapshot_lease(1))).await;

        assert_config(
            WriterLease::acquire(&backend, &cipher, "tables/t", "me", Duration::from_secs(60)).await,
            "acquire",
        );
        assert_config(WriterLease::current(&backend, &cipher, "tables/t").await, "current");
        assert_config(list_leases(&backend, &cipher).await, "list_leases");
        // The sweep deletes expired snapshot leases on its way.
        // Its result is not what is under test: the leases are.
        let _ = s3db::gc::sweep(&backend, &cipher, &USERS, &GcConfig::default()).await;

        assert_eq!(backend.get(WRITER_LEASE).await.unwrap(), writer, "{engine:?}");
        assert_eq!(backend.get(SNAPSHOT_LEASE).await.unwrap(), snapshot, "{engine:?}");
    }
}

#[tokio::test]
async fn a_newer_schema_state_is_refused_and_left() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), engine);
        let before = store(&backend, &cipher, SCHEMA, newer(old_schema())).await;

        assert_config(schema_state(&backend, &cipher, &USERS).await, "schema_state");
        assert_config(baseline(&backend, &cipher, &USERS, 9, "adopted").await, "baseline");
        let bump = |old: u32| Ok(s3db::Rewrite::Write(old + 1));
        let migrated = s3db::migrate::migrate_entries(&backend, &cipher, &USERS, 4, "fourth", bump).await;
        assert_config(migrated, "migrate_entries");
        assert_config(
            abandon_migration(&backend, &cipher, &USERS, 4).await,
            "abandon_migration",
        );

        assert_eq!(backend.get(SCHEMA).await.unwrap(), before, "{engine:?}");
    }
}

#[tokio::test]
async fn a_newer_deadline_is_refused_and_left() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), engine);
        assert_eq!(USERS.put(&backend, &cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
        let before = store(&backend, &cipher, DEADLINE, newer(json!({"expires_at_ms": 1}))).await;

        assert_config(expiry_of(&backend, &cipher, &USERS, "a").await, "expiry_of");
        let in_a_day = SystemTime::now() + Duration::from_secs(86_400);
        assert_config(set_expiry(&backend, &cipher, &USERS, "a", in_a_day).await, "set_expiry");
        assert_config(clear_expiry(&backend, &cipher, &USERS, "a").await, "clear_expiry");

        assert_eq!(backend.get(DEADLINE).await.unwrap(), before, "{engine:?}");
        assert_eq!(USERS.get::<u32>(&backend, &cipher, "a").await.unwrap().0, Some(1));
    }
}

#[tokio::test]
async fn a_newer_blob_manifest_is_not_deleted_as_damaged() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), engine);
        assert_eq!(FILES.put(&backend, &cipher, "a", b"body", None).await.unwrap(), Cas::Ok);
        let written = stored(&backend, &cipher, BLOB_MANIFEST).await;
        assert_eq!(written["format"], json!(1), "{engine:?}");
        let (_, etag) = backend.get(BLOB_MANIFEST).await.unwrap();
        let later = put_json(&backend, BLOB_MANIFEST, &newer(written), etag.as_deref(), &cipher).await;
        assert_eq!(later.unwrap(), Cas::Ok);
        let before = backend.get(BLOB_MANIFEST).await.unwrap();

        assert_config(FILES.delete(&backend, &cipher, "a").await, "delete");

        assert_eq!(backend.get(BLOB_MANIFEST).await.unwrap(), before, "{engine:?}");
    }
}

#[tokio::test]
async fn a_blob_with_a_newer_manifest_is_refused_and_left() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path(), LocalEngine::Redb);
    let etag = {
        assert_eq!(FILES.put(&backend, &cipher, "a", b"body", None).await.unwrap(), Cas::Ok);
        make_newer(&backend, &cipher, BLOB_MANIFEST).await;
        backend.get(BLOB_MANIFEST).await.unwrap().1
    };
    let before = list_all_keys(&backend, "files/").await.unwrap();

    assert_config(FILES.head(&backend, &cipher, "a").await, "head");
    let put = FILES.put(&backend, &cipher, "a", b"other", etag.as_deref()).await;
    assert_config(put, "put");
    let swept = FILES
        .sweep_orphan_parts(&backend, &cipher, "a", s3db::MIN_ORPHAN_PART_AGE)
        .await;
    assert_config(swept, "sweep_orphan_parts");
    let swept = FILES
        .sweep_all_orphan_parts(&backend, &cipher, s3db::MIN_ORPHAN_PART_AGE)
        .await
        .unwrap();
    assert!(!swept.is_complete());
    assert_eq!(swept.unreadable.total(), 1, "{swept:?}");
    assert_eq!(swept.unreadable.kept()[0].key, BLOB_MANIFEST);
    assert_eq!(swept.unreadable.kept()[0].kind, ErrorKind::Config);

    assert_eq!(list_all_keys(&backend, "files/").await.unwrap(), before);
    assert_eq!(backend.get(BLOB_MANIFEST).await.unwrap().1, etag);
}

#[tokio::test]
async fn a_newer_creation_time_is_refused_and_left() {
    const CREATED: &str = "users/.created/a.json";
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path(), LocalEngine::Redb);
    assert_eq!(USERS.put(&backend, &cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
    make_newer(&backend, &cipher, CREATED).await;
    let before = backend.get(CREATED).await.unwrap();

    assert_config(USERS.created_at(&backend, &cipher, "a").await, "created_at");
    let snapshot = ReadSnapshot::open(&backend, &cipher, Duration::from_secs(60))
        .await
        .unwrap();
    let seen = snapshot.get::<u32>(&backend, &cipher, &USERS, "a").await;
    assert_config(seen, "ReadSnapshot::get");
    let backed_up = backup_collection(
        Source::new(&backend, &cipher),
        Destination::new(&backend, &cipher),
        &USERS,
        "daily",
        BackupOptions::default(),
    )
    .await;
    assert_config(backed_up, "backup_collection");

    assert_eq!(backend.get(CREATED).await.unwrap(), before);
}

#[tokio::test]
async fn newer_index_records_are_refused_and_left() {
    const EPOCH: &str = "users.index/mail/.shard-epoch.json";
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path(), LocalEngine::Redb);
    let epoch = json!({"epoch": 0, "prefix_bits": 0, "prev_prefix_bits": null});
    let epoch = store(&backend, &cipher, EPOCH, newer(epoch)).await;
    IndexHasher::get_or_create(&backend, &cipher).await.unwrap();
    make_newer(&backend, &cipher, INDEX_HASH_KEY).await;
    let secret = backend.get(INDEX_HASH_KEY).await.unwrap();

    let index = ShardedIndex::new("users.index", "mail", Segment::Base64);
    assert_config(index.resolve::<String>(&backend, &cipher, "a@b").await, "resolve");
    let claimed = index.claim_once(&backend, &cipher, "a@b", &"a".to_string()).await;
    assert_config(claimed, "claim_once");
    assert_config(IndexHasher::open(&backend, &cipher).await, "IndexHasher::open");
    let created = IndexHasher::get_or_create(&backend, &cipher).await;
    assert_config(created, "IndexHasher::get_or_create");

    assert_eq!(backend.get(EPOCH).await.unwrap(), epoch);
    assert_eq!(backend.get(INDEX_HASH_KEY).await.unwrap(), secret);
}

#[tokio::test]
async fn a_newer_table_manifest_is_refused_and_left() {
    const MANIFEST: &str = "tables/t/MANIFEST.json";
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path(), LocalEngine::Redb);
    let before = store(&backend, &cipher, MANIFEST, newer(json!({"sstables": []}))).await;
    let backend = Arc::new(backend);

    let config = TableConfig::new(backend.clone(), cipher, "tables/t", dir.path().join("t.wal"));
    let table = Table::open_read_only(config).await.unwrap();
    assert_config(table.get(b"k").await, "Table::get");

    assert_eq!(backend.get(MANIFEST).await.unwrap(), before);
}

/// Raises the format of the record at `key` and leaves the rest as it is.
async fn make_newer(backend: &LocalBackend, cipher: &Cipher, key: &str) {
    let record = newer(stored(backend, cipher, key).await);
    let (_, etag) = backend.get(key).await.unwrap();
    let later = put_json(backend, key, &record, etag.as_deref(), cipher).await;
    assert_eq!(later.unwrap(), Cas::Ok);
}

/// The backup is good and a later version restores it, so it isn't called damaged.
#[tokio::test]
async fn a_backup_with_a_newer_record_is_refused_as_such_before_anything_is_written() {
    let backup_of = |record: &str| format!(".conf/backups/daily/users{record}");
    for record in [
        ".manifest.json",
        "/.deleted/gone.json",
        "/.created/kept.json",
        "/.created/gone.json",
        "/.expiry-at/kept.json",
        "/.expiry-at/gone.json",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (live, cipher) = setup(&dir.path().join("live"), LocalEngine::Redb);
        for name in ["gone", "kept"] {
            assert_eq!(USERS.put(&live, &cipher, name, &1u32, None).await.unwrap(), Cas::Ok);
            let in_a_day = SystemTime::now() + Duration::from_secs(86_400);
            set_expiry(&live, &cipher, &USERS, name, in_a_day).await.unwrap();
        }
        USERS.delete(&live, &cipher, "gone").await.unwrap();
        let _ = backup_collection(
            Source::new(&live, &cipher),
            Destination::new(&live, &cipher),
            &USERS,
            "daily",
            BackupOptions::default(),
        )
        .await
        .unwrap();
        make_newer(&live, &cipher, &backup_of(record)).await;

        let (fresh, _) = setup(&dir.path().join("fresh"), LocalEngine::Redb);
        let restored = restore_collection(
            Source::new(&live, &cipher),
            Destination::new(&fresh, &cipher),
            &USERS,
            "daily",
            RestoreOptions::default(),
        )
        .await;

        assert_config(restored, record);
        let written = list_all_keys(&fresh, "").await.unwrap();
        assert_eq!(written, Vec::<String>::new(), "{record}");
    }
}

#[tokio::test]
async fn a_newer_unfinished_restore_is_refused_and_left() {
    const PROGRESS: &str = "users/.restore.json";
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path(), LocalEngine::Redb);
    let _ = backup_collection(
        Source::new(&backend, &cipher),
        Destination::new(&backend, &cipher),
        &USERS,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap();
    let progress = json!({
        "backup_id": "daily",
        "started_at_ms": 1,
        "phase": "Entities",
        "last_name": null,
        "last_key": null,
        "entities_restored": 0,
        "tombstones_restored": 0,
    });
    let before = store(&backend, &cipher, PROGRESS, newer(progress)).await;

    let restored = restore_collection(
        Source::new(&backend, &cipher),
        Destination::new(&backend, &cipher),
        &USERS,
        "daily",
        RestoreOptions::default(),
    )
    .await;
    assert_config(restored, "restore_collection");
    assert_config(abandon_restore(&backend, &cipher, &USERS).await, "abandon_restore");

    assert_eq!(backend.get(PROGRESS).await.unwrap(), before);
}

#[tokio::test]
async fn a_newer_backup_of_blobs_is_refused_as_such() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path(), LocalEngine::Redb);
    assert_eq!(FILES.put(&backend, &cipher, "a", b"body", None).await.unwrap(), Cas::Ok);
    let (backend, cipher) = (Arc::new(backend), Arc::new(cipher));
    let shared: Arc<dyn Backend> = backend.clone();
    let source = BlobSource::new(&shared, &cipher);
    let _ = backup_blobs(source, Destination::new(backend.as_ref(), &cipher), &FILES, "daily")
        .await
        .unwrap();
    let mut manifests = list_all_keys(backend.as_ref(), ".conf/backups/").await.unwrap();
    manifests.retain(|key| key.ends_with(".manifest.json"));
    let [manifest] = manifests.try_into().unwrap();
    make_newer(&backend, &cipher, &manifest).await;

    let restored = restore_blobs(
        source,
        Destination::new(backend.as_ref(), &cipher),
        &FILES,
        "daily",
        RestoreOptions::default(),
    )
    .await;

    assert_config(restored, "restore_blobs");
}

/// Read directly, with nothing but the type to say that it is one of the crate's records.
#[tokio::test]
async fn get_json_tells_a_newer_record_from_a_damaged_one() {
    async fn read<T: DeserializeOwned + Default + std::fmt::Debug>(name: &str, mut later: Value) {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = setup(dir.path(), LocalEngine::Redb);
        store(&backend, &cipher, "newer", later.clone()).await;
        assert_config(get_json::<T>(&backend, "newer", &cipher).await, name);

        // These sort before `format`, so this version comes to them first.
        for field in ["applied", "backup_id", "deleted_at_ms"] {
            later[field] = json!({"of another": "shape"});
        }
        store(&backend, &cipher, "changed", later).await;
        assert_config(get_json::<T>(&backend, "changed", &cipher).await, name);

        store(&backend, &cipher, "damaged", json!({"format": "x"})).await;
        let error = get_json::<T>(&backend, "damaged", &cipher).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{name}: {error:#}");
    }
    read::<Tombstone>("tombstone", newer(old_tombstone())).await;
    read::<SnapshotLease>("snapshot lease", newer(old_snapshot_lease(1))).await;
    read::<SchemaState>("schema state", newer(old_schema())).await;
    read::<BlobManifest>("blob manifest", newer(json!({}))).await;
    read::<BackupManifest>("backup manifest", newer(json!({}))).await;
    read::<RestoreProgress>("restore progress", newer(json!({}))).await;
}

/// A value of the caller's may have a `format` too, which says nothing of this crate.
#[tokio::test]
async fn a_format_of_the_callers_own_is_not_taken_for_a_newer_record() {
    #[derive(Debug, Default, Deserialize)]
    #[allow(dead_code)]
    struct Export {
        format: u32,
        pages: u32,
    }
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = setup(dir.path(), LocalEngine::Redb);
    store(&backend, &cipher, "whole", json!({"format": 9, "pages": 1})).await;
    let (whole, _) = get_json::<Export>(&backend, "whole", &cipher).await.unwrap();
    assert_eq!((whole.format, whole.pages), (9, 1));

    store(&backend, &cipher, "damaged", json!({"format": 9, "pages": "x"})).await;
    let error = get_json::<Export>(&backend, "damaged", &cipher).await.unwrap_err();

    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
}
