//! A version counter that is a number, and one that no clock gives: a damaged file, or one
//! written by hand. Counting on from it, its key ran out of versions, and deleting it left
//! none for the whole bucket.
#![allow(deprecated)]

use redb::{Database, ReadableTable, TableDefinition};
use s3db::cipher::SALT_LEN;
use s3db::{Backend, Cas, Cipher, Collection, CounterReport, LocalBackend, LocalEngine, LocalParams, PurgeState};
use std::path::Path;
use std::process::Command;

static NOTES: Collection = Collection::new("notes");
const ROWS: TableDefinition<&str, (u64, &[u8])> = TableDefinition::new("s3db");
const FLOOR_ROW: TableDefinition<&str, u64> = TableDefinition::new("s3db_etag_floor");
const FLOOR_FILE: &str = ".s3db-etag-floor.s3dbrev";
const HIGHEST: u64 = 1 << 62;
const ENGINES: [LocalEngine; 2] = [LocalEngine::Files, LocalEngine::Redb];
const HUGE: [u64; 3] = [HIGHEST + 1, u64::MAX - 1, u64::MAX];

fn open(dir: &Path, engine: LocalEngine) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(dir.to_string_lossy().into_owned(), engine))
}

/// Gives the object at `key` that `version`, whatever it had.
fn number(dir: &Path, engine: LocalEngine, key: &str, version: u64) {
    if engine == LocalEngine::Files {
        std::fs::write(dir.join(format!("{key}.s3dbrev")), version.to_string()).unwrap();
        return;
    }
    let db = Database::open(dir.join("s3db.redb")).unwrap();
    let write = db.begin_write().unwrap();
    {
        let mut rows = write.open_table(ROWS).unwrap();
        let body = rows.get(key).unwrap().unwrap().value().1.to_vec();
        rows.insert(key, (version, body.as_slice())).unwrap();
    }
    write.commit().unwrap();
}

/// As the delete of an object with that `version` left the record of the bucket.
fn raise_floor(dir: &Path, engine: LocalEngine, version: u64) {
    if engine == LocalEngine::Files {
        std::fs::write(dir.join(FLOOR_FILE), version.to_string()).unwrap();
        return;
    }
    let db = Database::open(dir.join("s3db.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let mut floor = write.open_table(FLOOR_ROW).unwrap();
    floor.insert("highest_deleted", version).unwrap();
    drop(floor);
    write.commit().unwrap();
}

async fn etag(backend: &dyn Backend, key: &str) -> String {
    backend.get(key).await.unwrap().1.unwrap()
}

async fn create(backend: &dyn Backend, key: &str) -> u64 {
    let created = backend.put_cas(key, key.as_bytes().to_vec(), None).await;
    assert_eq!(created.unwrap(), Cas::Ok);
    etag(backend, key).await.parse().unwrap()
}

#[tokio::test]
async fn its_object_can_be_read_and_replaced() {
    for (engine, huge) in ENGINES.into_iter().flat_map(|engine| HUGE.map(|huge| (engine, huge))) {
        let dir = tempfile::tempdir().unwrap();
        let before = create(&open(dir.path(), engine), "k").await;
        number(dir.path(), engine, "k", huge);
        let backend = open(dir.path(), engine);
        assert_eq!(backend.get("k").await.unwrap(), (b"k".to_vec(), Some(huge.to_string())));
        let put = backend.put_cas("k", b"new".to_vec(), Some(&huge.to_string())).await;
        assert_eq!(put.unwrap(), Cas::Ok, "{engine:?} {huge}");
        let after: u64 = etag(&backend, "k").await.parse().unwrap();
        assert!(after > before && after <= HIGHEST, "{engine:?}: {after} after {before}");
        for stale in [before, huge] {
            let late = backend.put_cas("k", b"late".to_vec(), Some(&stale.to_string())).await;
            assert_eq!(late.unwrap(), Cas::Conflict, "{engine:?} {stale}");
        }
    }
}

#[tokio::test]
async fn deleting_its_object_leaves_versions_for_the_others() {
    for engine in ENGINES {
        for is_conditional in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let before = create(&open(dir.path(), engine), "k").await;
            number(dir.path(), engine, "k", u64::MAX);
            let backend = open(dir.path(), engine);
            if is_conditional {
                let deleted = backend.delete_cas("k", &u64::MAX.to_string()).await;
                assert_eq!(deleted.unwrap(), Cas::Ok);
            } else {
                assert_eq!(backend.delete("k").await.unwrap().confirmed, 1);
            }
            create(&backend, "other").await;
            assert!(create(&backend, "k").await > before, "{engine:?}");
        }
    }
}

/// What releases before this left behind.
#[tokio::test]
async fn a_bucket_without_versions_left_gets_them_back() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let before = create(&open(dir.path(), engine), "k").await;
        raise_floor(dir.path(), engine, u64::MAX);
        let backend = open(dir.path(), engine);
        assert!(create(&backend, "new").await > before, "{engine:?}");
        assert_eq!(backend.delete("k").await.unwrap().confirmed, 1);
        assert!(create(&backend, "k").await > before, "{engine:?}");
    }
}

/// A clock set back is what gives versions this high, and they are to be counted on from.
#[tokio::test]
async fn one_only_ahead_of_the_clock_is_not_taken_for_damage() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        create(&open(dir.path(), engine), "k").await;
        let ahead = HIGHEST - 10;
        number(dir.path(), engine, "k", ahead);
        let backend = open(dir.path(), engine);
        assert_eq!(backend.delete("k").await.unwrap().confirmed, 1);
        assert_eq!(create(&backend, "k").await, ahead + 1, "{engine:?}");
    }
}

#[tokio::test]
async fn an_entry_can_be_replaced_deleted_and_restored() {
    let cipher = Cipher::derive("test passphrase", &[7; SALT_LEN]).unwrap();
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let first = NOTES.put(&open(dir.path(), engine), &cipher, "a", &1, None).await;
        assert_eq!(first.unwrap(), Cas::Ok);
        number(dir.path(), engine, "notes/a.json", u64::MAX);
        let backend = open(dir.path(), engine);
        let put = NOTES.put(&backend, &cipher, "a", &2, Some(&u64::MAX.to_string())).await;
        assert_eq!(put.unwrap(), Cas::Ok, "{engine:?}");
        drop(backend);

        number(dir.path(), engine, "notes/a.json", u64::MAX - 1);
        let backend = open(dir.path(), engine);
        let deleted = NOTES.delete(&backend, &cipher, "a").await.unwrap();
        assert_eq!(deleted, PurgeState::Purged, "{engine:?}");
        NOTES.restore::<u32>(&backend, &cipher, "a").await.unwrap();
        assert_eq!(NOTES.get::<u32>(&backend, &cipher, "a").await.unwrap().0, Some(2));
        let huge = u64::MAX.to_string();
        let archived = NOTES.get_version::<u32>(&backend, &cipher, "a", &huge).await;
        assert_eq!(archived.unwrap(), Some(1));
    }
}

#[tokio::test]
async fn the_repair_numbers_it_again() {
    let dir = tempfile::tempdir().unwrap();
    let backend = open(dir.path(), LocalEngine::Files);
    let before = create(&backend, "k").await;
    let well = create(&backend, "well").await;
    number(dir.path(), LocalEngine::Files, "k", u64::MAX);
    raise_floor(dir.path(), LocalEngine::Files, u64::MAX);

    let found = backend.check_counters().await.unwrap();
    assert_eq!(found.damaged, ["k"]);
    assert!(found.floor && found.missing.is_empty() && found.failures.is_empty());
    assert_eq!(backend.repair_counters().await.unwrap(), found);
    assert_eq!(backend.check_counters().await.unwrap(), CounterReport::default());
    let after: u64 = etag(&backend, "k").await.parse().unwrap();
    assert!(after > before && after <= HIGHEST, "{after} after {before}");
    assert_eq!(etag(&backend, "well").await, well.to_string());
}

/// The migration keeps the etags, since tombstones and archived versions name them.
#[tokio::test]
async fn it_can_be_replaced_once_migrated() {
    let dir = tempfile::tempdir().unwrap();
    let before = create(&open(dir.path(), LocalEngine::Files), "k").await;
    number(dir.path(), LocalEngine::Files, "k", u64::MAX);
    raise_floor(dir.path(), LocalEngine::Files, u64::MAX);
    let migrated = Command::new(env!("CARGO_BIN_EXE_s3db-local-migrate"))
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(migrated.status.success(), "{migrated:?}");

    let backend = open(dir.path(), LocalEngine::Redb);
    create(&backend, "other").await;
    let put = backend.put_cas("k", b"new".to_vec(), Some(&u64::MAX.to_string())).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    assert!(etag(&backend, "k").await.parse::<u64>().unwrap() > before);
}
