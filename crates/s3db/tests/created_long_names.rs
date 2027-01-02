//! Entries whose name fits in a path component but not with `.json` after it, which
//! is where the time they were created is usually kept.
#![allow(deprecated)]

use s3db::backup::{BackupOptions, Destination, RestoreOptions, Source, backup_collection, restore_collection};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, LocalBackend, LocalEngine, LocalParams, PurgeState,
    ReadSnapshot, list_all_keys,
};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::time::Duration;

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

const REPOS: Collection = Collection::new_with_suffix("repos", "/.conf/config.json");
const HOUR: Duration = Duration::from_secs(3600);

fn open(root: &Path, engine: LocalEngine) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(root.to_string_lossy().into_owned(), engine))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

/// With `.json` and the suffix of a lock file after it, 242 bytes are already too many.
fn names() -> [String; 3] {
    [242, 250, 255].map(|length| format!("team/{}", "n".repeat(length)))
}

fn name_hash(name: &str) -> String {
    Sha256::digest(name).iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Record times are in milliseconds: this puts the next one strictly later.
async fn tick() {
    tokio::time::sleep(Duration::from_millis(5)).await;
}

async fn put(backend: &dyn Backend, name: &str, value: u32) {
    let (_, etag) = REPOS.get::<u32>(backend, &cipher(), name).await.unwrap();
    let put = REPOS.put(backend, &cipher(), name, &value, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

async fn value(backend: &dyn Backend, name: &str) -> Option<u32> {
    REPOS.get(backend, &cipher(), name).await.unwrap().0
}

async fn created_at(backend: &dyn Backend, name: &str) -> Option<u64> {
    REPOS.created_at(backend, &cipher(), name).await.unwrap()
}

#[tokio::test]
async fn an_entry_with_a_long_name_is_overwritten_deleted_and_restored() {
    for name in names() {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path(), LocalEngine::Files);
        put(&backend, &name, 1).await;
        let created = created_at(&backend, &name).await;
        assert!(created.is_some());
        tick().await;
        put(&backend, &name, 2).await;

        let deleted = REPOS.delete(&backend, &cipher(), &name).await.unwrap();
        assert_eq!(deleted, PurgeState::Purged);
        assert_eq!(value(&backend, &name).await, None);
        REPOS.restore::<u32>(&backend, &cipher(), &name).await.unwrap();
        assert_eq!(value(&backend, &name).await, Some(2));
        assert_eq!(created_at(&backend, &name).await, created);
    }
}

#[tokio::test]
async fn a_snapshot_tells_when_an_entry_with_a_long_name_was_created() {
    for name in names() {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path(), LocalEngine::Files);
        let before = ReadSnapshot::open(&backend, &cipher(), HOUR).await.unwrap();
        tick().await;
        put(&backend, &name, 1).await;
        tick().await;
        let during = ReadSnapshot::open(&backend, &cipher(), HOUR).await.unwrap();
        tick().await;
        REPOS.delete(&backend, &cipher(), &name).await.unwrap();
        let between = ReadSnapshot::open(&backend, &cipher(), HOUR).await.unwrap();
        tick().await;
        put(&backend, &name, 2).await;

        for (snapshot, expected) in [(before, None), (during, Some(1)), (between, None)] {
            let seen = snapshot.get::<u32>(&backend, &cipher(), &REPOS, &name).await;
            assert_eq!(seen.unwrap(), expected);
        }
    }
}

/// A bucket copied to where the usual key fits keeps the times it has.
#[tokio::test]
async fn the_time_of_a_long_name_is_found_after_the_bucket_is_moved() {
    for name in names() {
        let dir = tempfile::tempdir().unwrap();
        let from = open(&dir.path().join("files"), LocalEngine::Files);
        put(&from, &name, 1).await;
        let created = created_at(&from, &name).await;
        assert!(created.is_some());
        let to = open(&dir.path().join("redb"), LocalEngine::Redb);
        for key in list_all_keys(&from, "").await.unwrap() {
            let (body, _) = from.get(&key).await.unwrap();
            assert_eq!(to.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
        }

        assert_eq!(created_at(&to, &name).await, created);
        tick().await;
        REPOS.delete(&to, &cipher(), &name).await.unwrap();
        put(&to, &name, 2).await;
        assert_eq!(created_at(&to, &name).await, created);
    }
}

#[tokio::test]
async fn a_backup_holds_the_time_of_a_long_name() {
    for name in names() {
        for deleted in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let live = open(&dir.path().join("live"), LocalEngine::Files);
            put(&live, &name, 1).await;
            let created = created_at(&live, &name).await;
            if deleted {
                REPOS.delete(&live, &cipher(), &name).await.unwrap();
            }
            let backup = open(&dir.path().join("backup"), LocalEngine::Redb);
            let manifest = backup_collection(
                Source::new(&live, &cipher()),
                Destination::new(&backup, &cipher()),
                &REPOS,
                "one",
                BackupOptions::default(),
            )
            .await
            .unwrap();
            assert_eq!(manifest.creation_times, 1);

            let dest = open(&dir.path().join("dest"), LocalEngine::Files);
            restore_collection(
                Source::new(&backup, &cipher()),
                Destination::new(&dest, &cipher()),
                &REPOS,
                "one",
                RestoreOptions::default(),
            )
            .await
            .unwrap();
            if deleted {
                REPOS.restore::<u32>(&dest, &cipher(), &name).await.unwrap();
            }
            assert_eq!(value(&dest, &name).await, Some(1));
            assert_eq!(created_at(&dest, &name).await, created);
        }
    }
}

/// What the first one calls the record of its time is the second one itself.
#[tokio::test]
async fn a_name_has_a_creation_time_next_to_the_same_one_with_json_after_it() {
    for length in [237, 241] {
        let name = format!("team/{}", "n".repeat(length));
        let longer = format!("{name}.json");
        for [first, second] in [[&longer, &name], [&name, &longer]] {
            let dir = tempfile::tempdir().unwrap();
            let backend = open(dir.path(), LocalEngine::Files);
            put(&backend, first, 1).await;
            tick().await;
            put(&backend, second, 2).await;

            let created = [created_at(&backend, first).await, created_at(&backend, second).await];
            assert!(created[0].is_some() && created[1] > created[0], "{length}: {created:?}");
            for (name, created, expected) in [(first, created[0], 1), (second, created[1], 2)] {
                REPOS.delete(&backend, &cipher(), name).await.unwrap();
                REPOS.restore::<u32>(&backend, &cipher(), name).await.unwrap();
                assert_eq!(created_at(&backend, name).await, created);
                assert_eq!(value(&backend, name).await, Some(expected));
            }
        }
    }
}

crate::not_over_ballots! {
    "the name is too long for a file of the files engine, not for S3, so nothing is kept under its hash",
/// The key of its creation time doesn't tell the name, only what is stored there. With
/// that damaged too, the archived version does.
#[tokio::test]
async fn the_name_of_a_damaged_tombstone_is_told_by_a_hashed_creation_time() {
    for with_creation in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path(), LocalEngine::Files);
        let [name, ..] = names();
        put(&backend, &name, 1).await;
        REPOS.delete(&backend, &cipher(), &name).await.unwrap();
        let hash = name_hash(&name);
        let tombstones = format!("repos/.deleted/.by-hash/{hash}/");
        let mut damaged = list_all_keys(&backend, &tombstones).await.unwrap();
        if with_creation {
            for archived in list_all_keys(&backend, "repos/.history/").await.unwrap() {
                backend.delete(&archived).await.unwrap().ensure_complete().unwrap();
            }
        } else {
            damaged.push(format!("repos/.created/.by-hash/{hash}.json"));
        }
        for key in damaged {
            let (_, etag) = backend.get(&key).await.unwrap();
            assert!(etag.is_some(), "{key}");
            let put = backend.put_cas(&key, b"damaged".to_vec(), etag.as_deref()).await;
            assert_eq!(put.unwrap(), Cas::Ok);
        }

        let error = REPOS.list_tombstones(&backend, &cipher()).await.unwrap_err();
        assert!(format!("{error:#}").contains(&name), "{with_creation}: {error:#}");
    }
}
}
