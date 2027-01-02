//! Backups kept where a name has room as a path component and not with `.json` after
//! it, which is where a backup usually has what it holds of that name.
#![allow(deprecated)]

use s3db::backup::{BackupOptions, Destination, RestoreOptions, Source, backup_collection, restore_collection};
use s3db::compat;
use s3db::ttl::{expiry_of, set_expiry};
use s3db::{
    Backend, BackupManifest, Cas, Cipher, CipherAlgorithm, Collection, ErrorKind, LocalBackend, LocalEngine,
    LocalParams, get_json, list_all_keys, put_json,
};
use serde_json::{Value, json};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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
const BACKUP: &str = ".conf/backups/one/repos";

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

fn far() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(32_000_000_000)
}

/// Creates `name` with a deadline and deletes it.
async fn deleted(backend: &dyn Backend, name: &str) -> Option<u64> {
    let put = REPOS.put(backend, &cipher(), name, &1u32, None).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    set_expiry(backend, &cipher(), &REPOS, name, far()).await.unwrap();
    let created = REPOS.created_at(backend, &cipher(), name).await.unwrap();
    REPOS.delete(backend, &cipher(), name).await.unwrap();
    created
}

async fn back_up(from: &dyn Backend, to: &dyn Backend) -> anyhow::Result<BackupManifest> {
    let cipher = cipher();
    let (from, to) = (Source::new(from, &cipher), Destination::new(to, &cipher));
    backup_collection(from, to, &REPOS, "one", BackupOptions::default()).await
}

async fn restore(from: &dyn Backend, to: &dyn Backend) -> anyhow::Result<()> {
    let cipher = cipher();
    let (from, to) = (Source::new(from, &cipher), Destination::new(to, &cipher));
    let restored = restore_collection(from, to, &REPOS, "one", RestoreOptions::default()).await;
    restored.map(|_| ())
}

/// Checks that the delete of `name` can be undone, and that its times are there.
async fn assert_restorable(backend: &dyn Backend, name: &str, created: Option<u64>) {
    assert!(created.is_some());
    REPOS.restore::<u32>(backend, &cipher(), name).await.unwrap();
    assert_eq!(
        REPOS.get::<u32>(backend, &cipher(), name).await.unwrap().0,
        Some(1),
        "{name}"
    );
    assert_eq!(REPOS.created_at(backend, &cipher(), name).await.unwrap(), created);
    let expiry = expiry_of(backend, &cipher(), &REPOS, name).await.unwrap();
    assert_eq!(expiry, Some(far()));
}

#[tokio::test]
async fn a_backup_in_files_holds_a_deleted_entry_with_a_long_name() {
    for name in names() {
        for to in [LocalEngine::Files, LocalEngine::Redb] {
            let dir = tempfile::tempdir().unwrap();
            let live = open(&dir.path().join("live"), LocalEngine::Files);
            let created = deleted(&live, &name).await;
            deleted(&live, "short").await;
            let backup = open(&dir.path().join("backup"), LocalEngine::Files);

            let manifest = back_up(&live, &backup).await.unwrap();
            assert_eq!(
                (
                    manifest.tombstone_count,
                    manifest.creation_times,
                    manifest.expiry_deadlines
                ),
                (2, 2, 2)
            );

            let dest = open(&dir.path().join("dest"), to);
            restore(&backup, &dest).await.unwrap();
            assert_restorable(&dest, &name, created).await;
        }
    }
}

/// Run again under the same id, it writes over what it had.
#[tokio::test]
async fn an_interrupted_backup_of_a_long_name_is_finished() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Files);
    let name = &names()[1];
    let created = deleted(&live, name).await;
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();
    backup
        .delete(&format!("{BACKUP}.manifest.json"))
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    // Meanwhile it has been brought back and deleted again.
    REPOS.restore::<u32>(&live, &cipher(), name).await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    REPOS.delete(&live, &cipher(), name).await.unwrap();

    back_up(&live, &backup).await.unwrap();

    let dest = open(&dir.path().join("dest"), LocalEngine::Files);
    restore(&backup, &dest).await.unwrap();
    assert_restorable(&dest, name, created).await;
}

#[tokio::test]
async fn a_backup_with_long_names_can_be_moved_to_another_store() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Files);
    let name = &names()[2];
    let created = deleted(&live, name).await;
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();
    let moved = open(&dir.path().join("moved"), LocalEngine::Redb);
    for key in list_all_keys(&backup, "").await.unwrap() {
        let (body, _) = backup.get(&key).await.unwrap();
        assert_eq!(moved.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
    }

    let report = compat::check(&moved, Some(&cipher()), &compat::CheckOptions::default()).await;
    assert!(report.as_ref().unwrap().is_clean(), "{report:?}");
    let dest = open(&dir.path().join("dest"), LocalEngine::Files);
    restore(&moved, &dest).await.unwrap();
    assert_restorable(&dest, name, created).await;
}

crate::not_over_ballots! {
    "the name is too long for a file of the files engine, not for S3, so nothing is kept under its hash",
/// Found out before anything is written, as whatever else is wrong with a backup.
#[tokio::test]
async fn a_tombstone_of_a_backup_that_is_not_the_one_of_its_key_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Files);
    deleted(&live, &names()[0]).await;
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();
    let key = list_all_keys(&backup, &format!("{BACKUP}/.deleted/"))
        .await
        .unwrap()
        .remove(0);
    for whose in ["short", "../../evil", ""] {
        let (mut tombstone, etag) = get_json::<Value>(&backup, &key, &cipher()).await.unwrap();
        tombstone["name"] = json!(whose);
        let put = put_json(&backup, &key, &tombstone, etag.as_deref(), &cipher()).await;
        assert_eq!(put.unwrap(), Cas::Ok);

        let dest = open(&dir.path().join("dest"), LocalEngine::Files);
        let error = restore(&backup, &dest).await.unwrap_err();

        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{whose}: {error:#}");
        assert_eq!(list_all_keys(&dest, "").await.unwrap(), Vec::<String>::new());
    }
}
}

/// What the first calls its records is the second itself.
#[tokio::test]
async fn a_backup_in_files_holds_a_name_and_the_same_one_with_json_after_it() {
    let name = "n".repeat(238);
    let longer = format!("{name}.json");
    for names in [[&longer, &name], [&name, &longer]] {
        for engine in [LocalEngine::Files, LocalEngine::Redb] {
            let dir = tempfile::tempdir().unwrap();
            let live = open(&dir.path().join("live"), engine);
            let created = [deleted(&live, names[0]).await, deleted(&live, names[1]).await];
            let backup = open(&dir.path().join("backup"), LocalEngine::Files);

            back_up(&live, &backup).await.unwrap();

            let dest = open(&dir.path().join("dest"), engine);
            restore(&backup, &dest).await.unwrap();
            assert_restorable(&dest, names[0], created[0]).await;
            assert_restorable(&dest, names[1], created[1]).await;
        }
    }
}

crate::not_over_ballots! {
    "the name is too long for a file of the files engine, not for S3, so nothing is kept under its hash",
/// Neither its creation time nor its deadline says whose it is but by what it holds.
#[tokio::test]
async fn a_backup_with_a_time_of_a_long_name_that_is_not_the_one_of_its_key_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Files);
    deleted(&live, &names()[0]).await;
    for records in [".created", ".expiry-at"] {
        for whose in [json!("short"), json!("../../evil"), json!(null)] {
            let backup = open(
                &dir.path().join(format!("{records}{whose}").replace('/', "_")),
                LocalEngine::Files,
            );
            back_up(&live, &backup).await.unwrap();
            let mut keys = list_all_keys(&backup, &format!("{BACKUP}/{records}/")).await.unwrap();
            let key = keys.remove(0);
            assert!(keys.is_empty() && key.contains("/.by-hash/"), "{key} {keys:?}");
            let (mut record, etag) = get_json::<Value>(&backup, &key, &cipher()).await.unwrap();
            assert_eq!(record["name"], json!(names()[0]));
            record["name"] = whose.clone();
            let put = put_json(&backup, &key, &record, etag.as_deref(), &cipher()).await;
            assert_eq!(put.unwrap(), Cas::Ok);

            let dest = open(&dir.path().join("dest"), LocalEngine::Files);
            let error = restore(&backup, &dest).await.unwrap_err();

            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{whose}: {error:#}");
            assert_eq!(list_all_keys(&dest, "").await.unwrap(), Vec::<String>::new());
        }
    }
}
}

/// Left out without a word, it would be missed when the collection is gone.
#[tokio::test]
async fn a_backup_fails_over_a_damaged_time_of_a_long_name() {
    for records in ["repos/.created/", "repos/.expiry-at/"] {
        let dir = tempfile::tempdir().unwrap();
        let live = open(&dir.path().join("live"), LocalEngine::Files);
        deleted(&live, &names()[0]).await;
        let key = list_all_keys(&live, records).await.unwrap().remove(0);
        let (_, etag) = live.get(&key).await.unwrap();
        let put = live.put_cas(&key, b"damaged".to_vec(), etag.as_deref()).await;
        assert_eq!(put.unwrap(), Cas::Ok);

        let backup = open(&dir.path().join("backup"), LocalEngine::Files);
        let error = back_up(&live, &backup).await.unwrap_err();

        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
        assert!(format!("{error:#}").contains(&key), "{error:#}");
    }
}

/// Creates `name` with a deadline and replaces its value, so that it has a history.
async fn live_entry(backend: &dyn Backend, name: &str) -> Option<u64> {
    let put = REPOS.put(backend, &cipher(), name, &1u32, None).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    let (_, etag) = REPOS.get::<u32>(backend, &cipher(), name).await.unwrap();
    let put = REPOS.put(backend, &cipher(), name, &2u32, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    set_expiry(backend, &cipher(), &REPOS, name, far()).await.unwrap();
    REPOS.created_at(backend, &cipher(), name).await.unwrap()
}

async fn assert_live(backend: &dyn Backend, name: &str, created: Option<u64>) {
    assert!(created.is_some());
    let (value, _) = REPOS.get::<u32>(backend, &cipher(), name).await.unwrap();
    assert_eq!(value, Some(2), "{name}");
    let versions = REPOS.list_versions(backend, name).await.unwrap();
    assert_eq!(versions.len(), 1, "{name}");
    let version = REPOS.get_version::<u32>(backend, &cipher(), name, &versions[0]).await;
    assert_eq!(version.unwrap(), Some(1), "{name}");
    let archived = REPOS
        .version_timestamp(backend, &cipher(), name, &versions[0])
        .await
        .unwrap();
    assert!(archived.is_some(), "{name}");
    assert_eq!(REPOS.created_at(backend, &cipher(), name).await.unwrap(), created);
    let expiry = expiry_of(backend, &cipher(), &REPOS, name).await.unwrap();
    assert_eq!(expiry, Some(far()));
}

/// The keys of the backup that have live entries but don't say their names.
async fn unnamed_keys(backup: &dyn Backend) -> Vec<String> {
    list_all_keys(backup, &format!("{BACKUP}/.by-hash/")).await.unwrap()
}

crate::not_over_ballots! {
    "the name is too long for a file of the files engine, not for S3, so nothing is kept under its hash",
/// 241 bytes are the most that leave room for the usual key.
#[tokio::test]
async fn a_backup_in_files_holds_a_live_entry_with_a_long_name() {
    let fits = format!("team/{}", "n".repeat(241));
    let [a, b, c] = names();
    for (name, unnamed) in [(fits, 0), (a, 1), (b, 1), (c, 1)] {
        for to in [LocalEngine::Files, LocalEngine::Redb] {
            let dir = tempfile::tempdir().unwrap();
            let live = open(&dir.path().join("live"), LocalEngine::Files);
            let created = live_entry(&live, &name).await;
            let short = live_entry(&live, "short").await;
            let backup = open(&dir.path().join("backup"), LocalEngine::Files);

            let manifest = back_up(&live, &backup).await.unwrap();

            assert_eq!(manifest.entity_count, 2);
            assert_eq!(unnamed_keys(&backup).await.len(), unnamed, "{}", name.len());
            let dest = open(&dir.path().join("dest"), to);
            restore(&backup, &dest).await.unwrap();
            assert_live(&dest, &name, created).await;
            assert_live(&dest, "short", short).await;
        }
    }
}
}

/// Whatever the value has in it, it is the entry's own and not of the record it is in.
#[tokio::test]
async fn the_value_of_a_long_name_is_not_taken_for_the_record_around_it() {
    let value = json!({"name": "short", "format": 99, "value": [1, 2]});
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Files);
    let name = &names()[0];
    let put = REPOS.put(&live, &cipher(), name, &value, None).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();

    let dest = open(&dir.path().join("dest"), LocalEngine::Files);
    restore(&backup, &dest).await.unwrap();

    let (restored, _) = REPOS.get::<Value>(&dest, &cipher(), name).await.unwrap();
    assert_eq!(restored, Some(value));
}

/// The usual key of the first is a directory of the other's.
#[tokio::test]
async fn a_backup_in_files_holds_a_long_name_and_one_below_it_with_json() {
    let name = "n".repeat(200);
    let below = format!("{name}.json/b");
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Redb);
    let created = [live_entry(&live, &name).await, live_entry(&live, &below).await];
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);

    back_up(&live, &backup).await.unwrap();

    let dest = open(&dir.path().join("dest"), LocalEngine::Redb);
    restore(&backup, &dest).await.unwrap();
    assert_live(&dest, &name, created[0]).await;
    assert_live(&dest, &below, created[1]).await;
}

#[tokio::test]
async fn an_interrupted_backup_of_a_live_long_name_holds_its_current_value() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Files);
    let name = &names()[1];
    let put = REPOS.put(&live, &cipher(), name, &1u32, None).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();
    backup
        .delete(&format!("{BACKUP}.manifest.json"))
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    let (_, etag) = REPOS.get::<u32>(&live, &cipher(), name).await.unwrap();
    let put = REPOS.put(&live, &cipher(), name, &2u32, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);

    back_up(&live, &backup).await.unwrap();

    let dest = open(&dir.path().join("dest"), LocalEngine::Files);
    restore(&backup, &dest).await.unwrap();
    let (value, _) = REPOS.get::<u32>(&dest, &cipher(), name).await.unwrap();
    assert_eq!(value, Some(2));
}

#[tokio::test]
async fn a_backup_with_live_long_names_can_be_moved_to_another_store() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Files);
    let name = &names()[2];
    let created = live_entry(&live, name).await;
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();
    let moved = open(&dir.path().join("moved"), LocalEngine::Redb);
    for key in list_all_keys(&backup, "").await.unwrap() {
        let (body, _) = backup.get(&key).await.unwrap();
        assert_eq!(moved.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
    }

    let report = compat::check(&moved, Some(&cipher()), &compat::CheckOptions::default()).await;
    assert!(report.as_ref().unwrap().is_clean(), "{report:?}");
    let dest = open(&dir.path().join("dest"), LocalEngine::Files);
    restore(&moved, &dest).await.unwrap();
    assert_live(&dest, name, created).await;
}

/// Refused with nothing written, not even the entries that are whole.
async fn assert_refused(backup: &dyn Backend, root: &Path, kind: ErrorKind, case: &str) {
    let dest = open(
        &root.join(format!("dest-{}", case.replace('/', "_"))),
        LocalEngine::Files,
    );
    let error = restore(backup, &dest).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), kind, "{case}: {error:#}");
    assert_eq!(list_all_keys(&dest, "").await.unwrap(), Vec::<String>::new(), "{case}");
}

async fn replace<T: serde::Serialize>(backend: &dyn Backend, key: &str, record: &T) {
    let (_, etag) = backend.get(key).await.unwrap();
    let put = put_json(backend, key, record, etag.as_deref(), &cipher()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

/// What the backup has at one of those keys.
#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
struct Record {
    format: u32,
    name: Value,
    #[serde(with = "serde_bytes")]
    value: Vec<u8>,
}

crate::not_over_ballots! {
    "the name is too long for a file of the files engine, not for S3, so nothing is kept under its hash",
#[tokio::test]
async fn a_live_long_name_of_a_backup_that_is_not_the_one_of_its_key_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Files);
    live_entry(&live, &names()[0]).await;
    live_entry(&live, "short").await;
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();
    let key = unnamed_keys(&backup).await.remove(0);
    let (whole, _) = get_json::<Record>(&backup, &key, &cipher()).await.unwrap();
    assert_eq!(whole.name, json!(names()[0]));
    let name = whole.name.clone();

    for (at, wrong) in [
        json!("short"),
        json!(names()[1]),
        json!("../../evil"),
        json!(""),
        json!(null),
    ]
    .into_iter()
    .enumerate()
    {
        let record = Record {
            name: wrong,
            ..whole.clone()
        };
        replace(&backup, &key, &record).await;
        assert_refused(&backup, dir.path(), ErrorKind::Corrupt, &format!("name-{at}")).await;
    }
    for (at, wrong) in [json!(null), json!([1, 2])].into_iter().enumerate() {
        let record = json!({"format": 1, "name": name, "value": wrong});
        replace(&backup, &key, &record).await;
        assert_refused(&backup, dir.path(), ErrorKind::Corrupt, &format!("value-{at}")).await;
    }
    replace(&backup, &key, &json!({"format": 1, "name": name})).await;
    assert_refused(&backup, dir.path(), ErrorKind::Corrupt, "no-value").await;
    let newer = Record {
        format: 99,
        ..whole.clone()
    };
    replace(&backup, &key, &newer).await;
    assert_refused(&backup, dir.path(), ErrorKind::Config, "newer").await;

    let (_, etag) = backup.get(&key).await.unwrap();
    let put = backup.put_cas(&key, b"damaged".to_vec(), etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    assert_refused(&backup, dir.path(), ErrorKind::Corrupt, "damaged").await;
    backup.delete(&key).await.unwrap().ensure_complete().unwrap();
    assert_refused(&backup, dir.path(), ErrorKind::Corrupt, "missing").await;
}
}

crate::not_over_ballots! {
    "the name is too long for a file of the files engine, not for S3, so nothing is kept under its hash",
/// One of the two would replace the other, and nothing tells which one was backed up.
#[tokio::test]
async fn a_backup_with_two_values_of_a_live_long_name_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Files);
    let name = &names()[0];
    live_entry(&live, name).await;
    live_entry(&live, "short").await;
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();
    // Where both keys fit, and with the count of its manifest still right.
    let moved = open(&dir.path().join("moved"), LocalEngine::Redb);
    for key in list_all_keys(&backup, "").await.unwrap() {
        let (body, _) = backup.get(&key).await.unwrap();
        assert_eq!(moved.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
    }
    moved
        .delete(&format!("{BACKUP}/short.json"))
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    let put = put_json(&moved, &format!("{BACKUP}/{name}.json"), &7u32, None, &cipher()).await;
    assert_eq!(put.unwrap(), Cas::Ok);

    assert_refused(&moved, dir.path(), ErrorKind::Corrupt, "two").await;
}
}
