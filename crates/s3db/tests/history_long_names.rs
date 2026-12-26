//! Archived versions whose key only just fits in the store, so that the longer
//! one their time usually has doesn't.
#![cfg(target_os = "linux")] // the limit counted on here is that of its paths
#![allow(deprecated)]

use s3db::backup::{BackupOptions, Destination, RestoreOptions, Source, backup_collection, restore_collection};
use s3db::compat::{self, Issue};
use s3db::gc::sweep;
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, GcConfig, GcReport, LocalBackend, LocalEngine, LocalParams,
    ReadSnapshot, list_all_keys,
};
use std::path::{Path, PathBuf};
use std::time::Duration;

const NOTES: Collection = Collection::new("notes");
const HOUR: Duration = Duration::from_secs(3600);
/// Longest path Linux opens, in bytes.
const MAX_PATH: usize = 4095;
/// As long as the versions of a new bucket, which start at the time in microseconds.
const VERSION: &str = "1234567890123456";
/// What the `files` engine adds to a key for its lock.
const LOCK: &str = ".s3dblock";

fn files(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Files,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

fn name() -> String {
    format!("{}/{}", "a".repeat(250), "b".repeat(230))
}

/// A directory below `base` as deep as it takes for the key of a version of
/// [`name`] under `prefix` to fit with two bytes to spare, and its time's not to.
fn deep_root(base: &Path, prefix: &str) -> PathBuf {
    let version_key = format!("/{prefix}/.history/{}/{VERSION}.json{LOCK}", name());
    let mut missing = MAX_PATH - 2 - version_key.len() - base.as_os_str().len();
    let mut root = base.to_path_buf();
    while missing > 0 {
        // A component and its slash, never leaving just one byte for the next.
        let step = if missing > 202 { 200 } else { missing };
        root.push("r".repeat(step - 1));
        missing -= step;
    }
    root
}

/// Record times are in milliseconds: this puts the next one strictly later.
async fn tick() {
    tokio::time::sleep(Duration::from_millis(5)).await;
}

async fn put(backend: &dyn Backend, value: u32) {
    let (_, etag) = NOTES.get::<u32>(backend, &cipher(), &name()).await.unwrap();
    let put = NOTES.put(backend, &cipher(), &name(), &value, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

/// Writes 1 and 2 to the entry and returns the version that held the 1.
async fn overwritten(backend: &dyn Backend) -> String {
    put(backend, 1).await;
    tick().await;
    put(backend, 2).await;
    let versions = NOTES.list_versions(backend, &name()).await.unwrap();
    assert_eq!(versions.len(), 1);
    versions[0].clone()
}

async fn time_of(backend: &dyn Backend, version: &str) -> Option<u64> {
    let time = NOTES.version_timestamp(backend, &cipher(), &name(), version).await;
    time.unwrap()
}

async fn sweep_older_than(backend: &dyn Backend, max_age: Duration) -> GcReport {
    tick().await;
    let config = GcConfig::default().with_history_max_age(Some(max_age));
    sweep(backend, &cipher(), &NOTES, &config).await.unwrap()
}

async fn history(backend: &dyn Backend) -> Vec<String> {
    list_all_keys(backend, "notes/.history/").await.unwrap()
}

#[tokio::test]
async fn a_version_with_no_room_for_the_usual_time_key_is_dated_and_pruned() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(&deep_root(dir.path(), "notes"));
    put(&backend, 1).await;
    tick().await;
    let snapshot = ReadSnapshot::open(&backend, &cipher(), HOUR).await.unwrap();
    tick().await;
    put(&backend, 2).await;
    let version = NOTES.list_versions(&backend, &name()).await.unwrap().remove(0);

    assert!(time_of(&backend, &version).await.is_some());
    let seen = snapshot.get::<u32>(&backend, &cipher(), &NOTES, &name()).await;
    assert_eq!(seen.unwrap(), Some(1));
    snapshot.close(&backend).await.unwrap();

    assert_eq!(sweep_older_than(&backend, HOUR).await, GcReport::default());
    let old = sweep_older_than(&backend, Duration::ZERO).await;
    assert_eq!((old.history_versions_pruned, old.history_versions_dated), (1, 0));
    assert_eq!(history(&backend).await, Vec::<String>::new());
}

/// As every release before this one left them.
#[tokio::test]
async fn a_version_left_without_a_time_for_want_of_room_ages_out() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(&deep_root(dir.path(), "notes"));
    let version = overwritten(&backend).await;
    for key in history(&backend).await {
        if !key.ends_with(&format!("/{version}.json")) {
            assert_eq!(backend.delete(&key).await.unwrap().confirmed, 1);
        }
    }

    let found = sweep_older_than(&backend, HOUR).await;
    assert_eq!(found.history_versions_dated, 1);
    assert_eq!(time_of(&backend, &version).await, None);
    let old = sweep_older_than(&backend, Duration::ZERO).await;
    assert_eq!(old.history_versions_pruned, 1);
    assert_eq!(history(&backend).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_time_left_behind_under_the_short_key_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(&deep_root(dir.path(), "notes"));
    let version = overwritten(&backend).await;
    let value = format!("notes/.history/{}/{version}.json", name());
    assert_eq!(backend.delete(&value).await.unwrap().confirmed, 1);
    assert_eq!(history(&backend).await.len(), 1);

    assert_eq!(sweep_older_than(&backend, HOUR).await, GcReport::default());
    assert_eq!(history(&backend).await.len(), 1);
    let old = sweep_older_than(&backend, Duration::ZERO).await;
    assert_eq!((old.history_versions_pruned, old.is_complete()), (1, true));
    assert_eq!(history(&backend).await, Vec::<String>::new());
}

/// The directory may be moved to where either key fits.
#[tokio::test]
async fn times_are_found_after_the_bucket_is_moved() {
    let dir = tempfile::tempdir().unwrap();
    let deep = deep_root(dir.path(), "notes");
    let backend = files(&deep);
    let version = overwritten(&backend).await;
    let time = time_of(&backend, &version).await;
    assert!(time.is_some());
    drop(backend);

    let moved = dir.path().join("moved");
    std::fs::rename(&deep, &moved).unwrap();
    let backend = files(&moved);
    assert_eq!(time_of(&backend, &version).await, time);
    let old = sweep_older_than(&backend, Duration::ZERO).await;
    assert_eq!((old.history_versions_pruned, old.history_versions_dated), (1, 0));
    assert_eq!(history(&backend).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_short_time_key_counts_as_a_time_for_compat_and_backups() {
    let dir = tempfile::tempdir().unwrap();
    let live = files(&deep_root(dir.path(), "notes"));
    let version = overwritten(&live).await;
    let time = time_of(&live, &version).await;
    assert!(time.is_some());

    let report = compat::check(&live, None, &compat::CheckOptions::default())
        .await
        .unwrap();
    assert!(
        !report.findings.iter().any(|found| found.issue == Issue::UndatedHistory),
        "{report:?}"
    );

    // One with room for either key, and one whose own prefix leaves none.
    for (id, root) in [
        ("roomy", dir.path().join("backup")),
        ("tight", deep_root(dir.path(), ".conf/backups/tight/notes")),
    ] {
        let backup = files(&root);
        backup_collection(
            Source::new(&live, &cipher()),
            Destination::new(&backup, &cipher()),
            &NOTES,
            id,
            BackupOptions::default(),
        )
        .await
        .unwrap();
        let dest = files(&dir.path().join(format!("restored-{id}")));
        restore_collection(
            Source::new(&backup, &cipher()),
            Destination::new(&dest, &cipher()),
            &NOTES,
            id,
            RestoreOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(time_of(&dest, &version).await, time, "{id}");
        let keys = history(&dest).await;
        assert!(
            keys.iter().any(|key| key.ends_with(&format!("/{version}.meta.json"))),
            "{id}: {keys:?}"
        );
    }
}

/// The other way round: only the backup is short of room.
#[tokio::test]
async fn a_backup_without_room_for_the_usual_time_key_still_holds_the_time() {
    let dir = tempfile::tempdir().unwrap();
    let live = files(&dir.path().join("live"));
    let version = overwritten(&live).await;
    let time = time_of(&live, &version).await;
    let backup = files(&deep_root(dir.path(), ".conf/backups/tight/notes"));
    backup_collection(
        Source::new(&live, &cipher()),
        Destination::new(&backup, &cipher()),
        &NOTES,
        "tight",
        BackupOptions::default(),
    )
    .await
    .unwrap();

    let dest = files(&dir.path().join("dest"));
    restore_collection(
        Source::new(&backup, &cipher()),
        Destination::new(&dest, &cipher()),
        &NOTES,
        "tight",
        RestoreOptions::default(),
    )
    .await
    .unwrap();

    assert!(time.is_some());
    assert_eq!(time_of(&dest, &version).await, time);
}
