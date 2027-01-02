//! Backups of blobs kept where the name of one leaves no room for `<name>.json`.
#![allow(deprecated)]

use anyhow::{Result, bail};
use s3db::backup::{BlobSource, Destination, OnExisting, RestoreOptions, backup_blobs, restore_blobs};
use s3db::{
    Backend, BackupManifest, Blob, Cas, Cipher, CipherAlgorithm, DeleteOutcome, ErrorKind, LocalBackend, LocalEngine,
    LocalParams, RestoreReport, compat, get_json, list_all_keys, put_json,
};
use serde_json::{Value, json};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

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

const PAGES: Blob = Blob::new("pages").with_part_bytes(4);
const BACKUP: &str = ".conf/backups/one/.blobs/cGFnZXM";
const BODY: &[u8] = b"several parts";

/// A backend that fails every write once `writes_left` runs out.
#[derive(Debug)]
struct Dying {
    inner: Arc<dyn Backend>,
    writes_left: AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for Dying {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let left = self.writes_left.load(Ordering::SeqCst);
        if left == 0 {
            bail!("no writes left for {key}");
        }
        self.writes_left.store(left - 1, Ordering::SeqCst);
        self.inner.put_cas(key, body, expected_etag).await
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

fn open(root: &Path, engine: LocalEngine) -> Arc<dyn Backend> {
    let params = LocalParams::new(root.to_string_lossy().into_owned(), engine);
    Arc::new(LocalBackend::new(&params))
}

fn cipher() -> Arc<Cipher> {
    Arc::new(Cipher::from_key(&[7; 32], CipherAlgorithm::default()))
}

fn long(letter: &str) -> String {
    format!("team/{}", letter.repeat(250))
}

async fn put(backend: &Arc<dyn Backend>, name: &str, body: &[u8]) {
    let (_, etag) = PAGES.head(backend.as_ref(), &cipher(), name).await.unwrap();
    let put = PAGES
        .put(backend.as_ref(), &cipher(), name, body, etag.as_deref())
        .await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

async fn back_up(from: &Arc<dyn Backend>, to: &Arc<dyn Backend>) -> Result<BackupManifest> {
    let cipher = cipher();
    let destination = Destination::new(to.as_ref(), &cipher);
    backup_blobs(BlobSource::new(from, &cipher), destination, &PAGES, "one").await
}

async fn restore(from: &Arc<dyn Backend>, to: &Arc<dyn Backend>, options: RestoreOptions) -> Result<RestoreReport> {
    let cipher = cipher();
    let destination = Destination::new(to.as_ref(), &cipher);
    restore_blobs(BlobSource::new(from, &cipher), destination, &PAGES, "one", options).await
}

async fn assert_holds(backend: &Arc<dyn Backend>, blobs: &[(&str, &[u8])]) {
    let mut names: Vec<_> = blobs.iter().map(|(name, _)| *name).collect();
    names.sort_unstable();
    assert_eq!(PAGES.list_names(backend.as_ref()).await.unwrap(), names);
    for (name, body) in blobs {
        let (found, _) = PAGES.get(backend, &cipher(), name).await.unwrap();
        assert_eq!(found.as_deref(), Some(*body), "{name}");
    }
}

/// The keys of the backup that say how a blob without its name in the key is stored.
async fn unnamed_keys(backup: &Arc<dyn Backend>) -> Vec<String> {
    let mut keys = list_all_keys(backup.as_ref(), &format!("{BACKUP}/.by-hash/"))
        .await
        .unwrap();
    keys.retain(|key| key.ends_with(".json"));
    keys
}

crate::not_over_ballots! {
    "the name is too long for a file of the files engine, not for S3, so nothing is kept under its hash",
/// 241 bytes are the most that leave room for the usual key in any component, and past
/// 255 there is none for the name itself.
#[tokio::test]
async fn a_backup_in_files_holds_a_blob_with_a_long_name() {
    let names = [
        ("n".repeat(241), 0),
        ("n".repeat(242), 1),
        ("n".repeat(250), 1),
        (format!("team/{}", "n".repeat(255)), 1),
        (format!("team/{}", "n".repeat(300)), 1),
        (format!("{}/short", "n".repeat(300)), 1),
    ];
    for (name, unnamed) in names {
        let dir = tempfile::tempdir().unwrap();
        let live = open(&dir.path().join("live"), LocalEngine::Redb);
        let blobs = [(name.as_str(), BODY), ("short", b"short"), ("empty", b"")];
        for (name, body) in blobs {
            put(&live, name, body).await;
        }
        let backup = open(&dir.path().join("backup"), LocalEngine::Files);

        let manifest = back_up(&live, &backup).await.unwrap();

        assert_eq!(manifest.entity_count, 3);
        assert_eq!(unnamed_keys(&backup).await.len(), unnamed, "{}", name.len());
        // Four parts and a manifest, two and one of the others, and the one of the backup.
        let stored = list_all_keys(backup.as_ref(), "").await.unwrap();
        assert_eq!(
            stored.len(),
            5 + 3 + 1 + 1,
            "parts of a refused write stayed: {stored:?}"
        );
        for on_existing in [OnExisting::Refuse, OnExisting::Overwrite] {
            let dest = open(&dir.path().join(format!("{on_existing:?}")), LocalEngine::Redb);
            let options = RestoreOptions::default().on_existing(on_existing);
            restore(&backup, &dest, options).await.unwrap();
            assert_holds(&dest, &blobs).await;
        }
    }
}
}

/// The usual key of the first is a directory of the other's.
#[tokio::test]
async fn a_backup_in_files_holds_a_blob_and_one_below_its_key() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Redb);
    let blobs = [("a", BODY), ("a.json/b", b"below")];
    for (name, body) in blobs {
        put(&live, name, body).await;
    }
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);

    back_up(&live, &backup).await.unwrap();

    let dest = open(&dir.path().join("dest"), LocalEngine::Redb);
    restore(&backup, &dest, RestoreOptions::default()).await.unwrap();
    assert_holds(&dest, &blobs).await;
}

/// The other one is created between the two runs.
#[tokio::test]
async fn an_interrupted_backup_goes_on_with_a_blob_and_one_below_its_key() {
    for [first, second] in [["a", "a.json/b"], ["a.json/b", "a"]] {
        let dir = tempfile::tempdir().unwrap();
        let live = open(&dir.path().join("live"), LocalEngine::Redb);
        put(&live, first, BODY).await;
        let backup = open(&dir.path().join("backup"), LocalEngine::Files);
        back_up(&live, &backup).await.unwrap();
        backup
            .delete(&format!("{BACKUP}.manifest.json"))
            .await
            .unwrap()
            .ensure_complete()
            .unwrap();
        put(&live, second, b"second").await;

        back_up(&live, &backup).await.unwrap();

        let dest = open(&dir.path().join("dest"), LocalEngine::Redb);
        restore(&backup, &dest, RestoreOptions::default()).await.unwrap();
        assert_holds(&dest, &[(first, BODY), (second, b"second")]).await;
    }
}

/// Cut off after every possible number of writes, and with one of the blobs replaced
/// before it is run again.
#[tokio::test]
async fn an_interrupted_backup_of_long_names_is_finished() {
    let names = [long("a"), long("b")];
    let mut writes = 0;
    loop {
        let dir = tempfile::tempdir().unwrap();
        let live = open(&dir.path().join("live"), LocalEngine::Redb);
        put(&live, &names[0], BODY).await;
        put(&live, &names[1], BODY).await;
        let backup = open(&dir.path().join("backup"), LocalEngine::Files);
        let dying: Arc<dyn Backend> = Arc::new(Dying {
            inner: backup.clone(),
            writes_left: AtomicUsize::new(writes),
        });
        if back_up(&live, &dying).await.is_ok() {
            break;
        }
        put(&live, &names[0], b"newer").await;

        back_up(&live, &backup).await.unwrap();

        let dest = open(&dir.path().join("dest"), LocalEngine::Redb);
        restore(&backup, &dest, RestoreOptions::default()).await.unwrap();
        assert_holds(&dest, &[(&names[0], b"newer"), (&names[1], BODY)]).await;
        writes += 1;
    }
    assert!(writes > 10, "four parts and a manifest each at least, not {writes}");
}

#[tokio::test]
async fn an_interrupted_backup_holding_a_deleted_long_name_is_not_finished() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Redb);
    put(&live, &long("a"), BODY).await;
    put(&live, "short", BODY).await;
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();
    backup
        .delete(&format!("{BACKUP}.manifest.json"))
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    let deleted = PAGES.delete(live.as_ref(), &cipher(), &long("a")).await.unwrap();
    assert!(deleted.is_complete(), "{deleted:?}");

    let error = back_up(&live, &backup).await.unwrap_err();

    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
}

#[tokio::test]
async fn an_interrupted_restore_of_long_names_is_finished() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Redb);
    let names = [long("a"), long("b")];
    let blobs = [(names[0].as_str(), BODY), (names[1].as_str(), BODY), ("short", BODY)];
    for (name, body) in blobs {
        put(&live, name, body).await;
    }
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();

    let mut writes = 0;
    loop {
        let dest = open(&dir.path().join(format!("dest-{writes}")), LocalEngine::Redb);
        let dying: Arc<dyn Backend> = Arc::new(Dying {
            inner: dest.clone(),
            writes_left: AtomicUsize::new(writes),
        });
        let finished = restore(&backup, &dying, RestoreOptions::default()).await.is_ok();
        restore(&backup, &dest, RestoreOptions::default()).await.unwrap();
        assert_holds(&dest, &blobs).await;
        if finished {
            break;
        }
        writes += 1;
    }
    assert_eq!(writes, 21, "four parts, a manifest and two of the mark each");
}

#[tokio::test]
async fn a_restore_refuses_a_long_name_with_other_contents() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Redb);
    let name = &long("a");
    put(&live, name, BODY).await;
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();
    put(&live, name, b"several pants").await;

    let error = restore(&backup, &live, RestoreOptions::default()).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
    assert_holds(&live, &[(name, b"several pants")]).await;

    let overwrite = RestoreOptions::default().on_existing(OnExisting::Overwrite);
    restore(&backup, &live, overwrite).await.unwrap();
    assert_holds(&live, &[(name, BODY)]).await;
}

/// Object by object, to where the usual keys would fit too.
async fn moved(backup: &Arc<dyn Backend>, root: &Path) -> Arc<dyn Backend> {
    let moved = open(&root.join("moved"), LocalEngine::Redb);
    for key in list_all_keys(backup.as_ref(), "").await.unwrap() {
        let (body, _) = backup.get(&key).await.unwrap();
        assert_eq!(moved.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
    }
    moved
}

#[tokio::test]
async fn a_backup_with_long_blob_names_can_be_moved_to_another_store() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Redb);
    let name = &long("a");
    put(&live, name, BODY).await;
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();
    let moved = moved(&backup, dir.path()).await;

    let report = compat::check(moved.as_ref(), Some(&cipher()), &compat::CheckOptions::default()).await;

    assert!(report.as_ref().unwrap().is_clean(), "{report:?}");
    let dest = open(&dir.path().join("dest"), LocalEngine::Redb);
    restore(&moved, &dest, RestoreOptions::default()).await.unwrap();
    assert_holds(&dest, &[(name, BODY)]).await;
}

/// Refused with nothing written, not even the blobs that are whole.
async fn assert_refused(backup: &Arc<dyn Backend>, root: &Path, kind: ErrorKind, case: &str) {
    for on_existing in [OnExisting::Refuse, OnExisting::Overwrite] {
        let dest = open(&root.join(format!("dest-{case}-{on_existing:?}")), LocalEngine::Redb);
        let options = RestoreOptions::default().on_existing(on_existing);
        let error = restore(backup, &dest, options).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), kind, "{case}: {error:#}");
        let written = list_all_keys(dest.as_ref(), "").await.unwrap();
        assert_eq!(written, Vec::<String>::new(), "{case}");
    }
}

async fn replace(backend: &Arc<dyn Backend>, key: &str, record: &Value) {
    let (_, etag) = backend.get(key).await.unwrap();
    let put = put_json(backend.as_ref(), key, record, etag.as_deref(), &cipher()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

async fn damage(backend: &Arc<dyn Backend>, key: &str) {
    let (_, etag) = backend.get(key).await.unwrap();
    let put = backend.put_cas(key, b"damaged".to_vec(), etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

crate::not_over_ballots! {
    "the name is too long for a file of the files engine, not for S3, so nothing is kept under its hash",
#[tokio::test]
async fn a_long_blob_name_of_a_backup_that_is_not_whole_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Redb);
    let name = long("z");
    put(&live, &name, BODY).await;
    // Written before the other one by a restore that doesn't look first.
    put(&live, "short", BODY).await;
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();
    let key = unnamed_keys(&backup).await.remove(0);
    let (whole, _) = get_json::<Value>(backup.as_ref(), &key, &cipher()).await.unwrap();
    assert_eq!(whole["name"], json!(name));

    for (field, wrong, kind) in [
        ("name", json!("short"), ErrorKind::Corrupt),
        ("name", json!(long("y")), ErrorKind::Corrupt),
        ("name", json!("../../evil"), ErrorKind::Corrupt),
        ("name", json!(""), ErrorKind::Corrupt),
        ("name", json!(null), ErrorKind::Corrupt),
        ("parts", json!(3), ErrorKind::Corrupt),
        ("parts", json!(u32::MAX), ErrorKind::Corrupt),
        ("total_len", json!(u64::MAX), ErrorKind::Corrupt),
        ("generation", json!("0000000000000-0"), ErrorKind::Corrupt),
        ("generation", json!(null), ErrorKind::Corrupt),
        ("format", json!(99), ErrorKind::Config),
    ] {
        let mut record = whole.clone();
        record[field] = wrong;
        replace(&backup, &key, &record).await;
        let case = format!("{field}-{}", record[field].to_string().replace(['/', '"'], "_"));
        assert_refused(&backup, dir.path(), kind, &case[..case.len().min(60)]).await;
    }
    let mut unnamed = whole.clone();
    unnamed.as_object_mut().unwrap().remove("name");
    replace(&backup, &key, &unnamed).await;
    assert_refused(&backup, dir.path(), ErrorKind::Corrupt, "no-name").await;
    replace(&backup, &key, &whole).await;

    let parts = list_all_keys(backup.as_ref(), &format!("{BACKUP}/.by-hash/"))
        .await
        .unwrap();
    let part = parts.iter().rfind(|part| **part != key).unwrap();
    damage(&backup, part).await;
    assert_refused(&backup, dir.path(), ErrorKind::Corrupt, "damaged-part").await;
    backup.delete(part).await.unwrap().ensure_complete().unwrap();
    assert_refused(&backup, dir.path(), ErrorKind::Corrupt, "missing-part").await;
    damage(&backup, &key).await;
    assert_refused(&backup, dir.path(), ErrorKind::Corrupt, "damaged").await;
    backup.delete(&key).await.unwrap().ensure_complete().unwrap();
    assert_refused(&backup, dir.path(), ErrorKind::Corrupt, "missing").await;
}
}

crate::not_over_ballots! {
    "the name is too long for a file of the files engine, not for S3, so nothing is kept under its hash",
/// One would replace the other, and nothing tells which one was backed up.
#[tokio::test]
async fn a_backup_with_two_blobs_of_a_long_name_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Redb);
    let name = &long("a");
    put(&live, name, BODY).await;
    put(&live, "short", BODY).await;
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();
    let moved = moved(&backup, dir.path()).await;
    // With the count of the manifest still right.
    moved
        .delete(&format!("{BACKUP}/short.json"))
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    let view = Blob::new(BACKUP);
    let put = view.put(moved.as_ref(), &cipher(), name, b"other", None).await;
    assert_eq!(put.unwrap(), Cas::Ok);

    assert_refused(&moved, dir.path(), ErrorKind::Corrupt, "two").await;
}
}

/// Whatever is next to them and isn't a blob of the backup, with the count still right.
#[tokio::test]
async fn a_backup_with_a_key_that_is_no_blob_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let live = open(&dir.path().join("live"), LocalEngine::Redb);
    put(&live, "a", BODY).await;
    put(&live, "b", BODY).await;
    let backup = open(&dir.path().join("backup"), LocalEngine::Files);
    back_up(&live, &backup).await.unwrap();
    backup
        .delete(&format!("{BACKUP}/b.json"))
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    replace(&backup, &format!("{BACKUP}/.by-hash/evil.json"), &json!({"name": "b"})).await;

    assert_refused(&backup, dir.path(), ErrorKind::Corrupt, "stray").await;
}
