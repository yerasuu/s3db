//! `UpdateOp::update` on the key of an entry, which would keep no history of what it replaces.

#![allow(deprecated)] // the `files` engine has key rules of its own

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

#[path = "storage_faults/faulty.rs"]
#[allow(dead_code)]
mod faulty;

use anyhow::Result;
use faulty::{Fault, Faulty, Op};
use s3db::backup::{BackupOptions, Destination, RestoreOptions, Source, backup_collection, restore_collection};
use s3db::compat::{ApplyOptions, Step, StepOutcome, apply};
use s3db::{
    Backend, BatchOutcome, Cas, Cipher, Collection, DeleteOutcome, ErrorKind, LocalBackend, LocalEngine, LocalParams,
    PointerPut, RowPut, SecondaryIndex, Segment, Singleton, UpdateOp, get_json, list_all_keys, put_json,
    put_with_index, recover_stale_updates, run_update,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

static NOTES: Collection = Collection::new("notes");
const SETTINGS: Singleton = Singleton::new("notes/settings.json");

/// Stores 1 as `name` and returns its key and its etag.
async fn create(backend: &dyn Backend, cipher: &Cipher, collection: &Collection, name: &str) -> (String, String) {
    let created = collection.put(backend, cipher, name, &1u32, None).await;
    assert_eq!(created.unwrap(), Cas::Ok);
    let key = collection.key(name).unwrap();
    let etag = backend.get(&key).await.unwrap().1.unwrap();
    (key, etag)
}

async fn put_raw(backend: &dyn Backend, cipher: &Cipher, key: &str) -> String {
    assert_eq!(put_json(backend, key, &1u32, None, cipher).await.unwrap(), Cas::Ok);
    backend.get(key).await.unwrap().1.unwrap()
}

async fn update(backend: &dyn Backend, cipher: &Cipher, key: &str, etag: &str) -> Result<bool> {
    let op = UpdateOp::update(key.to_string(), &2u32, etag).unwrap();
    Ok(run_update(backend, cipher, vec![op]).await?.is_committed())
}

async fn value(backend: &dyn Backend, cipher: &Cipher, key: &str) -> u32 {
    get_json(backend, key, cipher).await.unwrap().0
}

#[tokio::test]
async fn it_is_refused_with_nothing_written() {
    let dir = tempfile::tempdir().unwrap();
    let local = |name: &str, engine| {
        let root = dir.path().join(name).to_string_lossy().into_owned();
        LocalBackend::new(&LocalParams::new(root, engine))
    };
    // Without a native transaction, with the file system's rules, and with a native one.
    let (faulty, cipher) = Faulty::new(&dir.path().join("faulty"));
    let files = local("files", LocalEngine::Files);
    let redb = local("redb", LocalEngine::Redb);
    let backends: [&dyn Backend; 3] = [&*faulty, &files, &redb];
    let scoped = Collection::new_owned("repos/one/issues".to_string());
    let bookkeeping = Collection::new(".conf/jobs");
    // One whose records are looked for at a key with the hash of the name too.
    let long = "n".repeat(200);
    for backend in backends {
        for (collection, name) in [
            (&NOTES, "a"),
            (&NOTES, "2026/a"),
            (&NOTES, long.as_str()),
            (&scoped, "a"),
            (&bookkeeping, "a"),
        ] {
            let (key, etag) = create(backend, &cipher, collection, name).await;
            let before = list_all_keys(backend, "").await.unwrap();
            let ops = vec![
                UpdateOp::create("another.json".to_string(), &2u32).unwrap(),
                UpdateOp::update(key.clone(), &2u32, &etag).unwrap(),
            ];

            let refused = run_update(backend, &cipher, ops).await.unwrap_err();

            assert_eq!(ErrorKind::of(&refused), ErrorKind::InvalidInput, "{refused:#}");
            assert!(refused.to_string().contains("Collection::put_op"), "{refused:#}");
            assert_eq!(list_all_keys(backend, "").await.unwrap(), before);
            assert_eq!(value(backend, &cipher, &key).await, 1);
            // What the message says to do.
            let op = collection.put_op(name, &2u32, Some(&etag)).unwrap();
            assert!(run_update(backend, &cipher, vec![op]).await.unwrap().is_committed());
        }
    }
}

/// Next to an entry with a record, and with a name that has part of its name or all of it.
#[tokio::test]
async fn other_keys_below_the_prefix_of_a_collection_are_not() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = &*backend;
    create(backend, &cipher, &NOTES, "a").await;
    for key in [
        SETTINGS.key,
        "notes/a.yaml",
        "notes/a",
        "notes/a.meta.json",
        "notes/a/b.json",
        "notes/2026/a.json",
        "notes/a/.conf/config.json",
        "a.json",
        "/a.json",
        "other/notes/a.json",
    ] {
        let etag = put_raw(backend, &cipher, key).await;
        assert!(update(backend, &cipher, key, &etag).await.unwrap(), "{key}");
        assert_eq!(value(backend, &cipher, key).await, 2, "{key}");
    }
}

/// Those with a layout of which the key says little.
fn unusual() -> [Collection; 5] {
    [
        Collection::new("hashed").with_hash_prefix(16),
        Collection::new_with_suffix("repos", "/.conf/config.json"),
        Collection::new_with_suffix("yaml", ".yaml"),
        Collection::new_with_suffix("bare", ""),
        // With more than four digits.
        Collection::new_with_suffix("both/of/them", "/config.yaml").with_hash_prefix(u32::MAX),
    ]
}

async fn refuses(backend: &dyn Backend, cipher: &Cipher, collection: &Collection, name: &str) -> bool {
    let key = collection.key(name).unwrap();
    let etag = backend.get(&key).await.unwrap().1.unwrap();
    match update(backend, cipher, &key, &etag).await {
        Ok(is_committed) => {
            assert!(is_committed, "{key}");
            false
        }
        Err(error) => {
            assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
            assert_eq!(value(backend, cipher, &key).await, 1);
            true
        }
    }
}

#[tokio::test]
async fn an_entry_with_any_layout_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher) = Faulty::new(&dir.path().join("faulty"));
    let files = dir.path().join("files").to_string_lossy().into_owned();
    let files = LocalBackend::new(&LocalParams::new(files, LocalEngine::Files));
    // Its record is at a key with the hash of the name in the `files` engine.
    let long = format!("team/{}", "n".repeat(242));
    let backends: [&dyn Backend; 2] = [&*faulty, &files];
    for backend in backends {
        for collection in unusual() {
            create(backend, &cipher, &collection, "team/v1.2").await;
            assert!(
                refuses(backend, &cipher, &collection, "team/v1.2").await,
                "{collection:?}"
            );
        }
        let repos = Collection::new_with_suffix("repos", "/.conf/config.json");
        create(backend, &cipher, &repos, &long).await;
        assert!(refuses(backend, &cipher, &repos, &long).await);
    }
}

crate::not_over_ballots! {
    "S3 has no native transaction",
/// However it came to be there.
#[tokio::test]
async fn so_is_one_that_a_put_did_not_create() {
    let dir = tempfile::tempdir().unwrap();
    let native = LocalBackend::new(&LocalParams::new(
        dir.path().join("native").to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ));
    let (backend, cipher) = Faulty::new(&dir.path().join("faulty"));
    let by_title = SecondaryIndex::new("title.index", "title", Segment::Raw);
    for collection in unusual() {
        let create = || vec![collection.put_op("op", &1u32, None).unwrap()];
        for store in [&native as &dyn Backend, &*backend] {
            assert!(run_update(store, &cipher, create()).await.unwrap().is_committed());
            assert!(refuses(store, &cipher, &collection, "op").await, "{collection:?}");
        }

        let row = RowPut::new(&collection, "indexed", &1u32, None);
        let title = format!("of {}", collection.prefix).replace('/', " ");
        let pointer = PointerPut::new(&by_title, &title, &1u32, None);
        let put = put_with_index(&native, &cipher, row, pointer).await.unwrap();
        assert_eq!(put, BatchOutcome::Applied);
        assert!(refuses(&native, &cipher, &collection, "indexed").await);

        let key = collection.key("recovered").unwrap();
        backend.next(Op::Put, &key, Fault::Fail);
        let ops = vec![collection.put_op("recovered", &1u32, None).unwrap()];
        assert!(run_update(&*backend, &cipher, ops).await.unwrap().is_committed());
        let recovered = recover_stale_updates(&*backend, &cipher, Duration::ZERO).await;
        assert_eq!(recovered.unwrap().recovered, 1);
        assert!(refuses(&*backend, &cipher, &collection, "recovered").await);
    }
}
}

/// `<prefix>/x.json` next to the entry `x` that a collection has elsewhere.
#[tokio::test]
async fn the_usual_key_of_an_entry_that_is_elsewhere_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = &*backend;
    for collection in unusual() {
        create(backend, &cipher, &collection, "a").await;
        for end in [".json", ".cfg", "/other.json"] {
            // Nor is another end.
            let key = format!("{}/a{end}", collection.prefix);
            let etag = put_raw(backend, &cipher, &key).await;
            assert!(update(backend, &cipher, &key, &etag).await.unwrap(), "{key}");
        }
    }
}

/// They have one record between them.
#[tokio::test]
async fn entries_of_one_name_in_two_layouts_are_both_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = &*backend;
    let nested = Collection::new_with_suffix("notes", "/.conf/config.json");
    for (name, order) in [("a", [&NOTES, &nested]), ("b", [&nested, &NOTES])] {
        for collection in order {
            create(backend, &cipher, collection, name).await;
        }
        for collection in order {
            assert!(refuses(backend, &cipher, collection, name).await, "{collection:?}");
        }
        let created = NOTES.created_at(backend, &cipher, name).await.unwrap();
        assert!(created.is_some());
    }
}

/// As a release before 0.9 leaves it.
async fn store_old_record(backend: &dyn Backend, cipher: &Cipher, prefix: &str, name: &str) {
    let key = format!("{prefix}/.created/{name}.json");
    let (_, etag) = backend.get(&key).await.unwrap();
    let record = serde_json::json!({ "created_at_ms": 1 });
    let stored = put_json(backend, &key, &record, etag.as_deref(), cipher).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn an_older_record_is_taken_to_be_of_the_usual_key() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = &*backend;
    create(backend, &cipher, &NOTES, "a").await;
    store_old_record(backend, &cipher, "notes", "a").await;
    assert!(refuses(backend, &cipher, &NOTES, "a").await);

    for collection in unusual() {
        create(backend, &cipher, &collection, "a").await;
        store_old_record(backend, &cipher, &collection.prefix, "a").await;
        let beside = format!("{}/a.json", collection.prefix);
        let etag = put_raw(backend, &cipher, &beside).await;
        update(backend, &cipher, &beside, &etag).await.unwrap_err();
        assert!(!refuses(backend, &cipher, &collection, "a").await);

        // Creating it again is when its key is learnt, and the times it had stay.
        collection.delete(backend, &cipher, "a").await.unwrap();
        create(backend, &cipher, &collection, "a").await;
        assert!(refuses(backend, &cipher, &collection, "a").await);
        assert_eq!(collection.created_at(backend, &cipher, "a").await.unwrap(), Some(1));
        store_old_record(backend, &cipher, &collection.prefix, "a").await;
        collection.delete(backend, &cipher, "a").await.unwrap();
        collection.restore::<u32>(backend, &cipher, "a").await.unwrap();
        assert!(refuses(backend, &cipher, &collection, "a").await);
    }
}

#[tokio::test]
async fn a_record_that_cannot_be_read_is_too() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = &*backend;
    let yaml = Collection::new_with_suffix("yaml", ".yaml");
    for collection in [&NOTES, &yaml] {
        create(backend, &cipher, collection, "a").await;
        let key = format!("{}/.created/a.json", collection.prefix);
        let etag = backend.get(&key).await.unwrap().1;
        let damaged = backend.put_cas(&key, b"damaged".to_vec(), etag.as_deref()).await;
        assert_eq!(damaged.unwrap(), Cas::Ok);
    }

    assert!(refuses(backend, &cipher, &NOTES, "a").await);
    assert!(!refuses(backend, &cipher, &yaml, "a").await);
}

/// A backup may be of a collection with another layout than the one it is restored to.
#[tokio::test]
async fn a_restored_entry_is_told_by_the_key_it_has_there() {
    let dir = tempfile::tempdir().unwrap();
    let (from, cipher) = Faulty::new(&dir.path().join("from"));
    let backups = Faulty::open(&dir.path().join("backups"));
    let hashed = Collection::new("notes").with_hash_prefix(16);
    for name in ["live", "deleted"] {
        create(&*from, &cipher, &hashed, name).await;
    }
    hashed.delete(&*from, &cipher, "deleted").await.unwrap();
    let kept = || Destination::new(&*backups, &cipher);
    let made = backup_collection(
        Source::new(&*from, &cipher),
        kept(),
        &hashed,
        "one",
        BackupOptions::default(),
    );
    made.await.unwrap();

    let nested = Collection::new_with_suffix("notes", "/.conf/config.json");
    for collection in [&hashed, &nested, &NOTES] {
        let to = Faulty::open(
            &dir.path()
                .join(format!("to{}", collection.key("x").unwrap().replace('/', "-"))),
        );
        let options = RestoreOptions::default();
        let source = Source::new(&*backups, &cipher);
        let restored = restore_collection(source, Destination::new(&*to, &cipher), collection, "one", options);
        restored.await.unwrap();

        assert!(refuses(&*to, &cipher, collection, "live").await, "{collection:?}");
        // What is known of a deleted one is of the key it would have.
        let key = collection.key("deleted").unwrap();
        let etag = put_raw(&*to, &cipher, &key).await;
        update(&*to, &cipher, &key, &etag).await.unwrap_err();
        for other in [&hashed, &nested, &NOTES] {
            let key = other.key("live").unwrap();
            if key != collection.key("live").unwrap() {
                let etag = put_raw(&*to, &cipher, &key).await;
                assert!(update(&*to, &cipher, &key, &etag).await.unwrap(), "{key}");
            }
        }
    }
}

crate::not_over_ballots! {
    "MoveTimes moves what the files engine keeps at a hashed key, and S3 keeps nothing there",
/// One of these two goes to a key with its hash in the `files` engine, which has no room for both.
#[tokio::test]
async fn it_is_still_told_once_its_record_was_moved() {
    let dir = tempfile::tempdir().unwrap();
    let files = dir.path().join("files").to_string_lossy().into_owned();
    let files = LocalBackend::new(&LocalParams::new(files, LocalEngine::Files));
    let (redb, cipher) = Faulty::new(&dir.path().join("redb"));
    let repos = Collection::new_with_suffix("repos", "/.conf/config.json");
    for name in ["a", "a.json/b"] {
        create(&files, &cipher, &repos, name).await;
    }
    for key in list_all_keys(&files, "").await.unwrap() {
        let (body, _) = files.get(&key).await.unwrap();
        assert_eq!(redb.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
    }
    // That store has room for this one at the usual place too, where only an older release would leave it.
    store_old_record(&*redb, &cipher, "repos", "a.json/b").await;

    let options = ApplyOptions::default().with_steps([Step::MoveTimes]);
    let moved = apply(&*redb, &cipher, &options).await.unwrap();

    assert_eq!(moved.outcome(Step::MoveTimes), Some(&StepOutcome::done(1)), "{moved:?}");
    let left = list_all_keys(&*redb, "repos/.created/").await.unwrap();
    assert_eq!(left, ["repos/.created/a.json", "repos/.created/a.json/b.json"]);
    for name in ["a", "a.json/b"] {
        assert!(refuses(&*redb, &cipher, &repos, name).await, "{name}");
    }
}
}

/// Nothing tells these as such.
#[tokio::test]
async fn an_entry_without_a_record_or_with_an_odd_suffix_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = &*backend;
    for collection in [
        Collection::new("plain").without_history(),
        Collection::new_with_suffix("odd", "-v2.json"),
    ] {
        create(backend, &cipher, &collection, "a").await;
        assert!(!refuses(backend, &cipher, &collection, "a").await);
    }
}

#[tokio::test]
async fn a_key_with_many_parts_takes_a_bounded_number_of_reads() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher) = Faulty::new(dir.path());
    let backend = Counting {
        inner: faulty,
        reads: AtomicUsize::new(0),
    };
    let deep = format!("notes{}.json", "/a".repeat(400));
    for (key, most) in [("notes/a.json", 2), ("app/notes/a.json", 5), (deep.as_str(), 400 + 256)] {
        let etag = put_raw(&backend, &cipher, key).await;
        backend.reads.store(0, Ordering::Relaxed);
        assert!(update(&backend, &cipher, key, &etag).await.unwrap());
        assert_eq!(backend.reads.load(Ordering::Relaxed), most, "{key}");
    }

    // The usual layout is looked for whatever the length.
    let long = "a/".repeat(100) + "a";
    create(&backend, &cipher, &NOTES, &long).await;
    assert!(refuses(&backend, &cipher, &NOTES, &long).await);
}

#[tokio::test]
async fn the_ops_of_a_collection_and_of_an_index_are_not() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = &*backend;
    let (_, etag) = create(backend, &cipher, &NOTES, "a").await;
    let plain = NOTES.clone().without_history();
    let by_title = SecondaryIndex::new("notes.index", "title", Segment::Raw);
    let claim = vec![by_title.put_op("first", &1u32, None).unwrap()];
    assert!(run_update(backend, &cipher, claim).await.unwrap().is_committed());
    let entry = by_title.key("first").unwrap();
    let entry_etag = backend.get(&entry).await.unwrap().1.unwrap();

    let ops = vec![
        plain.put_op("a", &2u32, Some(&etag)).unwrap(),
        by_title.put_op("first", &2u32, Some(&entry_etag)).unwrap(),
    ];

    assert!(run_update(backend, &cipher, ops).await.unwrap().is_committed());
    assert_eq!(value(backend, &cipher, &entry).await, 2);
}

#[tokio::test]
async fn nothing_is_written_while_it_cannot_be_told() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let etag = put_raw(&*backend, &cipher, SETTINGS.key).await;
    backend.next(Op::Get, "notes/.created/settings.json", Fault::Fail);

    assert!(update(&*backend, &cipher, SETTINGS.key, &etag).await.is_err());

    assert_eq!(list_all_keys(&*backend, "").await.unwrap(), [SETTINGS.key]);
    assert!(update(&*backend, &cipher, SETTINGS.key, &etag).await.unwrap());
}

/// Counts the records of creation asked for.
#[derive(Debug)]
struct Counting {
    inner: Arc<Faulty>,
    reads: AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for Counting {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        if key.contains("/.created/") {
            self.reads.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

/// The credentials of who has no collection in the bucket: they only reach some keys.
#[derive(Debug)]
struct Restricted(Arc<Faulty>);

#[async_trait::async_trait]
impl Backend for Restricted {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn hides_nested_keys(&self) -> Result<bool> {
        self.0.hides_nested_keys().await
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        if key.contains("/.created/") {
            return Err(s3db::backend::permanent(anyhow::anyhow!("403 forbidden")));
        }
        self.0.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.0.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.0.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.0.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }
}

#[tokio::test]
async fn a_key_is_not_refused_because_its_record_may_not_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let etag = put_raw(&*backend, &cipher, SETTINGS.key).await;

    assert!(
        update(&Restricted(backend), &cipher, SETTINGS.key, &etag)
            .await
            .unwrap()
    );
}
