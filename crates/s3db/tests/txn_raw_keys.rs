//! `UpdateOp::update` on the key of an entry, which would keep no history of what it replaces.

#![allow(deprecated)] // the `files` engine has key rules of its own

#[path = "storage_faults/faulty.rs"]
#[allow(dead_code)]
mod faulty;

use anyhow::Result;
use faulty::{Fault, Faulty, Op};
use s3db::{
    Backend, Cas, Cipher, Collection, DeleteOutcome, ErrorKind, LocalBackend, LocalEngine, LocalParams, SecondaryIndex,
    Segment, Singleton, UpdateOp, get_json, list_all_keys, put_json, run_update,
};
use std::sync::Arc;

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

/// An entry with an unusual layout can't be told from what the application has next to it.
#[tokio::test]
async fn nor_are_entries_that_nothing_tells_as_such() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = &*backend;
    for collection in [
        Collection::new("hashed").with_hash_prefix(16),
        Collection::new_with_suffix("nested", "/.conf/config.json"),
        Collection::new("plain").without_history(),
    ] {
        let (key, etag) = create(backend, &cipher, &collection, "a").await;
        assert!(update(backend, &cipher, &key, &etag).await.unwrap(), "{key}");
    }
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
