//! What the ops of `Collection::put_op` leave in the history of the entries they write.

#![allow(deprecated)] // the `files` engine has key rules of its own

#[path = "storage_faults/faulty.rs"]
#[allow(dead_code)]
mod faulty;

use anyhow::Result;
use faulty::{Fault, Faulty, Op};
use s3db::snapshot::ReadSnapshot;
use s3db::{
    Backend, Cas, Cipher, Collection, Entity, ErrorKind, LocalBackend, LocalEngine, LocalParams, SecondaryIndex,
    Segment, UpdateOp, UpdateRecoveryReport, UpdateReport, UpdateState, list_all_keys, put_json, recover_stale_updates,
    run_update,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

static NOTES: Collection = Collection::new("notes");
/// The same one, for who keeps no history.
static PLAIN: Collection = Collection::new("notes").without_history();
const A: &str = "notes/a.json";
const B: &str = "notes/b.json";
const RECORDS: &str = ".conf/txn-update/";

struct Bucket {
    _dir: tempfile::TempDir,
    backend: Arc<Faulty>,
    cipher: Arc<Cipher>,
}

impl Bucket {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        Bucket {
            _dir: dir,
            backend,
            cipher,
        }
    }

    async fn put(&self, name: &str, value: u32) -> String {
        put(&*self.backend, &self.cipher, &NOTES, name, value).await
    }

    async fn get(&self, name: &str) -> Option<u32> {
        NOTES.get(&*self.backend, &self.cipher, name).await.unwrap().0
    }

    async fn version(&self, name: &str, etag: &str) -> Option<u32> {
        version(&*self.backend, &self.cipher, &NOTES, name, etag).await
    }

    async fn snapshot(&self) -> ReadSnapshot {
        snapshot(&*self.backend, &self.cipher).await
    }

    async fn seen(&self, snapshot: &ReadSnapshot, name: &str) -> Option<u32> {
        let seen = snapshot.get(&*self.backend, &self.cipher, &NOTES, name).await;
        seen.unwrap()
    }

    async fn list(&self, prefix: &str) -> Vec<String> {
        list_all_keys(&*self.backend, prefix).await.unwrap()
    }

    async fn run(&self, ops: Vec<UpdateOp>) -> Result<UpdateReport> {
        run_update(&*self.backend, &self.cipher, ops).await
    }

    async fn recover(&self) -> Result<UpdateRecoveryReport> {
        pause().await;
        recover_stale_updates(&*self.backend, &self.cipher, Duration::ZERO).await
    }
}

/// Times are in milliseconds.
async fn pause() {
    tokio::time::sleep(Duration::from_millis(5)).await;
}

async fn snapshot(backend: &dyn Backend, cipher: &Cipher) -> ReadSnapshot {
    pause().await;
    let opened = ReadSnapshot::open(backend, cipher, Duration::from_secs(600)).await;
    pause().await;
    opened.unwrap()
}

async fn put(backend: &dyn Backend, cipher: &Cipher, collection: &Collection, name: &str, value: u32) -> String {
    let (_, etag) = collection.get::<u32>(backend, cipher, name).await.unwrap();
    let put = collection.put(backend, cipher, name, &value, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    collection.get::<u32>(backend, cipher, name).await.unwrap().1.unwrap()
}

async fn version(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    etag: &str,
) -> Option<u32> {
    collection.get_version(backend, cipher, name, etag).await.unwrap()
}

#[tokio::test]
async fn it_keeps_the_history_that_a_put_does() {
    let hashed = Collection::new("hashed").with_hash_prefix(64);
    let nested = Collection::new_with_suffix("nested", "/.conf/config.json");
    let dir = tempfile::tempdir().unwrap();
    let local = |name: &str, engine| {
        let root = dir.path().join(name).to_string_lossy().into_owned();
        LocalBackend::new(&LocalParams::new(root, engine))
    };
    let b = Bucket::new();
    // Without a native transaction, with the file system's rules, and with a native one.
    let files = local("files", LocalEngine::Files);
    let redb = local("redb", LocalEngine::Redb);
    let backends: [&dyn Backend; 3] = [&*b.backend, &files, &redb];
    // One whose records are looked for at a key with the hash of the name too.
    let long = "n".repeat(200);
    for backend in backends {
        for (collection, name) in [(&NOTES, "a"), (&NOTES, long.as_str()), (&hashed, "a"), (&nested, "x/a")] {
            let etag = put(backend, &b.cipher, collection, name, 1).await;
            let new = &format!("new-{}", &name[..1]);
            let before = snapshot(backend, &b.cipher).await;

            let ops = vec![
                collection.put_op(name, &2u32, Some(&etag)).unwrap(),
                collection.put_op(new, &3u32, None).unwrap(),
            ];
            let report = run_update(backend, &b.cipher, ops).await.unwrap();

            assert_eq!(report.state, UpdateState::Applied);
            assert!(report.overwrote_unlocked.is_empty() && report.kept_copies.is_empty());
            let stored = collection.get::<u32>(backend, &b.cipher, name).await.unwrap().0;
            assert_eq!(stored, Some(2));
            assert_eq!(version(backend, &b.cipher, collection, name, &etag).await, Some(1));
            let seen = before.get::<u32>(backend, &b.cipher, collection, name).await.unwrap();
            assert_eq!(seen, Some(1), "{backend:?} {name}");
            let seen = before.get::<u32>(backend, &b.cipher, collection, new).await.unwrap();
            assert_eq!(seen, None, "it wasn't there yet: {backend:?}");
            let created = collection.created_at(backend, &b.cipher, new).await.unwrap();
            assert!(created.is_some());
            assert!(list_all_keys(backend, RECORDS).await.unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn without_history_it_leaves_nothing_but_the_values() {
    let b = Bucket::new();
    let created = b.run(vec![PLAIN.put_op("a", &1u32, None).unwrap()]).await.unwrap();
    assert!(created.is_committed());
    let etag = b.backend.get(A).await.unwrap().1;

    let ops = vec![PLAIN.put_op("a", &2u32, etag.as_deref()).unwrap()];
    assert!(b.run(ops).await.unwrap().is_committed());

    assert_eq!(b.get("a").await, Some(2));
    assert_eq!(b.list("").await, [A]);
}

#[tokio::test]
async fn nothing_is_written_if_the_old_value_cannot_be_archived() {
    let b = Bucket::new();
    let etags = [b.put("a", 1).await, b.put("b", 1).await];
    b.backend.next(Op::Put, "notes/.history/b/*", Fault::Fail);
    let ops = || {
        vec![
            NOTES.put_op("a", &2u32, Some(&etags[0])).unwrap(),
            NOTES.put_op("b", &2u32, Some(&etags[1])).unwrap(),
        ]
    };

    b.run(ops()).await.unwrap_err();

    assert_eq!((b.get("a").await, b.get("b").await), (Some(1), Some(1)));
    assert!(b.list(RECORDS).await.is_empty(), "nobody else has to wait for a sweep");
    assert!(b.run(ops()).await.unwrap().is_committed());
}

#[tokio::test]
async fn nor_if_it_does_not_open() {
    let b = Bucket::new();
    assert_eq!(
        b.backend.put_cas(A, b"not sealed".to_vec(), None).await.unwrap(),
        Cas::Ok
    );
    let etag = b.backend.get(A).await.unwrap().1;

    let refused = b.run(vec![NOTES.put_op("a", &2u32, etag.as_deref()).unwrap()]).await;

    assert_eq!(ErrorKind::of(&refused.unwrap_err()), ErrorKind::Corrupt);
    assert_eq!(b.list("").await, [A]);
}

#[tokio::test]
async fn an_entry_that_moved_on_is_not_written() {
    let b = Bucket::new();
    let etag = b.put("a", 1).await;
    b.put("a", 5).await;

    for expected in [Some(etag.as_str()), None] {
        let report = b.run(vec![NOTES.put_op("a", &2u32, expected).unwrap()]).await;
        assert_eq!(report.unwrap(), UpdateReport::default());
    }

    assert_eq!(b.get("a").await, Some(5));
    assert!(b.list(RECORDS).await.is_empty());
}

/// The recovery only has the record.
#[tokio::test]
async fn what_a_recovery_writes_is_in_the_history_too() {
    let b = Bucket::new();
    let etag = b.put("a", 1).await;
    b.backend.next(Op::Put, A, Fault::Fail);
    let ops = vec![
        NOTES.put_op("a", &2u32, Some(&etag)).unwrap(),
        NOTES.put_op("b", &2u32, None).unwrap(),
    ];
    assert_eq!(b.run(ops).await.unwrap().state, UpdateState::Unfinished);
    // Opened after the value was archived, which is still the one there.
    let meanwhile = b.snapshot().await;
    assert_eq!(b.seen(&meanwhile, "a").await, Some(1));

    assert_eq!(b.recover().await.unwrap().recovered, 1);

    assert_eq!((b.get("a").await, b.get("b").await), (Some(2), Some(2)));
    assert_eq!(b.version("a", &etag).await, Some(1));
    assert_eq!(b.seen(&meanwhile, "a").await, Some(1));
    assert_eq!(b.seen(&meanwhile, "b").await, None);
    assert!(b.list(RECORDS).await.is_empty());
}

/// It died between the write and the rest.
#[tokio::test]
async fn an_entry_found_created_by_the_recovery_has_its_time() {
    let b = Bucket::new();
    b.backend.next(Op::Put, A, Fault::LandThenFail);
    let report = b.run(vec![NOTES.put_op("a", &2u32, None).unwrap()]).await.unwrap();
    assert_eq!(report.state, UpdateState::Unfinished);
    assert_eq!(b.get("a").await, Some(2));

    b.recover().await.unwrap();

    let created = NOTES.created_at(&*b.backend, &b.cipher, "a").await.unwrap();
    assert!(created.is_some());
}

/// A snapshot would miss the old value otherwise.
#[tokio::test]
async fn a_recovery_waits_until_it_can_archive() {
    let b = Bucket::new();
    let etag = b.put("a", 1).await;
    b.backend.next(Op::Put, A, Fault::Fail);
    let ops = vec![NOTES.put_op("a", &2u32, Some(&etag)).unwrap()];
    assert_eq!(b.run(ops).await.unwrap().state, UpdateState::Unfinished);
    b.backend.next(Op::Put, "notes/.history/a/*", Fault::Fail);

    b.recover().await.unwrap_err();
    assert_eq!(b.get("a").await, Some(1));
    assert_eq!(b.recover().await.unwrap().recovered, 1);

    assert_eq!(b.get("a").await, Some(2));
}

#[tokio::test]
async fn a_plain_write_that_it_overwrites_is_archived_besides_its_copy() {
    let b = Bucket::new();
    let etag = b.put("a", 1).await;
    let (backend, cipher) = (b.backend.sibling(), b.cipher.clone());
    let another = Fault::After(Box::pin(async move {
        put(&*backend, &cipher, &NOTES, "a", 99).await;
    }));
    b.backend.next(Op::Put, A, another);

    let report = b
        .run(vec![NOTES.put_op("a", &2u32, Some(&etag)).unwrap()])
        .await
        .unwrap();

    assert_eq!((report.overwrote_unlocked.len(), report.kept_copies.len()), (1, 1));
    let mut archived = Vec::new();
    for version in NOTES.list_versions(&*b.backend, "a").await.unwrap() {
        archived.extend(b.version("a", &version).await);
    }
    archived.sort_unstable();
    assert_eq!(archived, [1, 99]);
}

/// `key` is public.
#[tokio::test]
async fn an_op_moved_to_the_key_of_another_entry_is_refused() {
    let b = Bucket::new();
    let etag = b.put("b", 1).await;
    let before = b.list("").await;
    for collection in [&NOTES, &PLAIN] {
        let mut op = collection.put_op("a", &2u32, Some(&etag)).unwrap();
        op.key = B.to_string();

        let refused = b.run(vec![op]).await.unwrap_err();

        assert_eq!(ErrorKind::of(&refused), ErrorKind::InvalidInput);
        assert_eq!(b.get("b").await, Some(1));
        assert_eq!(b.list("").await, before);
    }
}

/// Nothing tells that this one is of an entry, and it isn't of the one that the op was made for.
#[tokio::test]
async fn one_moved_to_any_other_key_touches_no_history() {
    let b = Bucket::new();
    let etag = put(&*b.backend, &b.cipher, &PLAIN, "b", 1).await;
    let mut op = NOTES.put_op("a", &2u32, Some(&etag)).unwrap();
    op.key = B.to_string();

    assert!(b.run(vec![op]).await.unwrap().is_committed());

    assert_eq!(b.get("b").await, Some(2));
    assert_eq!(b.list("").await, [B]);
}

/// As somebody could store it in a bucket without encryption, or the names that a later release may write.
#[tokio::test]
async fn a_record_with_the_entry_of_another_key_touches_no_history() {
    let b = Bucket::new();
    let etag = b.put("a", 1).await;
    let before = b.list("notes/.").await;
    let entry = serde_json::json!({ "prefix": "notes", "name": "../b", "suffix": ".json" });
    let record = serde_json::json!({
        "txn_id": "forged",
        "status": "Committed",
        "started_at_ms": 1,
        "ops": [{ "key": A, "value": 2, "expected_etag": etag, "entry": entry }],
    });
    let lock = serde_json::json!({ "txn_id": "forged", "acquired_at_ms": 1 });
    // The base64 of `notes/a.json`.
    let lock_key = ".conf/txn-update/.locks/bm90ZXMvYS5qc29u.json";
    for (key, value) in [(".conf/txn-update/forged.json", record), (lock_key, lock)] {
        let stored = put_json(&*b.backend, key, &value, None, &b.cipher).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
    }

    assert_eq!(b.recover().await.unwrap().recovered, 1);

    assert_eq!(b.get("a").await, Some(2));
    assert_eq!(b.list("notes/.").await, before);
}

#[test]
fn an_invalid_name_and_one_too_long_to_create_are_refused() {
    let long = "n".repeat(513);
    for (name, etag) in [("../a", None), ("", Some("1")), (long.as_str(), None)] {
        let refused = NOTES.put_op(name, &1u32, etag).unwrap_err();
        assert_eq!(ErrorKind::of(&refused), ErrorKind::InvalidInput);
    }
    assert!(NOTES.put_op(&long, &1u32, Some("1")).is_ok(), "one may be stored");
}

#[derive(Default, Serialize, Deserialize, Entity)]
#[entity(collection = "users")]
struct User {
    #[entity(key)]
    name: String,
    email: String,
}

#[tokio::test]
async fn an_entity_goes_with_its_index_in_one_batch() {
    let b = Bucket::new();
    let by_email = SecondaryIndex::new("users", "email", Segment::Base64);
    let mut user = User {
        name: "ana".into(),
        email: "ana@x".into(),
    };
    assert_eq!(user.put(&*b.backend, &b.cipher, None).await.unwrap(), Cas::Ok);
    let etag = User::get(&*b.backend, &b.cipher, "ana").await.unwrap().1.unwrap();
    user.email = "ana@y".into();

    let ops = vec![
        user.put_op(Some(&etag)).unwrap(),
        by_email.put_op("ana@y", &"ana", None).unwrap(),
    ];
    assert!(b.run(ops).await.unwrap().is_committed());

    let old: Option<User> = User::COLLECTION
        .get_version(&*b.backend, &b.cipher, "ana", &etag)
        .await
        .unwrap();
    assert_eq!(old.unwrap().email, "ana@x");
    let found = by_email.resolve::<String>(&*b.backend, &b.cipher, "ana@y").await;
    assert_eq!(found.unwrap().0.as_deref(), Some("ana"));
}
