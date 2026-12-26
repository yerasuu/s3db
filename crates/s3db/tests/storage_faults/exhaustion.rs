//! A call that loses every attempt at a conditional write gives up with a class
//! of its own: the caller has to know that reading again and retrying may work.

use crate::faulty::Faulty;
use anyhow::Result;
use s3db::backup::{BackupOptions, BlobSource, Destination, RestoreOptions, Source, backup_blobs, restore_blobs};
use s3db::bootstrap::{change_passphrase, get_or_create_cipher};
use s3db::key_rotation::{get_or_create_keyring, rotate};
use s3db::migrate::{Rewrite, abandon_migration, migrate_entries};
use s3db::ttl::{clear_expiry, set_expiry};
use s3db::{
    Backend, Blob, Cas, Cipher, Collection, DeleteOutcome, ErrorKind, IndexHasher, MultiIndex, SecondaryIndex, Segment,
    ShardedIndex, Table, TableConfig, Update, WriteCoalescer, WriterAccess,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

/// Which request is answered as lost to another writer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lose {
    Puts,
    Deletes,
}

/// A store where someone else always gets there first, on the keys chosen.
/// Nothing is written by a request answered that way.
#[derive(Debug)]
struct Busy {
    inner: Arc<Faulty>,
    lost: Mutex<Vec<(Lose, &'static str)>>,
}

impl Busy {
    fn lose(&self, what: Lose, key_part: &'static str) {
        self.lost.lock().unwrap().push((what, key_part));
    }

    fn is_lost(&self, what: Lose, key: &str) -> bool {
        let lost = self.lost.lock().unwrap();
        lost.iter().any(|(on, part)| *on == what && key.contains(part))
    }
}

#[async_trait::async_trait]
impl Backend for Busy {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if self.is_lost(Lose::Puts, key) {
            return Ok(Cas::Conflict);
        }
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        if self.is_lost(Lose::Deletes, key) {
            return Ok(Cas::Conflict);
        }
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

fn busy(root: &std::path::Path) -> (Arc<Busy>, Arc<Cipher>) {
    let (inner, cipher) = Faulty::new(root);
    let busy = Busy {
        inner,
        lost: Mutex::default(),
    };
    (Arc::new(busy), cipher)
}

#[track_caller]
fn assert_conflict<T>(outcome: Result<T>) {
    let error = outcome.err().expect("went through although every write was lost");
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
}

const NOTES: Collection = Collection::new("notes");
const FILES: Blob = Blob::new("files");

#[tokio::test]
async fn a_bootstrap_that_loses_every_write_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = busy(dir.path());
    backend.lose(Lose::Puts, ".conf/encryption.json");
    assert_conflict(get_or_create_cipher(backend.as_ref(), "pw").await);
    assert_conflict(get_or_create_keyring(backend.as_ref(), "pw", &HashMap::new()).await);
}

#[tokio::test]
async fn a_passphrase_change_that_loses_every_write_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = busy(dir.path());
    get_or_create_cipher(backend.as_ref(), "pw").await.unwrap();
    backend.lose(Lose::Puts, ".conf/encryption.json");
    assert_conflict(change_passphrase(backend.as_ref(), "pw", "new").await);
}

#[tokio::test]
async fn a_rotation_that_loses_every_write_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = busy(dir.path());
    let mut ring = get_or_create_keyring(backend.as_ref(), "pw", &HashMap::new())
        .await
        .unwrap();
    backend.lose(Lose::Puts, ".conf/encryption.json");
    assert_conflict(rotate(backend.as_ref(), &mut ring, "new").await);
}

#[tokio::test]
async fn a_blob_whose_part_or_manifest_is_taken_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = busy(dir.path());
    assert_eq!(
        FILES.put(backend.as_ref(), &cipher, "a", b"body", None).await.unwrap(),
        Cas::Ok
    );

    backend.lose(Lose::Puts, "files/.parts/");
    assert_conflict(FILES.put(backend.as_ref(), &cipher, "b", b"body", None).await);
    backend.lose(Lose::Deletes, "files/a.json");
    assert_conflict(FILES.delete(backend.as_ref(), &cipher, "a").await);
}

#[tokio::test]
async fn a_blob_backup_or_restore_that_is_overtaken_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (live, cipher) = busy(&dir.path().join("live"));
    let (store, _) = busy(&dir.path().join("store"));
    assert_eq!(
        FILES.put(live.as_ref(), &cipher, "a", b"body", None).await.unwrap(),
        Cas::Ok
    );
    let source: Arc<dyn Backend> = live.clone();
    let stored: Arc<dyn Backend> = store.clone();
    backup_blobs(
        BlobSource::new(&source, &cipher),
        Destination::new(store.as_ref(), &cipher),
        &FILES,
        "good",
    )
    .await
    .unwrap();

    store.lose(Lose::Puts, "/a.json");
    let backup = backup_blobs(
        BlobSource::new(&source, &cipher),
        Destination::new(store.as_ref(), &cipher),
        &FILES,
        "bad",
    )
    .await;
    assert_conflict(backup);

    let (fresh, _) = busy(&dir.path().join("fresh"));
    fresh.lose(Lose::Puts, "files/a.json");
    let restore = restore_blobs(
        BlobSource::new(&stored, &cipher),
        Destination::new(fresh.as_ref(), &cipher),
        &FILES,
        "good",
        RestoreOptions::default(),
    )
    .await;
    assert_conflict(restore);
}

#[tokio::test]
async fn a_collection_backup_that_is_overtaken_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (live, cipher) = busy(&dir.path().join("live"));
    let (store, _) = busy(&dir.path().join("store"));
    assert_eq!(
        NOTES.put(live.as_ref(), &cipher, "a", &1u32, None).await.unwrap(),
        Cas::Ok
    );
    store.lose(Lose::Puts, "notes/a.json");
    let backup = s3db::backup::backup_collection(
        Source::new(live.as_ref(), &cipher),
        Destination::new(store.as_ref(), &cipher),
        &NOTES,
        "daily",
        BackupOptions::default(),
    )
    .await;
    assert_conflict(backup);
}

#[tokio::test]
#[allow(deprecated)] // `write` still has to keep what it promises
async fn a_coalesced_write_that_loses_every_flush_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = busy(dir.path());
    backend.lose(Lose::Puts, "k");
    let coalescer = WriteCoalescer::new(backend.clone(), Duration::from_secs(3600));
    coalescer.write("k".into(), b"v".to_vec());
    assert_conflict(coalescer.flush("k").await);
}

#[tokio::test]
async fn an_entry_that_keeps_changing_under_a_write_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = busy(dir.path());
    assert_eq!(
        NOTES.put(backend.as_ref(), &cipher, "a", &1u32, None).await.unwrap(),
        Cas::Ok
    );

    backend.lose(Lose::Puts, "notes/a.json");
    let updated = NOTES
        .update(backend.as_ref(), &cipher, "a", |value: &mut u32| {
            *value += 1;
            Ok(Update::Write)
        })
        .await;
    assert_conflict(updated);
    backend.lose(Lose::Deletes, "notes/a.json");
    assert_conflict(NOTES.delete(backend.as_ref(), &cipher, "a").await);
}

#[tokio::test]
async fn a_delete_that_cannot_file_its_tombstone_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = busy(dir.path());
    assert_eq!(
        NOTES.put(backend.as_ref(), &cipher, "a", &1u32, None).await.unwrap(),
        Cas::Ok
    );
    backend.lose(Lose::Puts, "notes/.deleted/");
    assert_conflict(NOTES.delete(backend.as_ref(), &cipher, "a").await);
}

#[tokio::test]
async fn a_restore_overtaken_at_every_write_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = busy(dir.path());
    assert_eq!(
        NOTES.put(backend.as_ref(), &cipher, "a", &1u32, None).await.unwrap(),
        Cas::Ok
    );
    NOTES.delete(backend.as_ref(), &cipher, "a").await.unwrap();
    backend.lose(Lose::Puts, "notes/a.json");
    assert_conflict(NOTES.restore::<u32>(backend.as_ref(), &cipher, "a").await);
}

#[tokio::test]
async fn an_index_entry_that_keeps_changing_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = busy(dir.path());
    let index = SecondaryIndex::new("by", "word", Segment::Raw);
    assert!(index.claim_once(backend.as_ref(), &cipher, "a", &1u32).await.unwrap());
    backend.lose(Lose::Deletes, "by/word/a.json");
    assert_conflict(index.release_if_held_by(backend.as_ref(), &cipher, "a", &1u32).await);

    assert_eq!(
        NOTES.put(backend.as_ref(), &cipher, "n", &1u32, None).await.unwrap(),
        Cas::Ok
    );
    backend.lose(Lose::Puts, "by/word/b.json");
    let rebuilt = index
        .reindex(backend.as_ref(), &cipher, &NOTES, |_, _: &u32| {
            [("b".to_string(), 1u32)]
        })
        .await;
    assert_conflict(rebuilt);

    backend.lose(Lose::Puts, "by/many/");
    let members = MultiIndex::new("by", "many", Segment::Raw);
    assert_conflict(members.add_member(backend.as_ref(), &cipher, "a", "m").await);
}

#[tokio::test]
async fn a_sharded_claim_that_keeps_changing_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = busy(dir.path());
    let index = ShardedIndex::new("users", "name", Segment::Raw);
    assert!(index.claim_once(backend.as_ref(), &cipher, "a", &1u32).await.unwrap());
    backend.lose(Lose::Deletes, "/a.json");
    assert_conflict(index.release(backend.as_ref(), &cipher, "a").await);
    backend.lose(Lose::Puts, "/b.json");
    assert_conflict(index.claim_once(backend.as_ref(), &cipher, "b", &1u32).await);
    backend.lose(Lose::Puts, ".shard-epoch.json");
    assert_conflict(index.begin_rebalance(backend.as_ref(), &cipher).await);
}

#[tokio::test]
async fn a_deadline_that_loses_every_write_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = busy(dir.path());
    assert_eq!(
        NOTES.put(backend.as_ref(), &cipher, "a", &1u32, None).await.unwrap(),
        Cas::Ok
    );
    let at = SystemTime::now() + Duration::from_secs(3600);
    set_expiry(backend.as_ref(), &cipher, &NOTES, "a", at).await.unwrap();

    backend.lose(Lose::Puts, "notes/.expiry-at/");
    let later = at + Duration::from_secs(60);
    assert_conflict(set_expiry(backend.as_ref(), &cipher, &NOTES, "a", later).await);
    backend.lose(Lose::Deletes, "notes/.expiry-at/");
    assert_conflict(clear_expiry(backend.as_ref(), &cipher, &NOTES, "a").await);
}

#[tokio::test]
async fn a_deadline_marker_that_keeps_changing_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = busy(dir.path());
    assert_eq!(
        NOTES.put(backend.as_ref(), &cipher, "a", &1u32, None).await.unwrap(),
        Cas::Ok
    );
    backend.lose(Lose::Puts, "notes/.expiry/");
    let at = SystemTime::now() + Duration::from_secs(3600);
    assert_conflict(set_expiry(backend.as_ref(), &cipher, &NOTES, "a", at).await);
}

#[tokio::test]
async fn a_table_whose_manifest_keeps_changing_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = busy(&dir.path().join("store"));
    let config = TableConfig::new(backend.clone(), cipher.as_ref().clone(), "t", dir.path().join("t.wal"));
    let table = Table::open(config, WriterAccess::SingleProcess).await.unwrap();
    for key in ["a", "b"] {
        table.put(key.into(), b"v".to_vec()).await.unwrap();
        table.flush().await.unwrap().unwrap();
    }

    backend.lose(Lose::Puts, "t/MANIFEST.json");
    assert_conflict(table.compact().await);
    table.put(b"c".to_vec(), b"v".to_vec()).await.unwrap();
    assert_conflict(table.flush().await);
}

fn keep(value: u32) -> Result<Rewrite<u32>> {
    Ok(Rewrite::Write(value))
}

#[tokio::test]
async fn an_abandoned_migration_overtaken_by_another_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = busy(dir.path());
    assert_eq!(
        NOTES.put(backend.as_ref(), &cipher, "a", &1u32, None).await.unwrap(),
        Cas::Ok
    );
    let stopped = migrate_entries::<u32, u32, _>(backend.as_ref(), &cipher, &NOTES, 1, "v1", |_| {
        anyhow::bail!("stopped half way")
    })
    .await;
    assert!(stopped.is_err());
    backend.lose(Lose::Puts, "notes/.schema.json");
    assert_conflict(abandon_migration(backend.as_ref(), &cipher, &NOTES, 1).await);
    assert_conflict(migrate_entries::<u32, u32, _>(backend.as_ref(), &cipher, &NOTES, 1, "v1", keep).await);
}

#[tokio::test]
async fn a_hashed_copy_whose_entry_vanishes_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = busy(dir.path());
    let raw = SecondaryIndex::new("by", "word", Segment::Raw);
    assert!(raw.claim_once(backend.as_ref(), &cipher, "a", &1u32).await.unwrap());
    let hasher = IndexHasher::get_or_create(backend.as_ref(), &cipher).await.unwrap();
    let hashed = SecondaryIndex::new("by", "word", Segment::Hashed(hasher));
    backend.lose(Lose::Puts, "/.h1/");
    assert_conflict(
        hashed
            .copy_to_hashed(backend.as_ref(), &cipher, Segment::Raw, "a")
            .await,
    );
}
