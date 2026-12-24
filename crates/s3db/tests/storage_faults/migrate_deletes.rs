//! Deletes that aren't confirmed when a migration rewrites their entries: the
//! sweep has to finish them all the same, and nothing else.

use crate::faulty::{Fault, Faulty, Op};
use anyhow::Result;
use s3db::gc::sweep;
use s3db::key_rotation::{get_or_create_keyring, reencrypt, rotate};
use s3db::migrate::{abandon_migration, migrate_entries, migrate_history};
use s3db::{Backend, Cas, Cipher, CipherAlgorithm, Collection, GcConfig, MigrationReport, PurgeState, Rewrite};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const PLAIN: Collection = Collection::new("people");
const HASHED: Collection = Collection::new("hashed").with_hash_prefix(16);
const NESTED: Collection = Collection::new_with_suffix("nested", "/.conf/config.json");

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct Old {
    full_name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct New {
    display: String,
}

struct Bucket {
    backend: Arc<Faulty>,
    cipher: Arc<Cipher>,
    collection: Collection,
}

impl Bucket {
    /// Entries `a` and `b`, in the old shape.
    async fn new(dir: &Path, cipher: Option<Cipher>, collection: &Collection) -> Self {
        let (backend, derived) = Faulty::new(dir);
        let bucket = Bucket {
            backend,
            cipher: cipher.map_or(derived, Arc::new),
            collection: collection.clone(),
        };
        for name in ["a", "b"] {
            let full_name = name.to_uppercase();
            bucket.write(name, &Old { full_name }).await;
        }
        bucket
    }

    fn b(&self) -> &dyn Backend {
        self.backend.as_ref()
    }

    fn key(&self, name: &str) -> String {
        self.collection.key(name).unwrap()
    }

    async fn write<T: Serialize>(&self, name: &str, value: &T) {
        let (_, etag) = self.backend.get(&self.key(name)).await.unwrap();
        let cas = self
            .collection
            .put(self.b(), &self.cipher, name, value, etag.as_deref());
        assert_eq!(cas.await.unwrap(), Cas::Ok);
    }

    async fn display(&self, name: &str) -> Option<String> {
        let read = self.collection.get::<New>(self.b(), &self.cipher, name).await;
        read.unwrap().0.map(|new| new.display)
    }

    /// The same storage as another process sees it.
    fn other_process(&self) -> Self {
        Bucket {
            backend: self.backend.sibling(),
            cipher: self.cipher.clone(),
            collection: self.collection.clone(),
        }
    }

    /// The delete doesn't reach the storage, and its tombstone does.
    async fn delete_unconfirmed(&self, name: &str) {
        self.backend.next(Op::DeleteCas, &self.key(name), Fault::Fail);
        let deleted = self.collection.delete(self.b(), &self.cipher, name).await;
        assert!(deleted.is_err());
    }

    /// Another process does that right before the migration rewrites `name`.
    fn delete_before_rewriting(&self, name: &'static str) {
        let other = self.other_process();
        let delete = async move { other.delete_unconfirmed(name).await };
        let at = self.key(name);
        self.backend.next(Op::Put, &at, Fault::After(Box::pin(delete)));
    }

    async fn migrate(&self) -> Result<MigrationReport> {
        migrate_entries::<Old, New, _>(
            self.backend.as_ref(),
            &self.cipher,
            &self.collection,
            1,
            "rename",
            |old| Ok(Rewrite::Write(New { display: old.full_name })),
        )
        .await
    }

    async fn migrate_again(&self) -> Result<MigrationReport> {
        migrate_entries::<New, New, _>(
            self.backend.as_ref(),
            &self.cipher,
            &self.collection,
            2,
            "greet",
            |new| {
                let display = format!("hi {}", new.display);
                Ok(Rewrite::Write(New { display }))
            },
        )
        .await
    }

    /// Kills the migration when it is about to write `at`.
    async fn migrate_killed_at(&self, at: &str) {
        let (reached, waiting) = tokio::sync::oneshot::channel();
        let stop = async move {
            reached.send(()).unwrap();
            std::future::pending().await
        };
        self.backend.next(Op::Put, at, Fault::After(Box::pin(stop)));
        tokio::select! {
            _ = self.migrate() => panic!("it was meant to be killed"),
            _ = waiting => {}
        }
        assert!(!self.backend.has_faults());
    }

    async fn sweep(&self) {
        tokio::time::sleep(Duration::from_millis(5)).await;
        let config = {
            let mut built = GcConfig::default();
            built.tombstone_retry_age = Duration::ZERO;
            built
        };
        sweep(self.b(), &self.cipher, &self.collection, &config).await.unwrap();
    }

    async fn assert_a_is_deleted_by_the_sweep(&self, b: &str) {
        let of = &self.collection;
        assert!(self.display("a").await.is_some(), "{of:?}");
        self.sweep().await;
        assert_eq!(self.display("a").await, None, "{of:?}");
        assert_eq!(self.display("b").await.as_deref(), Some(b), "{of:?}");
        let tombstones = of.list_tombstones(self.b(), &self.cipher).await.unwrap();
        let [(name, tombstone)] = tombstones.try_into().unwrap();
        assert_eq!((name.as_str(), tombstone.purge_state), ("a", PurgeState::Purged));
    }
}

fn aes() -> Option<Cipher> {
    Some(Cipher::from_key(&[7; 32], CipherAlgorithm::Aes256Gcm))
}

/// With encryption off, no nonce tells what replaced what.
fn ciphers() -> [Option<Cipher>; 3] {
    [None, aes(), Some(Cipher::disabled())]
}

#[tokio::test]
async fn a_delete_left_unconfirmed_during_the_migration_is_still_finished() {
    for cipher in ciphers() {
        for collection in [PLAIN, HASHED, NESTED] {
            let dir = tempfile::tempdir().unwrap();
            let bucket = Bucket::new(dir.path(), cipher.clone(), &collection).await;
            bucket.delete_before_rewriting("a");
            assert!(bucket.migrate().await.unwrap().is_clean());
            assert!(!bucket.backend.has_faults());
            bucket.assert_a_is_deleted_by_the_sweep("B").await;

            // As documented: what is archived keeps the shape it had.
            let (b, cipher) = (bucket.b(), &bucket.cipher);
            collection.restore::<Old>(b, cipher, "a").await.unwrap();
            let (restored, _) = collection.get::<Old>(b, cipher, "a").await.unwrap();
            assert_eq!(restored.unwrap().full_name, "A");
        }
    }
}

#[tokio::test]
async fn a_delete_from_before_the_migration_is_still_finished() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        bucket.delete_unconfirmed("a").await;
        assert!(bucket.migrate().await.unwrap().is_clean());
        assert!(bucket.migrate_again().await.unwrap().is_clean());
        bucket.assert_a_is_deleted_by_the_sweep("hi B").await;
    }
}

#[tokio::test]
async fn what_it_deleted_is_migrated_with_the_rest_of_the_history() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        bucket.delete_unconfirmed("a").await;
        let _ = bucket.migrate().await.unwrap();
        let rename = |old: Old| Ok(Rewrite::Write(New { display: old.full_name }));
        let report = migrate_history(bucket.backend.as_ref(), &bucket.cipher, &PLAIN, 1, "rename", rename).await;
        assert!(report.unwrap().is_clean());
        bucket.assert_a_is_deleted_by_the_sweep("B").await;

        PLAIN.restore::<New>(bucket.b(), &bucket.cipher, "a").await.unwrap();
        assert_eq!(bucket.display("a").await.as_deref(), Some("A"));
    }
}

/// `a` is rewritten by a run that then dies, with its delete still owed.
async fn killed_with_a_delete_owed(dir: &Path, cipher: Option<Cipher>) -> Bucket {
    let bucket = Bucket::new(dir, cipher, &PLAIN).await;
    bucket.delete_before_rewriting("a");
    let (reached, waiting) = tokio::sync::oneshot::channel();
    let stop = async move {
        reached.send(()).unwrap();
        std::future::pending().await
    };
    // The migration looks at the tombstone once `a` is written.
    let tombstone_key = "people/.deleted/a.json";
    bucket
        .backend
        .next(Op::Get, tombstone_key, Fault::After(Box::pin(stop)));
    tokio::select! {
        done = bucket.migrate() => panic!("it was meant to be killed: {done:?}"),
        _ = waiting => {}
    }
    assert!(!bucket.backend.has_faults());
    assert_eq!(bucket.display("a").await.as_deref(), Some("A"));
    bucket
}

#[tokio::test]
async fn a_sweep_after_the_migration_was_killed_finishes_the_delete() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher.clone(), &PLAIN).await;
        bucket.delete_before_rewriting("a");
        bucket.migrate_killed_at("people/b.json").await;
        bucket.sweep().await;
        assert_eq!(bucket.display("a").await, None);

        let dir = tempfile::tempdir().unwrap();
        let bucket = killed_with_a_delete_owed(dir.path(), cipher).await;
        bucket.sweep().await;
        assert_eq!(bucket.display("a").await, None);
        assert!(bucket.migrate().await.unwrap().is_clean());
        assert_eq!(bucket.display("b").await.as_deref(), Some("B"));
    }
}

#[tokio::test]
async fn a_resumed_migration_keeps_the_delete_owed() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = killed_with_a_delete_owed(dir.path(), cipher).await;
        assert!(bucket.migrate().await.unwrap().is_clean());
        assert!(bucket.migrate_again().await.unwrap().is_clean());
        bucket.assert_a_is_deleted_by_the_sweep("hi B").await;
    }
}

/// Neither a failed look at the tombstone nor a lost reply loses the delete.
#[tokio::test]
async fn a_tombstone_that_could_not_be_read_is_looked_at_by_the_next_run() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        bucket.delete_unconfirmed("a").await;
        bucket.backend.next(Op::Put, "people/a.json", Fault::LandThenFail);
        assert!(bucket.migrate().await.is_err());
        bucket.backend.next(Op::Get, "people/.deleted/a.json", Fault::Fail);
        assert!(bucket.migrate().await.is_err());
        assert!(!bucket.backend.has_faults());
        assert!(bucket.migrate().await.unwrap().is_clean());
        bucket.assert_a_is_deleted_by_the_sweep("B").await;
    }
}

/// Equal to what the migration wrote, but somebody wants it to stay.
#[tokio::test]
async fn a_value_written_after_the_migrated_one_stays() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        bucket.delete_before_rewriting("a");
        let other = bucket.other_process();
        let display = "A".to_string();
        let write = async move { other.write("a", &New { display }).await };
        bucket
            .backend
            .next(Op::Put, "people/b.json", Fault::After(Box::pin(write)));
        let _ = bucket.migrate().await.unwrap();
        assert!(!bucket.backend.has_faults());
        bucket.sweep().await;
        assert_eq!(bucket.display("a").await.as_deref(), Some("A"));
    }
}

#[tokio::test]
async fn an_entry_restored_after_the_migration_was_killed_stays() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = killed_with_a_delete_owed(dir.path(), cipher).await;
        PLAIN.restore::<Old>(bucket.b(), &bucket.cipher, "a").await.unwrap();
        assert!(bucket.migrate().await.unwrap().is_clean());
        bucket.sweep().await;
        assert_eq!(bucket.display("a").await.as_deref(), Some("A"));
    }
}

#[tokio::test]
async fn a_sweep_right_after_the_rewrite_finishes_the_delete() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        bucket.delete_before_rewriting("a");
        let other = bucket.other_process();
        let sweep = async move { other.sweep().await };
        bucket
            .backend
            .next(Op::Get, "people/.deleted/a.json", Fault::After(Box::pin(sweep)));
        assert!(bucket.migrate().await.unwrap().is_clean());
        assert!(!bucket.backend.has_faults());
        assert_eq!(bucket.display("a").await, None);
        assert_eq!(bucket.display("b").await.as_deref(), Some("B"));
    }
}

#[tokio::test]
async fn a_sweep_keeps_a_value_written_after_the_migration_was_killed() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = killed_with_a_delete_owed(dir.path(), cipher).await;
        let full_name = "Another".to_string();
        bucket.write("a", &Old { full_name }).await;
        bucket.sweep().await;
        assert!(bucket.migrate().await.unwrap().is_clean());
        assert_eq!(bucket.display("a").await.as_deref(), Some("Another"));
    }
}

/// Without the record nothing tells whether the delete is done.
#[tokio::test]
async fn a_sweep_that_cannot_read_the_migration_record_leaves_the_delete_owed() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = killed_with_a_delete_owed(dir.path(), Some(Cipher::disabled())).await;
    bucket.backend.next(Op::Get, "people/.schema.json", Fault::Fail);
    bucket.sweep().await;
    assert!(!bucket.backend.has_faults());
    assert_eq!(bucket.display("a").await.as_deref(), Some("A"));
    bucket.sweep().await;
    assert_eq!(bucket.display("a").await, None);
}

/// Abandoning drops the only record of what the entry was rewritten from.
#[tokio::test]
async fn abandoning_a_killed_migration_keeps_the_delete_owed() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = killed_with_a_delete_owed(dir.path(), cipher).await;
        abandon_migration(bucket.b(), &bucket.cipher, &PLAIN, 1).await.unwrap();
        bucket.sweep().await;
        assert_eq!(bucket.display("a").await, None);
    }
}

/// The migration rewrites what a killed `reencrypt` had already rewritten.
#[tokio::test]
async fn a_delete_from_before_a_killed_reencrypt_is_still_finished() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let mut ring = get_or_create_keyring(backend.as_ref(), "p1", &HashMap::new())
        .await
        .unwrap();
    drop(backend);
    let mut bucket = Bucket::new(dir.path(), Some(ring.cipher().unwrap()), &PLAIN).await;
    rotate(bucket.b(), &mut ring, "p2").await.unwrap();
    bucket.cipher = Arc::new(ring.cipher().unwrap());
    bucket.delete_before_rewriting("a");
    let (reached, waiting) = tokio::sync::oneshot::channel();
    let stop = async move {
        reached.send(()).unwrap();
        std::future::pending().await
    };
    bucket
        .backend
        .next(Op::Put, "people/b.json", Fault::After(Box::pin(stop)));
    tokio::select! {
        _ = reencrypt(bucket.b(), &ring, u64::MAX) => panic!("it was meant to be killed"),
        _ = waiting => {}
    }

    assert!(bucket.migrate().await.unwrap().is_clean());
    bucket.assert_a_is_deleted_by_the_sweep("B").await;
}
