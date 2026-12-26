//! Deletes that aren't confirmed when a migration rewrites their entries: the
//! sweep has to finish them all the same, and nothing else.

use crate::faulty::{Fault, Faulty, Op};
use anyhow::Result;
use s3db::gc::sweep;
use s3db::key_rotation::{KeyRing, SkipReason, get_or_create_keyring, reencrypt, rotate};
use s3db::migrate::{abandon_migration, migrate_entries, migrate_history};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, GcConfig, MigrationReport, PurgeState, Rewrite, get_json,
    put_json,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

pub(crate) const PLAIN: Collection = Collection::new("people");
const HASHED: Collection = Collection::new("hashed").with_hash_prefix(16);
const NESTED: Collection = Collection::new_with_suffix("nested", "/.conf/config.json");

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Old {
    pub(crate) full_name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct New {
    pub(crate) display: String,
}

pub(crate) struct Bucket {
    pub(crate) backend: Arc<Faulty>,
    pub(crate) cipher: Arc<Cipher>,
    pub(crate) collection: Collection,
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

    pub(crate) fn b(&self) -> &dyn Backend {
        self.backend.as_ref()
    }

    fn key(&self, name: &str) -> String {
        self.collection.key(name).unwrap()
    }

    pub(crate) async fn write<T: Serialize>(&self, name: &str, value: &T) {
        let (_, etag) = self.backend.get(&self.key(name)).await.unwrap();
        let cas = self
            .collection
            .put(self.b(), &self.cipher, name, value, etag.as_deref());
        assert_eq!(cas.await.unwrap(), Cas::Ok);
    }

    pub(crate) async fn display(&self, name: &str) -> Option<String> {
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
    pub(crate) async fn delete_unconfirmed(&self, name: &str) {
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

    pub(crate) async fn migrate(&self) -> Result<MigrationReport> {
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

    /// Another process deletes `a`, with `meanwhile` happening between its last
    /// look at the entry and its tombstone. After that one nothing it asks for
    /// gets through, so it never finds out.
    async fn delete_unaware_of(&self, meanwhile: impl Future<Output = ()> + Send + 'static) {
        let deleting = self.other_process();
        let faulty = deleting.backend.clone();
        let entry = self.key("a");
        let tombstone_key = format!("{}/.deleted/.by-hash/*", self.collection.prefix);
        let stalled = async move {
            meanwhile.await;
            faulty.next(Op::Get, &entry, Fault::Fail);
            faulty.next(Op::DeleteCas, &entry, Fault::Fail);
        };
        deleting
            .backend
            .next(Op::Put, &tombstone_key, Fault::After(Box::pin(stalled)));
        let deleted = deleting.collection.delete(deleting.b(), &deleting.cipher, "a").await;
        assert!(deleted.is_err());
        assert!(!deleting.backend.has_faults());
    }

    /// What says which entries the migrations rewrote.
    async fn rewrite_records(&self) -> Vec<String> {
        let prefix = format!("{}/.rewrites/", self.collection.prefix);
        records_at(self.b(), &prefix).await
    }

    /// Makes them look as if they had been stored in 1970.
    async fn age_rewrite_records(&self) {
        for (at_ms, key) in self.rewrite_records().await.into_iter().enumerate() {
            let read = get_json::<serde_json::Value>(self.b(), &key, &self.cipher).await;
            let (record, _) = read.unwrap();
            let aged = format!("{}/.rewrites/{at_ms:020}.json", self.collection.prefix);
            let stored = put_json(self.b(), &aged, &record, None, &self.cipher).await;
            assert_eq!(stored.unwrap(), Cas::Ok);
            self.backend.delete(&key).await.unwrap().ensure_complete().unwrap();
        }
    }

    async fn sweep(&self) {
        tokio::time::sleep(Duration::from_millis(5)).await;
        let config = {
            let mut built = GcConfig::default();
            built.tombstone_retry_age = Duration::ZERO;
            built
        };
        // Some scenarios block the sweep on purpose: callers assert what it left.
        let _ = sweep(self.b(), &self.cipher, &self.collection, &config).await.unwrap();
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

/// The delete moves to the rewritten entry, and the time of what it deleted with it.
#[tokio::test]
async fn a_delete_whose_time_is_damaged_does_not_stop_the_migration() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path(), None, &PLAIN).await;
    bucket.delete_unconfirmed("a").await;
    let [version] = PLAIN.list_versions(bucket.b(), "a").await.unwrap().try_into().unwrap();
    let time = format!("people/.history/a/{version}.meta.json");
    let (_, etag) = bucket.backend.get(&time).await.unwrap();
    let damaged = bucket.backend.put_cas(&time, b"damaged".to_vec(), etag.as_deref());
    assert_eq!(damaged.await.unwrap(), Cas::Ok);

    assert!(bucket.migrate().await.unwrap().is_clean());

    bucket.assert_a_is_deleted_by_the_sweep("B").await;
    PLAIN.restore::<Old>(bucket.b(), &bucket.cipher, "a").await.unwrap();
}

#[tokio::test]
async fn what_it_deleted_is_migrated_with_the_rest_of_the_history() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        bucket.delete_unconfirmed("a").await;
        assert!(bucket.migrate().await.unwrap().is_clean());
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
        assert!(bucket.migrate().await.unwrap().is_clean());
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

/// The delete fails right after its tombstone, too late for the migration to
/// have seen that.
#[tokio::test]
async fn a_delete_recorded_after_the_migration_moved_on_is_still_finished() {
    for cipher in ciphers() {
        for collection in [PLAIN, HASHED, NESTED] {
            let dir = tempfile::tempdir().unwrap();
            let bucket = Bucket::new(dir.path(), cipher.clone(), &collection).await;
            let other = bucket.other_process();
            let migrate = async move { assert!(other.migrate().await.unwrap().is_clean()) };
            bucket.delete_unaware_of(migrate).await;
            bucket.assert_a_is_deleted_by_the_sweep("B").await;

            let (b, cipher) = (bucket.b(), &bucket.cipher);
            collection.restore::<Old>(b, cipher, "a").await.unwrap();
            let (restored, _) = collection.get::<Old>(b, cipher, "a").await.unwrap();
            assert_eq!(restored.unwrap().full_name, "A");
        }
    }
}

/// The process dies there instead.
#[tokio::test]
async fn a_delete_killed_after_the_migration_moved_on_is_still_finished() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        let deleting = bucket.other_process();
        let faulty = deleting.backend.clone();
        let other = bucket.other_process();
        let (reached, waiting) = tokio::sync::oneshot::channel();
        let stalled = async move {
            assert!(other.migrate().await.unwrap().is_clean());
            let stop = async move {
                reached.send(()).unwrap();
                std::future::pending().await
            };
            faulty.next(Op::Get, "people/a.json", Fault::After(Box::pin(stop)));
        };
        deleting
            .backend
            .next(Op::Put, "people/.deleted/.by-hash/*", Fault::After(Box::pin(stalled)));
        tokio::select! {
            _ = deleting.collection.delete(deleting.b(), &deleting.cipher, "a") => panic!("it was meant to be killed"),
            _ = waiting => {}
        }
        bucket.assert_a_is_deleted_by_the_sweep("B").await;
    }
}

#[tokio::test]
async fn a_delete_that_missed_several_migrations_is_still_finished() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher.clone(), &PLAIN).await;
        let other = bucket.other_process();
        let migrate = async move {
            assert!(other.migrate().await.unwrap().is_clean());
            assert!(other.migrate_again().await.unwrap().is_clean());
        };
        bucket.delete_unaware_of(migrate).await;
        bucket.assert_a_is_deleted_by_the_sweep("hi B").await;

        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        let other = bucket.other_process();
        let migrate = async move { assert!(other.migrate().await.unwrap().is_clean()) };
        bucket.delete_unaware_of(migrate).await;
        assert!(bucket.migrate_again().await.unwrap().is_clean());
        bucket.assert_a_is_deleted_by_the_sweep("hi B").await;
    }
}

/// The cursor is past the entry already, and nothing else is stored yet.
#[tokio::test]
async fn a_delete_that_missed_a_killed_migration_is_still_finished() {
    #[derive(Debug, Clone, Copy)]
    enum Then {
        Sweep,
        Resume,
        Abandon,
    }
    for cipher in ciphers() {
        for then in [Then::Sweep, Then::Resume, Then::Abandon] {
            let dir = tempfile::tempdir().unwrap();
            let bucket = Bucket::new(dir.path(), cipher.clone(), &PLAIN).await;
            let other = bucket.other_process();
            let migrate = async move { other.migrate_killed_at("people/b.json").await };
            bucket.delete_unaware_of(migrate).await;
            match then {
                Then::Sweep => {}
                Then::Resume => assert!(bucket.migrate().await.unwrap().is_clean()),
                Then::Abandon => {
                    let _ = abandon_migration(bucket.b(), &bucket.cipher, &PLAIN, 1).await.unwrap();
                }
            }
            bucket.sweep().await;
            assert_eq!(bucket.display("a").await, None, "{then:?}");
            assert!(bucket.display("b").await.is_some(), "{then:?}");
        }
    }
}

/// v0.7.x stored less about each rewrite.
#[tokio::test]
async fn a_migration_killed_in_an_older_version_is_resumed() {
    for sweep_first in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let bucket = killed_with_a_delete_owed(dir.path(), Some(Cipher::disabled())).await;
        let key = "people/.schema.json";
        let read = get_json::<serde_json::Value>(bucket.b(), key, &bucket.cipher).await;
        let (mut state, etag) = read.unwrap();
        state.as_object_mut().unwrap().remove("format").unwrap();
        let pending = state["in_progress"]["pending"].as_object_mut().unwrap();
        pending.remove("old_sealed").unwrap();
        pending.remove("new_sealed").unwrap();
        assert!(state["in_progress"].get("recent").is_none());
        let stored = put_json(bucket.b(), key, &state, etag.as_deref(), &bucket.cipher).await;
        assert_eq!(stored.unwrap(), Cas::Ok);

        if sweep_first {
            bucket.sweep().await;
            assert_eq!(bucket.display("a").await, None);
            continue;
        }
        assert!(bucket.migrate().await.unwrap().is_clean());
        bucket.assert_a_is_deleted_by_the_sweep("B").await;
    }
}

/// The rewrite the run died on isn't behind its cursor yet.
#[tokio::test]
async fn a_delete_recorded_after_the_migration_was_abandoned_is_still_finished() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        let other = bucket.other_process();
        let abandon = async move {
            other.backend.next(Op::Get, "people/.deleted/a.json", Fault::Fail);
            assert!(other.migrate().await.is_err());
            let _ = abandon_migration(other.b(), &other.cipher, &PLAIN, 1).await.unwrap();
        };
        bucket.delete_unaware_of(abandon).await;
        bucket.sweep().await;
        assert_eq!(bucket.display("a").await, None);
    }
}

#[tokio::test]
async fn a_value_written_after_a_delete_that_missed_the_migration_stays() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        let other = bucket.other_process();
        let migrate = async move { assert!(other.migrate().await.unwrap().is_clean()) };
        bucket.delete_unaware_of(migrate).await;
        let display = "Another".to_string();
        bucket.write("a", &New { display }).await;
        bucket.sweep().await;
        assert_eq!(bucket.display("a").await.as_deref(), Some("Another"));
        let tombstones = PLAIN.list_tombstones(bucket.b(), &bucket.cipher).await.unwrap();
        assert_eq!(tombstones[0].1.purge_state, PurgeState::Purged);
    }
}

#[tokio::test]
async fn a_sweep_that_cannot_read_what_was_rewritten_leaves_the_delete_owed() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        let other = bucket.other_process();
        // Two, since one alone can be told by the nonce with encryption on.
        let migrate = async move {
            assert!(other.migrate().await.unwrap().is_clean());
            assert!(other.migrate_again().await.unwrap().is_clean());
        };
        bucket.delete_unaware_of(migrate).await;
        let [record, _] = bucket.rewrite_records().await.try_into().unwrap();
        bucket.backend.next(Op::Get, &record, Fault::Fail);
        bucket.sweep().await;
        assert!(!bucket.backend.has_faults());
        bucket.assert_a_is_deleted_by_the_sweep("hi B").await;
    }
}

#[tokio::test]
async fn records_of_rewrites_are_kept_while_a_delete_may_need_them() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        let other = bucket.other_process();
        let migrate = async move { assert!(other.migrate().await.unwrap().is_clean()) };
        bucket.delete_unaware_of(migrate).await;
        bucket.age_rewrite_records().await;

        // It can't finish the delete yet.
        bucket.backend.next(Op::DeleteCas, "people/a.json", Fault::Fail);
        bucket.sweep().await;
        assert!(!bucket.backend.has_faults());
        assert_eq!(bucket.rewrite_records().await.len(), 1);

        bucket.sweep().await;
        assert_eq!(bucket.display("a").await, None);
        assert_eq!(bucket.rewrite_records().await, Vec::<String>::new());
    }
}

#[tokio::test]
async fn records_of_rewrites_go_once_no_delete_can_need_them() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        for index in 0..118 {
            let full_name = index.to_string();
            bucket.write(&format!("c{index:03}"), &Old { full_name }).await;
        }
        assert!(bucket.migrate().await.unwrap().is_clean());
        let records = bucket.rewrite_records().await;
        assert_eq!(records.len(), 3, "50 rewrites each");
        // A delete may still be on its way to storing its tombstone.
        bucket.sweep().await;
        assert_eq!(bucket.rewrite_records().await, records);

        bucket.age_rewrite_records().await;
        bucket.sweep().await;
        assert_eq!(bucket.rewrite_records().await, Vec::<String>::new());
    }
}

/// Equal to what the first migration wrote, so the second made the same of it.
#[tokio::test]
async fn an_equal_value_written_between_two_migrations_stays() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        let other = bucket.other_process();
        let migrate = async move { assert!(other.migrate().await.unwrap().is_clean()) };
        bucket.delete_unaware_of(migrate).await;
        let display = "A".to_string();
        bucket.write("a", &New { display }).await;
        assert!(bucket.migrate_again().await.unwrap().is_clean());
        bucket.sweep().await;
        assert_eq!(bucket.display("a").await.as_deref(), Some("hi A"));
    }
}

#[tokio::test]
async fn an_entry_restored_after_two_migrations_missed_its_delete_stays() {
    for cipher in ciphers() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path(), cipher, &PLAIN).await;
        let other = bucket.other_process();
        let migrate = async move {
            assert!(other.migrate().await.unwrap().is_clean());
            assert!(other.migrate_again().await.unwrap().is_clean());
        };
        bucket.delete_unaware_of(migrate).await;
        PLAIN.restore::<Old>(bucket.b(), &bucket.cipher, "a").await.unwrap();
        bucket.sweep().await;
        let (restored, _) = PLAIN.get::<Old>(bucket.b(), &bucket.cipher, "a").await.unwrap();
        assert_eq!(restored.unwrap().full_name, "A");
    }
}

/// A bucket whose key can be rotated.
pub(crate) async fn with_keyring(dir: &Path) -> (Bucket, KeyRing) {
    let (backend, _) = Faulty::new(dir);
    let ring = get_or_create_keyring(backend.as_ref(), "p1", &HashMap::new()).await;
    drop(backend);
    let ring = ring.unwrap();
    (Bucket::new(dir, Some(ring.cipher().unwrap()), &PLAIN).await, ring)
}

#[tokio::test]
async fn records_of_rewrites_are_encrypted_again_with_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let (mut bucket, mut ring) = with_keyring(dir.path()).await;
    assert!(bucket.migrate().await.unwrap().is_clean());
    rotate(bucket.b(), &mut ring, "p2").await.unwrap();
    let report = reencrypt(bucket.b(), &ring, u64::MAX).await.unwrap();
    assert!(report.is_complete(), "{report:?}");

    bucket.cipher = Arc::new(ring.cipher().unwrap());
    let [record] = bucket.rewrite_records().await.try_into().unwrap();
    let read = get_json::<serde_json::Value>(bucket.b(), &record, &bucket.cipher).await;
    assert_eq!(read.unwrap().0["rewrites"].as_array().unwrap().len(), 2);
}

/// Encrypting the entry again would leave nothing to tell it by.
#[tokio::test]
async fn reencrypt_leaves_an_entry_whose_delete_missed_the_migrations() {
    for migrations in [1, 2] {
        let dir = tempfile::tempdir().unwrap();
        let (mut bucket, mut ring) = with_keyring(dir.path()).await;
        let other = bucket.other_process();
        let migrate = async move {
            assert!(other.migrate().await.unwrap().is_clean());
            if migrations == 2 {
                assert!(other.migrate_again().await.unwrap().is_clean());
            }
        };
        bucket.delete_unaware_of(migrate).await;
        rotate(bucket.b(), &mut ring, "p2").await.unwrap();
        bucket.cipher = Arc::new(ring.cipher().unwrap());
        let report = reencrypt(bucket.b(), &ring, u64::MAX).await.unwrap();
        let skipped = [("people/a.json".to_string(), SkipReason::PendingDelete)];
        assert_eq!(report.skipped, skipped, "{migrations}");
        bucket.sweep().await;
        assert_eq!(bucket.display("a").await, None, "{migrations}");
        let report = reencrypt(bucket.b(), &ring, u64::MAX).await.unwrap();
        assert!(report.is_complete(), "{report:?}");
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Step {
    Migrate,
    MigrateAgain,
    /// Under a new key.
    Reencrypt,
    /// The same, stopped for two days when it is about to write `a`.
    ReencryptStopped,
    /// Killed once `a` is rewritten, and run again.
    ReencryptTwice,
    /// Somebody writes the value `a` has.
    WriteEqual,
}

/// Runs `steps` while a delete of `a` is between its last look at the entry and
/// its tombstone, which is all it does.
pub(crate) async fn delete_during(dir: &Path, steps: &'static [Step]) -> (Bucket, KeyRing) {
    let (mut bucket, mut ring) = with_keyring(dir).await;
    let mut other = bucket.other_process();
    let (finished, ring_after) = tokio::sync::oneshot::channel();
    let meanwhile = async move {
        for (at, step) in steps.iter().enumerate() {
            match step {
                Step::Migrate => assert!(other.migrate().await.unwrap().is_clean()),
                Step::MigrateAgain => assert!(other.migrate_again().await.unwrap().is_clean()),
                Step::Reencrypt | Step::ReencryptTwice | Step::ReencryptStopped => {
                    rotate(other.b(), &mut ring, &format!("p{}", at + 2)).await.unwrap();
                    if *step == Step::ReencryptStopped {
                        let mut stopped = other.other_process();
                        stopped.cipher = Arc::new(ring.cipher().unwrap());
                        let two_days = async move {
                            age_reencrypt_records(&stopped).await;
                            // The only clock a test can move.
                            tokio::time::pause();
                            tokio::time::advance(Duration::from_secs(2 * 24 * 3600)).await;
                            tokio::time::resume();
                        };
                        let fault = Fault::After(Box::pin(two_days));
                        other.backend.next(Op::Put, "people/a.json", fault);
                    }
                    if *step == Step::ReencryptTwice {
                        other.backend.next(Op::Put, "people/b.json", Fault::Fail);
                        assert!(reencrypt(other.b(), &ring, u64::MAX).await.is_err());
                    }
                    let report = reencrypt(other.b(), &ring, u64::MAX).await.unwrap();
                    assert!(report.is_complete(), "{report:?}");
                    other.cipher = Arc::new(ring.cipher().unwrap());
                }
                Step::WriteEqual => {
                    let read = other.collection.get(other.b(), &other.cipher, "a").await;
                    let value: serde_json::Value = read.unwrap().0.unwrap();
                    other.write("a", &value).await;
                }
            }
        }
        assert!(finished.send(ring).is_ok());
    };
    bucket.delete_unaware_of(meanwhile).await;
    let ring = ring_after.await.unwrap();
    bucket.cipher = Arc::new(ring.cipher().unwrap());
    (bucket, ring)
}

/// Each of them looks for the delete too early, and the last one leaves nothing
/// in the entry that tells what the one before it had replaced.
#[tokio::test]
async fn a_delete_that_missed_a_reencrypt_and_another_rewrite_is_still_finished() {
    use Step::*;
    let runs: [&[Step]; 5] = [
        &[Migrate, Reencrypt],
        &[Reencrypt, Migrate],
        &[Reencrypt, Reencrypt],
        &[Migrate, Reencrypt, MigrateAgain, Reencrypt],
        &[Migrate, ReencryptTwice],
    ];
    for steps in runs {
        let dir = tempfile::tempdir().unwrap();
        let (bucket, _) = delete_during(dir.path(), steps).await;
        assert!(bucket.display("a").await.is_some(), "{steps:?}");
        bucket.sweep().await;
        assert_eq!(bucket.display("a").await, None, "{steps:?}");
        assert!(bucket.display("b").await.is_some(), "{steps:?}");
        PLAIN.restore::<Old>(bucket.b(), &bucket.cipher, "a").await.unwrap();
        let (restored, _) = PLAIN.get::<Old>(bucket.b(), &bucket.cipher, "a").await.unwrap();
        assert_eq!(restored.unwrap().full_name, "A", "{steps:?}");
    }
}

#[tokio::test]
async fn an_equal_value_written_before_a_reencrypt_stays() {
    use Step::*;
    let runs: [&[Step]; 2] = [&[Migrate, WriteEqual, Reencrypt], &[Reencrypt, WriteEqual, Reencrypt]];
    for steps in runs {
        let dir = tempfile::tempdir().unwrap();
        let (bucket, _) = delete_during(dir.path(), steps).await;
        bucket.sweep().await;
        assert!(bucket.display("a").await.is_some(), "{steps:?}");
    }
}

/// It finds the tombstone this time, and what leads from it to the entry too.
#[tokio::test]
async fn the_next_reencrypt_leaves_that_entry_for_the_sweep() {
    use Step::*;
    let dir = tempfile::tempdir().unwrap();
    let (mut bucket, mut ring) = delete_during(dir.path(), &[Migrate, Reencrypt]).await;
    rotate(bucket.b(), &mut ring, "p9").await.unwrap();
    bucket.cipher = Arc::new(ring.cipher().unwrap());
    let report = reencrypt(bucket.b(), &ring, u64::MAX).await.unwrap();
    let skipped = [("people/a.json".to_string(), SkipReason::PendingDelete)];
    assert_eq!(report.skipped, skipped);
    bucket.sweep().await;
    assert_eq!(bucket.display("a").await, None);
}

/// The keys under `prefix`, without the note of what was pruned.
pub(crate) async fn records_at(backend: &dyn Backend, prefix: &str) -> Vec<String> {
    let listed = backend.list_prefix(prefix).await.unwrap();
    let keys = listed.into_iter().map(|(key, _)| key);
    keys.filter(|key| !key.ends_with("/pruned.json")).collect()
}

pub(crate) const REENCRYPTED: &str = ".conf/reencrypted/";

async fn reencrypt_records(bucket: &Bucket) -> Vec<String> {
    records_at(bucket.b(), REENCRYPTED).await
}

/// Two days older, as is the tombstone if there is one.
async fn age_reencrypt_records(bucket: &Bucket) {
    const TWO_DAYS_MS: u64 = 2 * 24 * 3600 * 1000;
    let (b, cipher) = (bucket.b(), &bucket.cipher);
    for key in reencrypt_records(bucket).await {
        let (record, _) = get_json::<serde_json::Value>(b, &key, cipher).await.unwrap();
        let name = key.strip_prefix(REENCRYPTED).unwrap().strip_suffix(".json").unwrap();
        let aged = format!("{REENCRYPTED}{:020}.json", name.parse::<u64>().unwrap() - TWO_DAYS_MS);
        assert_eq!(put_json(b, &aged, &record, None, cipher).await.unwrap(), Cas::Ok);
        b.delete(&key).await.unwrap().ensure_complete().unwrap();
    }
    for (key, _) in b.list_prefix("people/.deleted/").await.unwrap() {
        let (mut tombstone, etag) = get_json::<serde_json::Value>(b, &key, cipher).await.unwrap();
        let deleted_at_ms = tombstone["deleted_at_ms"].as_u64().unwrap() - TWO_DAYS_MS;
        tombstone["deleted_at_ms"] = deleted_at_ms.into();
        let stored = put_json(b, &key, &tombstone, etag.as_deref(), cipher).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
    }
}

#[tokio::test]
async fn records_of_a_reencrypt_go_with_the_next_one_once_no_delete_can_need_them() {
    use Step::*;
    let dir = tempfile::tempdir().unwrap();
    let (bucket, ring) = delete_during(dir.path(), &[Migrate, Reencrypt]).await;
    assert_eq!(reencrypt_records(&bucket).await.len(), 1);
    // A delete may still be on its way to storing its tombstone.
    assert!(reencrypt(bucket.b(), &ring, u64::MAX).await.unwrap().is_complete());
    assert_eq!(reencrypt_records(&bucket).await.len(), 1);

    // Nor does it go while one is owed from then.
    age_reencrypt_records(&bucket).await;
    assert!(reencrypt(bucket.b(), &ring, u64::MAX).await.unwrap().is_complete());
    assert_eq!(reencrypt_records(&bucket).await.len(), 1);
    bucket.sweep().await;
    assert_eq!(bucket.display("a").await, None);

    assert!(reencrypt(bucket.b(), &ring, u64::MAX).await.unwrap().is_complete());
    assert_eq!(reencrypt_records(&bucket).await, Vec::<String>::new());
}

/// Its own records, and what no delete is ever for, aren't worth one.
#[tokio::test]
async fn a_reencrypt_records_only_what_may_be_an_entry() {
    let dir = tempfile::tempdir().unwrap();
    let (mut bucket, mut ring) = with_keyring(dir.path()).await;
    for index in 0..58 {
        let full_name = index.to_string();
        bucket.write(&format!("c{index:03}"), &Old { full_name }).await;
    }
    bucket.write("a", &Old::default()).await;
    PLAIN.delete(bucket.b(), &bucket.cipher, "b").await.unwrap();
    rotate(bucket.b(), &mut ring, "p2").await.unwrap();
    assert!(reencrypt(bucket.b(), &ring, u64::MAX).await.unwrap().is_complete());
    bucket.cipher = Arc::new(ring.cipher().unwrap());
    let mut recorded = Vec::new();
    for key in reencrypt_records(&bucket).await {
        let (record, _) = get_json::<serde_json::Value>(bucket.b(), &key, &bucket.cipher)
            .await
            .unwrap();
        let rewrites = record["rewrites"].as_array().unwrap();
        recorded.push(rewrites.len());
        for rewrite in rewrites {
            let name = rewrite["name"].as_str().unwrap();
            assert!(name.starts_with("people/") && !name.contains("/."), "{name}");
        }
    }
    assert_eq!(recorded, [50, 9]);
}
