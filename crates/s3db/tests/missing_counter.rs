//! On the `files` engine an object can be there without its version counter
//! (`.s3dbrev`): lost, not copied along with the directory, or not written yet when
//! the process that was creating the object died. It is there all the same, and
//! nothing may take it for one that isn't.
#![allow(deprecated)]

use s3db::backup::{BackupOptions, Destination, RestoreOptions, Source, backup_collection, restore_collection};
use s3db::cipher::SALT_LEN;
use s3db::compat::{CheckOptions, check};
use s3db::gc::sweep;
use s3db::key_rotation::{SkipReason, forget_key, get_or_create_keyring, reencrypt, rotate};
use s3db::migrate::migrate_entries;
use s3db::{
    Backend, Cas, Cipher, Collection, ErrorKind, GcConfig, LocalBackend, LocalEngine, LocalParams, PurgeState, Rewrite,
    UpdateOp, put_json, recover_stale_updates, run_update,
};
use std::collections::HashMap;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

static NOTES: Collection = Collection::new("notes");
const ENTRY: &str = "notes/a.json";

fn files(dir: &Path) -> LocalBackend {
    let root = dir.to_string_lossy().into_owned();
    LocalBackend::new(&LocalParams::new(root, LocalEngine::Files))
}

fn cipher() -> Cipher {
    Cipher::derive("test passphrase", &[11u8; SALT_LEN]).unwrap()
}

fn lose_counter(dir: &Path, key: &str) {
    std::fs::remove_file(dir.join(format!("{key}.s3dbrev"))).unwrap();
}

async fn put(backend: &dyn Backend, cipher: &Cipher, value: u32) {
    let (_, etag) = NOTES.get::<u32>(backend, cipher, "a").await.unwrap();
    let cas = NOTES.put(backend, cipher, "a", &value, etag.as_deref()).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

async fn get(backend: &dyn Backend, cipher: &Cipher) -> Option<u32> {
    NOTES.get(backend, cipher, "a").await.unwrap().0
}

async fn only_key(backend: &dyn Backend, prefix: &str) -> String {
    let mut listed = backend.list_prefix(prefix).await.unwrap();
    assert_eq!(listed.len(), 1, "{listed:?}");
    listed.remove(0).0
}

#[tokio::test]
async fn it_has_a_version_that_conditional_writes_honour() {
    for body in [&b"stored"[..], b""] {
        let dir = tempfile::tempdir().unwrap();
        let backend = files(dir.path());
        assert_eq!(backend.put_cas("k", body.to_vec(), None).await.unwrap(), Cas::Ok);
        let before = backend.get("k").await.unwrap().1.unwrap();
        lose_counter(dir.path(), "k");

        let (stored, etag) = backend.get("k").await.unwrap();
        let etag = etag.expect("it is there");
        assert_eq!(stored, body);
        assert_eq!(backend.get("k").await.unwrap().1.as_ref(), Some(&etag));
        for stale in [None, Some(before.as_str())] {
            let cas = backend.put_cas("k", b"other".to_vec(), stale).await.unwrap();
            assert_eq!(cas, Cas::Conflict, "{stale:?}");
        }
        assert_eq!(backend.delete_cas("k", &before).await.unwrap(), Cas::Conflict);
        assert_eq!(backend.get("k").await.unwrap().0, body);

        let cas = backend.put_cas("k", b"new".to_vec(), Some(&etag)).await.unwrap();
        assert_eq!(cas, Cas::Ok);
        let (stored, numbered) = backend.get("k").await.unwrap();
        assert_eq!(stored, b"new");
        assert!(numbered.unwrap().parse::<u64>().unwrap() > before.parse().unwrap());
        assert_eq!(backend.delete_cas("k", &etag).await.unwrap(), Cas::Conflict);

        lose_counter(dir.path(), "k");
        let etag = backend.get("k").await.unwrap().1.unwrap();
        assert_eq!(backend.delete_cas("k", &etag).await.unwrap(), Cas::Ok);
        assert_eq!(backend.get("k").await.unwrap(), (Vec::new(), None));
        assert_eq!(backend.delete_cas("k", &etag).await.unwrap(), Cas::Conflict);
        assert_eq!(
            backend.put_cas("k", b"again".to_vec(), Some(&etag)).await.unwrap(),
            Cas::Conflict
        );
        assert_eq!(backend.put_cas("k", b"again".to_vec(), None).await.unwrap(), Cas::Ok);
    }
}

/// Of the names around it, neither a directory nor what a delete left is an object.
#[tokio::test]
async fn what_is_absent_still_is() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    assert_eq!(backend.put_cas("d/k", b"1".to_vec(), None).await.unwrap(), Cas::Ok);
    lose_counter(dir.path(), "d/k");
    std::fs::write(dir.path().join("gone.s3dbrev"), "7").unwrap();
    std::fs::write(dir.path().join("lock.s3dblock"), "").unwrap();
    for key in ["d", "gone", "lock", "lock.s3dblock", "never"] {
        assert_eq!(backend.get(key).await.unwrap(), (Vec::new(), None), "{key}");
        assert_eq!(backend.delete_cas(key, "7").await.unwrap(), Cas::Conflict, "{key}");
        let cas = backend.put_cas(key, b"x".to_vec(), Some("7")).await.unwrap();
        assert_eq!(cas, Cas::Conflict, "{key}");
    }
    assert_eq!(backend.put_cas("gone", b"1".to_vec(), None).await.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn a_delete_deletes_it_and_can_be_undone() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (files(dir.path()), cipher());
    put(&backend, &cipher, 1).await;
    lose_counter(dir.path(), ENTRY);

    assert_eq!(NOTES.delete(&backend, &cipher, "a").await.unwrap(), PurgeState::Purged);
    assert!(!dir.path().join(ENTRY).exists());
    NOTES.restore::<u32>(&backend, &cipher, "a").await.unwrap();
    assert_eq!(get(&backend, &cipher).await, Some(1));
}

/// Truncated to nothing as well, it is damaged and not deleted.
#[tokio::test]
async fn an_empty_entry_is_damaged_and_not_absent() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (files(dir.path()), cipher());
    put(&backend, &cipher, 1).await;
    lose_counter(dir.path(), ENTRY);
    std::fs::write(dir.path().join(ENTRY), b"").unwrap();

    let error = NOTES.get::<u32>(&backend, &cipher, "a").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    NOTES.delete(&backend, &cipher, "a").await.unwrap_err();
    let (source, destination) = (Source::new(&backend, &cipher), Destination::new(&backend, &cipher));
    let error = backup_collection(source, destination, &NOTES, "monday", BackupOptions::default())
        .await
        .err()
        .unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{:#}", error);
    assert!(dir.path().join(ENTRY).exists());
    NOTES.delete_without_archive(&backend, &cipher, "a").await.unwrap();
    assert!(!dir.path().join(ENTRY).exists());
}

#[tokio::test]
async fn a_tombstone_still_leads_back_to_its_entry() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (files(dir.path()), cipher());
    put(&backend, &cipher, 1).await;
    NOTES.delete(&backend, &cipher, "a").await.unwrap();
    lose_counter(dir.path(), &only_key(&backend, "notes/.deleted/").await);

    assert_eq!(NOTES.list_tombstones(&backend, &cipher).await.unwrap().len(), 1);
    let report = check(&backend, Some(&cipher), &CheckOptions::default()).await.unwrap();
    assert!(report.is_clean(), "{report:?}");
    NOTES.restore::<u32>(&backend, &cipher, "a").await.unwrap();
    assert_eq!(get(&backend, &cipher).await, Some(1));
    assert!(NOTES.list_tombstones(&backend, &cipher).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_backup_has_the_times_that_lost_their_counter() {
    let dir = tempfile::tempdir().unwrap();
    let cipher = cipher();
    let backend = files(&dir.path().join("bucket"));
    let restored = files(&dir.path().join("restored"));
    put(&backend, &cipher, 1).await;
    put(&backend, &cipher, 2).await;
    let version = NOTES.list_versions(&backend, "a").await.unwrap().remove(0);
    let created_at = NOTES.created_at(&backend, &cipher, "a").await.unwrap();
    let archived_at = NOTES.version_timestamp(&backend, &cipher, "a", &version).await.unwrap();
    assert!(created_at.is_some() && archived_at.is_some());
    let bucket = dir.path().join("bucket");
    lose_counter(&bucket, &only_key(&backend, "notes/.created/").await);
    lose_counter(&bucket, &format!("notes/.history/a/{version}.meta.json"));

    let backups = || files(&dir.path().join("backups"));
    let (to, from) = (backups(), backups());
    let (source, destination) = (Source::new(&backend, &cipher), Destination::new(&to, &cipher));
    backup_collection(source, destination, &NOTES, "monday", BackupOptions::default())
        .await
        .unwrap();
    let (source, destination) = (Source::new(&from, &cipher), Destination::new(&restored, &cipher));
    restore_collection(source, destination, &NOTES, "monday", RestoreOptions::default())
        .await
        .unwrap();
    for backend in [&backend, &restored] {
        assert_eq!(NOTES.created_at(backend, &cipher, "a").await.unwrap(), created_at);
        let found = NOTES.version_timestamp(backend, &cipher, "a", &version).await.unwrap();
        assert_eq!(found, archived_at);
    }
}

/// Leaves a delete of `a` that is owed, with the entry there and without the counter
/// that says which version it is.
async fn owe_delete(dir: &Path, backend: &dyn Backend, cipher: &Cipher) {
    let body = std::fs::read(dir.join(ENTRY)).unwrap();
    NOTES.delete(backend, cipher, "a").await.unwrap();
    let (_, mut owed) = NOTES.list_tombstones(backend, cipher).await.unwrap().remove(0);
    owed.purge_state = PurgeState::Pending;
    let key = only_key(backend, "notes/.deleted/").await;
    let (_, etag) = backend.get(&key).await.unwrap();
    let stored = put_json(backend, &key, &owed, etag.as_deref(), cipher).await.unwrap();
    assert_eq!(stored, Cas::Ok);
    std::fs::write(dir.join(ENTRY), body).unwrap();
}

async fn assert_in_doubt(backend: &dyn Backend, cipher: &Cipher) {
    let now = GcConfig::default().with_tombstone_retry_age(Duration::ZERO);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let report = sweep(backend, cipher, &NOTES, &now).await.unwrap();
    assert_eq!((report.tombstones_purged_now, report.tombstones_in_doubt), (0, 1));
    let (_, tombstone) = NOTES.list_tombstones(backend, cipher).await.unwrap().remove(0);
    assert_eq!(tombstone.purge_state, PurgeState::Pending);
}

/// Whether it is the version deleted can't be told, so the delete is neither made nor
/// taken for done.
#[tokio::test]
async fn a_delete_it_is_owed_is_not_taken_for_done() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (files(dir.path()), cipher());
    put(&backend, &cipher, 1).await;
    owe_delete(dir.path(), &backend, &cipher).await;
    assert_in_doubt(&backend, &cipher).await;
    assert_eq!(get(&backend, &cipher).await, Some(1));

    assert_eq!(NOTES.delete(&backend, &cipher, "a").await.unwrap(), PurgeState::Purged);
    assert_eq!(get(&backend, &cipher).await, None);
}

#[tokio::test]
async fn rewriting_it_does_not_settle_the_delete_it_is_owed() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let mut ring = get_or_create_keyring(&backend, "p1", &HashMap::new()).await.unwrap();
    put(&backend, &ring.cipher().unwrap(), 1).await;
    owe_delete(dir.path(), &backend, &ring.cipher().unwrap()).await;
    rotate(&backend, &mut ring, "p2").await.unwrap();
    let cipher = ring.cipher().unwrap();
    let report = reencrypt(&backend, &ring, u64::MAX).await.unwrap();
    assert_eq!(report.skipped, [(ENTRY.to_string(), SkipReason::PendingDelete)]);
    assert_in_doubt(&backend, &cipher).await;

    let migrated = migrate_entries(&backend, &cipher, &NOTES, 1, "add ten", |old: u32| {
        Ok(Rewrite::Write(old + 10))
    });
    assert!(migrated.await.unwrap().is_clean());
    assert_eq!(get(&backend, &cipher).await, Some(11));
    assert_in_doubt(&backend, &cipher).await;

    // Somebody's own write is a new value, which that delete isn't for.
    put(&backend, &cipher, 5).await;
    NOTES.retry_pending_purge(&backend, &cipher, "a").await.unwrap();
    let (_, tombstone) = NOTES.list_tombstones(&backend, &cipher).await.unwrap().remove(0);
    assert_eq!(tombstone.purge_state, PurgeState::Purged);
    assert_eq!(get(&backend, &cipher).await, Some(5));
}

/// The migration gives it a number, and so does whoever repairs it by hand, but neither
/// makes it another version than the one deleted.
#[tokio::test]
async fn numbering_it_again_does_not_settle_the_delete_it_is_owed() {
    for how in ["by hand", "repaired", "moved"] {
        let dir = tempfile::tempdir().unwrap();
        let (mut backend, cipher) = (files(dir.path()), cipher());
        put(&backend, &cipher, 1).await;
        owe_delete(dir.path(), &backend, &cipher).await;
        if how == "moved" {
            let migrated = Command::new(env!("CARGO_BIN_EXE_s3db-local-migrate"))
                .arg(dir.path())
                .output()
                .unwrap();
            assert!(migrated.status.success(), "{migrated:?}");
            let root = dir.path().to_string_lossy().into_owned();
            backend = LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb));
        } else if how == "repaired" {
            assert_eq!(backend.repair_counters().await.unwrap().missing, [ENTRY]);
        } else {
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros();
            std::fs::write(dir.path().join(format!("{ENTRY}.s3dbrev")), now.to_string()).unwrap();
        }
        assert_in_doubt(&backend, &cipher).await;
        assert_eq!(get(&backend, &cipher).await, Some(1));

        let migrated = migrate_entries(&backend, &cipher, &NOTES, 1, "add ten", |old: u32| {
            Ok(Rewrite::Write(old + 10))
        });
        assert!(migrated.await.unwrap().is_clean());
        assert_in_doubt(&backend, &cipher).await;
        assert_eq!(get(&backend, &cipher).await, Some(11));

        // Somebody's own write is a new value, which that delete isn't for, also if it is
        // equal to the deleted one.
        put(&backend, &cipher, 1).await;
        assert!(NOTES.retry_pending_purge(&backend, &cipher, "a").await.unwrap());
        assert_eq!(get(&backend, &cipher).await, Some(1));
    }
}

/// Files that nobody stored through this crate are objects of this engine too, and an
/// empty one could be an entry cut short.
#[tokio::test]
async fn a_stray_empty_file_is_reported_and_keeps_the_old_key() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let mut ring = get_or_create_keyring(&backend, "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    put(&backend, &ring.cipher().unwrap(), 1).await;
    rotate(&backend, &mut ring, "p2").await.unwrap();
    let strays = [".gitkeep", "notes/.gitkeep"];
    for stray in strays {
        std::fs::write(dir.path().join(stray), b"").unwrap();
    }

    let report = reencrypt(&backend, &ring, u64::MAX).await.unwrap();
    assert_eq!(report.unreadable, strays);
    assert!(!report.is_complete());
    let refused = forget_key(&backend, &ring, &old).await.unwrap_err();
    assert!(format!("{refused:#}").contains(".gitkeep"), "{refused:#}");

    for stray in strays {
        std::fs::remove_file(dir.path().join(stray)).unwrap();
    }
    assert!(reencrypt(&backend, &ring, u64::MAX).await.unwrap().is_complete());
    forget_key(&backend, &ring, &old).await.unwrap();
}

/// Its place could be taken by a directory between the commit and the write.
#[tokio::test]
async fn the_lock_of_a_transaction_still_holds_its_key() {
    #[derive(serde::Serialize)]
    struct Lock {
        txn_id: &'static str,
        acquired_at_ms: u64,
    }
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (files(dir.path()), cipher());
    // The base64 of `data`.
    let key = ".conf/txn-update/.locks/ZGF0YQ.json";
    let lock = Lock {
        txn_id: "0123",
        acquired_at_ms: 1,
    };
    assert_eq!(put_json(&backend, key, &lock, None, &cipher).await.unwrap(), Cas::Ok);
    lose_counter(dir.path(), key);

    backend.put_cas("data/x", b"1".to_vec(), None).await.unwrap_err();
    let ops = || vec![UpdateOp::create("data".into(), &1i64).unwrap()];
    assert!(!run_update(&backend, &cipher, ops()).await.unwrap().is_committed());

    // Of a transaction with no record, so nobody else would release it.
    recover_stale_updates(&backend, &cipher, Duration::from_secs(60))
        .await
        .unwrap();
    assert!(!dir.path().join(key).exists());
    assert!(run_update(&backend, &cipher, ops()).await.unwrap().is_committed());
}
