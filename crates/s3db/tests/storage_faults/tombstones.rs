//! One tombstone per delete: which one counts, that none can take another's with
//! it, and that those of older releases, which shared a key, still work.

use super::LocalBackend;
use super::faulty::{Fault, Faulty, Op, Unconditional};
use s3db::backup::{
    BackupOptions, Destination, OnExisting, RestoreOptions, Source, backup_collection, restore_collection,
};
use s3db::gc::sweep;
use s3db::ttl::{expire_due, set_expiry};
use s3db::{
    Backend, Cas, Cipher, Collection, ExpiryConfig, GcConfig, GcReport, LocalEngine, LocalParams, PurgeState, Rewrite,
    get_json, put_json,
};
use serde_json::Value;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const USERS: Collection = Collection::new("users");
const ENTRY: &str = "users/a.json";
/// Where every delete of `a` up to v0.7.1 stored its tombstone.
const SHARED: &str = "users/.deleted/a.json";
const OWN: &str = "users/.deleted/.by-hash/*";

async fn write(backend: &dyn Backend, cipher: &Cipher, value: u32) {
    let (_, etag) = USERS.get::<u32>(backend, cipher, "a").await.unwrap();
    let cas = USERS.put(backend, cipher, "a", &value, etag.as_deref()).await.unwrap();
    assert_eq!(cas, Cas::Ok);
}

async fn value(backend: &dyn Backend, cipher: &Cipher) -> Option<u32> {
    USERS.get(backend, cipher, "a").await.unwrap().0
}

async fn delete(backend: &dyn Backend, cipher: &Cipher) {
    USERS.delete(backend, cipher, "a").await.unwrap();
}

async fn restore(backend: &dyn Backend, cipher: &Cipher) {
    USERS.restore::<u32>(backend, cipher, "a").await.unwrap();
}

async fn keys(backend: &dyn Backend) -> Vec<String> {
    let listed = backend.list_prefix("users/.deleted/").await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

/// The key of the only tombstone, and what it holds.
async fn only(backend: &dyn Backend, cipher: &Cipher) -> (String, Value) {
    let mut keys = keys(backend).await;
    assert_eq!(keys.len(), 1, "{keys:?}");
    let key = keys.remove(0);
    let (record, _) = get_json::<Value>(backend, &key, cipher).await.unwrap();
    (key, record)
}

async fn store(backend: &dyn Backend, cipher: &Cipher, key: &str, record: &Value) {
    assert_eq!(put_json(backend, key, record, None, cipher).await.unwrap(), Cas::Ok);
}

/// Makes the only tombstone be as v0.7.1 stored it.
async fn as_v0_7_1(backend: &dyn Backend, cipher: &Cipher) {
    let (key, mut record) = only(backend, cipher).await;
    let fields = record.as_object_mut().unwrap();
    for new in ["format", "name", "seen"] {
        fields.remove(new);
    }
    store(backend, cipher, SHARED, &record).await;
    backend.delete(&key).await.unwrap().ensure_complete().unwrap();
}

/// Makes the only tombstone be of a machine whose clock is an hour ahead.
async fn an_hour_ahead(backend: &dyn Backend, cipher: &Cipher) {
    let (key, record) = only(backend, cipher).await;
    let (dir, id) = key.rsplit_once('/').unwrap();
    let (at, unique) = id.split_once('-').unwrap();
    let at = u64::from_str_radix(at, 16).unwrap() + 3_600_000;
    store(backend, cipher, &format!("{dir}/{at:016x}-{unique}"), &record).await;
    backend.delete(&key).await.unwrap().ensure_complete().unwrap();
}

/// Sweeps with every pending tombstone due, and the settled ones once older than
/// `purge_age`.
async fn sweep_with(backend: &dyn Backend, cipher: &Cipher, purge_age: Duration) -> GcReport {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = GcConfig::default()
        .with_tombstone_retry_age(Duration::ZERO)
        .with_tombstone_purge_age(purge_age);
    sweep(backend, cipher, &USERS, &config).await.unwrap()
}

const MONTH: Duration = Duration::from_secs(30 * 24 * 3600);

#[tokio::test]
async fn without_conditional_deletes_old_tombstones_are_removed() {
    for of_v0_7_1 in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (inner, cipher) = Faulty::new(dir.path());
        write(inner.as_ref(), &cipher, 1).await;
        delete(inner.as_ref(), &cipher).await;
        if of_v0_7_1 {
            as_v0_7_1(inner.as_ref(), &cipher).await;
        }
        let backend = Unconditional(inner);

        assert_eq!(sweep_with(&backend, &cipher, MONTH).await, GcReport::default());
        let report = sweep_with(&backend, &cipher, Duration::ZERO).await;
        assert_eq!((report.tombstones_forgotten, report.tombstones_forget_failed), (1, 0));
        assert!(keys(&backend).await.is_empty());
    }
}

#[tokio::test]
async fn without_conditional_deletes_a_restore_removes_the_tombstone() {
    for of_v0_7_1 in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (inner, cipher) = Faulty::new(dir.path());
        write(inner.as_ref(), &cipher, 1).await;
        delete(inner.as_ref(), &cipher).await;
        if of_v0_7_1 {
            as_v0_7_1(inner.as_ref(), &cipher).await;
        }
        let backend = Unconditional(inner);

        restore(&backend, &cipher).await;
        assert_eq!(value(&backend, &cipher).await, Some(1));
        assert!(keys(&backend).await.is_empty(), "of v0.7.1: {of_v0_7_1}");
    }
}

#[tokio::test]
async fn without_conditional_deletes_a_tombstone_can_be_forgotten() {
    let dir = tempfile::tempdir().unwrap();
    let (inner, cipher) = Faulty::new(dir.path());
    write(inner.as_ref(), &cipher, 1).await;
    delete(inner.as_ref(), &cipher).await;
    let backend = Unconditional(inner);

    assert!(USERS.forget_tombstone(&backend, &cipher, "a").await.unwrap());
    assert!(keys(&backend).await.is_empty());
    assert!(!USERS.forget_tombstone(&backend, &cipher, "a").await.unwrap());
}

/// It answered `Ok` and left a live entry with a tombstone.
#[tokio::test]
async fn a_restore_that_cannot_remove_the_tombstone_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    write(backend.as_ref(), &cipher, 1).await;
    delete(backend.as_ref(), &cipher).await;

    backend.next(Op::DeleteCas, OWN, Fault::Fail);
    let failed = USERS.restore::<u32>(backend.as_ref(), &cipher, "a").await.unwrap_err();
    assert!(failed.to_string().contains("was restored"), "{failed:#}");
    assert!(!backend.has_faults());
    assert_eq!(value(backend.as_ref(), &cipher).await, Some(1));

    restore(backend.as_ref(), &cipher).await;
    assert_eq!(value(backend.as_ref(), &cipher).await, Some(1));
    assert!(keys(backend.as_ref()).await.is_empty());
}

#[tokio::test]
async fn each_delete_has_its_own_key_and_replaces_the_one_before() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    let mut seen = Vec::new();
    for round in 1..4 {
        write(b, &cipher, round).await;
        delete(b, &cipher).await;
        let (key, _) = only(b, &cipher).await;
        assert!(!seen.contains(&key), "{key}");
        seen.push(key);
    }
    restore(b, &cipher).await;
    assert_eq!(value(b, &cipher).await, Some(3));
    assert!(USERS.restore::<u32>(b, &cipher, "a").await.is_err(), "nothing left");
}

/// The second machine's clock is behind the first's.
#[tokio::test]
async fn the_last_delete_counts_whatever_the_clocks_say() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    write(b, &cipher, 1).await;
    delete(b, &cipher).await;
    an_hour_ahead(b, &cipher).await;
    let (first, record) = only(b, &cipher).await;
    write(b, &cipher, 2).await;
    delete(b, &cipher).await;
    let (second, _) = only(b, &cipher).await;
    assert!(second > first);

    // As when the second one died before it removed the first.
    store(b, &cipher, &first, &record).await;
    restore(b, &cipher).await;
    assert_eq!(value(b, &cipher).await, Some(2));
    assert!(keys(b).await.is_empty(), "the older one would be restored next");
}

/// A delete that died before it removed the tombstones it replaced.
#[tokio::test]
async fn a_sweep_removes_replaced_tombstones_and_keeps_the_last() {
    for of_v0_7_1 in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let b = backend.as_ref();
        write(b, &cipher, 1).await;
        delete(b, &cipher).await;
        if of_v0_7_1 {
            as_v0_7_1(b, &cipher).await;
        }
        let (first, record) = only(b, &cipher).await;
        b.delete(&first).await.unwrap().ensure_complete().unwrap();
        write(b, &cipher, 2).await;
        delete(b, &cipher).await;
        store(b, &cipher, &first, &record).await;

        let named = USERS.list_tombstones(b, &cipher).await.unwrap();
        assert_eq!(named.len(), 1, "one per name");
        let backend = Unconditional(backend);
        let report = sweep_with(&backend, &cipher, MONTH).await;
        assert_eq!((report.tombstones_replaced, report.tombstones_forgotten), (1, 0));
        restore(&backend, &cipher).await;
        assert_eq!(value(&backend, &cipher).await, Some(2), "of v0.7.1: {of_v0_7_1}");
    }
}

/// With the last one gone first, the entry could be restored to an older value.
#[tokio::test]
async fn the_last_tombstone_outlives_those_it_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    write(b, &cipher, 1).await;
    delete(b, &cipher).await;
    let (first, record) = only(b, &cipher).await;
    write(b, &cipher, 2).await;
    delete(b, &cipher).await;
    store(b, &cipher, &first, &record).await;

    backend.next(Op::DeleteCas, &first, Fault::Fail);
    let report = sweep_with(b, &cipher, Duration::ZERO).await;
    assert_eq!((report.tombstones_forgotten, report.tombstones_forget_failed), (0, 1));
    backend.next(Op::DeleteCas, &first, Fault::Fail);
    assert!(USERS.forget_tombstone(b, &cipher, "a").await.is_err());
    restore(b, &cipher).await;
    assert_eq!(value(b, &cipher).await, Some(2));
}

/// A delete of the first value stored its tombstone after that value was replaced
/// and the new one deleted, and then died: it is the later tombstone of the two.
async fn died_with_a_late_tombstone(backend: &Arc<Faulty>, cipher: &Arc<Cipher>) {
    write(backend.as_ref(), cipher, 1).await;
    let slow = backend.sibling();
    let (other, faulty, other_cipher) = (backend.sibling(), slow.clone(), cipher.clone());
    let (reached, waiting) = tokio::sync::oneshot::channel();
    let meanwhile = async move {
        write(other.as_ref(), &other_cipher, 2).await;
        delete(other.as_ref(), &other_cipher).await;
        let stop = async move {
            reached.send(()).unwrap();
            std::future::pending().await
        };
        faulty.next(Op::Get, ENTRY, Fault::After(Box::pin(stop)));
    };
    slow.next(Op::Put, OWN, Fault::After(Box::pin(meanwhile)));
    let users = USERS;
    tokio::select! {
        _ = users.delete(slow.as_ref(), cipher, "a") => panic!("it was meant to die"),
        _ = waiting => {}
    }
    let b = backend.as_ref();
    for key in keys(b).await {
        let (record, _) = get_json::<Value>(b, &key, cipher).await.unwrap();
        if record["purge_state"] == "Purged" {
            // The order of the late one is the time before its request was sent.
            let (dir, id) = key.rsplit_once('/').unwrap();
            store(b, cipher, &format!("{dir}/{:016x}-{}", 1, &id[17..]), &record).await;
            b.delete(&key).await.unwrap().ensure_complete().unwrap();
        }
    }
    let listed = keys(b).await;
    assert_eq!(listed.len(), 2);
    let (late, _) = get_json::<Value>(b, &listed[1], cipher).await.unwrap();
    assert_eq!(late["purge_state"], "Pending");
}

#[tokio::test]
async fn a_late_tombstone_of_an_older_value_does_not_count() {
    for sweeps in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        died_with_a_late_tombstone(&backend, &cipher).await;
        let b = backend.as_ref();
        for _ in 0..sweeps {
            assert!(sweep_with(b, &cipher, MONTH).await.is_complete());
        }
        restore(b, &cipher).await;
        assert_eq!(value(b, &cipher).await, Some(2), "after {sweeps} sweeps");
        assert!(keys(b).await.is_empty());
    }
}

/// It is removed instead of settled, which is done once too.
#[tokio::test]
async fn only_one_of_two_sweeps_at_once_counts_a_late_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    died_with_a_late_tombstone(&backend, &cipher).await;
    let b = backend.as_ref();
    let late = keys(b).await.remove(1);
    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let first = async move {
        let report = sweep_with(other.as_ref(), &other_cipher, MONTH).await;
        assert_eq!((report.tombstones_retried, report.tombstones_purged_now), (1, 1));
    };
    backend.next(Op::DeleteCas, &late, Fault::After(Box::pin(first)));

    let report = sweep_with(b, &cipher, MONTH).await;

    assert!(!backend.has_faults());
    assert_eq!(report, GcReport::default());
    restore(b, &cipher).await;
    assert_eq!(value(b, &cipher).await, Some(2));
}

/// The entry is created and deleted while a delete that found nothing records so.
#[tokio::test]
async fn a_delete_that_found_nothing_does_not_hide_another() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let meanwhile = async move {
        write(other.as_ref(), &other_cipher, 1).await;
        delete(other.as_ref(), &other_cipher).await;
        // On a machine whose clock is behind.
        let (key, record) = only(other.as_ref(), &other_cipher).await;
        let (dir, id) = key.rsplit_once('/').unwrap();
        let earlier = format!("{dir}/{:016x}-{}", 1, &id[17..]);
        store(other.as_ref(), &other_cipher, &earlier, &record).await;
        other.delete(&key).await.unwrap().ensure_complete().unwrap();
    };
    backend.next(Op::Put, OWN, Fault::After(Box::pin(meanwhile)));
    delete(backend.as_ref(), &cipher).await;
    assert!(!backend.has_faults());
    assert_eq!(keys(backend.as_ref()).await.len(), 2);

    restore(backend.as_ref(), &cipher).await;
    assert_eq!(value(backend.as_ref(), &cipher).await, Some(1));
}

/// With a key for each, every attempt could leave one more.
#[tokio::test]
async fn deletes_the_store_refuses_leave_one_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let (inner, cipher) = Faulty::new(dir.path());
    let backend = Unconditional(inner);
    write(&backend, &cipher, 1).await;
    for _ in 0..3 {
        assert!(USERS.delete(&backend, &cipher, "a").await.is_err());
        assert_eq!(keys(&backend).await.len(), 1);
    }
    set_expiry(&backend, &cipher, &USERS, "a", UNIX_EPOCH + Duration::from_secs(1))
        .await
        .unwrap();
    let mut soft = ExpiryConfig::default();
    soft.soft = true;
    for _ in 0..3 {
        let report = expire_due(&backend, &cipher, &USERS, SystemTime::now(), &soft)
            .await
            .unwrap();
        assert!(!report.is_complete(), "the store refuses the delete: {report:?}");
        assert_eq!(keys(&backend).await.len(), 1);
    }
    assert_eq!(value(&backend, &cipher).await, Some(1));
}

/// The refusal says nothing about the version the delete is for, which may be gone
/// all the same. The sweep retried such a delete for ever, with a warning each time.
#[tokio::test]
async fn a_refused_delete_is_settled_once_its_version_is_gone() {
    for of_v0_7_1 in [false, true] {
        for replaced in [false, true] {
            for by_sweep in [false, true] {
                let context = format!("v0.7.1: {of_v0_7_1}, replaced: {replaced}, sweep: {by_sweep}");
                let dir = tempfile::tempdir().unwrap();
                let (inner, cipher) = Faulty::new(dir.path());
                let backend = Unconditional(inner);
                write(&backend, &cipher, 1).await;
                assert!(USERS.delete(&backend, &cipher, "a").await.is_err());
                if of_v0_7_1 {
                    as_v0_7_1(&backend, &cipher).await;
                }
                // It is still owed while that version is there.
                let owed = sweep_with(&backend, &cipher, MONTH).await;
                assert_eq!(
                    (owed.tombstones_retried, owed.tombstones_purged_now),
                    (1, 0),
                    "{context}"
                );

                if replaced {
                    write(&backend, &cipher, 2).await;
                } else {
                    assert_eq!(backend.delete(ENTRY).await.unwrap().confirmed, 1);
                }
                if by_sweep {
                    let report = sweep_with(&backend, &cipher, MONTH).await;
                    let counts = (report.tombstones_retried, report.tombstones_purged_now);
                    assert_eq!(counts, (1, 1), "{context}");
                } else {
                    let settled = USERS.retry_pending_purge(&backend, &cipher, "a").await.unwrap();
                    assert!(settled, "{context}");
                }
                let report = sweep_with(&backend, &cipher, MONTH).await;
                assert_eq!(report, GcReport::default(), "{context}");
                assert_eq!(value(&backend, &cipher).await, replaced.then_some(2), "{context}");
            }
        }
    }
}

/// The name alone fits in a path component, and with `.json` after it doesn't.
#[tokio::test]
async fn a_name_as_long_as_a_file_name_can_be_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let cipher = Cipher::disabled();
    #[allow(deprecated)]
    let params = LocalParams::new(dir.path().to_str().unwrap(), LocalEngine::Files);
    let backend = LocalBackend::new(&params);
    let repos = Collection::new_with_suffix("repos", "/.conf/config.json");
    let name = format!("team/{}", "n".repeat(255));
    assert_eq!(repos.put(&backend, &cipher, &name, &1u32, None).await.unwrap(), Cas::Ok);

    repos.delete_without_archive(&backend, &cipher, &name).await.unwrap();
    assert_eq!(repos.get::<u32>(&backend, &cipher, &name).await.unwrap().0, None);
    let listed = repos.list_tombstones(&backend, &cipher).await.unwrap();
    assert_eq!((listed.len(), &listed[0].0), (1, &name));
    assert!(repos.forget_tombstone(&backend, &cipher, &name).await.unwrap());
}

#[tokio::test]
async fn an_unconfirmed_delete_of_v0_7_1_is_finished() {
    for by_sweep in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let b = backend.as_ref();
        write(b, &cipher, 1).await;
        backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
        assert!(USERS.delete(b, &cipher, "a").await.is_err());
        as_v0_7_1(b, &cipher).await;

        if by_sweep {
            let report = sweep_with(b, &cipher, MONTH).await;
            assert_eq!((report.tombstones_retried, report.tombstones_purged_now), (1, 1));
        } else {
            assert!(USERS.retry_pending_purge(b, &cipher, "a").await.unwrap());
        }
        assert_eq!(value(b, &cipher).await, None);
        let listed = USERS.list_tombstones(b, &cipher).await.unwrap();
        assert_eq!(listed[0].1.purge_state, PurgeState::Purged);
        restore(b, &cipher).await;
        assert_eq!(value(b, &cipher).await, Some(1));
        assert!(keys(b).await.is_empty());
    }
}

/// The migration changes the etag that the tombstone names.
#[tokio::test]
async fn a_migration_keeps_an_unconfirmed_delete_of_v0_7_1_owed() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    write(b, &cipher, 1).await;
    backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
    assert!(USERS.delete(b, &cipher, "a").await.is_err());
    as_v0_7_1(b, &cipher).await;
    let (_, before) = only(b, &cipher).await;

    let add = |old: u32| Ok(Rewrite::Write(old + 1));
    let migrated = s3db::migrate::migrate_entries::<u32, u32, _>(b, &cipher, &USERS, 1, "add", add).await;
    assert!(migrated.unwrap().is_clean());
    let (_, after) = only(b, &cipher).await;
    assert_ne!(after["restore_etag"], before["restore_etag"]);
    assert!(sweep_with(b, &cipher, MONTH).await.is_complete());
    assert_eq!(value(b, &cipher).await, None);
}

#[tokio::test]
async fn a_backup_takes_and_removes_tombstones_of_v0_7_1() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    write(b, &cipher, 1).await;
    delete(b, &cipher).await;
    as_v0_7_1(b, &cipher).await;
    let back_up = async |id: &str| {
        let (from, to) = (Source::new(b, &cipher), Destination::new(b, &cipher));
        let manifest = backup_collection(from, to, &USERS, id, BackupOptions::default()).await;
        manifest.unwrap().tombstone_count
    };
    let bring_back = async |id: &str| {
        let (from, to) = (Source::new(b, &cipher), Destination::new(b, &cipher));
        let options = RestoreOptions::default().on_existing(OnExisting::Overwrite);
        restore_collection(from, to, &USERS, id, options).await.unwrap();
    };
    assert_eq!(back_up("deleted").await, 1);
    restore(b, &cipher).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(back_up("live").await, 0);

    // The one of a delete since the backup goes, whichever release made it.
    delete(b, &cipher).await;
    as_v0_7_1(b, &cipher).await;
    bring_back("live").await;
    assert_eq!(value(b, &cipher).await, Some(1));
    assert!(keys(b).await.is_empty());

    // And the one in a backup leads back to the entry.
    let (_, etag) = b.get(ENTRY).await.unwrap();
    assert_eq!(b.delete_cas(ENTRY, &etag.unwrap()).await.unwrap(), Cas::Ok);
    bring_back("deleted").await;
    restore(b, &cipher).await;
    assert_eq!(value(b, &cipher).await, Some(1));
}
