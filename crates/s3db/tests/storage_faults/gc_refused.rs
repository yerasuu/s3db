//! What `gc::sweep` counts and leaves to the next one when the store refuses a
//! request, or somebody else gets there first.

use super::faulty::{Fault, Faulty, Op};
use s3db::gc::sweep;
use s3db::snapshot::forget_unreadable_leases;
use s3db::{
    Backend, Cas, Cipher, Collection, ErrorKind, GcConfig, GcReport, PurgeState, ReadSnapshot, get_json, put_json,
};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const WIDGETS: Collection = Collection::new("widgets");
const ENTRY: &str = "widgets/a.json";
const TOMBSTONE: &str = "widgets/.deleted/.by-hash/*";

async fn create(backend: &Faulty, cipher: &Cipher, value: u32) {
    assert_eq!(WIDGETS.put(backend, cipher, "a", &value, None).await.unwrap(), Cas::Ok);
}

/// Sweeps with every tombstone past both of its ages.
async fn sweep_now(backend: &Arc<Faulty>, cipher: &Cipher) -> GcReport {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = {
        let mut built = GcConfig::default();
        built.tombstone_retry_age = Duration::ZERO;
        built.tombstone_purge_age = Duration::ZERO;
        built
    };
    let report = sweep(backend.as_ref(), cipher, &WIDGETS, &config).await.unwrap();
    assert!(!backend.has_faults(), "the sweep never got to the injected fault");
    report
}

#[tokio::test]
async fn a_tombstone_the_store_refuses_to_delete_is_not_counted_as_forgotten() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    create(&backend, &cipher, 1).await;
    WIDGETS.delete(backend.as_ref(), &cipher, "a").await.unwrap();

    backend.next(Op::DeleteCas, TOMBSTONE, Fault::Fail);
    let refused = sweep_now(&backend, &cipher).await;

    assert_eq!((refused.tombstones_forgotten, refused.tombstones_forget_failed), (0, 1));
    assert_eq!(
        WIDGETS.list_tombstones(backend.as_ref(), &cipher).await.unwrap().len(),
        1
    );
    assert_eq!(sweep_now(&backend, &cipher).await.tombstones_forgotten, 1);
}

#[tokio::test]
async fn a_tombstone_replaced_by_a_later_delete_is_not_counted_as_forgotten() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    create(&backend, &cipher, 1).await;
    WIDGETS.delete(backend.as_ref(), &cipher, "a").await.unwrap();

    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let delete_again = async move {
        create(&other, &other_cipher, 2).await;
        WIDGETS.delete(other.as_ref(), &other_cipher, "a").await.unwrap();
    };
    backend.next(Op::DeleteCas, TOMBSTONE, Fault::After(Box::pin(delete_again)));
    let report = sweep_now(&backend, &cipher).await;

    // It is gone, and the later delete is who took it away.
    assert_eq!(report.tombstones_forgotten, 0);
    WIDGETS.restore::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
    let restored = WIDGETS.get::<u32>(backend.as_ref(), &cipher, "a").await.unwrap().0;
    assert_eq!(restored, Some(2));
}

#[tokio::test]
async fn forgetting_a_tombstone_says_whether_it_was_removed() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    owe_a_delete(b, &cipher).await;
    assert!(!WIDGETS.forget_tombstone(b, &cipher, "a").await.unwrap(), "still owed");
    WIDGETS.delete(b, &cipher, "a").await.unwrap();

    backend.next(Op::DeleteCas, TOMBSTONE, Fault::Fail);
    assert!(WIDGETS.forget_tombstone(b, &cipher, "a").await.is_err());
    assert!(WIDGETS.forget_tombstone(b, &cipher, "a").await.unwrap());
    assert!(
        !WIDGETS.forget_tombstone(b, &cipher, "a").await.unwrap(),
        "already gone"
    );
}

/// Leaves the delete of `a` owed, its entry still there.
async fn owe_a_delete(backend: &Faulty, cipher: &Cipher) {
    create(backend, cipher, 1).await;
    backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
    assert!(WIDGETS.delete(backend, cipher, "a").await.is_err());
}

#[tokio::test]
async fn a_purge_undone_before_it_is_recorded_is_not_counted() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    owe_a_delete(&backend, &cipher).await;

    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let restore = async move {
        WIDGETS
            .restore::<u32>(other.as_ref(), &other_cipher, "a")
            .await
            .unwrap()
    };
    backend.next(Op::Put, TOMBSTONE, Fault::After(Box::pin(restore)));
    let report = sweep_now(&backend, &cipher).await;

    assert_eq!((report.tombstones_retried, report.tombstones_purged_now), (1, 0));
    let restored = WIDGETS.get::<u32>(backend.as_ref(), &cipher, "a").await.unwrap().0;
    assert_eq!(restored, Some(1));
}

#[tokio::test]
async fn a_purge_another_sweep_recorded_first_is_settled() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    owe_a_delete(&backend, &cipher).await;

    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let retry = async move {
        let settled = WIDGETS.retry_pending_purge(other.as_ref(), &other_cipher, "a").await;
        assert!(settled.unwrap());
    };
    backend.next(Op::Put, TOMBSTONE, Fault::After(Box::pin(retry)));

    assert!(
        WIDGETS
            .retry_pending_purge(backend.as_ref(), &cipher, "a")
            .await
            .unwrap()
    );
    assert!(!backend.has_faults());
    let tombstones = WIDGETS.list_tombstones(backend.as_ref(), &cipher).await.unwrap();
    assert_eq!(tombstones[0].1.purge_state, PurgeState::Purged);
}

/// Overwrites `a` and returns the archived version and its key.
async fn archive_one(backend: &Faulty, cipher: &Cipher) -> (String, String) {
    create(backend, cipher, 1).await;
    let etag = backend.get(ENTRY).await.unwrap().1.unwrap();
    assert_eq!(
        WIDGETS.put(backend, cipher, "a", &2u32, Some(&etag)).await.unwrap(),
        Cas::Ok
    );
    let archive = format!("widgets/.history/a/{etag}.json");
    (etag, archive)
}

/// Sweeps with every archived version past its age.
async fn prune_now(backend: &Faulty, cipher: &Cipher) -> (usize, usize) {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = {
        let mut built = GcConfig::default();
        built.history_max_age = Some(Duration::ZERO);
        built
    };
    let report = sweep(backend, cipher, &WIDGETS, &config).await.unwrap();
    assert!(!backend.has_faults(), "the sweep never got to the injected fault");
    (report.history_versions_pruned, report.history_versions_prune_failed)
}

#[tokio::test]
async fn a_version_the_store_does_not_delete_is_pruned_by_the_next_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let (version, archive) = archive_one(&backend, &cipher).await;

    backend.next(Op::Delete, &archive, Fault::Fail);
    assert_eq!(prune_now(&backend, &cipher).await, (0, 1));
    assert_eq!(WIDGETS.list_versions(backend.as_ref(), "a").await.unwrap(), [version]);

    assert_eq!(prune_now(&backend, &cipher).await, (1, 0));
    assert!(WIDGETS.list_versions(backend.as_ref(), "a").await.unwrap().is_empty());
}

#[tokio::test]
async fn forgetting_a_version_says_whether_it_was_removed() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    let (version, archive) = archive_one(b, &cipher).await;
    let time = async || WIDGETS.version_timestamp(b, &cipher, "a", &version).await.unwrap();

    backend.next(Op::Delete, &archive, Fault::Fail);
    assert!(WIDGETS.forget_history_version(b, "a", &version).await.is_err());
    assert!(time().await.is_some());

    assert!(WIDGETS.forget_history_version(b, "a", &version).await.unwrap());
    assert_eq!(time().await, None);
    assert!(
        !WIDGETS.forget_history_version(b, "a", &version).await.unwrap(),
        "already gone"
    );
}

/// As when the delete of the value landed and only its reply was lost.
#[tokio::test]
async fn forgetting_a_version_that_is_gone_removes_the_time_it_left() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    let (version, archive) = archive_one(b, &cipher).await;
    b.delete(&archive).await.unwrap().ensure_complete().unwrap();

    assert!(!WIDGETS.forget_history_version(b, "a", &version).await.unwrap());
    let time = WIDGETS.version_timestamp(b, &cipher, "a", &version).await.unwrap();
    assert_eq!(time, None);
}

/// Unlike one that can't be read, the next sweep may well find what it protects.
#[tokio::test]
async fn a_lease_the_store_does_not_return_fails_only_a_sweep_that_prunes_history() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let snapshot = ReadSnapshot::open(backend.as_ref(), &cipher, Duration::from_secs(300))
        .await
        .unwrap();
    let lease = format!(".conf/snapshots/{}.json", snapshot.snapshot_id());
    archive_one(&backend, &cipher).await;
    let config = GcConfig::default().with_history_max_age(Some(Duration::ZERO));

    backend.next(Op::Get, &lease, Fault::Fail);
    assert!(sweep(backend.as_ref(), &cipher, &WIDGETS, &config).await.is_err());
    assert_eq!(
        WIDGETS.list_versions(backend.as_ref(), "a").await.unwrap().len(),
        1,
        "nothing told that the snapshot doesn't need it"
    );

    backend.next(Op::Get, &lease, Fault::Fail);
    let report = sweep_now(&backend, &cipher).await;
    assert_eq!(report.snapshot_leases_unreadable, 0);
}

#[tokio::test]
async fn an_unreadable_lease_the_store_refuses_to_delete_is_an_error_and_the_next_one_goes() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let leases = [1, 2].map(|n| format!(".conf/snapshots/{n}-1-0123456789abcdef0123456789abcdef.json"));
    for lease in &leases {
        assert_eq!(
            backend.put_cas(lease, b"damaged".to_vec(), None).await.unwrap(),
            Cas::Ok
        );
    }
    let forget = async || forget_unreadable_leases(backend.as_ref(), &cipher, &GcConfig::default()).await;

    backend.next(Op::Delete, &leases[0], Fault::Fail);
    assert_eq!(ErrorKind::of(&forget().await.unwrap_err()), ErrorKind::Unconfirmed);
    let left = backend.list_prefix(".conf/snapshots/").await.unwrap();
    assert_eq!(left.len(), 1);
    // Not an answer about what is in the lease.
    backend.next(Op::Get, &leases[0], Fault::Fail);
    assert!(forget().await.is_err());
    assert_eq!(forget().await.unwrap(), 1);
}

/// Unlike a damaged one, it may be read the next time, and nothing is known of it.
#[tokio::test]
async fn a_tombstone_the_store_does_not_return_is_an_error_of_the_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    create(&backend, &cipher, 1).await;
    WIDGETS.delete(backend.as_ref(), &cipher, "a").await.unwrap();

    backend.next(Op::Get, TOMBSTONE, Fault::Fail);
    let failed = sweep(backend.as_ref(), &cipher, &WIDGETS, &GcConfig::default()).await;

    let error = failed.unwrap_err();
    assert!(format!("{error:#}").contains("injected"), "{error:#}");
    assert!(sweep_now(&backend, &cipher).await.is_complete());
}

/// It could be read when the sweep began, so it is found out by the retry of its delete.
#[tokio::test]
async fn a_tombstone_damaged_while_it_is_settled_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    create(&backend, &cipher, 1).await;
    backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
    WIDGETS.delete(backend.as_ref(), &cipher, "a").await.unwrap_err();
    let (tombstone, _) = backend.list_prefix("widgets/.deleted/").await.unwrap().remove(0);

    let (other, key) = (backend.sibling(), tombstone.clone());
    let damage = async move {
        let (_, etag) = other.get(&key).await.unwrap();
        assert_eq!(
            other.put_cas(&key, b"damaged".to_vec(), etag.as_deref()).await.unwrap(),
            Cas::Ok
        );
    };
    backend.next(Op::Put, TOMBSTONE, Fault::After(Box::pin(damage)));
    let report = sweep_now(&backend, &cipher).await;

    assert!(!report.is_complete());
    assert_eq!(report.unreadable.total(), 1, "{report:?}");
    assert_eq!(
        (&report.unreadable.kept()[0].key, report.unreadable.kept()[0].kind),
        (&tombstone, ErrorKind::Corrupt)
    );
}

/// The store gives it, so only opening it to finish the delete tells.
#[tokio::test]
async fn an_entry_that_cannot_be_opened_is_reported_by_the_retry_of_its_delete() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    owe_a_delete(&backend, &cipher).await;
    let (_, etag) = backend.get(ENTRY).await.unwrap();
    assert_eq!(
        backend
            .put_cas(ENTRY, b"damaged".to_vec(), etag.as_deref())
            .await
            .unwrap(),
        Cas::Ok
    );

    let report = sweep_now(&backend, &cipher).await;

    assert_eq!((report.tombstones_retried, report.tombstones_purged_now), (1, 0));
    assert_eq!(report.unreadable.total(), 1, "{report:?}");
    assert_eq!(
        (
            report.unreadable.kept()[0].key.as_str(),
            report.unreadable.kept()[0].kind
        ),
        (ENTRY, ErrorKind::Corrupt)
    );
    assert_eq!(backend.get(ENTRY).await.unwrap().0, b"damaged");
}

/// Nothing is known of an entry that the store doesn't give this time.
#[tokio::test]
async fn an_entry_the_store_does_not_return_is_not_reported_as_unreadable() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    owe_a_delete(&backend, &cipher).await;

    backend.next(Op::Get, ENTRY, Fault::Fail);
    let report = sweep_now(&backend, &cipher).await;

    assert_eq!((report.tombstones_retried, report.tombstones_purged_now), (1, 0));
    assert!(report.unreadable.is_empty(), "{report:?}");
}

#[tokio::test]
async fn a_damaged_tombstone_of_an_earlier_delete_is_reported_until_it_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    create(&backend, &cipher, 1).await;
    WIDGETS.delete(backend.as_ref(), &cipher, "a").await.unwrap();
    let (last, _) = backend.list_prefix("widgets/.deleted/").await.unwrap().remove(0);
    let (dir_key, _) = last.rsplit_once('/').unwrap();
    let earlier = format!("{dir_key}/{:016x}-{:016x}.json", 1, 1);
    assert_eq!(
        backend.put_cas(&earlier, b"damaged".to_vec(), None).await.unwrap(),
        Cas::Ok
    );

    backend.next(Op::DeleteCas, &earlier, Fault::Fail);
    let refused = sweep_now(&backend, &cipher).await;
    assert_eq!(refused.tombstones_forget_failed, 1);
    let keys: Vec<_> = refused.unreadable.iter().map(|left| &left.key).collect();
    assert_eq!(keys, [&earlier]);

    let removed = sweep_now(&backend, &cipher).await;
    assert_eq!(removed.tombstones_replaced, 1);
    assert!(removed.is_complete(), "{removed:?}");
}

/// Stores a copy of the only tombstone there is as that of a delete before it, and returns
/// the keys of both, the earlier first.
async fn copy_as_earlier(backend: &Faulty, cipher: &Cipher) -> [String; 2] {
    let (last, _) = backend.list_prefix("widgets/.deleted/").await.unwrap().remove(0);
    let (record, _) = get_json::<Value>(backend, &last, cipher).await.unwrap();
    let (dir_key, _) = last.rsplit_once('/').unwrap();
    let earlier = format!("{dir_key}/{:016x}-{:016x}.json", 1, 1);
    let stored = put_json(backend, &earlier, &record, None, cipher).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    [earlier, last]
}

/// It doesn't decide anything, and the sweep still couldn't tell what to do about it.
#[tokio::test]
async fn an_earlier_tombstone_the_store_does_not_return_is_an_error_of_the_sweep() {
    for is_last_going in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        create(&backend, &cipher, 1).await;
        WIDGETS.delete(backend.as_ref(), &cipher, "a").await.unwrap();
        let [earlier, last] = copy_as_earlier(&backend, &cipher).await;

        backend.next(Op::Get, &earlier, Fault::Fail);
        if is_last_going {
            let (other, key) = (backend.sibling(), last.clone());
            let remove = async move { other.delete(&key).await.unwrap().ensure_complete().unwrap() };
            backend.next(Op::Get, &last, Fault::After(Box::pin(remove)));
        }
        let swept = sweep(backend.as_ref(), &cipher, &WIDGETS, &GcConfig::default()).await;

        assert!(!backend.has_faults(), "the sweep never got to the injected fault");
        let error = swept.expect_err("the report would say that it is complete");
        assert!(format!("{error:#}").contains("injected"), "{error:#}");
        let again = sweep_now(&backend, &cipher).await;
        assert!(again.is_complete(), "{again:?}");
        assert_eq!(again.tombstones_replaced, usize::from(!is_last_going));
    }
}

/// What is wrong with a record that a delete depends on.
#[derive(Debug, Clone, Copy)]
enum Unusable {
    Damaged,
    NewerFormat,
}

/// Puts such a record at `key`, whatever is there, and returns the error it is due.
async fn spoil(backend: &Faulty, cipher: &Cipher, key: &str, how: Unusable) -> ErrorKind {
    let (_, etag) = backend.get(key).await.unwrap();
    let (stored, kind) = match how {
        Unusable::Damaged => {
            let stored = backend.put_cas(key, b"damaged".to_vec(), etag.as_deref()).await;
            (stored, ErrorKind::Corrupt)
        }
        Unusable::NewerFormat => {
            let newer = json!({ "format": 99 });
            let stored = put_json(backend, key, &newer, etag.as_deref(), cipher).await;
            (stored, ErrorKind::Config)
        }
    };
    assert_eq!(stored.unwrap(), Cas::Ok);
    kind
}

/// Leaves a delete owed that only one of these records keeps from being finished, and
/// checks that sweeps say which one until it is gone.
async fn assert_blocked_by(key: &str, how: Unusable) {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    owe_a_delete(b, &cipher).await;
    let key = if key == "time" {
        let history = b.list_prefix("widgets/.history/a/").await.unwrap();
        let mut keys = history.into_iter().map(|(key, _)| key);
        keys.find(|key| key.ends_with(".meta.json")).unwrap()
    } else {
        // Somebody else's value: only the records tell that it isn't the deleted one.
        let (_, etag) = b.get(ENTRY).await.unwrap();
        let stored = put_json(b, ENTRY, &2u32, etag.as_deref(), &cipher).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
        key.to_string()
    };
    let kind = spoil(b, &cipher, &key, how).await;

    for _ in 0..2 {
        let report = sweep_now(&backend, &cipher).await;
        assert_eq!(
            (report.tombstones_retried, report.tombstones_purged_now),
            (1, 0),
            "{key}"
        );
        let left: Vec<_> = report
            .unreadable
            .iter()
            .map(|left| (left.key.as_str(), left.kind))
            .collect();
        assert_eq!(left, [(key.as_str(), kind)], "{how:?}");
    }

    b.delete(&key).await.unwrap().ensure_complete().unwrap();
    let report = sweep_now(&backend, &cipher).await;
    assert_eq!(report.tombstones_purged_now, 1, "{key}");
    assert!(report.is_complete(), "{key}: {report:?}");
}

#[tokio::test]
async fn a_record_that_keeps_a_delete_from_being_finished_is_reported() {
    let recent = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis();
    for key in [
        "widgets/.schema.json".to_string(),
        format!("widgets/.rewrites/{recent:020}.json"),
        "widgets/.rewrites/pruned.json".to_string(),
        format!(".conf/reencrypted/{recent:020}.json"),
        ".conf/reencrypted/pruned.json".to_string(),
    ] {
        for how in [Unusable::Damaged, Unusable::NewerFormat] {
            assert_blocked_by(&key, how).await;
        }
    }
}

/// What the report advises, since without the record the entry would pass for another.
#[tokio::test]
async fn deleting_the_entry_again_finishes_a_delete_that_a_damaged_record_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    owe_a_delete(b, &cipher).await;
    let (_, etag) = b.get(ENTRY).await.unwrap();
    let stored = put_json(b, ENTRY, &2u32, etag.as_deref(), &cipher).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    spoil(b, &cipher, ".conf/reencrypted/pruned.json", Unusable::Damaged).await;
    assert_eq!(sweep_now(&backend, &cipher).await.unreadable.total(), 1);

    assert_eq!(WIDGETS.delete(b, &cipher, "a").await.unwrap(), PurgeState::Purged);

    let report = sweep_now(&backend, &cipher).await;
    assert!(report.is_complete(), "{report:?}");
    assert!(b.get(ENTRY).await.unwrap().1.is_none());
}

/// Damaged ones are passed over instead: what they say can be done without.
#[tokio::test]
async fn a_newer_time_that_keeps_a_delete_from_being_finished_is_reported() {
    for key in ["widgets/.created/a.json", "time"] {
        assert_blocked_by(key, Unusable::NewerFormat).await;
    }
}

/// Leaves the deletes of `a` and `b` owed, and returns the key of the tombstone of `a`,
/// which a sweep comes to first.
async fn owe_two_deletes(backend: &Faulty, cipher: &Cipher) -> String {
    owe_a_delete(backend, cipher).await;
    let (tombstone, _) = backend.list_prefix("widgets/.deleted/").await.unwrap().remove(0);
    assert_eq!(WIDGETS.put(backend, cipher, "b", &1u32, None).await.unwrap(), Cas::Ok);
    backend.next(Op::DeleteCas, "widgets/b.json", Fault::Fail);
    assert!(WIDGETS.delete(backend, cipher, "b").await.is_err());
    tombstone
}

/// The entry is gone by then, so the next sweep only has that left to do.
#[tokio::test]
async fn a_finished_delete_the_store_does_not_record_is_left_for_the_next_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let tombstone = owe_two_deletes(&backend, &cipher).await;

    backend.next(Op::Put, &tombstone, Fault::Fail);
    let report = sweep_now(&backend, &cipher).await;

    assert_eq!((report.tombstones_retried, report.tombstones_purged_now), (2, 1));
    assert!(report.unreadable.is_empty(), "{report:?}");
    let next = sweep_now(&backend, &cipher).await;
    assert_eq!((next.tombstones_retried, next.tombstones_purged_now), (1, 1));
    assert!(next.is_complete(), "{next:?}");
}

/// It is removed instead of recorded, or it would pass for the last delete.
#[tokio::test]
async fn a_finished_delete_that_was_not_the_last_does_not_stop_the_sweep_if_its_tombstone_stays() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let tombstone = owe_two_deletes(&backend, &cipher).await;
    let (mut confirmed, _) = get_json::<Value>(backend.as_ref(), &tombstone, &cipher).await.unwrap();
    confirmed["restore_etag"] = json!("another");
    confirmed["purge_state"] = json!(PurgeState::Purged);
    let (dir_key, _) = tombstone.rsplit_once('/').unwrap();
    let unseen = format!("{dir_key}/{:016x}-{:016x}.json", 1, 1);
    let stored = put_json(backend.as_ref(), &unseen, &confirmed, None, &cipher).await;
    assert_eq!(stored.unwrap(), Cas::Ok);

    backend.next(Op::DeleteCas, &tombstone, Fault::Fail);
    let report = sweep_now(&backend, &cipher).await;

    assert_eq!((report.tombstones_retried, report.tombstones_purged_now), (2, 1));
    let next = sweep_now(&backend, &cipher).await;
    assert_eq!((next.tombstones_retried, next.tombstones_purged_now), (1, 1));
}

/// Somebody else wrote it meanwhile, and nothing tells what.
#[tokio::test]
async fn a_tombstone_the_store_does_not_return_once_its_delete_is_finished_fails_the_sweep_at_its_end() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let tombstone = owe_two_deletes(&backend, &cipher).await;

    let (ours, other, key, other_cipher) = (backend.clone(), backend.sibling(), tombstone.clone(), cipher.clone());
    let write_again = async move {
        let (record, etag) = get_json::<Value>(other.as_ref(), &key, &other_cipher).await.unwrap();
        let stored = put_json(other.as_ref(), &key, &record, etag.as_deref(), &other_cipher).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
        ours.next(Op::Get, &key, Fault::Fail);
    };
    backend.next(Op::Put, &tombstone, Fault::After(Box::pin(write_again)));
    let config = GcConfig::default().with_tombstone_retry_age(Duration::ZERO);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let swept = sweep(backend.as_ref(), &cipher, &WIDGETS, &config).await;

    assert!(!backend.has_faults(), "the sweep never got to the injected fault");
    let error = swept.unwrap_err();
    assert!(format!("{error:#}").contains("injected"), "{error:#}");
    let next = sweep_now(&backend, &cipher).await;
    assert_eq!(
        (next.tombstones_retried, next.tombstones_purged_now),
        (1, 1),
        "the sweep stopped before the other delete"
    );
}

/// Only that version of s3db can tell what it says, and the sweep goes on.
#[tokio::test]
async fn a_tombstone_a_newer_version_writes_while_its_delete_is_finished_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let tombstone = owe_two_deletes(&backend, &cipher).await;

    let (other, key, other_cipher) = (backend.sibling(), tombstone.clone(), cipher.clone());
    let upgrade = async move {
        spoil(&other, &other_cipher, &key, Unusable::NewerFormat).await;
    };
    backend.next(Op::Put, &tombstone, Fault::After(Box::pin(upgrade)));
    let report = sweep_now(&backend, &cipher).await;

    assert_eq!((report.tombstones_retried, report.tombstones_purged_now), (2, 1));
    assert_eq!(report.unreadable.total(), 1, "{report:?}");
    assert_eq!(
        (&report.unreadable.kept()[0].key, report.unreadable.kept()[0].kind),
        (&tombstone, ErrorKind::Config)
    );
}
