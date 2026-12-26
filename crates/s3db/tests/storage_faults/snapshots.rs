use crate::faulty::{Fault, Faulty, Op};
use s3db::backup::{BackupOptions, Destination, RestoreOptions, Source, backup_collection, restore_collection};
use s3db::gc::{GcConfig, sweep};
use s3db::{Backend, Cas, Cipher, Collection, ReadSnapshot, get_json, put_json};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

const USERS: Collection = Collection::new("users");
const ENTRY: &str = "users/a.json";
const CREATED: &str = "users/.created/a.json";

/// Record times are in milliseconds: this puts the next one strictly later.
async fn tick() {
    tokio::time::sleep(Duration::from_millis(5)).await;
}

async fn etag(backend: &Faulty) -> Option<String> {
    backend.get(ENTRY).await.unwrap().1
}

async fn put(backend: &Faulty, cipher: &Cipher, value: u32) {
    let etag = etag(backend).await;
    let cas = USERS.put(backend, cipher, "a", &value, etag.as_deref()).await.unwrap();
    assert_eq!(cas, Cas::Ok);
    tick().await;
}

async fn delete(backend: &Faulty, cipher: &Cipher) {
    USERS.delete(backend, cipher, "a").await.unwrap();
    tick().await;
}

async fn restore(backend: &Faulty, cipher: &Cipher) {
    USERS.restore::<u32>(backend, cipher, "a").await.unwrap();
    tick().await;
}

async fn open(backend: &Faulty, cipher: &Cipher) -> ReadSnapshot {
    let snapshot = ReadSnapshot::open(backend, cipher, Duration::from_secs(60))
        .await
        .unwrap();
    tick().await;
    snapshot
}

async fn seen(snapshot: &ReadSnapshot, backend: &Faulty, cipher: &Cipher) -> Option<u32> {
    snapshot.get(backend, cipher, &USERS, "a").await.unwrap()
}

#[tokio::test]
async fn a_value_written_while_a_snapshot_is_being_read_is_not_in_it() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    put(&backend, &cipher, 1).await;
    let snapshot = open(&backend, &cipher).await;

    let (other, other_cipher) = (backend.sibling(), Arc::clone(&cipher));
    let overwrites = async move { put(&other, &other_cipher, 2).await };
    backend.next(Op::Get, CREATED, Fault::After(Box::pin(overwrites)));

    assert_eq!(seen(&snapshot, &backend, &cipher).await, Some(1));
    assert!(!backend.has_faults(), "the race was never set up");
}

#[tokio::test]
async fn a_failed_overwrite_does_not_date_the_one_that_lands_later() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    put(&backend, &cipher, 1).await;
    let old = etag(&backend).await;
    backend.next(Op::Put, ENTRY, Fault::Fail);
    let failed = USERS.put(backend.as_ref(), &cipher, "a", &2u32, old.as_deref()).await;
    assert!(failed.is_err());
    tick().await;

    let snapshot = open(&backend, &cipher).await;
    put(&backend, &cipher, 3).await;

    assert_eq!(seen(&snapshot, &backend, &cipher).await, Some(1));
    assert_eq!(seen(&open(&backend, &cipher).await, &backend, &cipher).await, Some(3));
}

#[tokio::test]
async fn a_failed_delete_does_not_date_the_one_that_lands_later() {
    for by_sweep in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        put(&backend, &cipher, 1).await;
        backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
        assert!(USERS.delete(backend.as_ref(), &cipher, "a").await.is_err());
        tick().await;
        assert!(etag(&backend).await.is_some(), "its delete is still owed");

        let snapshot = open(&backend, &cipher).await;
        if by_sweep {
            let config = {
                let mut built = GcConfig::default();
                built.tombstone_retry_age = Duration::ZERO;
                built
            };
            let report = sweep(backend.as_ref(), &cipher, &USERS, &config).await.unwrap();
            assert_eq!(report.tombstones_purged_now, 1);
        } else {
            delete(&backend, &cipher).await;
        }
        assert_eq!(etag(&backend).await, None);

        assert_eq!(seen(&snapshot, &backend, &cipher).await, Some(1), "sweep: {by_sweep}");
    }
}

/// The writer that loses finds the time the winner recorded, and by then a
/// snapshot may rely on it.
#[tokio::test]
async fn a_losing_overwrite_does_not_move_the_time_of_the_one_that_won() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    put(&backend, &cipher, 1).await;
    let old = etag(&backend).await.unwrap();

    let (other, other_cipher) = (backend.sibling(), Arc::clone(&cipher));
    let (opened, snapshot) = tokio::sync::oneshot::channel();
    let wins = async move {
        put(&other, &other_cipher, 2).await;
        let _ = opened.send(open(&other, &other_cipher).await);
    };
    let record = format!("users/.history/a/{old}.meta.json");
    backend.next(Op::Put, &record, Fault::After(Box::pin(wins)));
    let lost = USERS
        .put(backend.as_ref(), &cipher, "a", &3u32, Some(&old))
        .await
        .unwrap();
    assert_eq!(lost, Cas::Conflict);

    let snapshot = snapshot.await.unwrap();
    assert_eq!(seen(&snapshot, &backend, &cipher).await, Some(2));
}

/// Without the time of the version it replaces, no snapshot could tell the new
/// value from the one that was there before.
#[tokio::test]
async fn an_overwrite_that_cannot_date_the_old_version_leaves_it() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    put(&backend, &cipher, 1).await;
    let old = etag(&backend).await.unwrap();
    let snapshot = open(&backend, &cipher).await;
    backend.next(Op::Put, &format!("users/.history/a/{old}.meta.json"), Fault::Fail);

    let failed = USERS.put(backend.as_ref(), &cipher, "a", &2u32, Some(&old)).await;
    assert!(failed.is_err());
    put(&backend, &cipher, 2).await;
    assert_eq!(seen(&snapshot, &backend, &cipher).await, Some(1));
}

#[tokio::test]
async fn a_snapshot_of_a_deleted_entry_does_not_show_what_replaced_it() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let before = open(&backend, &cipher).await;
    put(&backend, &cipher, 1).await;
    let first = open(&backend, &cipher).await;
    let created_at = USERS.created_at(backend.as_ref(), &cipher, "a").await.unwrap();
    delete(&backend, &cipher).await;
    let between = open(&backend, &cipher).await;
    put(&backend, &cipher, 2).await;
    let second = open(&backend, &cipher).await;

    // The successor live, then archived by an overwrite, then by a delete.
    for step in 0..3 {
        match step {
            0 => {}
            1 => put(&backend, &cipher, 3).await,
            _ => delete(&backend, &cipher).await,
        }
        assert_eq!(seen(&before, &backend, &cipher).await, None, "step {step}");
        assert_eq!(seen(&first, &backend, &cipher).await, Some(1), "step {step}");
        assert_eq!(seen(&between, &backend, &cipher).await, None, "step {step}");
        assert_eq!(seen(&second, &backend, &cipher).await, Some(2), "step {step}");
    }
    assert_eq!(
        USERS.created_at(backend.as_ref(), &cipher, "a").await.unwrap(),
        created_at,
        "still the first creation"
    );
}

#[tokio::test]
async fn a_snapshot_of_a_deleted_entry_does_not_show_it_restored() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    put(&backend, &cipher, 1).await;
    let first = open(&backend, &cipher).await;
    delete(&backend, &cipher).await;
    let between = open(&backend, &cipher).await;
    restore(&backend, &cipher).await;
    let restored = open(&backend, &cipher).await;

    for overwritten in [false, true] {
        if overwritten {
            put(&backend, &cipher, 2).await;
        }
        assert_eq!(seen(&first, &backend, &cipher).await, Some(1));
        assert_eq!(seen(&between, &backend, &cipher).await, None);
        assert_eq!(seen(&restored, &backend, &cipher).await, Some(1));
    }
}

/// The records as v0.6.3 stores them.
#[derive(Debug, Default, Serialize, Deserialize)]
struct OldCreated {
    created_at_ms: u64,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct OldArchived {
    archived_at_ms: u64,
}

#[tokio::test]
async fn records_without_a_creation_time_per_version_still_work() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    put(&backend, &cipher, 1).await;
    let first = etag(&backend).await.unwrap();
    let first_snapshot = open(&backend, &cipher).await;
    put(&backend, &cipher, 2).await;

    // Rewritten in the old format, which must also be able to read the new one.
    let archived = format!("users/.history/a/{first}.meta.json");
    let (created, created_etag) = get_json::<OldCreated>(backend.as_ref(), CREATED, &cipher)
        .await
        .unwrap();
    let (retired, retired_etag) = get_json::<OldArchived>(backend.as_ref(), &archived, &cipher)
        .await
        .unwrap();
    assert!(created.created_at_ms > 0 && created.created_at_ms < retired.archived_at_ms);
    assert_eq!(
        put_json(backend.as_ref(), CREATED, &created, created_etag.as_deref(), &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    assert_eq!(
        put_json(backend.as_ref(), &archived, &retired, retired_etag.as_deref(), &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );

    assert_eq!(seen(&first_snapshot, &backend, &cipher).await, Some(1));
    delete(&backend, &cipher).await;
    let between = open(&backend, &cipher).await;
    put(&backend, &cipher, 3).await;
    assert_eq!(seen(&first_snapshot, &backend, &cipher).await, Some(1));
    assert_eq!(seen(&between, &backend, &cipher).await, None);
    assert_eq!(
        USERS.created_at(backend.as_ref(), &cipher, "a").await.unwrap(),
        Some(created.created_at_ms)
    );
    let (reread, _) = get_json::<OldCreated>(backend.as_ref(), CREATED, &cipher)
        .await
        .unwrap();
    assert_eq!(reread.created_at_ms, created.created_at_ms);
}

/// An etag that already names another archived value, as v0.6.3 could leave it:
/// that value and its times move aside, whatever step of it fails first.
#[tokio::test]
async fn a_value_archived_under_a_reused_etag_is_not_in_the_snapshot() {
    #[derive(Debug, Default, Serialize, Deserialize)]
    struct Times {
        archived_at_ms: u64,
        created_at_ms: u64,
    }

    // Which write of which object fails, if any.
    for failure in [
        None,
        Some((".2.json", 1)),
        Some((".2.meta.json", 1)),
        Some((".json", 2)),
        Some((".meta.json", 1)),
        Some((".meta.json", 2)),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let before = open(&backend, &cipher).await;
        put(&backend, &cipher, 1).await;
        let reused = etag(&backend).await.unwrap();
        let archive = format!("users/.history/a/{reused}");
        assert_eq!(
            put_json(backend.as_ref(), &format!("{archive}.json"), &9u32, None, &cipher)
                .await
                .unwrap(),
            Cas::Ok
        );
        let times = Times {
            archived_at_ms: 1000,
            created_at_ms: 500,
        };
        assert_eq!(
            put_json(backend.as_ref(), &format!("{archive}.meta.json"), &times, None, &cipher)
                .await
                .unwrap(),
            Cas::Ok
        );
        let snapshot = open(&backend, &cipher).await;

        if let Some((object, nth)) = failure {
            let key = format!("{archive}{object}");
            for _ in 1..nth {
                backend.next(Op::Put, &key, Fault::After(Box::pin(async {})));
            }
            backend.next(Op::Put, &key, Fault::Fail);
            let failed = USERS.put(backend.as_ref(), &cipher, "a", &2u32, Some(&reused)).await;
            assert!(failed.is_err(), "{failure:?}");
            assert!(!backend.has_faults(), "{failure:?}");
            assert_eq!(seen(&snapshot, &backend, &cipher).await, Some(1), "{failure:?}");
            tick().await;
        }
        put(&backend, &cipher, 2).await;

        assert_eq!(seen(&snapshot, &backend, &cipher).await, Some(1), "{failure:?}");
        let older = format!("{reused}.2");
        let value = USERS.get_version::<u32>(backend.as_ref(), &cipher, "a", &older).await;
        assert_eq!(value.unwrap(), Some(9), "{failure:?}");
        let (moved, _) = get_json::<Times>(backend.as_ref(), &format!("{archive}.2.meta.json"), &cipher)
            .await
            .unwrap();
        assert_eq!((moved.archived_at_ms, moved.created_at_ms), (1000, 500), "{failure:?}");
        if failure.is_none() {
            assert_eq!(seen(&before, &backend, &cipher).await, None, "created since");
        }
    }
}

/// Also when the restore is cut off right after the entry came back, and the run
/// that finishes it finds the entry there.
#[tokio::test]
async fn a_snapshot_of_a_deleted_entry_does_not_show_what_a_backup_brought_back() {
    for interrupted in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let bucket = backend.as_ref();
        let users = USERS;
        let run = || {
            restore_collection(
                Source::new(bucket, &cipher),
                Destination::new(bucket, &cipher),
                &users,
                "daily",
                RestoreOptions::default(),
            )
        };
        put(&backend, &cipher, 1).await;
        let created_at = USERS.created_at(bucket, &cipher, "a").await.unwrap();
        backup_collection(
            Source::new(bucket, &cipher),
            Destination::new(bucket, &cipher),
            &USERS,
            "daily",
            BackupOptions::default(),
        )
        .await
        .unwrap();
        delete(&backend, &cipher).await;
        let between = open(&backend, &cipher).await;

        if interrupted {
            backend.next(Op::Put, ENTRY, Fault::LandThenFail);
            assert!(run().await.is_err());
        }
        run().await.unwrap();
        tick().await;
        let restored = open(&backend, &cipher).await;

        assert_eq!(seen(&between, &backend, &cipher).await, None, "{interrupted}");
        assert_eq!(seen(&restored, &backend, &cipher).await, Some(1), "{interrupted}");
        assert_eq!(USERS.created_at(bucket, &cipher, "a").await.unwrap(), created_at);
    }
}

/// `a` holding 2 under an etag that already names the 1 it held in an earlier
/// life, as 0.6.3 left them, and a snapshot taken between the two.
async fn reused_etag(backend: &Faulty, cipher: &Cipher) -> (String, ReadSnapshot) {
    #[derive(Serialize)]
    struct Times {
        archived_at_ms: u64,
        created_at_ms: u64,
    }
    let snapshot = open(backend, cipher).await;
    put(backend, cipher, 2).await;
    let etag = etag(backend).await.unwrap();
    let archive = format!("users/.history/a/{etag}");
    let times = Times {
        archived_at_ms: 1_000,
        created_at_ms: 500,
    };
    assert_eq!(
        put_json(backend, &format!("{archive}.json"), &1u32, None, cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    assert_eq!(
        put_json(backend, &format!("{archive}.meta.json"), &times, None, cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    (etag, snapshot)
}

/// Once the older value has made way for the live one, nothing but its record
/// is left to say that the times in it aren't the live one's.
#[tokio::test]
async fn a_value_under_a_reused_etag_keeps_its_own_creation_time_after_a_cut_off_archive() {
    for deletes in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let (etag, snapshot) = reused_etag(&backend, &cipher).await;
        let archive = format!("users/.history/a/{etag}.json");
        // The first write finds the older value there and the second replaces it.
        backend.next(Op::Put, &archive, Fault::After(Box::pin(async {})));
        backend.next(Op::Put, &archive, Fault::LandThenFail);
        let cut_off = if deletes {
            USERS.delete(backend.as_ref(), &cipher, "a").await.is_err()
        } else {
            let put = USERS.put(backend.as_ref(), &cipher, "a", &3u32, Some(&etag)).await;
            put.is_err()
        };
        assert!(cut_off);
        assert!(!backend.has_faults(), "it was never cut off");
        let archived = USERS.get_version::<u32>(backend.as_ref(), &cipher, "a", &etag).await;
        assert_eq!(archived.unwrap(), Some(2));
        assert_eq!(seen(&snapshot, &backend, &cipher).await, None, "deletes: {deletes}");
        tick().await;
        let later = open(&backend, &cipher).await;

        if deletes {
            delete(&backend, &cipher).await;
        } else {
            put(&backend, &cipher, 3).await;
        }

        assert_eq!(seen(&snapshot, &backend, &cipher).await, None, "deletes: {deletes}");
        assert_eq!(seen(&later, &backend, &cipher).await, Some(2), "deletes: {deletes}");
        let older = format!("{etag}.2");
        let retired_at = USERS.version_timestamp(backend.as_ref(), &cipher, "a", &older).await;
        assert_eq!(retired_at.unwrap(), Some(1_000));
    }
}

#[tokio::test]
async fn a_lease_that_could_not_be_removed_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let snapshot = open(&backend, &cipher).await;
    let lease = format!(".conf/snapshots/{}.json", snapshot.snapshot_id());

    backend.next(Op::Delete, &lease, Fault::Fail);
    assert!(snapshot.close(backend.as_ref()).await.is_err());
    assert!(backend.get(&lease).await.unwrap().1.is_some());
}

/// The lease is still good when the read starts, and over once the live value is
/// in: a sweep may have pruned the older version before it was listed.
#[tokio::test]
async fn a_snapshot_that_expires_during_the_read_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let coll = Collection::new("late");
    assert_eq!(
        coll.put(backend.as_ref(), &cipher, "a", &1u32, None).await.unwrap(),
        Cas::Ok
    );
    let snapshot = ReadSnapshot::open(backend.as_ref(), &cipher, Duration::from_millis(500))
        .await
        .unwrap();

    let wait = tokio::time::sleep(Duration::from_millis(600));
    backend.next(Op::Get, "late/a.json", Fault::After(Box::pin(wait)));
    let read = snapshot.get::<u32>(backend.as_ref(), &cipher, &coll, "a").await;
    let error = read.unwrap_err().to_string();
    assert!(error.contains("expired"), "{error}");
    assert!(!backend.has_faults());
}
