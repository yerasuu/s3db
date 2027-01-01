use s3db::Cas;
use s3db::cipher::Cipher;
use s3db::snapshot::*;

use super::LocalBackend;
use super::common;
use s3db::collection::Collection;
use s3db::payload::get_json;
use serde::{Deserialize, Serialize};
use std::time::Duration;

fn test_backend_and_cipher(root: &std::path::Path) -> (LocalBackend, Cipher) {
    let backend = common::files_backend(root);
    let cipher = Cipher::derive("test passphrase", &[19u8; s3db::cipher::SALT_LEN]).unwrap();
    (backend, cipher)
}

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
struct Widget {
    count: u32,
}

#[tokio::test]
async fn snapshot_sees_the_live_value_when_nothing_has_changed_since() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let coll = Collection::new("widgets");
    assert_eq!(
        coll.put(&backend, &cipher, "a", &Widget { count: 1 }, None)
            .await
            .unwrap(),
        Cas::Ok
    );

    let snap = ReadSnapshot::open(&backend, &cipher, Duration::from_secs(60))
        .await
        .unwrap();
    let value: Option<Widget> = snap.get(&backend, &cipher, &coll, "a").await.unwrap();
    assert_eq!(value, Some(Widget { count: 1 }));
}

#[tokio::test]
async fn snapshot_is_none_for_a_name_that_never_existed() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let coll = Collection::new("widgets");
    let snap = ReadSnapshot::open(&backend, &cipher, Duration::from_secs(60))
        .await
        .unwrap();
    let value: Option<Widget> = snap.get(&backend, &cipher, &coll, "ghost").await.unwrap();
    assert_eq!(value, None);
}

#[tokio::test]
async fn snapshot_sees_the_value_as_of_its_own_moment_not_later_writes() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let coll = Collection::new("widgets");
    assert_eq!(
        coll.put(&backend, &cipher, "a", &Widget { count: 1 }, None)
            .await
            .unwrap(),
        Cas::Ok
    );
    let (_, etag1) = coll.get::<Widget>(&backend, &cipher, "a").await.unwrap();

    let snap = ReadSnapshot::open(&backend, &cipher, Duration::from_secs(60))
        .await
        .unwrap();
    // Millisecond-resolution timestamps: guarantee the next write's
    // archive timestamp is strictly after the snapshot's own moment,
    // rather than racing to land in the same millisecond.
    tokio::time::sleep(Duration::from_millis(5)).await;

    // Written *after* the snapshot was opened -- must not be visible
    // through it.
    assert_eq!(
        coll.put(&backend, &cipher, "a", &Widget { count: 2 }, etag1.as_deref())
            .await
            .unwrap(),
        Cas::Ok
    );

    let value: Option<Widget> = snap.get(&backend, &cipher, &coll, "a").await.unwrap();
    assert_eq!(value, Some(Widget { count: 1 }));

    // The live value, meanwhile, reflects the later write.
    let (live, _) = coll.get::<Widget>(&backend, &cipher, "a").await.unwrap();
    assert_eq!(live, Some(Widget { count: 2 }));
}

/// The one documented phantom-read gap: an entity created *after* the
/// snapshot's own moment, never modified since, has no `.history/` entry to
/// rule it out. `Collection::created_at` (recorded by `put` at
/// first create) is what closes it.
#[tokio::test]
async fn snapshot_does_not_see_an_entity_created_after_it_was_opened() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let coll = Collection::new("widgets");

    let snap = ReadSnapshot::open(&backend, &cipher, Duration::from_secs(60))
        .await
        .unwrap();
    // Millisecond-resolution timestamps: guarantee the create below lands
    // strictly after the snapshot's own moment.
    tokio::time::sleep(Duration::from_millis(5)).await;

    // Created *after* the snapshot was opened, and never touched again --
    // exactly the case with no history entry to place it in time.
    assert_eq!(
        coll.put(&backend, &cipher, "brand-new", &Widget { count: 1 }, None)
            .await
            .unwrap(),
        Cas::Ok
    );

    let value: Option<Widget> = snap.get(&backend, &cipher, &coll, "brand-new").await.unwrap();
    assert_eq!(
        value, None,
        "must not see an entity that didn't exist yet at the snapshot's moment"
    );

    // The live value, meanwhile, does see it.
    let (live, _) = coll.get::<Widget>(&backend, &cipher, "brand-new").await.unwrap();
    assert_eq!(live, Some(Widget { count: 1 }));
}

/// An entry created without history (no creation time) can't be ruled out either way -- `created_at` is `None`, so this falls back to
/// the live value exactly as it did before this fix, not a new false
/// negative.
#[tokio::test]
async fn snapshot_falls_back_to_the_live_value_when_creation_time_is_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let coll = Collection::new("widgets").without_history();

    let snap = ReadSnapshot::open(&backend, &cipher, Duration::from_secs(60))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(
        coll.put(&backend, &cipher, "plain", &Widget { count: 1 }, None)
            .await
            .unwrap(),
        Cas::Ok
    );

    let value: Option<Widget> = snap.get(&backend, &cipher, &coll, "plain").await.unwrap();
    assert_eq!(value, Some(Widget { count: 1 }));
}

#[tokio::test]
async fn close_removes_the_lease_record() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let snap = ReadSnapshot::open(&backend, &cipher, Duration::from_secs(60))
        .await
        .unwrap();
    let lease = format!(".conf/snapshots/{}.json", snap.snapshot_id());
    let (_, etag) = get_json::<SnapshotLease>(&backend, &lease, &cipher).await.unwrap();
    assert!(etag.is_some());

    snap.close(&backend).await.unwrap();
    let (_, etag) = get_json::<SnapshotLease>(&backend, &lease, &cipher).await.unwrap();
    assert!(etag.is_none());
}

/// Once the lease is over a sweep prunes the version the snapshot needs, and what
/// is left to answer with is the newer value.
#[tokio::test]
async fn an_expired_snapshot_is_an_error_and_not_the_live_value() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let coll = Collection::new("widgets");
    assert_eq!(
        coll.put(&backend, &cipher, "a", &Widget { count: 1 }, None)
            .await
            .unwrap(),
        Cas::Ok
    );
    let (_, etag) = coll.get::<Widget>(&backend, &cipher, "a").await.unwrap();

    let snap = ReadSnapshot::open(&backend, &cipher, Duration::from_millis(50))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(
        coll.put(&backend, &cipher, "a", &Widget { count: 2 }, etag.as_deref())
            .await
            .unwrap(),
        Cas::Ok
    );
    tokio::time::sleep(Duration::from_millis(60)).await;
    let config = {
        let mut built = s3db::GcConfig::default();
        built.history_max_age = Some(Duration::ZERO);
        built
    };
    let report = s3db::gc::sweep(&backend, &cipher, &coll, &config).await.unwrap();
    assert_eq!(report.history_versions_pruned, 1);

    let read = snap.get::<Widget>(&backend, &cipher, &coll, "a").await;
    let error = read.unwrap_err().to_string();
    assert!(error.contains("expired"), "{error}");
    snap.close(&backend).await.unwrap();
}

/// As milliseconds, this one doesn't fit the lease.
#[tokio::test]
async fn a_snapshot_opened_for_ever_does_not_expire() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let coll = Collection::new("widgets");
    // 2^64 + 384 ms, of which a cast to u64 keeps the 384.
    let snap = ReadSnapshot::open(&backend, &cipher, Duration::from_secs(u64::MAX / 1000 + 1))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let read = snap.get::<Widget>(&backend, &cipher, &coll, "a").await;
    assert_eq!(read.unwrap(), None);
}
