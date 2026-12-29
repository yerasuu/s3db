//! What a sweep makes of the queue of an older release, and that none is made any more.

use crate::bucket::Bucket;
use crate::helpers::{Db, NOTES, cipher};
use s3db::{Backend, Cas, SecondaryIndex, Segment};

/// Up to v0.7.1 all of this was queued, and its caller had the error by then.
#[tokio::test]
async fn what_an_earlier_release_queued_is_dropped() {
    let bucket = Bucket::new();
    for key in [
        "notes/.schema.json",
        "team/notes/.restore.json",
        "index/owner/.shard-epoch.json",
        ".conf/backups/monday/notes.manifest.json",
        ".conf/backups/monday/notes/a.json",
        ".conf/snapshots/00ff.json",
        "notes/.deleted/a/0-1.json",
        "notes/.expiry/0000000000000001/ab-1.json",
        "notes/.expiry-at/a.json",
    ] {
        let file = bucket.queue_as_before(key, b"value", None);
        let report = bucket.db.recover_pending().await.unwrap();
        assert_eq!((report.resolved, report.still_pending), (1, 0), "{key}");
        assert!(!file.exists(), "{key}");
        assert_eq!(bucket.everything().await, [], "{key}");
    }
}

/// For the names that come closest to those as well.
#[tokio::test]
async fn an_ordinary_write_that_failed_is_not_applied_later() {
    let bucket = Bucket::new();
    let db: Db = bucket.db.clone();
    let by_owner = SecondaryIndex::new("index", "owner", Segment::Base64);
    for name in ["a", "schema", "deleted/a", "expiry/a", "WRITER-LEASE", "MANIFEST"] {
        bucket
            .assert_fails_for_good(NOTES.put(db.as_ref(), cipher(), name, &1_u32, None))
            .await;
    }
    bucket
        .assert_fails_for_good(by_owner.claim_once(db.as_ref(), cipher(), "ana", &1_u32))
        .await;
}

/// It was told that it had failed too, but only a person can say whether it still matters.
#[tokio::test]
async fn an_ordinary_write_queued_by_an_earlier_release_is_set_aside() {
    let bucket = Bucket::new();
    for key in [
        "notes/a.schema.json",
        "notes/.created/x.json",
        "notes/.history/x/1.json",
    ] {
        for etag in [None, Some("1")] {
            let file = bucket.queue_as_before(key, b"value", etag);
            let report = bucket.db.recover_pending().await.unwrap();
            assert_eq!((report.resolved, report.set_aside, report.still_pending), (0, 1, 0));
            assert!(!file.exists(), "{key}");
            assert_eq!(bucket.everything().await, [], "{key}");
            let kept = bucket.take_set_aside();
            assert_eq!((&kept["key"], &kept["expected_etag"]), (&key.into(), &etag.into()));
            assert_eq!(kept["body"], "dmFsdWU=");
        }
    }
}

/// Nothing is left to ask a person when it is there.
#[tokio::test]
async fn a_write_queued_by_an_earlier_release_that_had_landed_is_cleared() {
    let bucket = Bucket::new();
    let put = bucket.store.put_cas("notes/a.json", b"value".to_vec(), None).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    bucket.queue_as_before("notes/a.json", b"value", None);
    let report = bucket.db.recover_pending().await.unwrap();
    assert_eq!((report.resolved, report.set_aside), (1, 0));
}
