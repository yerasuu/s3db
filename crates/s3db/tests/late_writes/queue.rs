//! What a sweep drops of an older queue, and what it still delivers.

use crate::bucket::Bucket;
use crate::helpers::{ALL, Db, NOTES, cipher, get};
use s3db::{Backend, SecondaryIndex, Segment};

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

/// The purpose of the spool, for the names that come closest to those as well.
#[tokio::test]
async fn an_ordinary_write_is_still_owed() {
    let bucket = Bucket::new();
    let db: Db = bucket.db.clone();
    let names = ["a", "schema", "deleted/a", "expiry/a", "WRITER-LEASE", "MANIFEST"];
    let by_owner = SecondaryIndex::new("index", "owner", Segment::Base64);
    bucket.down(ALL, 0);
    for name in names {
        assert!(NOTES.put(db.as_ref(), cipher(), name, &1_u32, None).await.is_err());
    }
    let claim = by_owner.claim_once(db.as_ref(), cipher(), "ana", &1_u32).await;
    bucket.up();
    assert!(claim.is_err());
    assert_eq!(bucket.db.recover_pending().await.unwrap().still_pending, 0);
    for name in names {
        assert_eq!(get(&db, name).await, Some(1), "{name}");
    }
    let owned = by_owner.resolve::<u32>(db.as_ref(), cipher(), "ana").await;
    assert_eq!(owned.unwrap().0, Some(1));

    for key in [
        "notes/a.schema.json",
        "notes/.created/x.json",
        "notes/.history/x/1.json",
    ] {
        bucket.queue_as_before(key, b"value", None);
        assert_eq!(bucket.db.recover_pending().await.unwrap().resolved, 1);
        assert_eq!(bucket.store.get(key).await.unwrap().0, b"value", "{key}");
    }
}
