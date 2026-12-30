//! Tombstones and deadlines, which have a later sweep delete an entry.

use crate::bucket::Bucket;
use crate::helpers::{ALL, Db, HOUR, NOTES, assert_never_late, cipher, get, two_notes};
use anyhow::anyhow;
use s3db::ttl::{clear_expiry, expire_due, set_expiry};
use s3db::{ExpiryConfig, GcConfig};
use std::time::{Duration, SystemTime};

#[tokio::test]
async fn no_tombstone() {
    let change = async |db: &Db| {
        NOTES.delete(db.as_ref(), cipher(), "b").await?;
        Ok(())
    };
    assert_never_late("/.deleted/", two_notes, change).await;
    let for_good = async |db: &Db| {
        NOTES.delete_without_archive(db.as_ref(), cipher(), "b").await?;
        Ok(())
    };
    assert_never_late("/.deleted/", two_notes, for_good).await;
}

/// It says that nothing was deleted, and the next sweep would delete the entry.
#[tokio::test]
async fn an_entry_whose_delete_failed_is_not_deleted_later() {
    let bucket = Bucket::new();
    let db: Db = bucket.db.clone();
    two_notes(&db).await;
    bucket.down("/.deleted/", 0);
    let deleted = NOTES.delete(db.as_ref(), cipher(), "b").await;
    bucket.up();
    assert!(deleted.is_err());
    bucket.sweep().await;
    let config = GcConfig::default().with_tombstone_retry_age(Duration::ZERO);
    let swept = s3db::gc::sweep(db.as_ref(), cipher(), &NOTES, &config).await.unwrap();
    assert!(swept.is_complete());
    assert_eq!(get(&db, "b").await, Some(2));
}

#[tokio::test]
async fn no_deadline() {
    let now = SystemTime::now();
    let set = async |db: &Db| set_expiry(db.as_ref(), cipher(), &NOTES, "b", now + HOUR).await;
    assert_never_late(ALL, two_notes, set).await;
    let dated = async |db: &Db| {
        two_notes(db).await;
        set(db).await.unwrap();
    };
    let sooner = async |db: &Db| set_expiry(db.as_ref(), cipher(), &NOTES, "b", now).await;
    assert_never_late(ALL, dated, sooner).await;
    let expire = async |db: &Db| {
        let later = now + 2 * HOUR;
        let swept = expire_due(db.as_ref(), cipher(), &NOTES, later, &ExpiryConfig::default()).await?;
        match swept.failures.kept().first() {
            Some(failure) => Err(anyhow!(failure.error.clone())),
            None => Ok(()),
        }
    };
    assert_never_late("/.expiry", dated, expire).await;
}

/// The caller goes on as if the entry were to stay.
#[tokio::test]
async fn an_entry_whose_deadline_failed_to_be_set_is_not_deleted_at_it() {
    let bucket = Bucket::new();
    let db: Db = bucket.db.clone();
    two_notes(&db).await;
    let now = SystemTime::now();
    // Its two markers, the second one first: a call ends at the first that fails.
    for spared in [1, 0] {
        bucket.down("/.expiry", spared);
        let set = set_expiry(db.as_ref(), cipher(), &NOTES, "b", now).await;
        bucket.up();
        assert!(set.is_err());
        bucket.sweep().await;
    }
    let later = now + HOUR;
    let swept = expire_due(db.as_ref(), cipher(), &NOTES, later, &ExpiryConfig::default()).await;
    assert!(swept.unwrap().is_complete());
    assert_eq!(get(&db, "b").await, Some(2));
    clear_expiry(db.as_ref(), cipher(), &NOTES, "b").await.unwrap();
}
