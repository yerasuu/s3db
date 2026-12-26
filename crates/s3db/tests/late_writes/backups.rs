//! Backups and restores.

use crate::bucket::Bucket;
use crate::helpers::{ALL, Db, FILES, NOTES, a_file, assert_never_late, cipher, get, put, put_file, two_notes};
use anyhow::Result;
use s3db::backup::{
    BackupOptions, BlobSource, Destination, OnExisting, RestoreOptions, Source, abandon_restore, backup_blobs,
    backup_collection, restore_blobs, restore_collection,
};
use std::sync::Arc;

async fn back_up(db: &Db) -> Result<()> {
    let (from, to) = (
        Source::new(db.as_ref(), cipher()),
        Destination::new(db.as_ref(), cipher()),
    );
    backup_collection(from, to, &NOTES, "monday", BackupOptions::default()).await?;
    Ok(())
}

async fn restore(db: &Db) -> Result<()> {
    let (from, to) = (
        Source::new(db.as_ref(), cipher()),
        Destination::new(db.as_ref(), cipher()),
    );
    let options = RestoreOptions::default().on_existing(OnExisting::Overwrite);
    restore_collection(from, to, &NOTES, "monday", options).await?;
    Ok(())
}

async fn backed_up(db: &Db) {
    two_notes(db).await;
    NOTES.delete(db.as_ref(), cipher(), "a").await.unwrap();
    back_up(db).await.unwrap();
    put(db, "b", 3).await;
}

#[tokio::test]
async fn no_step_of_a_backup() {
    assert_never_late(ALL, two_notes, back_up).await;
}

#[tokio::test]
async fn no_step_of_a_restore() {
    assert_never_late(ALL, backed_up, restore).await;
}

/// The cursor of a restore that never began would let one without `Overwrite` in.
#[tokio::test]
async fn a_restore_that_failed_to_begin_is_not_found_unfinished() {
    let bucket = Bucket::new();
    let db: Db = bucket.db.clone();
    backed_up(&db).await;
    bucket.down("/.restore.json", 0);
    let failed = restore(&db).await;
    bucket.up();
    assert!(failed.is_err());
    bucket.sweep().await;
    assert!(abandon_restore(db.as_ref(), cipher(), &NOTES).await.is_err());
    let (from, to) = (
        Source::new(db.as_ref(), cipher()),
        Destination::new(db.as_ref(), cipher()),
    );
    let refused = restore_collection(from, to, &NOTES, "monday", RestoreOptions::default()).await;
    assert!(refused.is_err());
    assert_eq!(get(&db, "b").await, Some(3));
}

#[tokio::test]
async fn no_step_of_a_backup_or_restore_of_blobs() {
    let back_up = async |db: &Db| {
        let cipher = Arc::new(cipher().clone());
        let to = Destination::new(db.as_ref(), &cipher);
        backup_blobs(BlobSource::new(db, &cipher), to, &FILES, "monday").await?;
        Ok(())
    };
    assert_never_late(ALL, a_file, back_up).await;
    let backed_up = async |db: &Db| {
        a_file(db).await;
        back_up(db).await.unwrap();
        put_file(db, b"changed").await.unwrap();
    };
    let restore = async |db: &Db| {
        let cipher = Arc::new(cipher().clone());
        let to = Destination::new(db.as_ref(), &cipher);
        let options = RestoreOptions::default().on_existing(OnExisting::Overwrite);
        restore_blobs(BlobSource::new(db, &cipher), to, &FILES, "monday", options).await?;
        Ok(())
    };
    assert_never_late(ALL, backed_up, restore).await;
}
