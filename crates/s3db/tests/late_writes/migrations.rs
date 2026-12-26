//! What a migration keeps about itself, and the entries it rewrites.

use crate::bucket::Bucket;
use crate::helpers::{ALL, Db, NOTES, assert_never_late, cipher, get, two_notes};
use anyhow::{Result, bail};
use s3db::Rewrite;
use s3db::migrate::{abandon_migration, baseline, migrate_entries, migrate_history, schema_state};

fn plus_ten(old: u32) -> Result<Rewrite<u32>> {
    Ok(Rewrite::Write(old + 10))
}

async fn migrate(db: &Db) -> Result<()> {
    let report = migrate_entries(db.as_ref(), cipher(), &NOTES, 1, "plus ten", plus_ten).await?;
    assert!(report.is_clean());
    Ok(())
}

/// Leaves a migration halfway.
async fn half_migrated(db: &Db) {
    two_notes(db).await;
    let stopped = |old: u32| if old == 2 { bail!("stop") } else { plus_ten(old) };
    let run = migrate_entries(db.as_ref(), cipher(), &NOTES, 1, "plus ten", stopped).await;
    assert!(run.is_err());
}

#[tokio::test]
async fn no_step_of_a_migration() {
    assert_never_late(ALL, two_notes, migrate).await;
}

#[tokio::test]
async fn no_step_of_a_history_migration() {
    let migrated = async |db: &Db| {
        two_notes(db).await;
        migrate(db).await.unwrap();
    };
    let history = async |db: &Db| {
        let run = migrate_history(db.as_ref(), cipher(), &NOTES, 1, "plus ten", plus_ten);
        run.await.map(|report| assert!(report.is_clean()))
    };
    assert_never_late(ALL, migrated, history).await;
}

#[tokio::test]
async fn no_baseline() {
    let change = async |db: &Db| {
        baseline(db.as_ref(), cipher(), &NOTES, 3, "as created").await?;
        Ok(())
    };
    assert_never_late(ALL, two_notes, change).await;
}

#[tokio::test]
async fn no_step_of_giving_up_a_migration() {
    let change = async |db: &Db| {
        abandon_migration(db.as_ref(), cipher(), &NOTES, 1).await?;
        Ok(())
    };
    assert_never_late(ALL, half_migrated, change).await;
}

/// Without its cursor, a migration starts over and transforms `a` a second time.
#[tokio::test]
async fn a_migration_that_failed_to_be_given_up_goes_on_where_it_was() {
    let bucket = Bucket::new();
    let db: Db = bucket.db.clone();
    half_migrated(&db).await;
    bucket.down("/.schema.json", 0);
    let abandoned = abandon_migration(db.as_ref(), cipher(), &NOTES, 1).await;
    bucket.up();
    assert!(abandoned.is_err());
    bucket.sweep().await;
    migrate(&db).await.unwrap();
    assert_eq!((get(&db, "a").await, get(&db, "b").await), (Some(11), Some(12)));
    assert_eq!(schema_state(db.as_ref(), cipher(), &NOTES).await.unwrap().version, 1);
}
