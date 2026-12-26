//! Sharded indexes and LSM tables.

use crate::bucket::Bucket;
use crate::helpers::{ALL, Db, HOUR, assert_never_late, cipher};
use s3db::{Acknowledge, Segment, ShardedIndex, Table, TableConfig, WriterAccess, WriterLease};

fn by_owner() -> ShardedIndex {
    ShardedIndex::new("index", "owner", Segment::Base64)
}

#[tokio::test]
async fn no_step_of_a_rebalance() {
    let claimed = async |db: &Db| {
        for name in ["ana", "luis", "eva"] {
            let index = by_owner();
            let claim = index.claim_once(db.as_ref(), cipher(), name, &1_u32);
            assert!(claim.await.unwrap());
        }
    };
    let begin = async |db: &Db| by_owner().begin_rebalance(db.as_ref(), cipher()).await;
    assert_never_late(ALL, claimed, begin).await;
    let begun = async |db: &Db| {
        claimed(db).await;
        begin(db).await.unwrap();
    };
    let complete = async |db: &Db| by_owner().complete_rebalance(db.as_ref(), cipher()).await;
    assert_never_late(ALL, begun, complete).await;
}

fn rows(db: &Db, dir: &tempfile::TempDir) -> TableConfig {
    TableConfig::new(db.clone(), cipher().clone(), "rows", dir.path().join("rows.wal"))
}

async fn nothing(_: &Db) {}

#[tokio::test]
async fn no_step_of_a_table() {
    let lease = async |db: &Db| WriterLease::acquire(db.as_ref(), cipher(), "rows", "a", HOUR).await;
    let leased = async |db: &Db| {
        let dir = tempfile::tempdir()?;
        let table = Table::open(
            rows(db, &dir),
            WriterAccess::Leased(lease(db).await?),
            Acknowledge::InLocalLog,
        )
        .await?;
        for key in [b"a", b"b"] {
            table.put(key.to_vec(), b"1".to_vec()).await?;
            table.flush().await?;
        }
        table.renew_lease().await?;
        table.compact().await?;
        table.release_lease().await;
        Ok(())
    };
    assert_never_late(ALL, nothing, leased).await;
    let alone = async |db: &Db| {
        let dir = tempfile::tempdir()?;
        let table = Table::open(rows(db, &dir), WriterAccess::SingleProcess, Acknowledge::InLocalLog).await?;
        table.put(b"a".to_vec(), b"1".to_vec()).await?;
        table.flush().await?;
        Ok(())
    };
    assert_never_late(ALL, nothing, alone).await;
}

/// Nobody has it, so nobody would release it.
#[tokio::test]
async fn a_lease_that_failed_to_be_taken_keeps_nobody_out() {
    let bucket = Bucket::new();
    let db = bucket.db.as_ref();
    bucket
        .assert_fails_for_good(WriterLease::acquire(db, cipher(), "rows", "a", HOUR))
        .await;
    WriterLease::acquire(db, cipher(), "rows", "b", HOUR).await.unwrap();
}
