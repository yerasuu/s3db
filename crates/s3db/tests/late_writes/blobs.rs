//! What is written in several objects: a blob, a committed batch.

use crate::helpers::{ALL, Db, NOTES, a_file, assert_never_late, cipher, put_file, two_notes};
use anyhow::anyhow;
use s3db::{UpdateOp, UpdateState, run_update};

/// A manifest that lands once a sweep has taken its parts for orphans replaces a whole blob
/// by one without contents.
#[tokio::test]
async fn no_part_or_manifest_of_a_blob() {
    let change = async |db: &Db| put_file(db, b"another one").await;
    assert_never_late(ALL, a_file, change).await;
}

/// Its record is what it is finished from, and a sweep may have done so by then.
#[tokio::test]
async fn no_value_of_a_batch() {
    let change = async |db: &Db| {
        let (key, new) = (NOTES.key("b")?, NOTES.key("new")?);
        let (_, etag) = db.get(&key).await?;
        let etag = etag.ok_or_else(|| anyhow!("no such note"))?;
        let ops = vec![
            UpdateOp::create(new, &4_u32)?,
            NOTES.clone().without_history().put_op("b", &5_u32, Some(&etag))?,
        ];
        let report = run_update(db.as_ref(), cipher(), ops).await?;
        // Committed, and for a later recovery to finish.
        anyhow::ensure!(report.state == UpdateState::Applied);
        Ok(())
    };
    assert_never_late("notes/", two_notes, change).await;
}
