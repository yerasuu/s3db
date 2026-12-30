//! Trimming a log with large transactions, whose rows are in objects of their own.

use crate::checkpoint::{another_checkpoint, listed, put_row};
use crate::commit::{WAIT, one, read};
use crate::commit_faults::through_store;
use crate::flush::insert;
use crate::large::{data, large, padded, stored, with_checkpoint};
use crate::log::{Edit, append, key};
use crate::open::open;
use crate::outcomes::assert_not_stored;
use crate::sst::key as sst_key;
use crate::store::{Fault, Op};
use crate::trim::{maintain, maintained, trimmed};
use s3db::ErrorKind;
use std::sync::Arc;

/// Section 5.3. The record that announced its object for deletion is one that nobody can read any
/// more, so naming it again would lose the rows of a commit that was confirmed.
#[tokio::test(start_paused = true)]
async fn a_large_commit_sent_to_a_trimmed_position_is_stored_again() {
    let (_dir, backend, store, database) = through_store().await;
    let theirs = Arc::clone(&backend);
    store.next(
        Op::Put,
        &key(2),
        Fault::After(Box::pin(async move {
            let uploaded = stored(theirs.as_ref()).await;
            // That of the other one may be on its way still.
            assert!(!uploaded.is_empty());
            let other = open(Arc::clone(&theirs)).await.unwrap();
            put_row(&other, "rival", "theirs").await;
            let names = uploaded
                .iter()
                .map(|key| key.strip_prefix("app/main/sst/").unwrap().to_string());
            let announced = Edit::Candidates { names: names.collect() };
            append(theirs.as_ref(), Vec::new(), vec![announced]).await;
            other.latest().await.unwrap();
            assert_eq!(maintain(&other).await, 3);
            for key in &uploaded {
                let _ = theirs.delete(key).await.unwrap();
            }
        })),
    );
    let (first, second, small) = tokio::join!(
        database.commit(large("k", "first"), WAIT),
        database.commit(padded(insert("l", "second")), WAIT),
        database.commit(one("t", "small", "v"), WAIT),
    );
    assert!(!store.has_faults());
    let versions = [first, second, small].map(Result::unwrap);
    assert!(
        versions[0].lsn() == 6 && versions.is_sorted_by(|a, b| a < b),
        "{versions:?}"
    );
    let rows = [("k", "first"), ("l", "second"), ("small", "v"), ("rival", "theirs")];
    // While its record is there, and once that one was trimmed too.
    for is_trimmed in [false, true] {
        if is_trimmed {
            maintain(&database).await;
            assert!(trimmed(backend.as_ref()).await >= versions[2].lsn());
        }
        for database in [&database, &open(Arc::clone(&backend)).await.unwrap()] {
            let snapshot = database.latest().await.unwrap();
            for (row, value) in rows {
                assert_eq!(read(&snapshot, "t", row).await.unwrap(), value, "{row}");
            }
        }
    }
}

/// It isn't stored twice, and its rows are where the flush of the others left them.
#[tokio::test(start_paused = true)]
async fn an_own_large_record_that_was_trimmed_is_known_by_its_identifier() {
    let (_dir, backend, store, database) = through_store().await;
    store.next(Op::Put, &key(2), Fault::LandThenFail);
    store.next(Op::Get, &key(2), maintained(&backend, &[("k", "theirs")]));
    let (mine, beaten) = tokio::join!(
        database.commit(padded(insert("k", "mine")), WAIT),
        database.commit(padded(insert("k", "again")), WAIT),
    );
    assert!(!store.has_faults());
    let mine = mine.unwrap();
    assert_eq!((mine.lsn(), mine.index()), (2, 0));
    assert_not_stored(beaten, ErrorKind::Conflict);
    assert!(data(backend.as_ref()).await.is_empty());
    for database in [&database, &open(backend).await.unwrap()] {
        let snapshot = database.latest().await.unwrap();
        assert_eq!(read(&snapshot, "t", "k").await.unwrap(), "theirs");
        let padding = snapshot.get("t", "~padding").await.unwrap().unwrap();
        assert_eq!(padding.version, mine);
    }
}

/// The records that were not flushed name objects that nothing else has, and who is behind reads
/// those of records that are gone.
#[tokio::test(start_paused = true)]
async fn trimming_leaves_the_objects_of_large_transactions_that_are_needed() {
    let (_dir, backend, database) = with_checkpoint().await;
    another_checkpoint(&database).await;
    let reader = open(Arc::clone(&backend)).await.unwrap();
    let rows = [("a", None), ("k", Some("3")), ("only", Some("x"))];
    let before = stored(backend.as_ref()).await;
    assert_eq!(database.trim().await.unwrap(), 3);
    // Those of positions 5 and 7.
    let named = data(backend.as_ref()).await;
    assert_eq!(named.len(), 2);
    let snapshots = [
        database.snapshot(),
        reader.snapshot(),
        open(Arc::clone(&backend)).await.unwrap().snapshot(),
    ];
    for round in 0..3 {
        // It destroys nothing but records and checkpoints.
        let now = stored(backend.as_ref()).await;
        assert!(before.iter().all(|key| now.contains(key)), "{round}");
        assert!(named.iter().all(|data| now.contains(&sst_key(&data.name))), "{round}");
        for snapshot in &snapshots {
            for (row, value) in rows {
                assert_eq!(read(snapshot, "t", row).await.as_deref(), value, "{round} {row}");
            }
        }
        // From here on all of them are only of records that were trimmed.
        database.commit(large("k", &round.to_string()), WAIT).await.unwrap();
        maintain(&database).await;
        assert!(trimmed(backend.as_ref()).await > 8);
        assert_eq!(listed(backend.as_ref()).await.len(), 2);
        for database in [&database, &open(Arc::clone(&backend)).await.unwrap()] {
            let snapshot = database.snapshot();
            assert_eq!(read(&snapshot, "t", "k").await.unwrap(), round.to_string());
            assert_eq!(read(&snapshot, "t", "only").await.unwrap(), "x");
            assert_eq!(read(&snapshot, "t", "a").await, None);
        }
    }
    let latest = reader.latest().await.unwrap();
    assert_eq!(read(&latest, "t", "k").await.unwrap(), "2");
    reader.commit(insert("a", "again"), WAIT).await.unwrap();
}
