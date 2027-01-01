//! How many idempotency keys a database remembers, however many transactions its records have.

use super::checkpoint::{Remembered, forged, key, keyed, overwrite, own, stored, trim};
use super::commit::WAIT;
use super::log::{Edit, IdempotencyKey, append};
use super::store::{cipher, redb};
use s3db::db::{Database, NewDatabase, Options};
use s3db::{Backend, ErrorKind};
use serde_bytes::ByteBuf;
use std::sync::Arc;

const WINDOW: u64 = 3;

async fn with_window() -> (tempfile::TempDir, Arc<dyn Backend>, Database) {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let database = open(&backend).await.unwrap();
    database.create_table("t", WAIT).await.unwrap();
    (dir, backend, database)
}

async fn open(backend: &Arc<dyn Backend>) -> anyhow::Result<Database> {
    let new = NewDatabase::new(WINDOW).with_retention(100);
    Database::open_or_create(Arc::clone(backend), cipher(), "app/main", new, Options::default()).await
}

fn numbered(number: u32) -> IdempotencyKey {
    let mut id = [0; 16];
    id[..4].copy_from_slice(&number.to_be_bytes());
    IdempotencyKey::Own {
        id: ByteBuf::from(id),
        created: 1,
    }
}

/// A window in positions kept all of them: a thousand times what whoever created the database asked for.
#[tokio::test]
async fn no_more_keys_are_kept_than_the_window_says() {
    let (_dir, backend, database) = with_window().await;
    let txns = (0..1000).map(|number| keyed(numbered(number), "k", "v")).collect();
    append(backend.as_ref(), txns, Vec::new()).await;
    assert_eq!(database.checkpoint().await.unwrap(), 2);
    let found = stored(backend.as_ref(), 2).await;
    let last = (997..1000).map(|index| Remembered {
        at: (2, index),
        number: u64::from(index) + 1,
        key: numbered(index),
    });
    assert_eq!(found.keys, last.collect::<Vec<_>>());
    // Whoever may have written one at position 2 that isn't there any more can't tell by its key.
    assert_eq!((found.committed, found.keys_since), (1000, 3));
}

/// A database with little traffic is maintained all the same, and that writes records too.
#[tokio::test]
async fn records_without_transactions_make_nobody_forget() {
    for from_checkpoint in [false, true] {
        let (_dir, backend, database) = with_window().await;
        append(backend.as_ref(), vec![keyed(own(1), "k", "v")], Vec::new()).await;
        for _ in 0..4 * WINDOW {
            append(backend.as_ref(), Vec::new(), vec![Edit::Noop]).await;
        }
        assert!(database.flush(WAIT).await.unwrap());
        let at = database.checkpoint().await.unwrap();
        assert_eq!(stored(backend.as_ref(), at).await.keys.len(), 1);
        let database = match from_checkpoint {
            true => {
                trim(backend.as_ref(), 1..=2).await;
                open(&backend).await.unwrap()
            }
            false => database,
        };
        // Writing it again would be to apply it twice.
        append(backend.as_ref(), vec![keyed(own(1), "k", "again")], Vec::new()).await;
        let error = database.latest().await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    }
}

/// Every process has to count from the same number, or some would forget a key before others.
#[tokio::test]
async fn whoever_starts_from_a_checkpoint_forgets_at_the_same_time() {
    let (_dir, backend, database) = with_window().await;
    let txns = (0..5).map(|number| keyed(numbered(number), "k", "v")).collect();
    append(backend.as_ref(), txns, Vec::new()).await;
    assert_eq!(database.checkpoint().await.unwrap(), 2);
    let opened = open(&backend).await.unwrap();
    let more = vec![keyed(numbered(5), "k", "v"), keyed(numbered(0), "k", "v")];
    append(backend.as_ref(), more, Vec::new()).await;
    assert_eq!(database.checkpoint().await.unwrap(), 3);
    let found = stored(backend.as_ref(), 3).await;
    let numbers: Vec<u64> = found.keys.iter().map(|key| key.number).collect();
    assert_eq!((found.committed, found.keys_since, numbers), (7, 3, vec![5, 6, 7]));
    // It fails if what this one knows is anything else.
    assert_eq!(opened.checkpoint().await.unwrap(), 3);
}

/// Only by damage, or by whoever forged it: it would go round to 0, and then no key would ever be forgotten.
#[tokio::test]
async fn a_count_that_can_not_go_on_is_damage() {
    let (_dir, backend, database) = with_window().await;
    append(backend.as_ref(), Vec::new(), vec![Edit::Noop]).await;
    assert_eq!(database.checkpoint().await.unwrap(), 2);
    let mut last = stored(backend.as_ref(), 2).await;
    last.committed = u64::MAX;
    overwrite(backend.as_ref(), &key(2), forged(2, &last)).await;
    let opened = open(&backend).await.unwrap();
    append(backend.as_ref(), vec![keyed(own(1), "k", "v")], Vec::new()).await;
    let error = opened.latest().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert_eq!(opened.snapshot().lsn(), 2);
}
