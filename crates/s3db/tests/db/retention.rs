//! For how long a database keeps an object that isn't needed any more, whatever its records have.

use super::checkpoint::stored;
use super::commit::WAIT;
use super::large::large;
use super::log::{Edit, Txn, append};
use super::store::{cipher, redb};
use s3db::Backend;
use s3db::db::{Database, NewDatabase, Options};
use std::sync::Arc;

const RETENTION: u64 = 3;

/// With the object of a large batch, which a flush has just made needless.
async fn with_one_retired() -> (tempfile::TempDir, Arc<dyn Backend>, Database) {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let new = NewDatabase::new(1000).with_retention(RETENTION);
    let database = Database::open_or_create(Arc::clone(&backend), cipher(), "app/main", new, Options::default());
    let database = database.await.unwrap();
    database.create_table("t", WAIT).await.unwrap();
    database.commit(large("k", "v"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(retired(&backend, &database).await, 1);
    (dir, backend, database)
}

/// How many objects nobody may delete yet, for this handle and for one that starts from its checkpoint.
async fn retired(backend: &Arc<dyn Backend>, database: &Database) -> usize {
    let at = database.checkpoint().await.unwrap();
    let kept = stored(backend.as_ref(), at).await.retired.len();
    let opened = Database::open(Arc::clone(backend), cipher(), "app/main", Options::default()).await;
    // It fails if this one makes another checkpoint of the same position.
    assert_eq!(opened.unwrap().checkpoint().await.unwrap(), at);
    kept
}

#[tokio::test]
async fn it_is_a_thousand_commits_if_not_set() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let new = NewDatabase::new(5);
    let database = Database::open_or_create(Arc::clone(&backend), cipher(), "app/main", new, Options::default());
    let database = database.await.unwrap();
    database.create_table("t", WAIT).await.unwrap();
    let at = database.checkpoint().await.unwrap();
    let options = stored(backend.as_ref(), at).await.options;
    assert_eq!((options.key_window, options.retention), (5, 1000));
}

/// By positions, a flush and a table used it up like commits, and what was kept was less than what was asked for.
#[tokio::test]
async fn what_is_no_commit_does_not_use_up_the_retention() {
    let (_dir, backend, database) = with_one_retired().await;
    for _ in 0..10 {
        append(backend.as_ref(), Vec::new(), vec![Edit::Noop]).await;
    }
    assert_eq!(retired(&backend, &database).await, 1);
    for left in [1, 1, 0] {
        append(backend.as_ref(), vec![Txn::default()], Vec::new()).await;
        assert_eq!(retired(&backend, &database).await, left);
    }
}

/// Or whoever reads the object would have no time to, with as many commits at once.
#[tokio::test]
async fn nor_does_a_record_with_many_commits() {
    let (_dir, backend, database) = with_one_retired().await;
    for left in [1, 1, 0] {
        append(backend.as_ref(), vec![Txn::default(); 100], Vec::new()).await;
        assert_eq!(retired(&backend, &database).await, left);
    }
}
