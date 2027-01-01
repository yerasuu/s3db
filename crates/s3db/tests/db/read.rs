//! Following the log: what a handle sees of others, and a log that is damaged or can't be read.

use super::commit::{WAIT, one, read, with_table};
use super::log::{append, create_table, key, next, records, sealed, txn};
use super::open::open;
use super::store::{Dying, Fault, Op, Store, put};
use s3db::db::Database;
use s3db::{Backend, CacheConfig, CachedBackend, Cas, ErrorKind};
use std::sync::Arc;

/// What a handle that was open and a new one say of the log.
async fn kinds(database: &Database, backend: &Arc<dyn Backend>) -> [ErrorKind; 2] {
    let latest = database.latest().await.unwrap_err();
    let opened = open(Arc::clone(backend)).await.unwrap_err();
    [latest, opened].map(|error| ErrorKind::of(&error))
}

async fn replace(backend: &dyn Backend, key: &str, body: Vec<u8>) {
    let (_, etag) = backend.get(key).await.unwrap();
    assert_eq!(backend.put_cas(key, body, etag.as_deref()).await.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn a_cache_that_remembers_no_record_is_not_believed() {
    let (_dir, backend, _) = with_table().await;
    let cached: Arc<dyn Backend> = Arc::new(CachedBackend::new(Arc::clone(&backend), CacheConfig::default()));
    let database = open(Arc::clone(&cached)).await.unwrap();
    assert!(cached.get(&key(2)).await.unwrap().1.is_none());
    open(backend)
        .await
        .unwrap()
        .commit(one("t", "k", "v"), WAIT)
        .await
        .unwrap();
    assert_eq!(read(&database.latest().await.unwrap(), "t", "k").await.unwrap(), "v");
}

#[tokio::test]
async fn a_missing_record_is_told_from_the_end() {
    let (_dir, backend, database) = with_table().await;
    let behind = open(Arc::clone(&backend)).await.unwrap();
    for value in ["1", "2", "3"] {
        database.commit(one("t", "k", value), WAIT).await.unwrap();
    }
    let _ = backend.delete(&key(3)).await.unwrap();
    let error = open(Arc::clone(&backend)).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    // One that is open can't tell yet, until something is written there.
    assert_eq!(behind.latest().await.unwrap().lsn(), 2);
    behind.commit(one("t", "k", "over the gap"), WAIT).await.unwrap();
    assert_eq!(kinds(&behind, &backend).await, [ErrorKind::Corrupt; 2]);
}

/// The first empty position may be filled, and others after it, before looking behind it.
#[tokio::test]
async fn a_log_that_grows_while_it_is_opened_is_not_a_damaged_one() {
    let (_dir, backend, database) = with_table().await;
    let store = Store::over(&backend);
    let writes = async move {
        for value in ["1", "2", "3"] {
            database.commit(one("t", "k", value), WAIT).await.unwrap();
        }
    };
    store.next(Op::List, "app/main/log/", Fault::After(Box::pin(writes)));
    let opened = open(store.clone()).await.unwrap();
    assert!(!store.has_faults());
    assert_eq!(opened.snapshot().lsn(), 4);
}

#[tokio::test(start_paused = true)]
async fn a_record_that_is_not_the_right_one_is_not_applied() {
    type Forge = fn(Vec<u8>, Vec<u8>) -> Vec<u8>;
    let forgeries: [(&str, ErrorKind, Forge); 5] = [
        ("copied from another position", ErrorKind::Corrupt, |first, _| first),
        ("cut", ErrorKind::Corrupt, |_, mut second| {
            second.pop();
            second
        }),
        ("changed", ErrorKind::Corrupt, |_, mut second| {
            let last = second.len() - 1;
            second[last] ^= 1;
            second
        }),
        ("empty", ErrorKind::Corrupt, |_, _| Vec::new()),
        ("trimmed, and in no checkpoint", ErrorKind::Corrupt, |_, _| {
            b"s3db remnant 1\n\0and more".to_vec()
        }),
    ];
    for (what, expected, forge) in forgeries {
        let (_dir, backend, database) = with_table().await;
        let behind = open(Arc::clone(&backend)).await.unwrap();
        database.commit(one("t", "k", "v"), WAIT).await.unwrap();
        let (first, _) = backend.get(&key(1)).await.unwrap();
        let (second, _) = backend.get(&key(2)).await.unwrap();
        replace(backend.as_ref(), &key(2), forge(first, second)).await;
        assert_eq!(kinds(&behind, &backend).await, [expected; 2], "{what}");
        assert_eq!(behind.snapshot().lsn(), 1, "{what}");

        // A commit can't tell whether that was its own record.
        let error = behind.commit(one("t", "k", "w"), WAIT).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{what}: {error:#}");
        assert_eq!(
            read(&database.snapshot(), "t", "k").await.unwrap(),
            "v",
            "what it has still works"
        );
    }
}

/// Authentic, but not what was there when the next one was written.
#[tokio::test]
async fn a_record_replaced_by_another_one_breaks_the_chain() {
    let (_dir, backend, database) = with_table().await;
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    let mut second = records(backend.as_ref()).await.remove(1);
    let behind = open(Arc::clone(&backend)).await.unwrap();
    database.commit(one("t", "k", "w"), WAIT).await.unwrap();
    second.txns = vec![txn(&[(1, "k", Some("forged"))])];
    replace(backend.as_ref(), &key(2), sealed(&key(2), &second)).await;
    let error = open(Arc::clone(&backend)).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    // It read the second one before it was replaced.
    assert_eq!(behind.latest().await.unwrap().lsn(), 3);
}

/// Whoever wants the position learns that it is taken, so nothing is in doubt.
#[tokio::test]
async fn a_commit_that_loses_to_a_record_it_cannot_apply_was_not_written() {
    for (requires, expected) in [(2, ErrorKind::Config), (0, ErrorKind::Corrupt)] {
        let (_dir, backend, database) = with_table().await;
        let mut theirs = next(backend.as_ref(), Vec::new(), vec![create_table("x")]).await;
        theirs.requires = requires;
        put(backend.as_ref(), &key(2), &sealed(&key(2), &theirs)).await;
        for error in [
            database.commit(one("t", "k", "v"), WAIT).await.unwrap_err(),
            database.create_table("u", WAIT).await.unwrap_err(),
        ] {
            assert_eq!(ErrorKind::of(&error), expected, "{error:#}");
        }
        assert_eq!(kinds(&database, &backend).await, [expected; 2]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_read_that_fails_once_is_repeated() {
    let (_dir, backend, database) = with_table().await;
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    for (op, at) in [
        (Op::Get, key(1)),
        (Op::Get, key(3)),
        (Op::List, "app/main/log/".to_string()),
    ] {
        let store = Store::over(&backend);
        store.next(op, &at, Fault::Fail);
        assert_eq!(open(store.clone()).await.unwrap().snapshot().lsn(), 2);
        assert!(!store.has_faults(), "{op:?} {at}");
        store.next(op, &at, Fault::Refuse);
        let error = open(store.clone()).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{op:?} {at}: {error:#}");
    }
}

#[tokio::test(start_paused = true)]
async fn what_a_handle_has_is_read_while_the_store_is_down() {
    let (_dir, backend, database) = with_table().await;
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    let store = Store::over(&backend);
    let database = open(store.clone()).await.unwrap();
    store.die_at(1, Dying::Before);
    let before = store.requests();
    let error = database.latest().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert_eq!(store.requests() - before, 8);
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "v");
    assert_eq!(store.requests() - before, 8, "a snapshot sends nothing");

    store.die_at(usize::MAX, Dying::Before);
    append(backend.as_ref(), vec![txn(&[(1, "k", Some("w"))])], Vec::new()).await;
    assert_eq!(read(&database.latest().await.unwrap(), "t", "k").await.unwrap(), "w");
}
