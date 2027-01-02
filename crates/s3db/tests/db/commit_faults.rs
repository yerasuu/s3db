//! Committing on a store that fails, and a process that dies on the way: a commit ends stored
//! once, or with an error that says what is known. The clock is paused, so that the waits
//! between attempts take no time.

use super::commit::{WAIT, one, read, with_table};
use super::log::{key, records};
use super::open::{create, open};
use super::store::{Dying, Fault, Op, Store, redb};
use s3db::db::Database;
use s3db::{Backend, CacheConfig, CachedBackend, Cas, ErrorKind, RetryBackend};
use std::sync::Arc;
use std::time::Duration;

type Decorate = fn(Arc<dyn Backend>) -> Arc<dyn Backend>;

fn cached(inner: Arc<dyn Backend>) -> Arc<dyn Backend> {
    Arc::new(CachedBackend::new(inner, CacheConfig::default()))
}

fn retried(inner: Arc<dyn Backend>) -> Arc<dyn Backend> {
    Arc::new(RetryBackend::new(inner, 2, Duration::from_millis(1)))
}

/// A database with the table `t`, and a handle on it through a store that fails when told.
pub async fn through_store() -> (tempfile::TempDir, Arc<dyn Backend>, Arc<Store>, Database) {
    let (dir, backend, _) = with_table().await;
    let store = Store::over(&backend);
    let database = open(store.clone()).await.unwrap();
    (dir, backend, store, database)
}

/// Commits `value` through another handle.
pub fn rival(backend: &Arc<dyn Backend>, value: &'static str) -> Fault {
    let backend = Arc::clone(backend);
    Fault::After(Box::pin(async move {
        let database = open(backend).await.unwrap();
        database.commit(one("t", "rival", value), WAIT).await.unwrap();
    }))
}

#[tokio::test(start_paused = true)]
async fn a_commit_is_applied_once_whatever_happens_to_its_requests() {
    type Faults = fn(&Arc<dyn Backend>) -> Vec<(Op, Fault)>;
    let scenarios: [(&str, u64, Faults); 8] = [
        ("dropped", 2, |_| vec![(Op::Put, Fault::Fail)]),
        ("lost reply", 2, |_| vec![(Op::Put, Fault::LandThenFail)]),
        ("against itself", 2, |_| vec![(Op::Put, Fault::Twice)]),
        ("lost position", 3, |backend| vec![(Op::Put, rival(backend, "a"))]),
        ("lost reply, reads fail", 2, |_| {
            let mut faults = vec![(Op::Put, Fault::LandThenFail)];
            faults.extend((0..20).map(|_| (Op::Get, Fault::Fail)));
            faults
        }),
        ("dropped for long", 2, |_| {
            (0..20).map(|_| (Op::Put, Fault::Fail)).collect()
        }),
        ("lost position, reads fail", 3, |backend| {
            vec![
                (Op::Put, rival(backend, "a")),
                (Op::Get, Fault::Fail),
                (Op::Get, Fault::Fail),
            ]
        }),
        ("dropped, then lost position", 3, |backend| {
            vec![(Op::Put, Fault::Fail), (Op::Put, rival(backend, "a"))]
        }),
    ];
    let decorators: [(&str, Decorate); 4] = [
        ("bare", |inner| inner),
        ("cached", cached),
        ("retried", retried),
        ("retried and cached", |inner| cached(retried(inner))),
    ];
    for (name, decorate) in decorators {
        for (what, expected, faults) in scenarios {
            let (_dir, backend, _) = with_table().await;
            let store = Store::over(&backend);
            let database = open(decorate(store.clone())).await.unwrap();
            for (op, fault) in faults(&backend) {
                store.next(op, &key(2), fault);
            }
            let version = database.commit(one("t", "k", "v"), WAIT).await.unwrap();
            assert_eq!(version.lsn(), expected, "{name}, {what}");
            assert!(!store.has_faults(), "{name}, {what}");
            database.commit(one("t", "next", "v"), WAIT).await.unwrap();

            let records = records(backend.as_ref()).await;
            let writes = records
                .iter()
                .flat_map(|record| &record.txns)
                .flat_map(|txn| &txn.writes);
            let times = writes.filter(|(_, key, _)| key.as_slice() == b"k").count();
            assert_eq!(times, 1, "{name}, {what}");
            for database in [database, open(backend).await.unwrap()] {
                let row = database.snapshot().get("t", "k").await.unwrap().unwrap();
                assert_eq!(
                    (row.value.as_slice(), row.version),
                    (b"v".as_slice(), version),
                    "{name}, {what}"
                );
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_position_taken_between_the_write_and_the_look_is_lost() {
    let (_dir, backend, store, database) = through_store().await;
    store.next(Op::Put, &key(2), Fault::Fail);
    store.next(Op::Get, &key(2), rival(&backend, "a"));
    assert_eq!(database.commit(one("t", "k", "v"), WAIT).await.unwrap().lsn(), 3);
    assert!(!store.has_faults());
    assert_eq!(read(&database.snapshot(), "t", "rival").await.unwrap(), "a");
}

#[tokio::test(start_paused = true)]
async fn creating_a_table_survives_the_same() {
    for fault in [Fault::Fail, Fault::LandThenFail, Fault::Twice] {
        let (_dir, backend, store, database) = through_store().await;
        store.next(Op::Put, &key(2), fault);
        database.create_table("users", WAIT).await.unwrap();
        assert_eq!(records(backend.as_ref()).await.len(), 2);
        assert_eq!(database.commit(one("users", "k", "v"), WAIT).await.unwrap().lsn(), 3);
    }
}

#[tokio::test(start_paused = true)]
async fn a_refused_commit_is_not_written_and_the_next_one_is() {
    let (_dir, backend, store, database) = through_store().await;
    store.next(Op::Put, &key(2), Fault::Refuse);
    let error = database.commit(one("t", "k", "refused"), WAIT).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert_eq!(records(backend.as_ref()).await.len(), 1);

    // Losing a position settles what was sent to it, so it leaves no doubt about the next.
    store.next(Op::Put, &key(2), Fault::Fail);
    store.next(Op::Put, &key(2), rival(&backend, "a"));
    store.next(Op::Put, &key(3), Fault::Refuse);
    let error = database.commit(one("t", "k", "refused"), WAIT).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");

    assert_eq!(database.commit(one("t", "k", "v"), WAIT).await.unwrap().lsn(), 3);
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "v");
}

/// `Refused` says that nothing was written, and an earlier request may have been.
#[tokio::test(start_paused = true)]
async fn a_refusal_after_an_unanswered_request_leaves_the_commit_in_doubt() {
    type Faults = fn() -> Vec<(Op, Fault)>;
    let scenarios: [(&str, bool, Faults); 5] = [
        ("dropped, then refused", false, || {
            vec![(Op::Put, Fault::Fail), (Op::Put, Fault::Refuse)]
        }),
        ("dropped, not allowed to look", false, || {
            vec![(Op::Put, Fault::Fail), (Op::Get, Fault::Refuse)]
        }),
        ("landed, not allowed to look", true, || {
            vec![(Op::Put, Fault::LandThenFail), (Op::Get, Fault::Refuse)]
        }),
        ("against itself, not allowed to look", true, || {
            vec![(Op::Put, Fault::Twice), (Op::Get, Fault::Refuse)]
        }),
        ("landed, looked for in vain, refused", true, || {
            let mut faults = vec![(Op::Put, Fault::LandThenFail)];
            faults.extend((0..12).map(|_| (Op::Get, Fault::Fail)));
            faults.push((Op::Get, Fault::Refuse));
            faults
        }),
    ];
    for (what, landed, faults) in scenarios {
        let (_dir, backend, store, database) = through_store().await;
        for (op, fault) in faults() {
            store.next(op, &key(2), fault);
        }
        let error = database.commit(one("t", "k", "in doubt"), WAIT).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{what}: {error:#}");
        assert!(!s3db::backend::is_permanent(&error), "{what}");
        assert!(!store.has_faults(), "{what}");

        assert_eq!(
            records(backend.as_ref()).await.len(),
            if landed { 2 } else { 1 },
            "{what}"
        );

        // The handle goes on, and never puts another record where that one may be.
        let next = database.commit(one("t", "next", "v"), WAIT).await.unwrap();
        assert_eq!(next.lsn(), 3, "{what}");
        assert_eq!(
            read(&database.snapshot(), "t", "k").await.unwrap(),
            "in doubt",
            "{what}"
        );
        assert_eq!(records(backend.as_ref()).await.len(), 3);
    }
}

/// It can only be where it was sent to, which is before the next commit of the handle.
#[tokio::test(start_paused = true)]
async fn a_request_that_arrives_late_never_goes_over_a_later_commit() {
    for before_the_next in [true, false] {
        let (_dir, backend, store, database) = through_store().await;
        store.next(Op::Put, &key(2), Fault::Strand);
        store.next(Op::Get, &key(2), Fault::Refuse);
        let error = database.commit(one("t", "k", "old"), WAIT).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
        if before_the_next {
            assert_eq!(store.land_late().await, Cas::Ok);
        }
        let next = database.commit(one("t", "k", "new"), WAIT).await.unwrap();
        if !before_the_next {
            assert_eq!(store.land_late().await, Cas::Conflict);
        }
        assert_eq!(next.lsn(), 3);
        for database in [database, open(backend).await.unwrap()] {
            assert_eq!(read(&database.latest().await.unwrap(), "t", "k").await.unwrap(), "new");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_request_that_never_ends_does_not_stop_the_next_commit() {
    let (_dir, backend, store, database) = through_store().await;
    store.next(Op::Put, &key(2), Fault::After(Box::pin(std::future::pending())));
    let minute = Duration::from_secs(60);
    let dropped = tokio::time::timeout(minute, database.commit(one("t", "k", "dropped"), WAIT));
    // Behind it, and dropped before its turn.
    let queued = tokio::time::timeout(minute / 2, database.commit(one("t", "k", "queued"), WAIT));
    let (dropped, queued) = tokio::join!(dropped, queued);
    assert!(dropped.is_err() && queued.is_err());
    assert_eq!(database.commit(one("t", "k", "next"), WAIT).await.unwrap().lsn(), 3);
    let written = records(backend.as_ref()).await;
    let values: Vec<_> = written[1..]
        .iter()
        .map(|record| record.txns[0].writes[0].2.clone())
        .collect();
    assert_eq!(
        values,
        ["dropped", "next"].map(|value| Some(serde_bytes::ByteBuf::from(value)))
    );
}

/// Nor is a reader of the log held up by a commit that waits for the store.
#[tokio::test(start_paused = true)]
async fn reading_the_log_during_a_commit_does_not_disturb_it() {
    let (_dir, backend, store, database) = through_store().await;
    let reader = database.clone();
    let rival_backend = Arc::clone(&backend);
    let meanwhile = async move {
        let other = open(rival_backend).await.unwrap();
        for value in ["1", "2", "3"] {
            other.commit(one("t", "rival", value), WAIT).await.unwrap();
        }
        assert_eq!(reader.latest().await.unwrap().lsn(), 4);
    };
    store.next(Op::Put, &key(2), Fault::After(Box::pin(meanwhile)));
    assert_eq!(database.commit(one("t", "k", "v"), WAIT).await.unwrap().lsn(), 5);

    // This time it is the commit's own record that the reader finds.
    let reader = database.clone();
    store.next(Op::Put, &key(6), Fault::LandThenFail);
    let meanwhile = async move { assert_eq!(reader.latest().await.unwrap().lsn(), 6) };
    store.next(Op::Get, &key(6), Fault::After(Box::pin(meanwhile)));
    assert_eq!(database.commit(one("t", "k", "w"), WAIT).await.unwrap().lsn(), 6);
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "w");
    assert_eq!(records(backend.as_ref()).await.len(), 6);
}

/// Whatever request it dies at, what it was told is stored is there, and what it was not told
/// is there whole or not at all.
#[tokio::test(start_paused = true)]
async fn a_process_that_dies_committing_loses_nothing_that_was_confirmed() {
    const COMMITS: usize = 3;
    for dying in [Dying::Before, Dying::After] {
        let mut finished = false;
        for request in 1.. {
            let dir = tempfile::tempdir().unwrap();
            let backend = redb(dir.path());
            create(Arc::clone(&backend)).await.unwrap();
            let store = Store::over(&backend);
            // The second commit loses its position.
            store.next(Op::Put, &key(3), {
                let backend = Arc::clone(&backend);
                Fault::After(Box::pin(async move {
                    open(backend).await.unwrap().create_table("rival", WAIT).await.unwrap();
                }))
            });
            store.die_at(request, dying);
            let confirmed = std::sync::Mutex::new(Vec::new());
            let life = async {
                let database = open(store.clone()).await?;
                database.create_table("t", WAIT).await?;
                for number in 0..COMMITS {
                    let mut batch = one("t", &format!("{number}-a"), "v");
                    batch
                        .put("t", format!("{number}-b"), "v")
                        .put("t", "last", number.to_string());
                    let version = database.commit(batch, WAIT).await?;
                    confirmed.lock().unwrap().push(version);
                }
                anyhow::Ok(())
            };
            let ended = life.await.map_err(|error| format!("{error:#}"));
            let confirmed = confirmed.into_inner().unwrap();

            let database = open(Arc::clone(&backend)).await.unwrap();
            database.create_table("t", WAIT).await.unwrap();
            let snapshot = database.snapshot();
            let mut stored = 0;
            for number in 0..COMMITS {
                let a = snapshot.get("t", format!("{number}-a")).await.unwrap();
                let b = snapshot.get("t", format!("{number}-b")).await.unwrap();
                assert_eq!(a, b, "{dying:?} {request}: half a batch");
                if let Some(version) = confirmed.get(number) {
                    assert_eq!(a.as_ref().map(|row| row.version), Some(*version), "{dying:?} {request}");
                }
                if a.is_some() {
                    assert_eq!(stored, number, "{dying:?} {request}: one without those before");
                    stored += 1;
                }
            }
            assert!(
                (confirmed.len()..=confirmed.len() + 1).contains(&stored),
                "{dying:?} {request}"
            );
            let last = stored.checked_sub(1).map(|number| number.to_string());
            assert_eq!(read(&snapshot, "t", "last").await, last, "{dying:?} {request}");
            database.commit(one("t", "after", "v"), WAIT).await.unwrap();
            records(backend.as_ref()).await;

            if store.requests() < request {
                assert_eq!((ended, confirmed.len()), (Ok(()), COMMITS), "{dying:?} {request}");
                finished = true;
                break;
            }
        }
        assert!(finished);
    }
}
