//! The three ways a commit ends: stored, not stored and never to be, and not known, which can
//! be found out later. The clock is paused but where threads or the circuit breaker need it.

use super::checkpoint::overwrite;
use super::commit::{WAIT, one, read, with_table};
use super::commit_faults::{rival, through_store};
use super::log::{Edit, Record, create_table, digested, key, next, opened, records, sealed};
use super::open::open;
use super::store::{Dying, Fault, Op, Store, put, redb};
use super::trim::maintain;
use anyhow::{Error, Result};
use s3db::backend::is_permanent;
use s3db::db::{Batch, Database, NewDatabase, Options, Unknown, Version};
use s3db::metrics::NoopMetrics;
use s3db::{
    Backend, Cas, Cipher, ErrorKind, ResilienceConfig, RetryBackend, ThrottledBackend, build_resilient_backend,
};
use serde_bytes::ByteBuf;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

const SHORT: Duration = Duration::from_secs(5);

#[track_caller]
pub fn unknown(error: &Error) -> Unknown {
    assert_eq!(ErrorKind::of(error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(!is_permanent(error), "{error:#}");
    *error.downcast_ref::<Unknown>().unwrap()
}

/// An error that says that nothing is stored, nor will be.
#[track_caller]
pub fn assert_not_stored(result: Result<Version>, kind: ErrorKind) {
    let error = result.unwrap_err();
    assert_eq!(ErrorKind::of(&error), kind, "{error:#}");
    assert!(error.downcast_ref::<Unknown>().is_none(), "{error:#}");
}

/// The record at the position `lsn` as whoever sent it would ask for it.
async fn sent_to(backend: &dyn Backend, lsn: u64) -> Unknown {
    let (stored, _) = backend.get(&key(lsn)).await.unwrap();
    let record: Record = rmp_serde::from_slice(&opened(&key(lsn), &stored)).unwrap();
    Unknown::new(
        lsn,
        record.id.into_vec().try_into().unwrap(),
        Sha256::digest(&stored).into(),
    )
}

async fn ids(backend: &dyn Backend) -> Vec<Vec<u8>> {
    let records = records(backend).await;
    records.into_iter().map(|record| record.id.into_vec()).collect()
}

/// Every value written, in order.
pub async fn values(backend: &dyn Backend) -> Vec<String> {
    let txns = records(backend).await.into_iter().flat_map(|record| record.txns);
    let writes = txns.flat_map(|txn| txn.writes);
    writes
        .map(|(_, _, value)| String::from_utf8(value.unwrap().into_vec()).unwrap())
        .collect()
}

/// A commit that can't be sent with those asked for before it, as there is a change in between.
async fn behind(database: &Database, batch: Batch, timeout: Duration) -> Result<Version> {
    let (_, commit) = tokio::join!(
        database.create_table("between", timeout),
        database.commit(batch, timeout)
    );
    commit
}

/// Holds a request until told to go on.
pub fn hold() -> (oneshot::Sender<()>, Fault) {
    let (release, held) = oneshot::channel();
    let fault = Fault::After(Box::pin(async move {
        let _ = held.await;
    }));
    (release, fault)
}

/// Commits `old`, whose request the store never hears of until [`Store::land_late`].
async fn stranded(store: &Store, database: &Database) -> Unknown {
    store.next(Op::Put, &key(2), Fault::Strand);
    store.next(Op::Get, &key(2), Fault::Refuse);
    unknown(&database.commit(one("t", "k", "old"), WAIT).await.unwrap_err())
}

#[tokio::test(start_paused = true)]
async fn a_deadline_in_the_queue_writes_nothing_and_one_on_its_way_is_unknown() {
    let (_dir, backend, store, database) = through_store().await;
    let (release, held) = hold();
    store.next(Op::Put, &key(2), held);
    let (first, second, table) = tokio::join!(
        database.commit(one("t", "k", "first"), SHORT),
        behind(&database, one("t", "k", "second"), SHORT),
        database.create_table("u", SHORT),
    );
    let first = unknown(&first.unwrap_err());
    assert_not_stored(second, ErrorKind::Unavailable);
    assert_eq!(ErrorKind::of(&table.unwrap_err()), ErrorKind::Unavailable);

    // The request goes on by itself, and its record is the one that the error tells of.
    release.send(()).unwrap();
    assert_eq!(database.commit(one("t", "k", "third"), WAIT).await.unwrap().lsn(), 3);
    assert_eq!(values(backend.as_ref()).await, ["first", "third"]);
    assert_eq!(first.lsn(), 2);
    assert_eq!(ids(backend.as_ref()).await[1], first.record());
    assert!(database.settle(&first, WAIT).await.unwrap());
}

#[tokio::test(start_paused = true)]
async fn no_time_at_all_writes_nothing() {
    let (_dir, backend, store, database) = through_store().await;
    let requests = store.requests();
    assert_not_stored(
        database.commit(one("t", "k", "v"), Duration::ZERO).await,
        ErrorKind::Unavailable,
    );
    tokio::time::sleep(WAIT).await;
    assert_eq!(store.requests(), requests);
    assert_eq!(records(backend.as_ref()).await.len(), 1);
    let version = database.commit(one("t", "k", "v"), Duration::MAX).await.unwrap();
    assert_eq!(version.lsn(), 2);
}

/// They were told that it may be at 2 and nowhere else, and may have repeated it by now.
#[tokio::test(start_paused = true)]
async fn what_was_unknown_never_goes_to_another_position() {
    let (_dir, backend, store, database) = through_store().await;
    let (release, held) = hold();
    store.next(Op::Put, &key(2), held);
    let first = database.commit(one("t", "k", "first"), SHORT);
    let second = database.commit(one("t", "k", "second"), WAIT);
    let taken = async {
        tokio::time::sleep(SHORT * 2).await;
        let other = open(Arc::clone(&backend)).await.unwrap();
        other.commit(one("t", "k", "rival"), WAIT).await.unwrap();
        release.send(()).unwrap();
    };
    let (first, second, ()) = tokio::join!(first, second, taken);
    let first = unknown(&first.unwrap_err());
    assert_eq!((first.lsn(), second.unwrap().lsn()), (2, 3));
    assert_eq!(values(backend.as_ref()).await, ["rival", "second"]);
    assert!(!database.settle(&first, WAIT).await.unwrap());
}

#[tokio::test(start_paused = true)]
async fn a_dropped_commit_is_like_one_whose_deadline_is_over() {
    let (_dir, backend, store, database) = through_store().await;
    let (release, held) = hold();
    store.next(Op::Put, &key(2), held);
    let on_its_way = tokio::time::timeout(SHORT, database.commit(one("t", "k", "on its way"), WAIT));
    let queued = tokio::time::timeout(SHORT, behind(&database, one("t", "k", "queued"), WAIT));
    let (on_its_way, queued) = tokio::join!(on_its_way, queued);
    assert!(on_its_way.is_err() && queued.is_err());
    release.send(()).unwrap();
    // With nobody waiting, the request that was sent still ends.
    tokio::time::sleep(WAIT).await;
    assert_eq!(values(backend.as_ref()).await, ["on its way"]);
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "on its way");
    assert_eq!(database.commit(one("t", "k", "next"), WAIT).await.unwrap().lsn(), 3);
}

/// Whoever looks for a table holds up the queue, but not for longer than they wait.
#[tokio::test(start_paused = true)]
async fn a_commit_that_looks_for_its_table_ends_at_its_deadline() {
    let (_dir, backend, store, database) = through_store().await;
    let (_release, held) = hold();
    store.next(Op::Get, &key(2), held);
    let (lost, next) = tokio::join!(
        database.commit(one("nowhere", "k", "v"), SHORT),
        database.commit(one("t", "k", "next"), SHORT * 2),
    );
    assert_not_stored(lost, ErrorKind::Unavailable);
    assert_eq!(next.unwrap().lsn(), 2);
    assert_eq!(values(backend.as_ref()).await, ["next"]);
}

/// Nothing is sent before its table is known, so there is no doubt.
#[tokio::test(start_paused = true)]
async fn a_store_that_fails_while_a_table_is_looked_for_leaves_no_doubt() {
    for (how, expected) in [
        (Dying::Before, ErrorKind::Unavailable),
        (Dying::Refused, ErrorKind::Refused),
    ] {
        let (_dir, backend, store, database) = through_store().await;
        store.go_down(how);
        assert_not_stored(database.commit(one("other", "k", "v"), WAIT).await, expected);
        store.come_back();
        assert_eq!(records(backend.as_ref()).await.len(), 1);
        assert_not_stored(database.commit(one("other", "k", "v"), WAIT).await, ErrorKind::NotFound);
    }
}

#[tokio::test(start_paused = true)]
async fn a_store_that_goes_down_and_comes_back_leaves_no_error_behind() {
    let (_dir, backend, store, database) = through_store().await;
    store.go_down(Dying::Before);
    let (first, second) = tokio::join!(
        database.commit(one("t", "k", "first"), SHORT),
        behind(&database, one("t", "k", "second"), SHORT),
    );
    let first = unknown(&first.unwrap_err());
    assert_not_stored(second, ErrorKind::Unavailable);

    // Nobody waits, so it doesn't go on asking.
    tokio::time::sleep(SHORT).await;
    let requests = store.requests();
    tokio::time::sleep(WAIT).await;
    assert_eq!(store.requests(), requests);
    // It is still behind the one in doubt.
    assert_not_stored(
        database.commit(one("t", "k", "third"), SHORT).await,
        ErrorKind::Unavailable,
    );
    assert_eq!(database.snapshot().lsn(), 1, "what it has is still read");

    store.come_back();
    assert_eq!(database.commit(one("t", "k", "fourth"), WAIT).await.unwrap().lsn(), 3);
    assert_eq!(values(backend.as_ref()).await, ["first", "fourth"]);
    assert_eq!(ids(backend.as_ref()).await[1], first.record());
}

#[tokio::test(start_paused = true)]
async fn a_revoked_credential_leaves_unknown_only_what_was_sent() {
    for lost in [Fault::Fail, Fault::LandThenFail] {
        let (_dir, backend, store, database) = through_store().await;
        store.next(Op::Put, &key(2), lost);
        store.next(Op::Get, &key(2), Fault::Refuse);
        let (first, second) = tokio::join!(
            database.commit(one("t", "k", "first"), WAIT),
            behind(&database, one("t", "k", "second"), WAIT),
        );
        let first = unknown(&first.unwrap_err());
        assert_not_stored(second, ErrorKind::Refused);

        store.go_down(Dying::Refused);
        assert_not_stored(database.commit(one("t", "k", "third"), WAIT).await, ErrorKind::Refused);
        let table = database.create_table("u", WAIT).await.unwrap_err();
        assert_eq!(ErrorKind::of(&table), ErrorKind::Refused);
        // That is of the look. Read as the answer, it would say that nothing was written.
        let still = database.settle(&first, WAIT).await.unwrap_err();
        assert_eq!(unknown(&still), first);

        store.come_back();
        assert!(database.settle(&first, WAIT).await.unwrap());
        assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "first");
        assert_eq!(values(backend.as_ref()).await, ["first"]);
    }
}

/// Each time the record in doubt is looked for, and sent again, before anything else.
#[tokio::test(start_paused = true)]
async fn a_repeated_write_that_is_refused_stays_in_doubt() {
    let (_dir, backend, store, database) = through_store().await;
    store.next(Op::Put, &key(2), Fault::Fail);
    store.next(Op::Put, &key(2), Fault::Refuse);
    let first = unknown(&database.commit(one("t", "k", "first"), WAIT).await.unwrap_err());
    store.next(Op::Put, &key(2), Fault::Refuse);
    assert_not_stored(database.commit(one("t", "k", "second"), WAIT).await, ErrorKind::Refused);
    assert!(!store.has_faults());
    assert_eq!(records(backend.as_ref()).await.len(), 1);

    // Another handle takes the position meanwhile.
    let other = open(Arc::clone(&backend)).await.unwrap();
    other.commit(one("t", "k", "other"), WAIT).await.unwrap();
    assert_eq!(database.commit(one("t", "k", "third"), WAIT).await.unwrap().lsn(), 3);
    assert_eq!(values(backend.as_ref()).await, ["other", "third"]);
    assert!(!database.settle(&first, WAIT).await.unwrap());
}

/// The rows of the table of section 5.6 about what is in the position.
#[tokio::test(start_paused = true)]
async fn what_is_found_in_the_position_decides_who_is_in_doubt() {
    type Theirs = fn(Record) -> Vec<u8>;
    let cases: [(&str, Theirs, Option<ErrorKind>, ErrorKind); 5] = [
        ("damaged", |_| b"junk".to_vec(), None, ErrorKind::Corrupt),
        (
            "a remnant",
            |_| b"s3db remnant 1\n\0and more".to_vec(),
            None,
            // Nothing covers it.
            ErrorKind::Corrupt,
        ),
        (
            "of a newer version",
            |mut record| {
                record.requires = 2;
                sealed(&key(2), &record)
            },
            Some(ErrorKind::Config),
            ErrorKind::Config,
        ),
        (
            "out of the chain",
            |mut record| {
                record.previous[0] ^= 1;
                sealed(&key(2), &record)
            },
            Some(ErrorKind::Corrupt),
            ErrorKind::Corrupt,
        ),
        (
            "of another database",
            |mut record| {
                record.database[0] ^= 1;
                sealed(&key(2), &record)
            },
            Some(ErrorKind::Corrupt),
            ErrorKind::Corrupt,
        ),
    ];
    for (what, theirs, sent, queued) in cases {
        let (_dir, backend, database) = with_table().await;
        let record = next(backend.as_ref(), Vec::new(), vec![create_table("x")]).await;
        put(backend.as_ref(), &key(2), &theirs(record)).await;
        for round in 0..2 {
            let (first, second) = tokio::join!(
                database.commit(one("t", "k", "first"), WAIT),
                behind(&database, one("t", "k", "second"), WAIT),
            );
            assert_not_stored(second, queued);
            match sent {
                Some(kind) => assert_not_stored(first, kind),
                // By then the position is known to be the one in doubt.
                None if round > 0 => assert_not_stored(first, queued),
                None => assert_eq!(unknown(&first.unwrap_err()).lsn(), 2, "{what}"),
            }
        }
        assert_eq!(database.snapshot().lsn(), 1, "{what}");
    }
}

/// Without encryption nothing else tells that it isn't the value that was asked for.
#[tokio::test(start_paused = true)]
async fn an_own_record_that_was_altered_is_not_taken_for_the_one_sent() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let cipher = Arc::new(Cipher::disabled());
    let store = Store::over(&backend);
    let new = NewDatabase::new(1000).with_retention(100);
    let database = Database::open_or_create(store.clone(), Arc::clone(&cipher), "app/main", new, Options::default());
    let database = database.await.unwrap();
    database.create_table("t", WAIT).await.unwrap();

    let alter = |body: &mut Vec<u8>| {
        let sent = b"requested";
        let at = body.windows(sent.len()).position(|bytes| bytes == sent).unwrap();
        body[at] = b'R';
        // Or it would only be damaged.
        body.truncate(body.len() - 32);
        *body = digested(std::mem::take(body));
    };
    store.next(Op::Put, &key(2), Fault::AlterThenFail(alter));
    let (altered, next) = tokio::join!(
        database.commit(one("t", "k", "requested"), WAIT),
        behind(&database, one("t", "next", "v"), WAIT),
    );
    let altered = unknown(&altered.unwrap_err());
    assert_eq!(altered.lsn(), 2);
    assert_eq!(next.unwrap().lsn(), 4);

    // The next record follows what is stored, so the log can still be read.
    let reopened = Database::open(backend, cipher, "app/main", Options::default());
    let reopened = reopened.await.unwrap();
    for snapshot in [database.snapshot(), reopened.snapshot()] {
        assert_eq!(snapshot.lsn(), 4);
        assert_eq!(read(&snapshot, "t", "k").await.unwrap(), "Requested");
    }

    // It is neither stored as it was asked for nor missing for good, whoever is asked, also once only what a
    // trimmed record leaves is there.
    for is_trimmed in [false, true] {
        if is_trimmed {
            assert!(maintain(&reopened).await >= 2);
        }
        for database in [&database, &reopened] {
            let still = database.settle(&altered, WAIT).await.unwrap_err();
            assert_eq!(unknown(&still), altered);
            assert!(format!("{still:#}").contains("altered"), "{still:#}");
        }
    }
}

/// Its bytes are what the next record has the digest of. That it says the same isn't looked at, so nobody says
/// that it is stored.
#[tokio::test(start_paused = true)]
async fn an_own_record_that_was_sealed_again_is_followed_as_it_is() {
    let (_dir, backend, store, database) = through_store().await;
    store.next(Op::Put, &key(2), Fault::LandThenFail);
    let other = Arc::clone(&backend);
    let seal_again = async move {
        let record = records(other.as_ref()).await.remove(1);
        let (_, etag) = other.get(&key(2)).await.unwrap();
        let body = sealed(&key(2), &record);
        assert_eq!(other.put_cas(&key(2), body, etag.as_deref()).await.unwrap(), Cas::Ok);
    };
    store.next(Op::Get, &key(2), Fault::After(Box::pin(seal_again)));
    let error = unknown(&database.commit(one("t", "k", "v"), WAIT).await.unwrap_err());
    assert_eq!(error.lsn(), 2);
    assert_eq!(unknown(&database.settle(&error, WAIT).await.unwrap_err()), error);
    database.commit(one("t", "k", "w"), WAIT).await.unwrap();
    assert_eq!(open(backend).await.unwrap().snapshot().lsn(), 3);
}

/// With the error taken apart and built again, as another process would get it.
#[tokio::test(start_paused = true)]
async fn another_handle_tells_what_became_of_an_unknown_commit() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Then {
        Arrives,
        IsOvertaken,
        Nothing,
    }
    for then in [Then::Arrives, Then::IsOvertaken, Then::Nothing] {
        let (_dir, backend, store, database) = through_store().await;
        let other = open(Arc::clone(&backend)).await.unwrap();
        let error = stranded(&store, &database).await;
        drop(database);
        match then {
            Then::Arrives => assert_eq!(store.land_late().await, Cas::Ok),
            Then::IsOvertaken => {
                let rival = open(Arc::clone(&backend)).await.unwrap();
                rival.commit(one("t", "k", "rival"), WAIT).await.unwrap();
            }
            Then::Nothing => {}
        }
        let same = Unknown::new(error.lsn(), error.record(), error.digest());
        assert_eq!(same, error);
        for _ in 0..2 {
            assert_eq!(
                other.settle(&same, WAIT).await.unwrap(),
                then == Then::Arrives,
                "{then:?}"
            );
        }
        // It knows of what it was asked about.
        assert_eq!(other.snapshot().lsn(), 2, "{then:?}");
        if then != Then::Arrives {
            assert_eq!(store.land_late().await, Cas::Conflict, "the answer is for good");
        }
        let stored = records(backend.as_ref()).await;
        assert_eq!(stored.len(), 2);
        assert_eq!(stored[1].edits == [Edit::Noop], then == Then::Nothing, "{then:?}");
    }
}

/// It arrives while the position is being closed.
#[tokio::test(start_paused = true)]
async fn an_unknown_commit_that_arrives_at_the_last_moment_is_found() {
    let (_dir, backend, store, database) = through_store().await;
    let error = stranded(&store, &database).await;
    let through = Store::over(&backend);
    let other = open(through.clone()).await.unwrap();
    let late = store.clone();
    let arrive = async move { assert_eq!(late.land_late().await, Cas::Ok) };
    through.next(Op::Put, &key(2), Fault::After(Box::pin(arrive)));
    assert!(other.settle(&error, WAIT).await.unwrap());
    assert!(!through.has_faults());
    assert_eq!(values(backend.as_ref()).await, ["old"]);
}

#[tokio::test(start_paused = true)]
async fn what_can_not_be_told_stays_unknown() {
    let (_dir, backend, store, database) = through_store().await;
    let error = stranded(&store, &database).await;
    let through = Store::over(&backend);
    let other = open(through.clone()).await.unwrap();
    for how in [Dying::Before, Dying::Refused] {
        through.go_down(how);
        for timeout in [Duration::ZERO, SHORT, WAIT] {
            let still = other.settle(&error, timeout).await.unwrap_err();
            assert_eq!(unknown(&still), error, "{how:?} {timeout:?}");
        }
    }
    through.come_back();

    let at = |lsn| Unknown::new(lsn, error.record(), error.digest());
    let far = other.settle(&at(4), WAIT).await.unwrap_err();
    assert_eq!(ErrorKind::of(&far), ErrorKind::Corrupt, "{far:#}");
    let nowhere = other.settle(&at(0), WAIT).await.unwrap_err();
    assert_eq!(ErrorKind::of(&nowhere), ErrorKind::InvalidInput, "{nowhere:#}");
    assert_eq!(records(backend.as_ref()).await.len(), 1, "neither wrote anything");

    // Whose record it is can be told without being able to apply it.
    let mut theirs = next(backend.as_ref(), Vec::new(), Vec::new()).await;
    theirs.requires = 2;
    put(backend.as_ref(), &key(2), &sealed(&key(2), &theirs)).await;
    assert!(!other.settle(&error, WAIT).await.unwrap());
    let own = sent_to(backend.as_ref(), 2).await;
    assert!(other.settle(&own, WAIT).await.unwrap());

    for body in [b"junk".as_slice(), b"s3db remnant 1\n\0and more"] {
        let (_dir, backend, store, database) = through_store().await;
        let error = stranded(&store, &database).await;
        put(backend.as_ref(), &key(2), body).await;
        for database in [&database, &open_before(&backend).await] {
            let still = database.settle(&error, WAIT).await.unwrap_err();
            assert_eq!(unknown(&still), error);
        }
    }
}

/// The altered record is trimmed before whoever sent it looks. What is left has its identifier, but nobody may
/// be told that it is stored, nor may the handle go on from the bytes that it sent.
#[tokio::test(start_paused = true)]
async fn an_own_record_that_was_altered_and_trimmed_stays_unknown() {
    let (_dir, backend, store, database) = through_store().await;
    store.next(Op::Put, &key(2), Fault::LandThenFail);
    let other = Arc::clone(&backend);
    let alter_and_trim = async move {
        let mut record = records(other.as_ref()).await.remove(1);
        record.txns[0].writes[0].2 = Some(ByteBuf::from("altered"));
        overwrite(other.as_ref(), &key(2), sealed(&key(2), &record)).await;
        assert!(maintain(&open(other).await.unwrap()).await >= 2);
    };
    store.next(Op::Get, &key(2), Fault::After(Box::pin(alter_and_trim)));
    let error = unknown(&database.commit(one("t", "k", "sent"), WAIT).await.unwrap_err());
    assert_eq!(unknown(&database.settle(&error, WAIT).await.unwrap_err()), error);
    let next = database.commit(one("t", "next", "v"), WAIT).await.unwrap();
    for database in [&database, &open(backend).await.unwrap()] {
        assert_eq!(database.snapshot().lsn(), next.lsn());
        assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "altered");
    }
}

/// Its own record arrives between the look at the position and the reply that nothing was there.
#[tokio::test(start_paused = true)]
async fn an_unknown_commit_that_its_handle_confirms_meanwhile_is_found() {
    let (_dir, _backend, store, database) = through_store().await;
    let (release, held) = hold();
    store.next(Op::Put, &key(2), held);
    let error = unknown(&database.commit(one("t", "k", "v"), SHORT).await.unwrap_err());
    // The first look is the one that follows the log.
    store.next(Op::Get, &key(2), Fault::After(Box::pin(std::future::ready(()))));
    let same = database.clone();
    let confirm = async move {
        release.send(()).unwrap();
        while same.snapshot().lsn() < 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    store.next(Op::Get, &key(2), Fault::ReplyAfter(Box::pin(confirm)));
    assert!(database.settle(&error, WAIT).await.unwrap());
    assert!(!store.has_faults());
}

/// The handle is past it, so it was there, and nothing tells any more whose it was.
#[tokio::test]
async fn a_commit_whose_record_was_lost_since_stays_unknown() {
    let (_dir, backend, _store, database) = through_store().await;
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    let _ = backend.delete(&key(2)).await.unwrap();
    let gone = Unknown::new(2, [7; 16], [7; 32]);
    let still = database.settle(&gone, SHORT).await.unwrap_err();
    assert_eq!(unknown(&still), gone);
    assert!(format!("{still:#}").contains(&key(2)), "{still:#}");
}

/// Whose record it is can be told, although the log can't be followed up to there. The clock isn't
/// paused, as it wouldn't go on for a call that never waits.
#[tokio::test]
async fn a_commit_behind_a_lost_record_is_told_at_once() {
    let (_dir, backend, store, behind) = through_store().await;
    let database = open(Arc::clone(&backend)).await.unwrap();
    for value in ["lost", "kept"] {
        database.commit(one("t", "k", value), WAIT).await.unwrap();
    }
    let own = sent_to(backend.as_ref(), 3).await;
    let _ = backend.delete(&key(2)).await.unwrap();
    let requests = store.requests();
    assert!(behind.settle(&own, SHORT).await.unwrap());
    assert!(
        !behind
            .settle(&Unknown::new(3, [7; 16], own.digest()), SHORT)
            .await
            .unwrap()
    );
    // Two rounds each, of a look for the lost one and another at the position.
    assert_eq!(store.requests() - requests, 8);
}

/// A handle from before position 2 was written, on a log that can't be opened any more.
async fn open_before(backend: &Arc<dyn Backend>) -> Database {
    let store = Store::over(backend);
    let (body, _) = backend.get(&key(2)).await.unwrap();
    let _ = backend.delete(&key(2)).await.unwrap();
    let database = open(store).await.unwrap();
    put(backend.as_ref(), &key(2), &body).await;
    database
}

fn breaking_at_once() -> ResilienceConfig {
    let mut config = ResilienceConfig::default()
        .with_max_retries(2)
        .with_base_backoff(Duration::from_millis(1));
    config.circuit_breaker = config.circuit_breaker.with_failure_threshold(1);
    config
}

/// The breaker opens with that very write, and its error is that of the last attempt.
#[tokio::test]
async fn a_circuit_breaker_that_opens_after_a_write_landed_is_no_proof_that_it_did_not() {
    let (dir, backend, store, _) = through_store().await;
    let config = breaking_at_once().with_local_dir(dir.path().join("local"));
    let stack = build_resilient_backend(store.clone(), config, Arc::new(NoopMetrics));
    let database = open(stack.backend).await.unwrap();
    store.next(Op::Put, &key(2), Fault::LandThenFail);
    assert_eq!(database.commit(one("t", "k", "first"), WAIT).await.unwrap().lsn(), 2);

    // It is open for writes, so this one is never sent.
    assert_not_stored(
        database.commit(one("t", "k", "second"), WAIT).await,
        ErrorKind::Unavailable,
    );
    assert_eq!(values(backend.as_ref()).await, ["first"]);
}

/// Nor if nothing can be read back either.
#[tokio::test]
async fn a_circuit_breaker_open_for_everything_leaves_a_sent_commit_unknown() {
    let (dir, backend, store, _) = through_store().await;
    let config = breaking_at_once().with_local_dir(dir.path().join("local"));
    let stack = build_resilient_backend(store.clone(), config, Arc::new(NoopMetrics));
    let database = open(stack.backend).await.unwrap();
    store.go_down(Dying::After);
    let timeout = Duration::from_millis(500);
    let error = unknown(&database.commit(one("t", "k", "first"), timeout).await.unwrap_err());
    assert!(open(backend).await.unwrap().settle(&error, WAIT).await.unwrap());
}

/// Attempts that the breaker stopped before the one that was refused didn't write anything.
#[tokio::test]
async fn a_refusal_after_attempts_that_were_not_sent_is_a_refusal() {
    let (_dir, _backend, store, _) = through_store().await;
    let mut config = breaking_at_once();
    config.circuit_breaker = config.circuit_breaker.with_open_duration(Duration::from_millis(100));
    let throttled = Arc::new(ThrottledBackend::new(store.clone(), &config));
    store.next(Op::Put, "x", Fault::Fail);
    throttled.put_cas("x", Vec::new(), None).await.unwrap_err();
    store.next(Op::Put, "y", Fault::Refuse);
    let retry = RetryBackend::new(throttled, 1000, Duration::from_millis(1));
    let error = retry.put_cas("y", b"v".to_vec(), None).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(is_permanent(&error), "{error:#}");
}

/// Nobody goes on with what would only panic again.
#[tokio::test]
async fn a_store_that_panics_fails_those_who_wait_and_leaves_a_handle_that_works() {
    let (_dir, backend, store, database) = through_store().await;
    store.next(Op::Put, &key(2), Fault::After(Box::pin(async { panic!("on purpose") })));
    let (first, second) = tokio::join!(
        database.commit(one("t", "k", "first"), WAIT),
        behind(&database, one("t", "k", "second"), WAIT),
    );
    let first = unknown(&first.unwrap_err());
    assert_not_stored(second, ErrorKind::Unavailable);
    // The one in doubt is sent again, by whoever asks for it.
    assert!(database.settle(&first, WAIT).await.unwrap());
    database.commit(one("t", "k", "third"), WAIT).await.unwrap();
    assert_eq!(values(backend.as_ref()).await, ["first", "third"]);
}

/// They poll their call in a thread of their own, so it isn't dropped with the runtime.
#[test]
fn callers_whose_own_runtime_is_shut_down_are_told_so() {
    let runtime = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    };
    let (own, other) = (runtime(), runtime());
    let (_dir, backend, store, database) = other.block_on(through_store());
    let (_never, held) = hold();
    store.next(Op::Put, &key(2), held);
    let commit = |value: &'static str| {
        let (handle, database) = (own.handle().clone(), database.clone());
        std::thread::spawn(move || handle.block_on(database.commit(one("t", "k", value), WAIT)))
    };
    let first = commit("first");
    while store.has_faults() {
        std::thread::sleep(Duration::from_millis(1));
    }
    let second = commit("second");
    std::thread::sleep(Duration::from_millis(50));
    own.shutdown_background();
    let first = unknown(&first.join().unwrap().unwrap_err());
    assert_not_stored(second.join().unwrap(), ErrorKind::Unavailable);
    other.block_on(async {
        assert!(database.settle(&first, WAIT).await.unwrap());
        assert_eq!(values(backend.as_ref()).await, ["first"]);
    });
}

/// Its handle is used from two runtimes, and the one that was committing goes away. Those who wait in the other one
/// get what they asked for, whether the request on its way got to the store or not.
#[test]
fn a_runtime_that_is_shut_down_leaves_its_commits_to_another() {
    for is_stored in [false, true] {
        shut_down_with_commits(is_stored);
    }
}

fn shut_down_with_commits(is_stored: bool) {
    let runtime = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    };
    let (committing, waiting) = (runtime(), runtime());
    let (_dir, backend, store, database) = waiting.block_on(through_store());
    let (release, held) = hold();
    store.next(Op::Put, &key(2), held);
    let never = Box::pin(std::future::pending());
    store.next(
        Op::Put,
        &key(3),
        match is_stored {
            true => Fault::ReplyAfter(never),
            false => Fault::After(never),
        },
    );

    let before = store.requests();
    let first = committing.spawn({
        let database = database.clone();
        async move { database.commit(one("t", "k", "first"), WAIT).await }
    });
    waiting.block_on(async {
        let sent = |count| {
            let store = store.clone();
            async move {
                while store.requests() < before + count {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        };
        sent(1).await;
        let shut_down = async {
            tokio::task::yield_now().await;
            // Behind all the others. Without anybody waiting in it, the runtime would leave them to this one before.
            let (queued, is_queued) = oneshot::channel();
            let own = database.clone();
            committing.spawn(async move {
                let mut last = Box::pin(own.create_table("never", WAIT));
                assert!(futures::poll!(last.as_mut()).is_pending());
                queued.send(()).unwrap();
                last.await
            });
            is_queued.await.unwrap();
            release.send(()).unwrap();
            assert_eq!(first.await.unwrap().unwrap().lsn(), 2);
            sent(2).await;
            committing.shutdown_background();
        };
        let (second, third, ()) = tokio::join!(
            database.commit(one("t", "k", "second"), WAIT),
            behind(&database, one("t", "k", "third"), WAIT),
            shut_down,
        );
        // There is a table in between.
        assert_eq!((second.unwrap().lsn(), third.unwrap().lsn()), (3, 5));
        assert_eq!(database.commit(one("t", "k", "fourth"), WAIT).await.unwrap().lsn(), 6);
        assert_eq!(values(backend.as_ref()).await, ["first", "second", "third", "fourth"]);
    });
}

/// It lost its position to another handle, and then the store went down.
#[tokio::test(start_paused = true)]
async fn an_unknown_commit_tells_of_the_last_position_it_was_sent_to() {
    let (_dir, backend, store, database) = through_store().await;
    store.next(Op::Put, &key(2), rival(&backend, "rival"));
    let down = store.clone();
    store.next(
        Op::Get,
        &key(2),
        Fault::After(Box::pin(async move { down.go_down(Dying::Before) })),
    );
    let error = unknown(&database.commit(one("t", "k", "v"), SHORT).await.unwrap_err());
    assert_eq!(error.lsn(), 3);
    store.come_back();
    assert!(database.settle(&error, WAIT).await.unwrap());
    assert_eq!(values(backend.as_ref()).await, ["rival", "v"]);
}

/// Callers that give up, with others that don't: what each was told is what is in the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_answer_is_true_whenever_the_callers_leave() {
    let (_dir, backend, store, database) = through_store().await;
    let other = open(Arc::clone(&backend)).await.unwrap();
    let rival = tokio::spawn(async move {
        for number in 0..40 {
            other
                .commit(one("t", "rival", &format!("rival {number}")), WAIT)
                .await
                .unwrap();
        }
    });
    for lsn in (5..60).step_by(5) {
        store.next(Op::Put, &key(lsn), Fault::LandThenFail);
        store.next(Op::Put, &key(lsn + 1), Fault::Fail);
    }
    let commits = (0..200_u64).map(|number| {
        let database = database.clone();
        async move {
            let timeout = Duration::from_micros(number * 700);
            let value = number.to_string();
            (number, database.commit(one("t", "k", &value), timeout).await)
        }
    });
    let answers = futures::future::join_all(commits).await;
    rival.await.unwrap();

    let mut stored = Vec::new();
    for (number, answer) in answers {
        let is_stored = match answer {
            Ok(_) => true,
            Err(error) if ErrorKind::of(&error) == ErrorKind::Unavailable => false,
            Err(error) => database.settle(&unknown(&error), WAIT).await.unwrap(),
        };
        if is_stored {
            stored.push(number.to_string());
        }
    }
    let mut written = values(backend.as_ref()).await;
    written.retain(|value| !value.starts_with("rival"));
    assert_eq!(written, stored, "each once, and in the order they were asked in");
}
