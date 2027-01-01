//! Trimming the log: what it leaves, what it needs before it destroys anything, and what becomes of
//! whoever is behind.

use super::checkpoint::{
    another_checkpoint, forged, has_all, hiding_ssts, key as checkpoint_key, listed, overwrite, put_row, remnant,
    stored, with_two_checkpoints,
};
use super::commit::{WAIT, one, read, with_table};
use super::flush::{insert, replace};
use super::large::padded;
use super::log::{Edit, HEADER, digested, key, next, records, sealed, undigested};
use super::open::open;
use super::outcomes::{assert_not_stored, hold, unknown};
use super::sst::{TAIL, key as sst_key, named};
use super::store::{Fault, Op, Store, cipher, objects, put};
use s3db::db::{Batch, Database, Unknown};
use s3db::{Backend, Cas, ErrorKind};
use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;
use sha2::{Digest, Sha256};
use std::sync::Arc;

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Remnant {
    database: ByteBuf,
    lsn: u64,
    id: ByteBuf,
    digest: ByteBuf,
}

/// Up to which position all are remnants, and that none after it is.
pub async fn trimmed(backend: &dyn Backend) -> u64 {
    let count = backend.list_prefix("app/main/log/").await.unwrap().len();
    let mut up_to = 0;
    for lsn in 1..=u64::try_from(count).unwrap() {
        let (body, etag) = backend.get(&key(lsn)).await.unwrap();
        assert!(etag.is_some(), "a gap at {lsn}");
        if body.starts_with(HEADER) {
            assert_eq!(up_to, lsn - 1, "a record before a remnant");
            up_to = lsn;
        }
    }
    up_to
}

/// Everything that can be done so that the log is as short as possible. It takes two records, after those trimmed.
pub async fn maintain(database: &Database) -> u64 {
    database.flush(WAIT).await.unwrap();
    database.checkpoint().await.unwrap();
    another_checkpoint(database).await;
    database.trim().await.unwrap()
}

/// [`maintain`] through a handle of its own, while a request waits.
pub fn maintained(backend: &Arc<dyn Backend>, rows: &'static [(&'static str, &'static str)]) -> Fault {
    let backend = Arc::clone(backend);
    Fault::After(Box::pin(async move {
        let database = open(backend).await.unwrap();
        for (key, value) in rows {
            put_row(&database, key, value).await;
        }
        assert!(maintain(&database).await > 0);
    }))
}

/// A handle that knows the log up to position 1, whose requests go through the store.
async fn behind(backend: &Arc<dyn Backend>) -> (Arc<Store>, Database) {
    let store = Store::over(backend);
    let database = open(store.clone()).await.unwrap();
    (store, database)
}

#[tokio::test]
async fn a_trimmed_record_leaves_what_is_documented() {
    let (_dir, backend, database) = with_two_checkpoints().await;
    let before = records(backend.as_ref()).await;
    let rest = objects(backend.as_ref()).await;
    let digest_of = |at: &str| {
        let (_, body, _) = rest.iter().find(|(key, ..)| key == at).unwrap();
        ByteBuf::from(Sha256::digest(body).to_vec())
    };
    assert_eq!(database.trim().await.unwrap(), 4);
    assert_eq!(trimmed(backend.as_ref()).await, 4);
    for record in &before[..4] {
        let at = key(record.lsn);
        let (body, _) = backend.get(&at).await.unwrap();
        let plain = cipher()
            .open(
                &format!("{at}#remnant"),
                undigested(&body).strip_prefix(HEADER).unwrap(),
            )
            .unwrap();
        let left: Remnant = rmp_serde::from_slice(&plain).unwrap();
        assert_eq!(plain, rmp_serde::to_vec_named(&left).unwrap());
        let expected = Remnant {
            database: record.database.clone(),
            lsn: record.lsn,
            id: record.id.clone(),
            digest: digest_of(&at),
        };
        assert_eq!(left, expected);
    }
    let positions: Vec<String> = (1..=4).map(key).collect();
    let others = |objects: Vec<(String, Vec<u8>, Option<String>)>| -> Vec<_> {
        let others = objects.into_iter().filter(|(key, ..)| !positions.contains(key));
        others.collect()
    };
    assert_eq!(others(objects(backend.as_ref()).await), others(rest));

    // A second one finds nothing to do, whoever does it.
    let left = objects(backend.as_ref()).await;
    for database in [&database, &open(Arc::clone(&backend)).await.unwrap()] {
        assert_eq!(database.trim().await.unwrap(), 0);
        has_all(database).await;
    }
    assert_eq!(objects(backend.as_ref()).await, left);
    put_row(&database, "more", "5").await;
    assert_eq!(maintain(&database).await, 5);
    has_all(&open(backend).await.unwrap()).await;
}

/// Nothing says then that what they have is anywhere else.
#[tokio::test]
async fn nothing_is_trimmed_without_a_checkpoint_that_covers_it() {
    let (_dir, backend, database) = with_table().await;
    let store = Store::over(&backend);
    let early = open(store.clone()).await.unwrap();
    put_row(&database, "k", "v").await;
    let requests = store.requests();
    assert_eq!(early.trim().await.unwrap(), 0);
    assert_eq!(store.requests(), requests);

    // With one, but with all of its rows only in the log.
    assert_eq!(database.checkpoint().await.unwrap(), 2);
    assert_eq!(database.trim().await.unwrap(), 0);
    // And with the rows flushed, but after it.
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(database.trim().await.unwrap(), 0);
    assert_eq!(records(backend.as_ref()).await.len(), 3);
    assert_eq!(database.checkpoint().await.unwrap(), 3);
    // Now it is covered, but by one alone: the one before it has none of the rows.
    assert_eq!(database.trim().await.unwrap(), 0);
    assert_eq!(another_checkpoint(&database).await, 4);

    // Another handle knows of it once it has started from it or found it stored, not before.
    early.latest().await.unwrap();
    assert_eq!(early.trim().await.unwrap(), 0);
    assert_eq!(early.checkpoint().await.unwrap(), 4);
    assert_eq!(early.trim().await.unwrap(), 2);
    put_row(&database, "k", "w").await;
    maintain(&database).await;
    put_row(&database, "k", "x").await;
    assert!(database.flush(WAIT).await.unwrap());
    database.checkpoint().await.unwrap();
    let opened = open(Arc::clone(&backend)).await.unwrap();
    assert_eq!(opened.trim().await.unwrap(), 0);
    another_checkpoint(&database).await;
    let opened = open(Arc::clone(&backend)).await.unwrap();
    assert_eq!(opened.trim().await.unwrap(), 3);
    assert_eq!(trimmed(backend.as_ref()).await, 8);
}

#[tokio::test]
async fn only_the_checkpoints_before_the_two_that_it_goes_by_are_deleted() {
    let (_dir, backend, database) = with_two_checkpoints().await;
    let other = open(Arc::clone(&backend)).await.unwrap();
    for number in 0..3 {
        put_row(&database, "more", &number.to_string()).await;
        database.checkpoint().await.unwrap();
    }
    put(backend.as_ref(), "app/main/ckpt/1", b"of nobody").await;
    // This one goes by the first two, and there are later ones.
    assert_eq!(other.trim().await.unwrap(), 4);
    let of_nobody = backend.delete("app/main/ckpt/1").await.unwrap();
    assert_eq!(of_nobody.confirmed, 1);
    assert_eq!(listed(backend.as_ref()).await, [7, 8, 9, 10, 11]);
    // Also with nothing else to do.
    assert_eq!(database.trim().await.unwrap(), 0);
    assert_eq!(listed(backend.as_ref()).await, [10, 11]);
    has_all(&open(backend).await.unwrap()).await;
}

/// Whoever writes to the bucket decides how many there are, so a trim takes no more than the last 1000 before the one
/// that it goes by, and the next one those before them.
#[tokio::test]
async fn a_trim_holds_a_bounded_number_of_checkpoints_and_the_next_one_goes_on() {
    let (_dir, backend, database) = with_table().await;
    for number in 0..1100 {
        put_row(&database, "k", &number.to_string()).await;
    }
    assert!(database.flush(WAIT).await.unwrap());
    let older = database.checkpoint().await.unwrap();
    let newer = another_checkpoint(&database).await;
    for lsn in 1..=1050 {
        put(backend.as_ref(), &checkpoint_key(lsn), b"of nobody").await;
    }
    assert!(database.trim().await.unwrap() > 0);
    let left: Vec<u64> = (1..=51).chain([older, newer]).collect();
    assert_eq!(listed(backend.as_ref()).await, left);
    database.trim().await.unwrap();
    assert_eq!(listed(backend.as_ref()).await, [older, newer]);
    let latest = open(backend).await.unwrap().latest().await.unwrap();
    assert_eq!(read(&latest, "t", "k").await.unwrap(), "1099");
}

#[tokio::test]
async fn an_older_checkpoint_is_found_behind_a_page_of_other_keys() {
    let (_dir, backend, database) = with_table().await;
    database.checkpoint().await.unwrap();
    let others = (0..1001).map(|number| {
        let backend = Arc::clone(&backend);
        async move { put(backend.as_ref(), &format!("{}-{number}", checkpoint_key(1)), b"").await }
    });
    futures::future::join_all(others).await;
    put_row(&database, "k", "v").await;
    database.checkpoint().await.unwrap();
    assert_eq!(maintain(&database).await, 2);
    let left = backend.list_prefix("app/main/ckpt/").await.unwrap();
    assert_eq!(left.len(), 1003);
    for (lsn, is_there) in [(1, false), (2, false), (3, true), (4, true)] {
        let (_, etag) = backend.get(&checkpoint_key(lsn)).await.unwrap();
        assert_eq!(etag.is_some(), is_there, "{lsn}");
    }
}

/// A process died with some of the last sixteen left, and the next one doesn't read all of the log.
#[tokio::test]
async fn a_trim_goes_on_where_another_one_stopped() {
    let (_dir, backend, database) = with_table().await;
    for number in 0..150 {
        put_row(&database, &(number % 7).to_string(), &number.to_string()).await;
    }
    assert!(database.flush(WAIT).await.unwrap());
    database.checkpoint().await.unwrap();
    another_checkpoint(&database).await;
    let all = records(backend.as_ref()).await;
    // The positions 97 to 112 were on their way.
    for left_out in [[97, 98, 112], [97, 105, 111], [110, 111, 112]] {
        for record in &all[..112] {
            let is_left = left_out.contains(&record.lsn);
            let body = match is_left {
                true => sealed(&key(record.lsn), record),
                false => remnant(record, &sealed(&key(record.lsn), record)),
            };
            overwrite(backend.as_ref(), &key(record.lsn), body).await;
        }
        for record in &all[112..151] {
            overwrite(backend.as_ref(), &key(record.lsn), sealed(&key(record.lsn), record)).await;
        }
        let (store, opened) = behind(&backend).await;
        let before = store.requests();
        assert_eq!(opened.trim().await.unwrap(), 3 + 39);
        assert_eq!(trimmed(backend.as_ref()).await, 151);
        // Both checkpoints and the record of the older one, the search, a read of each from 16 before what it found, the writes, the
        // listing of the checkpoints, and that of the SSTs with the footer of the only one and its block. Before that, up
        // to 33 more to find the first one that is left.
        let requests = store.requests() - before;
        assert!(requests < 3 + 5 + 39 + 32 + 42 + 2 + 3 + 33, "{requests}");
        // This one knows by now.
        let before = store.requests();
        assert_eq!(opened.trim().await.unwrap(), 0);
        assert_eq!(store.requests() - before, 4);
    }
    let snapshot = open(backend).await.unwrap().snapshot();
    for number in 143..150 {
        let row = read(&snapshot, "t", &(number % 7).to_string()).await;
        assert_eq!(row.unwrap(), number.to_string());
    }
}

/// Section 5.3, and G6: its request arrives when the log goes on somewhere else.
#[tokio::test(start_paused = true)]
async fn a_writer_that_was_stopped_goes_on_after_what_others_did() {
    let (_dir, backend, _) = with_table().await;
    let (store, database) = behind(&backend).await;
    store.next(
        Op::Put,
        &key(2),
        maintained(&backend, &[("k", "theirs"), ("other", "1"), ("k", "newest")]),
    );
    let (blind, absent, held) = tokio::join!(
        database.commit(one("t", "mine", "x"), WAIT),
        // It held when it was sent.
        database.commit(insert("k", "mine"), WAIT),
        database.commit(insert("free", "y"), WAIT),
    );
    assert!(!store.has_faults());
    let (blind, held) = (blind.unwrap(), held.unwrap());
    assert_not_stored(absent, ErrorKind::Conflict);
    assert_eq!((blind.lsn(), blind.index()), (7, 0));
    assert!(held.lsn() >= 7 && held > blind);
    for database in [&database, &open(Arc::clone(&backend)).await.unwrap()] {
        let snapshot = database.latest().await.unwrap();
        for (row, value) in [("mine", "x"), ("k", "newest"), ("other", "1"), ("free", "y")] {
            assert_eq!(read(&snapshot, "t", row).await.unwrap(), value, "{row}");
        }
    }
    assert_eq!(trimmed(backend.as_ref()).await, 4);
}

/// Its caller was told that it may be at 2 and nowhere else.
#[tokio::test(start_paused = true)]
async fn a_request_that_arrives_after_its_position_was_trimmed_writes_nothing() {
    let (_dir, backend, _) = with_table().await;
    let (store, database) = behind(&backend).await;
    store.next(Op::Put, &key(2), Fault::Strand);
    store.next(Op::Get, &key(2), Fault::Refuse);
    let error = unknown(&database.commit(one("t", "k", "late"), WAIT).await.unwrap_err());
    let other = open(Arc::clone(&backend)).await.unwrap();
    put_row(&other, "k", "v").await;
    assert_eq!(maintain(&other).await, 2);
    let before = objects(backend.as_ref()).await;
    assert_eq!(store.land_late().await, Cas::Conflict);
    assert_eq!(objects(backend.as_ref()).await, before);
    // The handle has it in doubt still, and finds out by what is left.
    assert_eq!(database.commit(one("t", "next", "w"), WAIT).await.unwrap().lsn(), 5);
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "v");
    for database in [&database, &other] {
        assert!(!database.settle(&error, WAIT).await.unwrap());
    }
}

/// Another call read it first, while this one was looking for what is behind it.
#[tokio::test(start_paused = true)]
async fn a_record_that_another_call_has_read_meanwhile_is_not_missing() {
    let (_dir, backend, other) = with_table().await;
    let (store, database) = behind(&backend).await;
    put_row(&other, "k", "v").await;
    assert_eq!(maintain(&other).await, 2);
    let second = database.clone();
    let meanwhile = async move {
        put_row(&other, "k", "4").await;
        put_row(&other, "k", "5").await;
        assert_eq!(second.latest().await.unwrap().lsn(), 6);
    };
    store.next(Op::List, "app/main/log/", Fault::After(Box::pin(meanwhile)));
    let snapshot = database.latest().await.unwrap();
    assert!(!store.has_faults());
    assert_eq!(snapshot.lsn(), 6);
    assert_eq!(read(&snapshot, "t", "k").await.unwrap(), "5");
}

/// Only what is left of it tells that it was stored: saying otherwise would have it repeated.
#[tokio::test(start_paused = true)]
async fn an_own_record_that_was_trimmed_is_known_by_its_identifier() {
    let (_dir, backend, _) = with_table().await;
    let (store, database) = behind(&backend).await;
    store.next(Op::Put, &key(2), Fault::LandThenFail);
    store.next(Op::Get, &key(2), maintained(&backend, &[("k", "theirs")]));
    let (first, second, beaten) = tokio::join!(
        database.commit(insert("k", "mine"), WAIT),
        database.commit(one("t", "other", "x"), WAIT),
        database.commit(insert("k", "again"), WAIT),
    );
    assert!(!store.has_faults());
    let places = [first.unwrap(), second.unwrap()].map(|version| (version.lsn(), version.index()));
    assert_eq!(places, [(2, 0), (2, 1)]);
    assert_not_stored(beaten, ErrorKind::Conflict);
    assert!(trimmed(backend.as_ref()).await >= 2);
    // It has its own, as it was told, and then everybody's.
    assert_eq!(read(&database.snapshot(), "t", "other").await.unwrap(), "x");
    assert_eq!(
        read(&database.latest().await.unwrap(), "t", "k").await.unwrap(),
        "theirs"
    );
    put_row(&database, "k", "last").await;
    let opened = open(backend).await.unwrap().snapshot();
    assert_eq!(read(&opened, "t", "k").await.unwrap(), "last");
    assert_eq!(read(&opened, "t", "other").await.unwrap(), "x");
}

/// Nobody can tell whose record it was, but the position is taken and the log goes on.
#[tokio::test(start_paused = true)]
async fn a_remnant_that_can_not_be_opened_leaves_in_doubt_only_what_was_sent() {
    for what in ["another key", "another database", "another position"] {
        let (_dir, backend, _) = with_table().await;
        let (store, database) = behind(&backend).await;
        let other = open(Arc::clone(&backend)).await.unwrap();
        put_row(&other, "k", "v").await;
        let mut theirs = records(backend.as_ref()).await.remove(1);
        maintain(&other).await;
        let body = match what {
            "another key" => digested([HEADER, b"sealed under a key that was forgotten"].concat()),
            "another database" => {
                theirs.database[0] ^= 1;
                remnant(&theirs, b"")
            }
            _ => backend.get(&key(1)).await.unwrap().0,
        };
        overwrite(backend.as_ref(), &key(2), body).await;

        let (first, table, second) = tokio::join!(
            database.commit(one("t", "sent", "x"), WAIT),
            database.create_table("between", WAIT),
            database.commit(one("t", "queued", "y"), WAIT),
        );
        let first = unknown(&first.unwrap_err());
        assert_eq!(first.lsn(), 2, "{what}");
        table.unwrap();
        assert_eq!(second.unwrap().lsn(), 6, "{what}");
        for database in [&database, &other] {
            assert_eq!(
                unknown(&database.settle(&first, WAIT).await.unwrap_err()),
                first,
                "{what}"
            );
        }
        let snapshot = open(Arc::clone(&backend)).await.unwrap().snapshot();
        assert_eq!(read(&snapshot, "t", "k").await.unwrap(), "v");
        assert_eq!(read(&snapshot, "t", "sent").await, None);
        assert_eq!(read(&snapshot, "t", "queued").await.unwrap(), "y");
        drop(store);
    }
}

#[tokio::test(start_paused = true)]
async fn what_is_left_of_a_record_tells_whether_a_commit_is_stored() {
    let (_dir, backend, _) = with_table().await;
    let (store, database) = behind(&backend).await;
    let early = open(Arc::clone(&backend)).await.unwrap();
    store.next(Op::Put, &key(2), Fault::LandThenFail);
    store.next(Op::Get, &key(2), Fault::Refuse);
    let error = unknown(&database.commit(one("t", "k", "v"), WAIT).await.unwrap_err());
    let other = open(Arc::clone(&backend)).await.unwrap();
    maintain(&other).await;
    assert_eq!(trimmed(backend.as_ref()).await, 2);
    let same = Unknown::new(error.lsn(), error.record(), error.digest());
    let not_there = Unknown::new(error.lsn(), [7; 16], error.digest());
    for database in [&early, &other, &database, &open(backend).await.unwrap()] {
        assert!(database.settle(&same, WAIT).await.unwrap());
        assert!(!database.settle(&not_there, WAIT).await.unwrap());
        assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "v");
    }
}

/// What it had stored may have been announced for deletion in a record that is gone.
#[tokio::test(start_paused = true)]
async fn a_flush_that_is_left_behind_is_given_up() {
    let (_dir, backend, first) = with_table().await;
    put_row(&first, "k", "old").await;
    let (store, database) = behind(&backend).await;
    store.next(Op::Put, &key(3), maintained(&backend, &[("k", "new"), ("other", "x")]));
    assert!(!database.flush(WAIT).await.unwrap());
    assert!(!store.has_faults());
    let named = stored(backend.as_ref(), *listed(backend.as_ref()).await.last().unwrap()).await;
    assert_eq!(named.sst.len(), 1);
    for database in [&database, &open(Arc::clone(&backend)).await.unwrap()] {
        assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "new");
        assert_eq!(read(&database.snapshot(), "t", "other").await.unwrap(), "x");
    }
    put_row(&database, "k", "last").await;
    assert!(database.flush(WAIT).await.unwrap());
}

#[tokio::test(start_paused = true)]
async fn a_reader_that_is_left_behind_goes_on_and_its_snapshots_stay() {
    let (_dir, backend, database) = with_table().await;
    put_row(&database, "k", "old").await;
    let reader = open(Arc::clone(&backend)).await.unwrap();
    let before = reader.snapshot();
    put_row(&database, "k", "new").await;
    put_row(&database, "other", "x").await;
    assert_eq!(maintain(&database).await, 4);
    let after = reader.latest().await.unwrap();
    assert_eq!(read(&after, "t", "k").await.unwrap(), "new");
    assert_eq!(read(&after, "t", "other").await.unwrap(), "x");
    assert_eq!(read(&before, "t", "k").await.unwrap(), "old");
    assert_eq!(read(&before, "t", "other").await, None);
    // Nor does who trims lose what it had taken out.
    put_row(&database, "k", "newest").await;
    let held = database.snapshot();
    put_row(&database, "k", "last").await;
    maintain(&database).await;
    assert_eq!(read(&held, "t", "k").await.unwrap(), "newest");
}

#[tokio::test(start_paused = true)]
async fn several_that_trim_at_once_do_the_work_of_one() {
    let (_dir, backend, database) = with_table().await;
    for number in 0..60 {
        put_row(&database, "k", &number.to_string()).await;
    }
    assert!(database.flush(WAIT).await.unwrap());
    database.checkpoint().await.unwrap();
    another_checkpoint(&database).await;
    let mut handles = vec![database.clone(), database];
    for _ in 0..3 {
        handles.push(open(Arc::clone(&backend)).await.unwrap());
    }
    let counts = futures::future::join_all(handles.iter().map(Database::trim)).await;
    let total: u64 = counts.into_iter().map(Result::unwrap).sum();
    assert_eq!(total, 61);
    assert_eq!(trimmed(backend.as_ref()).await, 61);
    let snapshot = open(backend).await.unwrap().snapshot();
    assert_eq!(read(&snapshot, "t", "k").await.unwrap(), "59");
}

/// Others have trimmed further, and deleted the checkpoint that this one knows of.
#[tokio::test(start_paused = true)]
async fn a_trim_whose_checkpoint_was_replaced_goes_by_the_later_one() {
    let (_dir, backend, database) = with_two_checkpoints().await;
    let other = open(Arc::clone(&backend)).await.unwrap();
    put_row(&other, "more", "5").await;
    assert!(other.flush(WAIT).await.unwrap());
    assert_eq!(other.checkpoint().await.unwrap(), 10);
    assert_eq!(another_checkpoint(&other).await, 11);
    for lsn in [7, 8] {
        let _ = backend.delete(&checkpoint_key(lsn)).await.unwrap();
    }
    assert_eq!(database.trim().await.unwrap(), 9);
    assert_eq!(trimmed(backend.as_ref()).await, 9);
    assert_eq!(database.snapshot().lsn(), 11);
    has_all(&open(backend).await.unwrap()).await;
}

/// It is about to be the only one that has what the records say.
#[tokio::test(start_paused = true)]
async fn nothing_is_trimmed_if_the_checkpoint_is_not_what_it_was() {
    let (_dir, backend, database) = with_two_checkpoints().await;
    let mut other = stored(backend.as_ref(), 8).await;
    other.keys_since += 1;
    let (sound, _) = backend.get(&checkpoint_key(8)).await.unwrap();
    for body in [forged(8, &other), b"junk".to_vec(), Vec::new()] {
        overwrite(backend.as_ref(), &checkpoint_key(8), body).await;
        let error = database.trim().await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
        assert_eq!(records(backend.as_ref()).await.len(), 8);
    }
    let _ = backend.delete(&checkpoint_key(8)).await.unwrap();
    let error = database.trim().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert_eq!(records(backend.as_ref()).await.len(), 8);
    // An older one, which has less, is no help either.
    put(backend.as_ref(), &checkpoint_key(3), b"junk").await;
    database.trim().await.unwrap_err();
    assert_eq!(records(backend.as_ref()).await.len(), 8);
    put(backend.as_ref(), &checkpoint_key(8), &sound).await;
    assert_eq!(database.trim().await.unwrap(), 4);
}

/// The records are the last thing that has its rows.
#[tokio::test(start_paused = true)]
async fn nothing_is_trimmed_while_an_sst_is_not_what_it_was() {
    type Damage = fn(&[u8]) -> Option<Vec<u8>>;
    let cases: [(&str, Damage); 6] = [
        ("missing", |_| None),
        ("empty", |_| Some(Vec::new())),
        ("cut short", |sound| Some(sound[..sound.len() - TAIL - 1].to_vec())),
        ("with another byte in its footer", |sound| {
            let mut body = sound.to_vec();
            let at = body.len() - TAIL - 20;
            body[at] ^= 1;
            Some(body)
        }),
        // The footer has nothing wrong.
        ("with another byte in a block", |sound| {
            let mut body = sound.to_vec();
            body[40] ^= 1;
            Some(body)
        }),
        ("replaced", |sound| Some(vec![b'x'; sound.len()])),
    ];
    let (_dir, backend, database) = with_two_checkpoints().await;
    let at = sst_key(&named(backend.as_ref()).await[0].name);
    let (sound, _) = backend.get(&at).await.unwrap();
    // It has read the footer by now, and that says nothing of what is there.
    has_all(&database).await;
    for (what, damage) in cases {
        match damage(&sound) {
            None => drop(backend.delete(&at).await.unwrap()),
            Some(body) => overwrite(backend.as_ref(), &at, body).await,
        }
        let before = objects(backend.as_ref()).await;
        for database in [&database, &open(Arc::clone(&backend)).await.unwrap()] {
            let error = database.trim().await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}: {error:#}");
            let text = format!("{error:#}");
            assert!(text.contains(&at) && text.contains("nothing was trimmed"), "{text}");
        }
        assert_eq!(objects(backend.as_ref()).await, before, "{what}");
        let _ = backend.delete(&at).await.unwrap();
        put(backend.as_ref(), &at, &sound).await;
    }
    assert_eq!(database.trim().await.unwrap(), 4);
    has_all(&open(backend).await.unwrap()).await;
}

/// Its records are gone, but whatever deleted it may be about to delete the others.
#[tokio::test(start_paused = true)]
async fn an_older_sst_that_is_lost_stops_the_next_trim() {
    let (_dir, backend, database) = with_two_checkpoints().await;
    assert_eq!(database.trim().await.unwrap(), 4);
    let at = sst_key(&named(backend.as_ref()).await[0].name);
    let (sound, _) = backend.get(&at).await.unwrap();
    put_row(&database, "more", "5").await;
    assert!(database.flush(WAIT).await.unwrap());
    database.checkpoint().await.unwrap();
    another_checkpoint(&database).await;
    let _ = backend.delete(&at).await.unwrap();
    let error = database.trim().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert!(format!("{error:#}").contains(&at), "{error:#}");
    assert_eq!(trimmed(backend.as_ref()).await, 4);

    // One that is there and isn't listed is no reason to stop.
    put(backend.as_ref(), &at, &sound).await;
    let hiding = open(hiding_ssts(&backend)).await.unwrap();
    assert_eq!(hiding.trim().await.unwrap(), 5);
    has_all(&open(backend).await.unwrap()).await;
}

/// It has to be one that the database can be opened from.
#[tokio::test(start_paused = true)]
async fn an_older_checkpoint_that_is_damaged_is_not_one_of_the_two() {
    let (_dir, backend, database) = with_two_checkpoints().await;
    put_row(&database, "more", "5").await;
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(database.checkpoint().await.unwrap(), 10);
    assert_eq!(another_checkpoint(&database).await, 11);
    overwrite(backend.as_ref(), &checkpoint_key(10), b"junk".to_vec()).await;
    // It goes by the one of position 8.
    assert_eq!(database.trim().await.unwrap(), 4);
    assert_eq!(listed(backend.as_ref()).await, [8, 10, 11]);
    overwrite(backend.as_ref(), &checkpoint_key(8), b"junk".to_vec()).await;
    assert_eq!(database.trim().await.unwrap(), 0);
    assert_eq!(listed(backend.as_ref()).await, [8, 10, 11]);
    assert_eq!(another_checkpoint(&database).await, 12);
    assert_eq!(database.trim().await.unwrap(), 5);
    assert_eq!(listed(backend.as_ref()).await, [11, 12]);
    has_all(&open(backend).await.unwrap()).await;
}

/// Without encryption anybody can write one that is well formed and isn't true.
#[tokio::test(start_paused = true)]
async fn nothing_is_trimmed_by_an_older_checkpoint_that_does_not_fit_the_log() {
    let (_dir, backend, database) = with_two_checkpoints().await;
    let sound = stored(backend.as_ref(), 7).await;
    let mut other_record = sound.clone();
    other_record.digest = ByteBuf::from([3; 32]);
    let mut more_flushed = sound.clone();
    more_flushed.flushed = 6;
    let before = records(backend.as_ref()).await.len();
    for wrong in [other_record, more_flushed] {
        overwrite(backend.as_ref(), &checkpoint_key(7), forged(7, &wrong)).await;
        let error = database.trim().await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
        assert_eq!(records(backend.as_ref()).await.len(), before);
        assert_eq!(listed(backend.as_ref()).await, [7, 8]);
    }
    overwrite(backend.as_ref(), &checkpoint_key(7), forged(7, &sound)).await;
    assert_eq!(database.trim().await.unwrap(), 4);
}

/// What it was to be the remnant of can't be told, so it stops, and what is there stays there.
#[tokio::test(start_paused = true)]
async fn a_record_that_is_not_as_it_should_be_is_not_trimmed() {
    for what in ["junk", "empty", "missing", "of another position", "of another database"] {
        let (_dir, backend, database) = with_table().await;
        for number in 0..40 {
            put_row(&database, "k", &number.to_string()).await;
        }
        assert!(database.flush(WAIT).await.unwrap());
        database.checkpoint().await.unwrap();
        another_checkpoint(&database).await;
        let mut record = records(backend.as_ref()).await.remove(19);
        assert_eq!(record.lsn, 20);
        let body = match what {
            "junk" => b"junk".to_vec(),
            "of another position" => backend.get(&key(21)).await.unwrap().0,
            "of another database" => {
                record.database[0] ^= 1;
                sealed(&key(20), &record)
            }
            _ => Vec::new(),
        };
        match what {
            "missing" => drop(backend.delete(&key(20)).await.unwrap()),
            _ => overwrite(backend.as_ref(), &key(20), body.clone()).await,
        }
        let error = database.trim().await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}: {error:#}");
        assert!(format!("{error:#}").contains(&key(20)), "{what}: {error:#}");
        let (left, etag) = backend.get(&key(20)).await.unwrap();
        assert_eq!((left, etag.is_none()), (body, what == "missing"), "{what}");
        // None of the ones after those that were on their way with it.
        for lsn in 33..=41 {
            let (body, _) = backend.get(&key(lsn)).await.unwrap();
            assert!(!body.starts_with(HEADER), "{what} {lsn}");
        }
        assert_eq!(listed(backend.as_ref()).await, [42, 43]);
        assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "39");
    }
}

/// Something else than a remnant took its place between the read and the write.
#[tokio::test(start_paused = true)]
async fn a_record_that_is_replaced_while_it_is_trimmed_stops_it() {
    for unanswered in [false, true] {
        let (_dir, backend, _) = with_two_checkpoints().await;
        let (store, database) = behind(&backend).await;
        let mut other = records(backend.as_ref()).await.remove(2);
        other.id = ByteBuf::from([8; 16]);
        let (at, rival) = (key(3), Arc::clone(&backend));
        let body = sealed(&at, &other);
        let expected = body.clone();
        let write = async move { overwrite(rival.as_ref(), &key(3), body).await };
        match unanswered {
            false => store.next(Op::Put, &at, Fault::After(Box::pin(write))),
            true => {
                store.next(Op::Put, &at, Fault::Fail);
                // The first look is the one that it was trimmed by.
                let (release, held) = hold();
                store.next(Op::Get, &at, held);
                release.send(()).unwrap();
                store.next(Op::Get, &at, Fault::After(Box::pin(write)));
            }
        }
        let error = database.trim().await.unwrap_err();
        assert!(!store.has_faults());
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
        assert_eq!(backend.get(&at).await.unwrap().0, expected);
        assert_eq!(listed(backend.as_ref()).await, [7, 8]);
    }
}

/// The first record is a remnant, and it is what tells that there was a database.
#[tokio::test]
async fn a_trimmed_database_that_lost_its_format_is_not_created_again() {
    let (_dir, backend, database) = with_two_checkpoints().await;
    assert_eq!(database.trim().await.unwrap(), 4);
    let _ = backend.delete("app/main/FORMAT").await.unwrap();
    for opened in [
        open(Arc::clone(&backend)).await,
        super::open::create(Arc::clone(&backend)).await,
    ] {
        let error = opened.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    }
}

/// Without its checkpoints nothing has what was trimmed, and no less is shown.
#[tokio::test(start_paused = true)]
async fn a_trimmed_database_that_lost_its_checkpoints_does_not_open() {
    let (_dir, backend, database) = with_two_checkpoints().await;
    assert_eq!(database.trim().await.unwrap(), 4);
    for lsn in [7, 8] {
        let _ = backend.delete(&checkpoint_key(lsn)).await.unwrap();
    }
    let error = open(Arc::clone(&backend)).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    // Whoever has it whole can store it again.
    assert_eq!(database.checkpoint().await.unwrap(), 8);
    has_all(&open(backend).await.unwrap()).await;
}

/// Several handles add to a counter while others trim as fast as they can.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_counter_loses_nothing_while_the_log_is_trimmed() {
    const WRITERS: u32 = 3;
    const ROUNDS: u32 = 30;
    let (_dir, backend, database) = with_table().await;
    database.commit(insert("n", "0"), WAIT).await.unwrap();
    let maintainer = tokio::spawn({
        let backend = Arc::clone(&backend);
        async move {
            let mut total = 0;
            loop {
                let database = open(Arc::clone(&backend)).await.unwrap();
                total += maintain(&database).await;
                let done = database.latest().await.unwrap();
                if read(&done, "t", "done").await.is_some() {
                    return total;
                }
            }
        }
    });
    let writers = (0..WRITERS).map(|_| {
        let backend = Arc::clone(&backend);
        tokio::spawn(async move {
            let database = open(backend).await.unwrap();
            let mut added = 0;
            let mut last = None;
            while added < ROUNDS {
                let row = database.snapshot().get("t", "n").await.unwrap().unwrap();
                assert!(last <= Some(row.version), "a handle went back");
                last = Some(row.version);
                let count: u32 = String::from_utf8(row.value).unwrap().parse().unwrap();
                let mut batch: Batch = replace("n", &(count + 1).to_string(), row.version);
                if added % 3 == 0 {
                    batch = padded(batch);
                }
                match database.commit(batch, WAIT).await {
                    Ok(_) => added += 1,
                    Err(error) => assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}"),
                }
            }
        })
    });
    for writer in futures::future::join_all(writers).await {
        writer.unwrap();
    }
    put_row(&database, "done", "yes").await;
    let total = maintainer.await.unwrap();
    assert!(total > 0);
    assert_eq!(trimmed(backend.as_ref()).await, total);
    for database in [&database, &open(backend).await.unwrap()] {
        let count = read(&database.latest().await.unwrap(), "t", "n").await.unwrap();
        assert_eq!(count, (WRITERS * ROUNDS).to_string());
    }
}

/// Another process wrote this one: only its header is looked at, as it may be of a newer version.
#[tokio::test]
async fn a_record_is_trimmed_by_its_header() {
    let (_dir, backend, database) = with_table().await;
    let edits = vec![super::log::Edit::Noop];
    let record = next(backend.as_ref(), Vec::new(), edits).await;
    put(backend.as_ref(), &key(2), &sealed(&key(2), &record)).await;
    put_row(&database, "k", "v").await;
    assert_eq!(maintain(&database).await, 3);
    let (body, _) = backend.get(&key(2)).await.unwrap();
    let plain = cipher()
        .open(&format!("{}#remnant", key(2)), &undigested(&body)[HEADER.len()..])
        .unwrap();
    let left: Remnant = rmp_serde::from_slice(&plain).unwrap();
    assert_eq!((left.lsn, left.id), (2, record.id));
}

/// Otherwise such a log would never get any shorter, and opening the database would read all of it.
#[tokio::test]
async fn a_log_that_only_creates_tables_is_trimmed() {
    let (_dir, backend, database) = with_table().await;
    for number in 0..4 {
        database.create_table(&format!("u{number}"), WAIT).await.unwrap();
    }
    assert!(database.flush(WAIT).await.unwrap());
    let written = records(backend.as_ref()).await;
    let expected = Edit::Tables {
        from: 0,
        to: 5,
        remove: Vec::new(),
        add: Vec::new(),
    };
    assert_eq!(written.last().unwrap().edits, [expected]);
    // Nor does one find work to do in another, of whatever handle, or in one that it starts from.
    for database in [&database, &open(Arc::clone(&backend)).await.unwrap()] {
        assert!(!database.flush(WAIT).await.unwrap());
    }
    assert_eq!(database.checkpoint().await.unwrap(), 6);
    assert!(!open(Arc::clone(&backend)).await.unwrap().flush(WAIT).await.unwrap());
    another_checkpoint(&database).await;
    assert_eq!(database.trim().await.unwrap(), 5);
    assert_eq!(trimmed(backend.as_ref()).await, 5);
    assert!(backend.list_prefix("app/main/sst/").await.unwrap().is_empty());

    let opened = open(Arc::clone(&backend)).await.unwrap();
    for table in ["t", "u0", "u3", "at-7"] {
        opened.commit(one(table, "k", table), WAIT).await.unwrap();
    }
    assert_eq!(maintain(&opened).await, 6);
    let snapshot = open(backend).await.unwrap().snapshot();
    for table in ["t", "u0", "u3", "at-7"] {
        assert_eq!(read(&snapshot, table, "k").await.unwrap(), table);
    }
}

/// The rows of somebody else that arrive meanwhile aren't taken for flushed.
#[tokio::test(start_paused = true)]
async fn a_flush_without_rows_that_loses_its_position_to_some_leaves_them_in_the_log() {
    let (_dir, backend, other) = with_table().await;
    let (store, database) = behind(&backend).await;
    let write = async move { put_row(&other, "k", "v").await };
    store.next(Op::Put, &key(2), Fault::After(Box::pin(write)));
    assert!(database.flush(WAIT).await.unwrap());
    assert!(!store.has_faults());
    let last = records(backend.as_ref()).await.pop().unwrap();
    assert!(matches!(last.edits[..], [Edit::Tables { from: 0, to: 1, .. }]));
    // They are the next one's.
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(named(backend.as_ref()).await.len(), 1);
    assert_eq!(maintain(&database).await, 3);
    let snapshot = open(backend).await.unwrap().snapshot();
    assert_eq!(read(&snapshot, "t", "k").await.unwrap(), "v");
}
