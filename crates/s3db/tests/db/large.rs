//! Transactions whose rows go in an object of their own, sections 4.2, 4.7 and 9 of
//! `docs/s3db-commit-log.md`. The clock is paused but where threads race.

use super::checkpoint;
use super::commit::{WAIT, one, read, with_table};
use super::commit_faults::{rival, through_store};
use super::flush::{has, insert, overwrite, replace};
use super::flush_faults::{Upload, Uploads};
use super::log::{Data, Edit, Sst, Txn, append, key, records};
use super::open::open;
use super::outcomes::{assert_not_stored, hold, unknown};
use super::sst::{Row, TAIL, Wrong, blocks, forged, key as sst_key, named, row};
use super::store::{Dying, Fault, Op, Store, put, redb};
use futures::future::join_all;
use s3db::cipher::SALT_LEN;
use s3db::db::{Batch, Database, NewDatabase, Options, Version};
use s3db::{Backend, Cipher, ErrorKind};
use serde_bytes::ByteBuf;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const SHORT: Duration = Duration::from_secs(5);
const LIMIT: usize = 64 * 1024;
const NAME: &str = "00000000000000000001-0123456789abcdef0123456789abcdef.sst";

/// `batch` with a row that makes it too large for a record. It is behind any other of the table.
pub fn padded(mut batch: Batch) -> Batch {
    batch.put("t", "~padding", vec![b'x'; LIMIT]);
    batch
}

pub fn large(key: &str, value: &str) -> Batch {
    padded(one("t", key, value))
}

/// What names the objects of the transactions, in the order of the log.
pub async fn data(backend: &dyn Backend) -> Vec<Data> {
    let txns = records(backend).await.into_iter().flat_map(|record| record.txns);
    txns.filter_map(|txn| {
        assert!(txn.data.is_none() || txn.writes.is_empty());
        txn.data
    })
    .collect()
}

/// `data` as if it were an SST, whose format it has.
fn as_sst(data: &Data) -> Sst {
    let (first, last) = (&data.tables[0], data.tables.last().unwrap());
    Sst {
        name: data.name.clone(),
        level: 0,
        bytes: data.bytes,
        footer: data.footer,
        digest: data.digest.clone(),
        rows: data.tables.iter().map(|table| table.3).sum(),
        min: (first.0, first.1.clone()),
        max: (last.0, last.2.clone()),
        oldest: (0, 0),
        newest: (0, 0),
    }
}

pub async fn stored(backend: &dyn Backend) -> Vec<String> {
    let listed = backend.list_prefix("app/main/sst/").await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

#[tokio::test]
async fn only_what_goes_over_the_limit_has_an_object() {
    let (_dir, backend, database) = with_table().await;
    // Keys and values, 16 bytes for the write and 16 for the transaction.
    let fits = "v".repeat(LIMIT - 1 - 32);
    let first = database.commit(one("t", "a", &fits), WAIT).await.unwrap();
    assert!(stored(backend.as_ref()).await.is_empty());
    let over = format!("{fits}v");
    let second = database.commit(one("t", "b", &over), WAIT).await.unwrap();
    let data = data(backend.as_ref()).await;
    assert_eq!(
        (data.len(), stored(backend.as_ref()).await),
        (1, vec![sst_key(&data[0].name)])
    );

    let rows = [("a", Some(fits.as_str())), ("aa", None), ("b", Some(over.as_str()))];
    has(&database, &backend, &rows).await;
    let snapshot = database.snapshot();
    assert!(database.flush(WAIT).await.unwrap());
    has(&database, &backend, &rows).await;
    assert_eq!(read(&snapshot, "t", "b").await.unwrap(), over);
    for snapshot in [snapshot, open(backend).await.unwrap().snapshot()] {
        for (key, version) in [("a", first), ("b", second)] {
            assert_eq!(snapshot.get("t", key).await.unwrap().unwrap().version, version);
        }
    }
}

#[tokio::test]
async fn a_large_transaction_is_stored_as_documented() {
    let (_dir, backend, database) = with_table().await;
    database.create_table("s", WAIT).await.unwrap();
    let mut batch = Batch::new();
    batch.put("s", "k", "of the other table").delete("t", "b");
    for (key, len) in [("a", 10), ("c", LIMIT), ("d", 10)] {
        batch.put("t", key, vec![b'v'; len]);
    }
    let version = database.commit(batch, WAIT).await.unwrap();

    let data = data(backend.as_ref()).await.remove(0);
    assert!(data.name.starts_with("00000000000000000002-"), "{}", data.name);
    let bytes = |text: &str| ByteBuf::from(text.as_bytes());
    let tables = [(1, bytes("a"), bytes("d"), 4), (2, bytes("k"), bytes("k"), 1)];
    assert_eq!(data.tables, tables);
    // Without a version: the object was stored before it had one.
    let rows: Vec<Row> = blocks(backend.as_ref(), &as_sst(&data)).await.concat();
    let deleted = row("b", (0, 0), None);
    assert!(rows.len() == 5 && rows.contains(&deleted));
    assert!(rows.iter().all(|row| (row.2, row.3) == (0, 0)));

    // The flush copies them with theirs, and the object is not needed any more.
    assert!(database.flush(WAIT).await.unwrap());
    let sst = named(backend.as_ref()).await.remove(0);
    let place = (version.lsn(), version.index());
    assert_eq!((sst.rows, sst.oldest, sst.newest), (5, place, place));
    let copied: Vec<Row> = blocks(backend.as_ref(), &sst).await.concat();
    assert!(copied.contains(&row("b", place, None)));
}

/// Small and large, one over another, from two handles, with flushes and snapshots in between.
#[tokio::test]
async fn whichever_way_rows_are_stored_the_last_one_wins() {
    let (_dir, backend, database) = with_table().await;
    database.create_table("u", WAIT).await.unwrap();
    let other = open(Arc::clone(&backend)).await.unwrap();
    let mut now: BTreeMap<(&str, String), String> = BTreeMap::new();
    let mut taken = Vec::new();
    for round in 0..60_usize {
        let writer = if round % 3 == 0 { &other } else { &database };
        let mut batch = Batch::new();
        for step in 0..3 {
            let table = if (round + step) % 4 == 0 { "u" } else { "t" };
            let key = ((round * 7 + step * 5) % 6).to_string();
            if (round + step) % 5 == 2 {
                batch.delete(table, key.clone());
                now.remove(&(table, key));
            } else {
                batch.put(table, key.clone(), round.to_string());
                now.insert((table, key), round.to_string());
            }
        }
        if round % 2 == 0 {
            batch = padded(batch);
        }
        writer.commit(batch, WAIT).await.unwrap();
        taken.push((database.latest().await.unwrap(), now.clone()));
        if round % 7 == 5 {
            assert!(writer.flush(WAIT).await.unwrap());
            taken.push((open(Arc::clone(&backend)).await.unwrap().snapshot(), now.clone()));
        }
        if taken.len() > 6 {
            taken.remove(round * 5 % taken.len());
        }
        for (snapshot, expected) in &taken {
            for table in ["t", "u"] {
                for key in (0..6).map(|key| key.to_string()) {
                    let value = expected.get(&(table, key.clone()));
                    let found = read(snapshot, table, &key).await;
                    assert_eq!(found.as_ref(), value, "{round}: {table} {key} at {}", snapshot.lsn());
                }
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn it_takes_one_more_request_and_losing_the_position_does_not_repeat_it() {
    let (_dir, backend, store, database) = through_store().await;
    let requests = store.requests();
    database.commit(large("k", "first"), WAIT).await.unwrap();
    assert_eq!(store.requests() - requests, 2);

    for lsn in [3, 4] {
        store.next(Op::Put, &key(lsn), rival(&backend, "theirs"));
    }
    let version = database.commit(large("k", "ours"), WAIT).await.unwrap();
    assert_eq!(version.lsn(), 5);
    assert!(!store.has_faults());
    assert_eq!(stored(backend.as_ref()).await.len(), 2);
    has(&database, &backend, &[("k", Some("ours")), ("rival", Some("theirs"))]).await;

    // Nor does finding out about a record in doubt.
    store.next(Op::Put, &key(6), Fault::Strand);
    store.next(Op::Get, &key(6), Fault::Refuse);
    let doubt = unknown(&database.commit(large("k", "late"), WAIT).await.unwrap_err());
    assert!(database.settle(&doubt, WAIT).await.unwrap());
    assert_eq!(stored(backend.as_ref()).await.len(), 3);
    has(&database, &backend, &[("k", Some("late"))]).await;
}

/// The newest object that may have a row is read first, and the others not at all if it has it.
#[tokio::test(start_paused = true)]
async fn reading_a_row_of_several_large_transactions_takes_one_block() {
    let (_dir, backend, _) = with_table().await;
    let writer = open(Arc::clone(&backend)).await.unwrap();
    for value in ["1", "2", "3"] {
        writer.commit(large("k", value), WAIT).await.unwrap();
    }
    let store = Store::over(&backend);
    let database = open(store.clone()).await.unwrap();
    for (requests, key, value) in [(3 + 1, "k", Some("3")), (0, "k", Some("3")), (0, "a", None)] {
        let before = store.requests();
        assert_eq!(read(&database.snapshot(), "t", key).await.as_deref(), value);
        assert_eq!(store.requests() - before, requests, "{key}");
    }
    // Written again in the log, it is in memory.
    database.commit(one("t", "k", "4"), WAIT).await.unwrap();
    let before = store.requests();
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "4");
    assert_eq!(store.requests(), before);
}

/// It may arrive later, so a record that named it could be there before it is.
#[tokio::test(start_paused = true)]
async fn an_upload_without_an_answer_is_never_named() {
    for (how, failures, ends) in [
        (Upload::Dropped, 1, None),
        (Upload::LostReply, 4, None),
        (Upload::Dropped, 5, Some(ErrorKind::Unavailable)),
        (Upload::LostReply, 5, Some(ErrorKind::Unavailable)),
        (Upload::Refused, 1, Some(ErrorKind::Refused)),
    ] {
        let (_dir, backend, _) = with_table().await;
        let store = Uploads::over(&backend, failures, how);
        let database = open(store.clone()).await.unwrap();
        let (large, next) = tokio::join!(
            database.commit(large("k", "large"), WAIT),
            database.commit(one("t", "next", "v"), WAIT),
        );
        // Only its own commit ends because of it, and the one behind doesn't overtake it.
        let next = next.unwrap();
        match ends {
            None => assert!(large.unwrap() < next),
            Some(kind) => assert_not_stored(large, kind),
        }
        let unanswered = store.unanswered.lock().unwrap().clone();
        assert_eq!(unanswered.len(), failures);
        let data = data(backend.as_ref()).await;
        assert_eq!(data.len(), usize::from(ends.is_none()));
        assert!(data.iter().all(|data| !unanswered.contains(&sst_key(&data.name))));
        let value = ends.is_none().then_some("large");
        has(&database, &backend, &[("k", value), ("next", Some("v"))]).await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_upload_that_never_ends_holds_up_those_behind_until_its_caller_leaves() {
    let (_dir, backend, _) = with_table().await;
    let store = Uploads::over(&backend, 1, Upload::Hangs);
    let database = open(store).await.unwrap();
    let (before, stuck, also, next) = tokio::join!(
        database.commit(one("t", "before", "v"), SHORT / 2),
        database.commit(large("k", "stuck"), SHORT),
        async {
            // The first upload has to be the other one.
            tokio::time::sleep(SHORT / 4).await;
            database.commit(large("k", "also"), WAIT).await
        },
        async {
            tokio::time::sleep(SHORT / 2).await;
            database.commit(one("t", "next", "v"), WAIT).await
        },
    );
    assert_not_stored(stuck, ErrorKind::Unavailable);
    let versions = [before, also, next].map(Result::unwrap);
    assert!(versions.is_sorted_by(|a, b| a < b), "{versions:?}");
    has(&database, &backend, &[("k", Some("also"))]).await;
    // Nothing of it is written later.
    assert_eq!(data(backend.as_ref()).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commits_of_any_size_keep_their_order() {
    let (_dir, backend, database) = with_table().await;
    let batches = (0..60).map(|number: usize| {
        let batch = one("t", "last", &number.to_string());
        match number % 3 {
            0 => batch,
            _ => padded(batch),
        }
    });
    let ended = join_all(batches.map(|batch| database.commit(batch, WAIT))).await;
    let versions: Vec<Version> = ended.into_iter().map(Result::unwrap).collect();
    assert!(versions.is_sorted_by(|a, b| a < b), "{versions:?}");
    has(&database, &backend, &[("last", Some("59"))]).await;
    assert!(database.flush(WAIT).await.unwrap());
    has(&database, &backend, &[("last", Some("59"))]).await;
}

/// Whoever deletes objects announces them first, and from then on nobody may name them.
#[tokio::test(start_paused = true)]
async fn what_was_announced_for_deletion_is_stored_again_under_another_name() {
    let (_dir, backend, store, database) = through_store().await;
    let theirs = Arc::clone(&backend);
    let announce = async move {
        let names = stored(theirs.as_ref()).await;
        let names = names
            .iter()
            .map(|key| key.strip_prefix("app/main/sst/").unwrap().to_string());
        let announced = Edit::Candidates { names: names.collect() };
        append(theirs.as_ref(), Vec::new(), vec![announced]).await;
        // It may be deleted at once.
        for key in stored(theirs.as_ref()).await {
            let _ = theirs.delete(&key).await.unwrap();
        }
    };
    store.next(Op::Put, &key(2), Fault::After(Box::pin(announce)));
    assert_eq!(database.commit(large("k", "v"), WAIT).await.unwrap().lsn(), 3);
    assert!(!store.has_faults());
    let named = data(backend.as_ref()).await;
    assert_eq!(stored(backend.as_ref()).await, [sst_key(&named[0].name)]);
    has(&database, &backend, &[("k", Some("v"))]).await;
}

#[tokio::test(start_paused = true)]
async fn conditions_hold_on_the_rows_of_a_large_transaction() {
    let (_dir, backend, database) = with_table().await;
    let small = database.commit(one("t", "k", "small"), WAIT).await.unwrap();
    database.commit(one("t", "gone", "x"), WAIT).await.unwrap();
    let mut batch = large("k", "large");
    batch.delete("t", "gone").require_version("t", "k", small);
    let version = database.commit(batch, WAIT).await.unwrap();
    let opened = open(Arc::clone(&backend)).await.unwrap();
    for database in [&database, &opened] {
        for broken in [
            insert("k", "x"),
            replace("k", "x", small),
            replace("gone", "x", version),
        ] {
            assert_not_stored(database.commit(broken.clone(), WAIT).await, ErrorKind::Conflict);
            assert_not_stored(database.commit(padded(broken), WAIT).await, ErrorKind::Conflict);
        }
    }
    opened.commit(insert("gone", "again"), WAIT).await.unwrap();
    // Between the ends of the object, and not in it.
    let inserted = database.commit(insert("l", "new"), WAIT).await.unwrap();
    let replaced = database.commit(replace("k", "last", version), WAIT).await.unwrap();
    assert!(inserted < replaced);
    has(
        &database,
        &backend,
        &[("k", Some("last")), ("gone", Some("again")), ("l", Some("new"))],
    )
    .await;

    // Of those of one record: only the first can win.
    let (won, lost, large_one) = tokio::join!(
        database.commit(padded(insert("one", "a")), WAIT),
        database.commit(insert("one", "b"), WAIT),
        database.commit(padded(insert("one", "c")), WAIT),
    );
    won.unwrap();
    assert_not_stored(lost, ErrorKind::Conflict);
    assert_not_stored(large_one, ErrorKind::Conflict);
}

/// A condition that was read already is looked at again if a large transaction may break it.
#[tokio::test(start_paused = true)]
async fn a_condition_sees_the_large_transactions_committed_since_it_was_checked() {
    // Whether the row was flushed, and what the other process does with it.
    for is_flushed in [false, true] {
        for (is_deleted, is_large) in [(false, true), (true, true), (true, false)] {
            let (_dir, backend, store, database) = through_store().await;
            let old = database.commit(large("k", "old"), WAIT).await.unwrap();
            if is_flushed {
                assert!(database.flush(WAIT).await.unwrap());
            }
            let theirs = open(Arc::clone(&backend)).await.unwrap();
            let next = theirs.snapshot().lsn() + 1;
            let meanwhile = async move {
                let mut batch = one("t", "k", "theirs");
                if is_deleted {
                    batch.delete("t", "k");
                }
                let batch = if is_large { padded(batch) } else { batch };
                theirs.commit(batch, WAIT).await.unwrap();
            };
            store.next(Op::Put, &key(next), Fault::After(Box::pin(meanwhile)));
            let (replaced, inserted) = tokio::join!(
                database.commit(replace("k", "ours", old), WAIT),
                database.commit(padded(insert("k", "new")), WAIT),
            );
            assert_not_stored(replaced, ErrorKind::Conflict);
            assert!(!store.has_faults());
            let value = match is_deleted {
                true => {
                    inserted.unwrap();
                    "new"
                }
                false => {
                    assert_not_stored(inserted, ErrorKind::Conflict);
                    "theirs"
                }
            };
            has(&database, &backend, &[("k", Some(value))]).await;
        }
    }
}

/// Neither a read, nor a condition, nor a flush takes its rows for absent.
async fn is_damage(database: &Database, what: &str, keys: &[&str]) {
    let snapshot = database.latest().await.unwrap();
    let some = database.commit(one("t", "0", "v"), WAIT).await.unwrap();
    for key in keys {
        let error = snapshot.get("t", key).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}, {key}: {error:#}");
        assert!(!format!("{error:?}").contains("secret"));
        for batch in [insert(key, "x"), replace(key, "x", some)] {
            assert_not_stored(database.commit(batch, WAIT).await, ErrorKind::Corrupt);
        }
    }
    let before = database.latest().await.unwrap().lsn();
    let error = database.flush(WAIT).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}: {error:#}");
    assert_eq!(database.latest().await.unwrap().lsn(), before);
    // One that it can't have needs no request.
    assert_eq!(read(&database.snapshot(), "t", "0").await.unwrap(), "v");
}

#[tokio::test]
async fn a_damaged_object_is_never_taken_for_missing_rows() {
    type Damage = fn(&mut Vec<u8>, usize, Vec<u8>);
    let damages: [(&str, Damage); 6] = [
        ("footer", |object, footer, _| object[footer + 30] ^= 1),
        ("block", |object, _, _| object[40] ^= 1),
        ("cut in the footer", |object, footer, _| object.truncate(footer + 5)),
        ("cut in a block", |object, _, _| object.truncate(20)),
        ("empty", |object, _, _| object.clear()),
        ("another one", |object, _, other| *object = other),
    ];
    let ciphers = [
        Cipher::derive("test passphrase", &[7; SALT_LEN]).unwrap(),
        Cipher::disabled(),
    ];
    for cipher in ciphers.map(Arc::new) {
        for (what, damage) in damages {
            let dir = tempfile::tempdir().unwrap();
            let backend = redb(dir.path());
            let create = async || {
                let new = NewDatabase::new(1000).with_retention(100);
                let (backend, cipher) = (Arc::clone(&backend), Arc::clone(&cipher));
                Database::open_or_create(backend, cipher, "app/main", new, Options::default())
                    .await
                    .unwrap()
            };
            let database = create().await;
            database.create_table("t", WAIT).await.unwrap();
            database.commit(large("secret", "older"), WAIT).await.unwrap();
            let first = stored(backend.as_ref()).await.remove(0);
            database.commit(large("secret", "last"), WAIT).await.unwrap();
            let all = stored(backend.as_ref()).await;
            let last = all.into_iter().find(|key| *key != first).unwrap();

            let (other, _) = backend.get(&first).await.unwrap();
            let (mut object, _) = backend.get(&last).await.unwrap();
            let len = object.len();
            let footer = u64::from_le_bytes(object[len - TAIL..][..8].try_into().unwrap());
            damage(&mut object, len - TAIL - usize::try_from(footer).unwrap(), other);
            overwrite(backend.as_ref(), &last, object).await;
            // The older one has the row too, but it can't be known that it is the last one.
            is_damage(&create().await, &format!("{what}, {:?}", cipher.mode()), &["secret"]).await;
        }
    }
}

#[tokio::test]
async fn a_missing_object_is_damage() {
    let (_dir, backend, database) = with_table().await;
    database.commit(one("t", "k", "older"), WAIT).await.unwrap();
    let snapshot = {
        database.commit(large("k", "v"), WAIT).await.unwrap();
        database.snapshot()
    };
    let gone = stored(backend.as_ref()).await.remove(0);
    let _ = backend.delete(&gone).await.unwrap();
    for database in [&database, &open(Arc::clone(&backend)).await.unwrap()] {
        is_damage(database, "missing", &["k", "l"]).await;
    }
    let error = snapshot.get("t", "k").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    // What was written over it can be read.
    database.commit(one("t", "k", "w"), WAIT).await.unwrap();
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "w");
}

/// Flushed, and long enough ago that nobody has to keep the object.
#[tokio::test(start_paused = true)]
async fn a_snapshot_whose_object_was_deleted_in_time_is_too_old() {
    let (_dir, backend, database) = with_table().await;
    database.commit(large("k", "v"), WAIT).await.unwrap();
    let snapshot = database.snapshot();
    let object = stored(backend.as_ref()).await.remove(0);
    let options = Edit::Options {
        key_window: 1000,
        retention: 2,
    };
    append(backend.as_ref(), Vec::new(), vec![options]).await;
    assert!(database.flush(WAIT).await.unwrap());
    let _ = backend.delete(&object).await.unwrap();
    for kind in [ErrorKind::Corrupt, ErrorKind::Conflict] {
        append(backend.as_ref(), vec![Txn::default()], Vec::new()).await;
        let error = snapshot.get("t", "k").await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), kind, "{error:#}");
    }
    has(&database, &backend, &[("k", Some("v"))]).await;
}

/// Authentic, and the digests are right: whoever wrote it was wrong.
#[tokio::test]
async fn an_object_that_breaks_the_rules_is_damage() {
    let sound = [
        vec![row("a", (0, 0), Some("1")), row("b", (0, 0), Some("2"))],
        vec![row("c", (0, 0), Some("3"))],
    ];
    let mut with_lsn = sound.clone();
    with_lsn[0][0].2 = 2;
    let mut with_index = sound.clone();
    with_index[0][1].3 = 1;
    let mut twice = sound.clone();
    twice[1].insert(0, row("b", (0, 0), Some("other")));
    let mut unsorted = sound.clone();
    unsorted[0].insert(1, row("bb", (0, 0), None));
    let name_other_rows: fn(&mut Sst) = |sst| sst.rows += 1;
    let name_other_end: fn(&mut Sst) = |sst| sst.max.1 = ByteBuf::from("d");
    for (what, blocks, wrong, keys) in [
        ("sound", sound.to_vec(), None, &[] as &[&str]),
        ("a position", with_lsn.to_vec(), None, &["a", "b"]),
        ("an index", with_index.to_vec(), None, &["a", "b"]),
        ("a row twice", twice.to_vec(), None, &["b"]),
        ("unsorted", unsorted.to_vec(), None, &["b"]),
        (
            "other rows than it says",
            sound.to_vec(),
            Some(name_other_rows),
            &["a", "bb", "c"],
        ),
        (
            "other ends than it says",
            sound.to_vec(),
            Some(name_other_end),
            &["a", "bb", "c"],
        ),
    ] {
        let (_dir, backend, database) = with_table().await;
        let wrong = Wrong {
            sst: wrong,
            ..Wrong::default()
        };
        let (object, sst) = forged(backend.as_ref(), NAME, &blocks, &wrong).await;
        put(backend.as_ref(), &sst_key(NAME), &object).await;
        append(backend.as_ref(), vec![named_by(&sst)], Vec::new()).await;
        match keys {
            [] => {
                has(&database, &backend, &[("a", Some("1")), ("bb", None), ("c", Some("3"))]).await;
                assert!(database.flush(WAIT).await.unwrap());
                has(&database, &backend, &[("a", Some("1")), ("bb", None), ("c", Some("3"))]).await;
            }
            keys => is_damage(&database, what, keys).await,
        }
    }
}

/// A transaction with the rows of `sst`, all of the table 1.
fn named_by(sst: &Sst) -> Txn {
    Txn {
        data: Some(Data {
            name: sst.name.clone(),
            bytes: sst.bytes,
            footer: sst.footer,
            digest: sst.digest.clone(),
            tables: vec![(1, sst.min.1.clone(), sst.max.1.clone(), sst.rows)],
        }),
        ..Txn::default()
    }
}

/// An object has the rows of one transaction. Passing over the second one would lose it.
#[tokio::test]
async fn an_object_is_named_once() {
    for (what, is_flushed) in [("live", false), ("flushed", true)] {
        let (_dir, backend, database) = with_table().await;
        database.commit(large("k", "v"), WAIT).await.unwrap();
        let again = Txn {
            data: Some(data(backend.as_ref()).await.remove(0)),
            ..Txn::default()
        };
        if is_flushed {
            assert!(database.flush(WAIT).await.unwrap());
        }
        append(backend.as_ref(), vec![again], Vec::new()).await;
        let error = database.latest().await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}: {error:#}");
    }
    // Twice in a record, and as an SST too.
    let (_dir, backend, database) = with_table().await;
    let rows = [vec![row("a", (0, 0), Some("1"))]];
    let (object, sst) = forged(backend.as_ref(), NAME, &rows, &Wrong::default()).await;
    put(backend.as_ref(), &sst_key(NAME), &object).await;
    append(backend.as_ref(), vec![named_by(&sst), named_by(&sst)], Vec::new()).await;
    let error = database.latest().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
}

/// A change that would lose the rows of a large transaction, by a writer that is wrong. A row that
/// a later one may have written again is not one of them.
#[tokio::test]
async fn a_change_that_moves_a_large_transaction_nowhere_is_not_applied() {
    let sst = |min: &str, max: &str, versions: [(u64, u32); 2]| Sst {
        name: "00000000000000000003-0123456789abcdef0123456789abcdef.sst".to_string(),
        level: 0,
        bytes: 100,
        footer: 10,
        digest: ByteBuf::from([1; 32]),
        rows: 2,
        min: (1, ByteBuf::from(min.as_bytes())),
        max: (1, ByteBuf::from(max.as_bytes())),
        oldest: versions[0],
        newest: versions[1],
    };
    for (what, add, is_lost) in [
        ("nothing", Vec::new(), true),
        ("too few keys", vec![sst("a", "m", [(3, 0), (3, 0)])], true),
        ("other versions", vec![sst("a", "~padding", [(2, 0), (2, 0)])], true),
        // Position 2 has nothing that the next one doesn't write again.
        ("all of it", vec![sst("a", "~padding", [(3, 0), (3, 0)])], false),
    ] {
        let (_dir, backend, database) = with_table().await;
        database.commit(one("t", "k", "small"), WAIT).await.unwrap();
        let mut batch = large("a", "large");
        batch.put("t", "k", "large");
        assert_eq!(database.commit(batch, WAIT).await.unwrap().lsn(), 3);
        let change = Edit::Tables {
            from: 0,
            to: 3,
            remove: Vec::new(),
            add,
        };
        append(backend.as_ref(), Vec::new(), vec![change]).await;
        let latest = database.latest().await;
        assert_eq!(latest.is_err(), is_lost, "{what}");
        assert_eq!(open(Arc::clone(&backend)).await.is_err(), is_lost, "{what}");
        if let Err(error) = latest {
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}: {error:#}");
            has_still(&database).await;
        }
    }
}

async fn has_still(database: &Database) {
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "large");
}

/// More than a merge reads at once, and rows larger than a block.
#[tokio::test]
async fn the_largest_transactions_are_flushed_whole() {
    let (_dir, backend, database) = with_table().await;
    for offset in 0..3_u32 {
        let mut batch = Batch::new();
        for number in (offset..9000).step_by(3) {
            batch.put("t", number.to_be_bytes(), format!("{offset}-{number}").repeat(20));
        }
        // Each writes over some of those before.
        for number in 0..=offset {
            batch.put("t", number.to_be_bytes(), vec![b'a' + offset as u8; 1024 * 1024]);
        }
        database.commit(batch, WAIT).await.unwrap();
    }
    let snapshot = database.snapshot();
    assert!(database.flush(WAIT).await.unwrap());
    let sst = named(backend.as_ref()).await.remove(0);
    assert_eq!(sst.rows, 9000);
    for snapshot in [snapshot, open(backend).await.unwrap().snapshot()] {
        for number in 0..3_u32 {
            let row = snapshot.get("t", number.to_be_bytes()).await.unwrap().unwrap();
            assert!(row.value == vec![b'c'; 1024 * 1024]);
        }
        for number in (3..9000_u32).step_by(101) {
            let row = snapshot.get("t", number.to_be_bytes()).await.unwrap().unwrap();
            assert_eq!(row.value, format!("{}-{number}", number % 3).repeat(20).into_bytes());
        }
    }
}

/// Whatever request it dies at, what it was told is stored is there whole, and in one place.
#[tokio::test(start_paused = true)]
async fn a_process_that_dies_with_large_commits_loses_nothing() {
    const ROUNDS: usize = 3;
    for dying in [Dying::Before, Dying::After, Dying::Refused] {
        for request in 1.. {
            let (_dir, backend, _) = with_table().await;
            let store = Store::over(&backend);
            store.next(Op::Put, &key(3), rival(&backend, "theirs"));
            store.die_at(request, dying);
            let mut answers = Vec::new();
            let ended = match open(store.clone()).await {
                Ok(database) => {
                    for round in 0..ROUNDS {
                        let name = round.to_string();
                        let mut batch = padded(insert(&name, "large"));
                        batch.put("t", "last", name.clone()).put("t", "zz", name.clone());
                        let small = one("t", &format!("small{name}"), "v");
                        let (first, second) =
                            tokio::join!(database.commit(batch, SHORT), database.commit(small, SHORT));
                        answers.push((name.clone(), first));
                        answers.push((format!("small{name}"), second));
                        if round == 1 {
                            let _ = database.flush(SHORT).await;
                        }
                    }
                    database.latest().await.map(drop)
                }
                Err(error) => Err(error),
            };

            let what = format!("{dying:?} {request}");
            let database = open(Arc::clone(&backend)).await.unwrap();
            // Before and after moving them.
            for _ in 0..2 {
                let snapshot = database.snapshot();
                let mut last = None;
                for (name, answer) in &answers {
                    let row = snapshot.get("t", name).await.unwrap();
                    match answer {
                        Ok(version) => assert_eq!(row.as_ref().map(|row| row.version), Some(*version), "{what} {name}"),
                        Err(error) if ErrorKind::of(error) == ErrorKind::Unconfirmed => {
                            let lsn = unknown(error).lsn();
                            assert!(row.as_ref().is_none_or(|row| row.version.lsn() == lsn), "{what} {name}");
                        }
                        Err(_) => assert!(row.is_none(), "{what} {name}"),
                    }
                    if row.is_some() && !name.starts_with("small") {
                        last = Some(name.clone());
                    }
                }
                // Whole or not at all.
                for key in ["last", "zz"] {
                    assert_eq!(read(&snapshot, "t", key).await, last, "{what}");
                }
                for named in data(backend.as_ref()).await {
                    let key = sst_key(&named.name);
                    assert!(backend.get(&key).await.unwrap().1.is_some(), "{what}");
                }
                database.commit(one("t", "after", "v"), WAIT).await.unwrap();
                assert!(database.flush(WAIT).await.unwrap(), "{what}");
            }
            if store.requests() < request {
                let failed: Vec<_> = answers.iter().filter(|(_, answer)| answer.is_err()).collect();
                assert!(ended.is_ok() && failed.is_empty(), "{what}: {ended:?} {failed:?}");
                break;
            }
        }
    }
}

/// The counter is read and written back, so a lost update would show.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_counter_in_large_transactions_loses_nothing() {
    const ROUNDS: usize = 12;
    let (_dir, backend, _) = with_table().await;
    let writers = (0..3).map(|writer| {
        let backend = Arc::clone(&backend);
        tokio::spawn(async move {
            let database = open(backend).await.unwrap();
            let mut done = 0;
            while done < ROUNDS {
                let row = database.latest().await.unwrap().get("t", "count").await.unwrap();
                let batch = match row {
                    None => insert("count", "1"),
                    Some(row) => {
                        let count: usize = String::from_utf8(row.value).unwrap().parse().unwrap();
                        replace("count", &(count + 1).to_string(), row.version)
                    }
                };
                let batch = if done % 3 == writer { batch } else { padded(batch) };
                match database.commit(batch, WAIT).await {
                    Ok(_) => done += 1,
                    Err(error) => assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}"),
                }
                if done % 4 == writer {
                    database.flush(WAIT).await.unwrap();
                }
            }
        })
    });
    join_all(writers).await.into_iter().for_each(Result::unwrap);
    has(
        &open(Arc::clone(&backend)).await.unwrap(),
        &backend,
        &[("count", Some((3 * ROUNDS).to_string().as_str()))],
    )
    .await;
}

/// `k` is in an object of position 2 that is flushed, in one of 5 and in the record 6. The object of
/// position 7 deletes `a`, and the checkpoint is of position 8.
pub async fn with_checkpoint() -> (tempfile::TempDir, Arc<dyn Backend>, Database) {
    let (dir, backend, database) = with_table().await;
    database.commit(large("k", "1"), WAIT).await.unwrap();
    database.commit(large("a", "1"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    let mut batch = large("k", "2");
    batch.put("t", "only", "x");
    database.commit(batch, WAIT).await.unwrap();
    database.commit(one("t", "k", "3"), WAIT).await.unwrap();
    let mut batch = padded(Batch::new());
    batch.delete("t", "a");
    database.commit(batch, WAIT).await.unwrap();
    database.create_table("u", WAIT).await.unwrap();
    assert_eq!(database.checkpoint().await.unwrap(), 8);
    (dir, backend, database)
}

#[tokio::test]
async fn opening_from_a_checkpoint_knows_the_large_transactions_that_are_not_flushed() {
    let (_dir, backend, database) = with_checkpoint().await;
    checkpoint::trim(backend.as_ref(), 1..=3).await;
    let store = Store::over(&backend);
    let opened = open(store.clone()).await.unwrap();
    // `FORMAT` twice, the checkpoint, the records 4 to 8, that there is no more, and both listings: no object.
    assert_eq!(store.requests(), 11);
    let rows = [("a", None), ("k", Some("3")), ("only", Some("x"))];
    for _ in 0..2 {
        for (key, value) in rows {
            let (ours, theirs) = (opened.snapshot(), database.snapshot());
            assert_eq!(read(&ours, "t", key).await.as_deref(), value, "{key}");
            assert_eq!(ours.get("t", key).await.unwrap(), theirs.get("t", key).await.unwrap());
        }
        assert_not_stored(opened.commit(insert("only", "y"), WAIT).await, ErrorKind::Conflict);
        // The second time, what is flushed from there on has them all.
        let _ = opened.flush(WAIT).await.unwrap();
    }
    opened.commit(insert("a", "again"), WAIT).await.unwrap();
    has(&opened, &backend, &[("a", Some("again")), ("only", Some("x"))]).await;
    // Both know the same, also of what was retired: the second one compares it.
    let at = opened.checkpoint().await.unwrap();
    assert_eq!(database.checkpoint().await.unwrap(), at);
}

/// What opening from a checkpoint does with the records that it needs is checked as when they are applied.
#[tokio::test]
async fn a_large_transaction_that_does_not_fit_its_checkpoint_is_damage() {
    let name_as_sst: fn(&mut checkpoint::Checkpoint, &Data) = |checkpoint, data| {
        let sst = Sst {
            oldest: (2, 0),
            newest: (2, 0),
            ..as_sst(data)
        };
        checkpoint.sst.push(sst);
        checkpoint.sst.sort_by(|a, b| a.name.cmp(&b.name));
    };
    let forget_table: fn(&mut checkpoint::Checkpoint, &Data) = |checkpoint, _| {
        checkpoint.tables.pop();
        checkpoint.next_table -= 1;
    };
    for (what, wrong) in [("named as an SST", name_as_sst), ("without its table", forget_table)] {
        let (_dir, backend, database) = with_table().await;
        database.create_table("u", WAIT).await.unwrap();
        database.commit(one("t", "k", "v"), WAIT).await.unwrap();
        assert!(database.flush(WAIT).await.unwrap());
        let mut batch = Batch::new();
        batch.put("u", "k", vec![b'x'; LIMIT]);
        database.commit(batch, WAIT).await.unwrap();
        let at = database.checkpoint().await.unwrap();
        let place = checkpoint::key(at);
        let mut forged = checkpoint::stored(backend.as_ref(), at).await;
        wrong(&mut forged, &data(backend.as_ref()).await[0]);
        let _ = backend.delete(&place).await.unwrap();
        put(backend.as_ref(), &place, &checkpoint::forged(at, &forged)).await;
        let error = open(backend).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}: {error:#}");
    }

    // Nor is an object that is missing taken for one that was deleted in time.
    let (_dir, backend, _) = with_checkpoint().await;
    let last = data(backend.as_ref()).await.pop().unwrap();
    let _ = backend.delete(&sst_key(&last.name)).await.unwrap();
    is_damage(&open(backend).await.unwrap(), "missing", &["a", "only"]).await;
}

/// The record that announced it may be one of those that were trimmed: whoever goes on from a
/// checkpoint names nothing that it stored before.
#[tokio::test(start_paused = true)]
async fn what_was_stored_before_going_on_from_a_checkpoint_is_stored_again() {
    let (_dir, backend, store, database) = through_store().await;
    let (release, held) = hold();
    store.next(Op::Put, &key(2), held);
    let (before, waiting, ()) = tokio::join!(
        database.commit(one("t", "before", "v"), WAIT),
        database.commit(large("k", "v"), WAIT),
        async {
            // The object is stored while the commit ahead of it is on its way.
            let mut uploaded = Vec::new();
            while uploaded.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
                uploaded = stored(backend.as_ref()).await;
            }
            let other = open(Arc::clone(&backend)).await.unwrap();
            other.commit(one("t", "rival", "theirs"), WAIT).await.unwrap();
            let name = uploaded[0].strip_prefix("app/main/sst/").unwrap().to_string();
            let announced = Edit::Candidates { names: vec![name] };
            append(backend.as_ref(), Vec::new(), vec![announced]).await;
            other.latest().await.unwrap();
            assert!(other.flush(WAIT).await.unwrap());
            assert_eq!(other.checkpoint().await.unwrap(), 4);
            // What was in position 2 can still be told.
            checkpoint::trim(backend.as_ref(), 3..=3).await;
            let _ = backend.delete(&uploaded[0]).await.unwrap();
            // It takes the record 2 from the log, and the rest from the checkpoint.
            assert_eq!(database.latest().await.unwrap().lsn(), 4);
            release.send(()).unwrap();
        },
    );
    assert_eq!((before.unwrap().lsn(), waiting.unwrap().lsn()), (5, 6));
    assert!(!store.has_faults());
    let rows = [("k", Some("v")), ("before", Some("v")), ("rival", Some("theirs"))];
    has(&database, &backend, &rows).await;
}
