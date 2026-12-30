//! Moving rows out of the log, and reading them and checking conditions on them from there on.

use crate::commit::{WAIT, one, read, with_table};
use crate::commit_faults::through_store;
use crate::log::{Edit, Sst, Txn, append, create_table, key, records, txn};
use crate::open::{open, open_with};
use crate::outcomes::assert_not_stored;
use crate::sst::{TAIL, blocks, key as sst_key, named};
use crate::store::{Fault, Op, Store, redb};
use futures::future::join_all;
use s3db::cipher::SALT_LEN;
use s3db::db::{Batch, Database, NewDatabase, Options, Version};
use s3db::{Backend, Cas, Cipher, ErrorKind};
use serde_bytes::ByteBuf;
use std::sync::Arc;
use std::time::Duration;

const MIB: usize = 1024 * 1024;

pub fn insert(key: &str, value: &str) -> Batch {
    let mut batch = one("t", key, value);
    batch.require_absent("t", key);
    batch
}

pub fn replace(key: &str, value: &str, version: Version) -> Batch {
    let mut batch = one("t", key, value);
    batch.require_version("t", key, version);
    batch
}

fn delete(key: &str) -> Batch {
    let mut batch = Batch::new();
    batch.delete("t", key);
    batch
}

/// Reads `rows` with this handle and with a new one.
pub async fn has(database: &Database, backend: &Arc<dyn Backend>, rows: &[(&str, Option<&str>)]) {
    let opened = open(Arc::clone(backend)).await.unwrap();
    for snapshot in [database.latest().await.unwrap(), opened.snapshot()] {
        for (key, value) in rows {
            assert_eq!(read(&snapshot, "t", key).await.as_deref(), *value, "{key}");
        }
    }
}

#[tokio::test]
async fn rows_read_the_same_before_and_after_they_are_flushed() {
    let (_dir, backend, database) = with_table().await;
    let mut batch = one("t", "a", "1");
    batch.put("t", "b", "2").put("t", "empty", "").put("t", "gone", "x");
    let first = database.commit(batch, WAIT).await.unwrap();
    let second = database.commit(delete("gone"), WAIT).await.unwrap();
    let before = database.snapshot();
    let mut rows = vec![("a", Some("1")), ("b", Some("2")), ("empty", Some("")), ("gone", None)];
    has(&database, &backend, &rows).await;
    assert!(database.flush(WAIT).await.unwrap());
    assert!(!database.flush(WAIT).await.unwrap(), "nothing since");
    assert_eq!(records(backend.as_ref()).await.len(), 4);
    has(&database, &backend, &rows).await;
    assert_eq!(database.snapshot().get("t", "a").await.unwrap().unwrap().version, first);

    // What comes later hides what was flushed, first from the log and then from another SST.
    let mut batch = delete("a");
    batch.put("t", "b", "3").put("t", "gone", "back");
    let third = database.commit(batch, WAIT).await.unwrap();
    assert!(first < second && second < third);
    let between = database.snapshot();
    rows = vec![
        ("a", None),
        ("b", Some("3")),
        ("empty", Some("")),
        ("gone", Some("back")),
    ];
    has(&database, &backend, &rows).await;
    assert!(database.flush(WAIT).await.unwrap());
    has(&database, &backend, &rows).await;
    assert_eq!(named(backend.as_ref()).await.len(), 2);

    // Snapshots of before have the rows of then.
    database.commit(one("t", "b", "4"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    for (snapshot, a, b, gone) in [
        (before, Some("1"), "2", None),
        (between, None, "3", Some("back")),
        (database.snapshot(), None, "4", Some("back")),
    ] {
        assert_eq!(read(&snapshot, "t", "a").await.as_deref(), a);
        assert_eq!(read(&snapshot, "t", "b").await.unwrap(), b);
        assert_eq!(read(&snapshot, "t", "gone").await.as_deref(), gone);
    }
}

/// Several snapshots of different moments, dropped in any order, with writes and flushes in between.
#[tokio::test]
async fn a_snapshot_does_not_change_while_others_flush() {
    let (_dir, backend, database) = with_table().await;
    let other = open(backend).await.unwrap();
    let mut taken = Vec::new();
    let mut expected: Vec<Vec<Option<String>>> = Vec::new();
    let mut now: Vec<Option<String>> = vec![None; 4];
    for round in 0..40_usize {
        let writer = if round % 3 == 0 { &other } else { &database };
        let row = round * 7 % 4;
        let key = row.to_string();
        if round % 5 == 4 {
            writer.commit(delete(&key), WAIT).await.unwrap();
            now[row] = None;
        } else {
            writer.commit(one("t", &key, &round.to_string()), WAIT).await.unwrap();
            now[row] = Some(round.to_string());
        }
        if round % 4 == 1 {
            assert!(writer.flush(WAIT).await.unwrap());
        }
        taken.push(database.latest().await.unwrap());
        expected.push(now.clone());
        if round % 3 == 2 {
            let dropped = round * 5 % taken.len();
            taken.remove(dropped);
            expected.remove(dropped);
        }
        for (snapshot, expected) in taken.iter().zip(&expected) {
            for (row, value) in expected.iter().enumerate() {
                assert_eq!(&read(snapshot, "t", &row.to_string()).await, value, "{round}");
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn conditions_hold_on_rows_that_were_flushed() {
    let (_dir, backend, database) = with_table().await;
    let old = database.commit(one("t", "k", "old"), WAIT).await.unwrap();
    database.commit(one("t", "gone", "x"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    let last = database.commit(one("t", "k", "last"), WAIT).await.unwrap();
    let deleted = database.commit(delete("gone"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    let opened = open(Arc::clone(&backend)).await.unwrap();
    for database in [&database, &opened] {
        for broken in [
            insert("k", "x"),
            replace("k", "x", old),
            replace("gone", "x", deleted),
            replace("l", "x", old),
        ] {
            assert_not_stored(database.commit(broken, WAIT).await, ErrorKind::Conflict);
        }
    }
    database.commit(insert("gone", "again"), WAIT).await.unwrap();
    let third = opened.commit(replace("k", "third", last), WAIT).await.unwrap();
    opened.commit(insert("l", "new"), WAIT).await.unwrap();
    assert_not_stored(
        database.commit(replace("k", "x", last), WAIT).await,
        ErrorKind::Conflict,
    );
    // Of those of one record, too.
    let (won, lost) = tokio::join!(
        database.commit(replace("k", "fourth", third), WAIT),
        database.commit(replace("k", "fifth", third), WAIT),
    );
    assert_not_stored(lost, ErrorKind::Conflict);
    won.unwrap();
    let rows = [("k", Some("fourth")), ("gone", Some("again")), ("l", Some("new"))];
    has(&database, &backend, &rows).await;
}

/// What was read of the SSTs stops being true when what was written after is flushed too.
#[tokio::test(start_paused = true)]
async fn a_condition_sees_what_was_written_and_flushed_since_it_was_checked() {
    for is_flushed in [false, true] {
        let (_dir, backend, store, database) = through_store().await;
        let old = database.commit(one("t", "k", "old"), WAIT).await.unwrap();
        assert!(database.flush(WAIT).await.unwrap());
        let rival = open(Arc::clone(&backend)).await.unwrap();
        // While the request of the commit is on its way: it was checked by then.
        let meanwhile = async move {
            rival.commit(one("t", "k", "theirs"), WAIT).await.unwrap();
            rival.commit(delete("free"), WAIT).await.unwrap();
            if is_flushed {
                assert!(rival.flush(WAIT).await.unwrap());
            }
        };
        store.next(Op::Put, &key(4), Fault::After(Box::pin(meanwhile)));
        let (replaced, inserted) = tokio::join!(
            database.commit(replace("k", "ours", old), WAIT),
            database.commit(insert("free", "ours"), WAIT),
        );
        assert_not_stored(replaced, ErrorKind::Conflict);
        inserted.unwrap();
        assert!(!store.has_faults());
        has(&database, &backend, &[("k", Some("theirs")), ("free", Some("ours"))]).await;
    }
}

#[tokio::test(start_paused = true)]
async fn conditions_on_flushed_rows_cost_few_requests() {
    let (_dir, _backend, store, database) = through_store().await;
    let versions = join_all((0..100).map(|number| {
        let batch = one("t", &format!("k{number:02}"), "v");
        database.commit(batch, WAIT)
    }))
    .await;
    let versions: Vec<Version> = versions.into_iter().map(Result::unwrap).collect();
    assert!(database.flush(WAIT).await.unwrap());
    let before = store.requests();
    // The rows are in one block, and the commits go in one record.
    let replaced = join_all(versions.iter().enumerate().map(|(number, version)| {
        let batch = replace(&format!("k{number:02}"), "w", *version);
        database.commit(batch, WAIT)
    }));
    for ended in replaced.await {
        assert_eq!(ended.unwrap().lsn(), 4);
    }
    assert_eq!(store.requests() - before, 3, "the footer, the block and the record");

    // Losing the position doesn't read them again, nor does looking for others.
    assert!(database.flush(WAIT).await.unwrap());
    let before = store.requests();
    assert_not_stored(database.commit(insert("k00", "x"), WAIT).await, ErrorKind::Conflict);
    assert_eq!(
        store.requests() - before,
        3,
        "the footer, the block and a look at the log"
    );
    // Past the ends of all of them there is nothing to read, and the filter saves the rest.
    let before = store.requests();
    assert_eq!(database.snapshot().get("t", "z").await.unwrap(), None);
    assert_eq!(store.requests(), before);
}

/// A commit without a condition on a flushed row isn't held up by the ones behind.
#[tokio::test(start_paused = true)]
async fn the_order_is_kept_with_rows_to_read_in_between() {
    let (_dir, backend, database) = with_table().await;
    let version = database.commit(one("t", "k", "0"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    let commits = [
        one("t", "last", "1"),
        replace("k", "2", version),
        one("t", "last", "3"),
        insert("n", "4"),
        insert("k", "x"),
        one("t", "last", "5"),
    ];
    let ended = join_all(commits.map(|batch| database.commit(batch, WAIT))).await;
    let mut versions = Vec::new();
    for (number, ended) in ended.into_iter().enumerate() {
        match number {
            4 => assert_not_stored(ended, ErrorKind::Conflict),
            _ => versions.push(ended.unwrap()),
        }
    }
    assert!(versions.is_sorted_by(|a, b| a < b), "{versions:?}");
    has(
        &database,
        &backend,
        &[("last", Some("5")), ("k", Some("2")), ("n", Some("4"))],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_flushes_at_once_one_is_worth_it_and_nothing_is_lost() {
    let (_dir, backend, database) = with_table().await;
    let other = open(Arc::clone(&backend)).await.unwrap();
    for round in 0..5 {
        let value = round.to_string();
        database
            .commit(one("t", &format!("a{round}"), &value), WAIT)
            .await
            .unwrap();
        other.commit(one("t", "k", &value), WAIT).await.unwrap();
        let (a, b, c) = tokio::join!(database.flush(WAIT), other.flush(WAIT), other.flush(WAIT));
        let won = [a, b, c].map(Result::unwrap);
        assert_eq!(won.iter().filter(|won| **won).count(), 1, "{won:?}");
        assert_eq!(named(backend.as_ref()).await.len(), round + 1);
    }
    let rows: Vec<String> = (0..5).map(|round| round.to_string()).collect();
    let keys: Vec<String> = (0..5).map(|round| format!("a{round}")).collect();
    let mut expected: Vec<_> = keys
        .iter()
        .zip(&rows)
        .map(|(key, value)| (key.as_str(), Some(value.as_str())))
        .collect();
    expected.push(("k", Some("4")));
    has(&database, &backend, &expected).await;
}

/// The counter is read and written back, so a lost update would show.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_counter_loses_nothing_while_it_is_flushed() {
    const ROUNDS: usize = 20;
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
    let snapshot = open(Arc::clone(&backend)).await.unwrap().snapshot();
    assert_eq!(read(&snapshot, "t", "count").await.unwrap(), (3 * ROUNDS).to_string());
    assert!(named(backend.as_ref()).await.len() > 1);
}

#[tokio::test]
async fn rows_larger_than_a_block_and_many_small_ones_are_found() {
    let (_dir, backend, database) = with_table().await;
    let mut batch = Batch::new();
    for number in 0..5000_u32 {
        batch.put("t", number.to_be_bytes(), number.to_string().repeat(10));
    }
    let noise: Vec<u8> = (0..MIB).map(|at| (at * at % 251) as u8).collect();
    batch
        .put("t", 1000_u32.to_be_bytes(), noise.clone())
        .put("t", vec![1; 1024], vec![7; MIB]);
    database.commit(batch, WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());

    let stored = named(backend.as_ref()).await;
    let blocks = blocks(backend.as_ref(), &stored[0]).await;
    assert!(blocks.len() > 5);
    for rows in &blocks {
        let bytes: usize = rows.iter().map(|row| row.1.len() + row.4.as_ref().unwrap().len()).sum();
        assert!(rows.len() == 1 || bytes <= 64 * 1024, "{} rows, {bytes}", rows.len());
    }
    let snapshot = open(backend).await.unwrap().snapshot();
    for number in (0..5000_u32).step_by(97).chain([4999]) {
        let row = snapshot.get("t", number.to_be_bytes()).await.unwrap().unwrap();
        assert_eq!(row.value, number.to_string().repeat(10).into_bytes());
    }
    let large = snapshot.get("t", 1000_u32.to_be_bytes()).await.unwrap().unwrap();
    assert!(large.value == noise);
    let large = snapshot.get("t", vec![1; 1024]).await.unwrap().unwrap();
    assert!(large.value == vec![7; MIB]);
    for absent in [vec![0, 0, 0], vec![0, 0, 3, 232, 0], vec![0, 0, 0x13, 0x88]] {
        assert_eq!(snapshot.get("t", absent).await.unwrap(), None);
    }
}

#[tokio::test]
async fn what_does_not_fit_in_an_sst_goes_in_the_next_one() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    // Sealing this much without optimizations takes long.
    let cipher = Arc::new(Cipher::disabled());
    let new = NewDatabase::new(1000).with_retention(100);
    let opened = Database::open_or_create(
        Arc::clone(&backend),
        Arc::clone(&cipher),
        "app/main",
        new,
        Options::default(),
    );
    let database = opened.await.unwrap();
    database.create_table("t", WAIT).await.unwrap();
    for first in (0..70_u8).step_by(10) {
        let mut batch = Batch::new();
        for number in first..first + 10 {
            batch.put("t", [number], vec![number; MIB]);
        }
        database.commit(batch, WAIT).await.unwrap();
    }
    assert!(database.flush(WAIT).await.unwrap());
    // Next to the object that each of the commits has.
    assert_eq!(backend.list_prefix("app/main/sst/").await.unwrap().len(), 7 + 2);
    let database = Database::open(backend, cipher, "app/main", Options::default()).await;
    let snapshot = database.unwrap().snapshot();
    for number in [0, 62, 63, 64, 69] {
        assert!(snapshot.get("t", [number]).await.unwrap().unwrap().value == vec![number; MIB]);
    }
    assert_eq!(snapshot.get("t", [70]).await.unwrap(), None);
}

pub async fn overwrite(backend: &dyn Backend, key: &str, body: Vec<u8>) {
    let (_, etag) = backend.get(key).await.unwrap();
    assert_eq!(backend.put_cas(key, body, etag.as_deref()).await.unwrap(), Cas::Ok);
}

/// No read says that there is no row, and no condition is taken as met or broken.
async fn is_damage(database: &Database, what: &str, keys: &[&str]) {
    let snapshot = database.latest().await.unwrap();
    for key in keys {
        let error = snapshot.get("t", key).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}, {key}: {error:#}");
        assert!(!format!("{error:?}").contains("secret"));
        for batch in [insert(key, "x"), replace(key, "x", version_of(database).await)] {
            assert_not_stored(database.commit(batch, WAIT).await, ErrorKind::Corrupt);
        }
    }
}

/// Of some commit, which writes nothing that matters.
async fn version_of(database: &Database) -> Version {
    database.commit(one("t", "~other", "v"), WAIT).await.unwrap()
}

#[tokio::test]
async fn a_damaged_sst_is_never_taken_for_missing_rows() {
    type Damage = fn(&mut Vec<u8>, usize, Vec<u8>);
    let damages: [(&str, bool, Damage); 6] = [
        ("footer", true, |object, footer, _| object[footer + 30] ^= 1),
        ("block", false, |object, _, _| object[40] ^= 1),
        ("cut in the footer", true, |object, footer, _| {
            object.truncate(footer + 5)
        }),
        ("cut in a block", true, |object, _, _| object.truncate(20)),
        ("empty", true, |object, _, _| object.clear()),
        ("another SST", true, |object, _, other| *object = other),
    ];
    let ciphers = [
        Cipher::derive("test passphrase", &[7; SALT_LEN]).unwrap(),
        Cipher::disabled(),
    ];
    for cipher in ciphers.map(Arc::new) {
        for (what, in_footer, damage) in damages {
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
            let mut batch = one("t", "secret-a", "v");
            batch.put("t", "secret-z", "v");
            database.commit(batch.clone(), WAIT).await.unwrap();
            assert!(database.flush(WAIT).await.unwrap());
            let listed = backend.list_prefix("app/main/sst/").await.unwrap();
            let first = listed[0].0.clone();
            database.commit(batch, WAIT).await.unwrap();
            assert!(database.flush(WAIT).await.unwrap());
            let listed = backend.list_prefix("app/main/sst/").await.unwrap();
            let last = listed
                .into_iter()
                .map(|(key, _)| key)
                .find(|key| *key != first)
                .unwrap();

            let (other, _) = backend.get(&first).await.unwrap();
            let (mut object, _) = backend.get(&last).await.unwrap();
            let len = object.len();
            let footer = u64::from_le_bytes(object[len - TAIL..][..8].try_into().unwrap());
            damage(&mut object, len - TAIL - usize::try_from(footer).unwrap(), other);
            overwrite(backend.as_ref(), &last, object).await;
            let what = format!("{what}, {:?}", cipher.mode());
            // The older one has them too, but it can't be known that they are the last ones.
            is_damage(&create().await, &what, &["secret-a", "secret-z"]).await;
            if in_footer {
                let error = create().await.latest().await.unwrap().get("t", "secret-b").await;
                assert_eq!(ErrorKind::of(&error.unwrap_err()), ErrorKind::Corrupt, "{what}");
            }
        }
    }
}

#[tokio::test]
async fn a_missing_sst_is_damage_also_if_the_log_grows() {
    let (_dir, backend, database) = with_table().await;
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    let sst = named(backend.as_ref()).await.remove(0);
    let _ = backend.delete(&sst_key(&sst.name)).await.unwrap();
    is_damage(&database, "still", &["k"]).await;
    let old = open(Arc::clone(&backend)).await.unwrap();
    let snapshot = old.snapshot();
    database.commit(one("t", "~more", "v"), WAIT).await.unwrap();
    let error = snapshot.get("t", "k").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    // The rest goes on working, and it can be written over.
    assert_eq!(snapshot.get("t", "z").await.unwrap(), None);
    database.commit(one("t", "k", "w"), WAIT).await.unwrap();
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "w");
}

/// Removed from the state long enough ago, an SST may be deleted: whoever still needs it is late.
#[tokio::test(start_paused = true)]
async fn a_snapshot_whose_ssts_were_deleted_in_time_is_too_old() {
    // The database is created with a retention of 100 commits.
    let (_dir, backend, database) = with_table().await;
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    let snapshot = database.snapshot();
    let old = named(backend.as_ref()).await.remove(0);
    // As a compaction would: another object with the same rows.
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    let retention = |retention| Edit::Options {
        key_window: 1000,
        retention,
    };
    let compaction = Edit::Tables {
        from: 4,
        to: 4,
        remove: vec![old.name.clone()],
        add: Vec::new(),
    };
    append(backend.as_ref(), Vec::new(), vec![retention(2), compaction]).await;
    let _ = backend.delete(&sst_key(&old.name)).await.unwrap();
    // It isn't needed any more, but nobody may have deleted it yet.
    let error = snapshot.get("t", "k").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "v");
    // Two commits, in a single record.
    append(backend.as_ref(), vec![Txn::default(); 2], Vec::new()).await;
    let error = snapshot.get("t", "k").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    append(backend.as_ref(), Vec::new(), vec![Edit::Noop]).await;
    let error = snapshot.get("t", "k").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
    assert_eq!(read(&database.latest().await.unwrap(), "t", "k").await.unwrap(), "v");
}

/// The same for a condition: it goes by the state that comes after.
#[tokio::test(start_paused = true)]
async fn a_condition_whose_sst_was_deleted_in_time_is_checked_on_the_new_ones() {
    let (_dir, backend, database) = with_table().await;
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    let behind = open(Arc::clone(&backend)).await.unwrap();
    let old = named(backend.as_ref()).await.remove(0);
    let last = database.commit(one("t", "k", "w"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    let options = Edit::Options {
        key_window: 1000,
        retention: 1,
    };
    let compaction = Edit::Tables {
        from: 4,
        to: 4,
        remove: vec![old.name.clone()],
        add: Vec::new(),
    };
    append(backend.as_ref(), Vec::new(), vec![options, compaction]).await;
    append(backend.as_ref(), vec![Txn::default()], Vec::new()).await;
    let _ = backend.delete(&sst_key(&old.name)).await.unwrap();
    assert_not_stored(behind.commit(insert("k", "x"), WAIT).await, ErrorKind::Conflict);
    behind.commit(replace("k", "x", last), WAIT).await.unwrap();
}

/// A change that would lose rows if it were applied, by a writer that is wrong.
#[tokio::test]
async fn a_change_that_moves_rows_nowhere_is_not_applied() {
    let place = |key: &str| (1, ByteBuf::from(key.as_bytes()));
    let sst = |min: &str, max: &str, versions: [(u64, u32); 2]| Sst {
        name: "00000000000000000003-0123456789abcdef0123456789abcdef.sst".to_string(),
        level: 0,
        bytes: 100,
        footer: 10,
        digest: ByteBuf::from([1; 32]),
        rows: 2,
        min: place(min),
        max: place(max),
        oldest: versions[0],
        newest: versions[1],
    };
    for (what, add, expected) in [
        ("nothing", Vec::new(), true),
        ("too few keys", vec![sst("a", "b", [(2, 0), (3, 0)])], true),
        ("too few versions", vec![sst("a", "c", [(3, 0), (3, 0)])], true),
        ("all of them", vec![sst("a", "c", [(2, 0), (3, 0)])], false),
    ] {
        let (_dir, backend, database) = with_table().await;
        let rows = [
            txn(&[(1, "a", Some("1")), (1, "c", Some("3")), (1, "z", Some("x"))]),
            txn(&[(1, "b", Some("2")), (1, "z", None)]),
        ];
        for row in rows {
            append(backend.as_ref(), vec![row], Vec::new()).await;
        }
        let change = Edit::Tables {
            from: 0,
            to: 3,
            remove: Vec::new(),
            add,
        };
        append(backend.as_ref(), Vec::new(), vec![change]).await;
        // The deletion doesn't need to be anywhere.
        let latest = database.latest().await;
        assert_eq!(latest.is_err(), expected, "{what}");
        assert_eq!(open(Arc::clone(&backend)).await.is_err(), expected, "{what}");
        if let Err(error) = latest {
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}: {error:#}");
            assert_eq!(database.snapshot().lsn(), 3);
        }
    }
}

/// A handle may have a replaced version that another one dropped, and both have to apply the same.
#[tokio::test]
async fn what_a_snapshot_keeps_does_not_change_what_is_applied() {
    let (_dir, backend, database) = with_table().await;
    database.commit(one("t", "k", "old"), WAIT).await.unwrap();
    let snapshot = database.snapshot();
    database.commit(one("t", "k", "new"), WAIT).await.unwrap();
    // Position 2 has nothing that is still needed, so it isn't in any SST.
    let change = Edit::Tables {
        from: 0,
        to: 2,
        remove: Vec::new(),
        add: Vec::new(),
    };
    append(backend.as_ref(), Vec::new(), vec![change]).await;
    has(&database, &backend, &[("k", Some("new"))]).await;
    assert_eq!(read(&snapshot, "t", "k").await.unwrap(), "old");
}

/// Whoever deletes objects announces them first, and from then on nobody may name them.
#[tokio::test(start_paused = true)]
async fn what_was_announced_for_deletion_is_not_named() {
    let (_dir, backend, store, database) = through_store().await;
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    let rival = Arc::clone(&backend);
    let announce = async move {
        let stored = rival.list_prefix("app/main/sst/").await.unwrap();
        let name = stored[0].0.strip_prefix("app/main/sst/").unwrap().to_string();
        append(rival.as_ref(), Vec::new(), vec![Edit::Candidates { names: vec![name] }]).await;
    };
    store.next(Op::Put, &key(3), Fault::After(Box::pin(announce)));
    assert!(!database.flush(WAIT).await.unwrap());
    assert!(!store.has_faults());
    assert!(named(backend.as_ref()).await.is_empty());
    assert!(database.flush(WAIT).await.unwrap());
    has(&database, &backend, &[("k", Some("v"))]).await;
}

/// An SST is only named once. A change that names it again is passed over, by everybody.
#[tokio::test]
async fn an_sst_that_was_named_is_not_named_again() {
    let (_dir, backend, database) = with_table().await;
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    let sst = named(backend.as_ref()).await.remove(0);
    let change = |remove: Vec<String>| Edit::Tables {
        from: 2,
        to: 2,
        remove,
        add: vec![sst.clone()],
    };
    let again = vec![change(Vec::new()), change(vec![sst.name.clone()]), create_table("u")];
    append(backend.as_ref(), Vec::new(), again).await;
    has(&database, &backend, &[("k", Some("v"))]).await;
}

/// The rows leave the memory of the handle, which then has to read them.
#[tokio::test]
async fn flushed_rows_are_read_from_the_store_once_nobody_holds_them() {
    let (_dir, backend, _) = with_table().await;
    let store = Store::over(&backend);
    let options = Options::default().with_batch_wait(Duration::ZERO);
    let database = open_with(store.clone(), options).await.unwrap();
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    let held = database.snapshot();
    assert!(database.flush(WAIT).await.unwrap());
    let requests = store.requests();
    assert_eq!(read(&held, "t", "k").await.unwrap(), "v");
    assert_eq!(store.requests(), requests, "it still has it");
    drop(held);
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "v");
    assert_eq!(store.requests(), requests + 2, "the footer and the block");
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "v");
    assert_eq!(store.requests(), requests + 2, "both are kept");
}
