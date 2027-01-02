//! The blocks of SSTs that a handle keeps in memory: what they save, and what they must not hide. The
//! clock is paused.

use super::checkpoint::{another_checkpoint, forged, key as checkpoint_key, put_row, stored};
use super::commit::{WAIT, one, read};
use super::commit_faults::through_store;
use super::flush::{insert, overwrite, replace};
use super::large::{data, large};
use super::open::{open, open_with};
use super::outcomes::assert_not_stored;
use super::sst::{key as sst_key, named};
use super::store::{Fault, Op, Store};
use futures::future::join_all;
use s3db::db::{Batch, Database, Options};
use s3db::{Backend, ErrorKind};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::oneshot;

const MIB: usize = 1024 * 1024;

/// Reads `key`, and how many requests that takes.
async fn cost(store: &Store, database: &Database, key: &str) -> (Option<String>, usize) {
    let before = store.requests();
    let value = read(&database.snapshot(), "t", key).await;
    (value, store.requests() - before)
}

fn some(value: &str) -> Option<String> {
    Some(value.to_string())
}

async fn is_corrupt(database: &Database, key: &str) {
    let error = database.snapshot().get("t", key).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{key}: {error:#}");
}

/// Rows of `a` and `b` in a block each, flushed to one SST, whose key it returns.
async fn two_blocks(backend: &Arc<dyn Backend>, database: &Database) -> String {
    let mut batch = Batch::new();
    for key in ["a", "b"] {
        batch.put("t", key, key.repeat(48 * 1024));
    }
    database.commit(batch, WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    sst_key(&named(backend.as_ref()).await.pop().unwrap().name)
}

/// The object at `at` with a byte of its first block changed.
async fn damaged(backend: &Arc<dyn Backend>, at: &str) -> Vec<u8> {
    let (mut object, _) = backend.get(at).await.unwrap();
    object[10] ^= 1;
    object
}

#[tokio::test(start_paused = true)]
async fn a_block_is_asked_for_once_by_each_handle() {
    let (_dir, _, store, database) = through_store().await;
    let mut batch = one("t", "a", "1");
    batch.put("t", "b", "2").put("t", "c", "3");
    let version = database.commit(batch, WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(
        cost(&store, &database, "a").await,
        (some("1"), 2),
        "the footer and the block"
    );
    for (key, value) in [("a", "1"), ("b", "2"), ("c", "3"), ("a", "1")] {
        assert_eq!(cost(&store, &database, key).await, (some(value), 0), "{key}");
    }
    assert_eq!(cost(&store, &database.clone(), "b").await, (some("2"), 0));
    let row = database.snapshot().get("t", "a").await.unwrap().unwrap();
    assert_eq!(row.version, version);

    // A condition goes by the same block, and only the record is sent.
    let before = store.requests();
    database.commit(replace("b", "w", version), WAIT).await.unwrap();
    assert_eq!(store.requests() - before, 1);

    let other = open(store.clone()).await.unwrap();
    assert_eq!(cost(&store, &other, "a").await, (some("1"), 2));
}

/// The same for the object of a large transaction, whose rows get their version when they are read.
#[tokio::test(start_paused = true)]
async fn the_blocks_of_a_large_transaction_are_kept_too() {
    let (_dir, _, store, database) = through_store().await;
    let version = database.commit(large("k", "v"), WAIT).await.unwrap();
    assert_eq!(cost(&store, &database, "k").await, (some("v"), 2));
    assert_eq!(cost(&store, &database, "k").await, (some("v"), 0));
    let row = database.snapshot().get("t", "k").await.unwrap().unwrap();
    assert_eq!(row.version, version);
}

#[tokio::test(start_paused = true)]
async fn what_is_kept_never_goes_over_what_was_written_since() {
    let (_dir, _, store, database) = through_store().await;
    let mut held = Vec::new();
    for value in [Some("1"), Some("2"), None, Some("4")] {
        let mut batch = Batch::new();
        match value {
            Some(value) => batch.put("t", "k", value),
            None => batch.delete("t", "k"),
        };
        database.commit(batch, WAIT).await.unwrap();
        assert!(database.flush(WAIT).await.unwrap());
        held.push((database.snapshot(), value));
        for _ in 0..2 {
            for (snapshot, value) in &held {
                assert_eq!(read(snapshot, "t", "k").await.as_deref(), *value);
            }
        }
        assert_eq!(cost(&store, &database, "k").await, (value.map(str::to_string), 0));
    }
    assert_not_stored(database.commit(insert("k", "x"), WAIT).await, ErrorKind::Conflict);
}

/// The blocks used last stay, and all of them together don't take more than 32 MiB.
#[tokio::test(start_paused = true)]
async fn the_memory_for_blocks_has_a_limit() {
    let (_dir, backend, store, database) = through_store().await;
    let name = |number: usize| format!("k{number:02}");
    let numbers: Vec<usize> = (0..40).collect();
    for some in numbers.chunks(10) {
        let mut batch = Batch::new();
        for number in some {
            batch.put("t", name(*number), vec![b'v'; MIB]);
        }
        database.commit(batch, WAIT).await.unwrap();
    }
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(named(backend.as_ref()).await.len(), 1);
    let requests = async |number: usize| cost(&store, &database, &name(number)).await.1;
    assert_eq!(requests(0).await, 2);
    for number in 1..40 {
        assert_eq!(requests(number).await, 1, "{number}");
        assert_eq!(requests(0).await, 0, "it was used just before {number}");
    }
    // One of the 32 MiB goes in what the rows take besides their values.
    for number in 10..40 {
        assert_eq!(requests(number).await, 0, "{number}");
    }
    for number in 1..9 {
        assert_eq!(requests(number).await, 1, "{number}");
    }
}

/// Whoever opens many databases needs less, and whoever reads much of one, more.
#[tokio::test(start_paused = true)]
async fn the_limit_can_be_changed() {
    let (_dir, backend, store, database) = through_store().await;
    let at = two_blocks(&backend, &database).await;
    // What each read after the first of `a` asks for: the footer takes little.
    for (bytes, expected) in [
        (0, [("a", 2), ("a", 2)]),
        (32 * 1024, [("a", 1), ("a", 1)]),
        // One of the two.
        (64 * 1024, [("a", 0), ("b", 1)]),
        (MIB, [("a", 0), ("b", 1)]),
    ] {
        let options = Options::default().with_max_block_cache_bytes(bytes);
        let opened = open_with(store.clone(), options).await.unwrap();
        assert_eq!(cost(&store, &opened, "a").await.1, 2, "{bytes}: {at}");
        for (key, requests) in expected {
            let value = some(&key.repeat(48 * 1024));
            assert_eq!(cost(&store, &opened, key).await, (value, requests), "{bytes}: {key}");
        }
        let again = match bytes {
            0 => 2,
            MIB => 0,
            _ => 1,
        };
        assert_eq!(cost(&store, &opened, "a").await.1, again, "{bytes}");
    }
}

/// So many SSTs with a row each, `k00` and so on, and a handle that keeps no more than `bytes` of them.
async fn many_ssts(count: usize, bytes: usize) -> (tempfile::TempDir, Arc<Store>, Database) {
    let (dir, _, store, database) = through_store().await;
    for number in 0..count {
        put_row(&database, &format!("k{number:02}"), "v").await;
        assert!(database.flush(WAIT).await.unwrap());
    }
    let options = Options::default().with_max_block_cache_bytes(bytes);
    let opened = open_with(store.clone(), options).await.unwrap();
    (dir, store, opened)
}

/// There is one for each SST, and a database has as many as it was flushed times.
#[tokio::test(start_paused = true)]
async fn the_footers_are_within_the_limit_too() {
    let (_dir, store, database) = many_ssts(24, 8 * 1024).await;
    for round in 0..2 {
        for number in 0..24 {
            let key = format!("k{number:02}");
            assert_eq!(cost(&store, &database, &key).await, (some("v"), 2), "{key}, {round}");
            assert_eq!(cost(&store, &database, &key).await, (some("v"), 0), "{key}, {round}");
        }
    }
    let (_dir, store, database) = many_ssts(24, MIB).await;
    for expected in [2, 0] {
        for number in 0..24 {
            let key = format!("k{number:02}");
            assert_eq!(cost(&store, &database, &key).await, (some("v"), expected), "{key}");
        }
    }
}

/// Those that need it at once don't read it one after another, also if there is no room to keep it.
#[tokio::test(start_paused = true)]
async fn a_footer_without_room_is_shared_by_those_who_wait() {
    let (_dir, store, database) = many_ssts(1, 0).await;
    let snapshot = database.snapshot();
    let at = sst_key(&named(store.as_ref()).await.pop().unwrap().name);
    // The store may answer before the next one asks, which would then have nobody to share with.
    let (answer, held) = oneshot::channel::<()>();
    let held = Fault::ReplyAfter(Box::pin(async move { held.await.unwrap() }));
    store.next(Op::Range, &at, held);
    let (before, start) = (store.requests(), Instant::now());
    let reads = join_all((0..8).map(|_| read(&snapshot, "t", "k00")));
    let (found, ()) = tokio::join!(biased; reads, async { answer.send(()).unwrap() });
    assert_eq!(found, vec![some("v"); 8]);
    // Somebody reads it again each time that it takes 250 ms, also if it is the machine that stops for as long.
    let most = 1 + usize::try_from(start.elapsed().as_millis() / 250).unwrap();
    let footers = store.requests() - before - 8;
    assert!((1..=most).contains(&footers), "{footers} footers besides a block each");
    assert_eq!(
        cost(&store, &database, "k00").await,
        (some("v"), 2),
        "it isn't kept for them"
    );
}

/// Each footer is asked for once in a read, however little is kept, and those of older objects only if the row isn't
/// in the newer ones.
#[tokio::test(start_paused = true)]
async fn a_read_over_many_objects_asks_for_each_footer_once() {
    let (_dir, _, store, database) = through_store().await;
    put_row(&database, "m", "old").await;
    assert!(database.flush(WAIT).await.unwrap());
    for number in 0..39 {
        let mut batch = one("t", "a", &number.to_string());
        batch.put("t", "z", "");
        if number == 30 {
            batch.put("t", "n", "new");
        }
        database.commit(batch, WAIT).await.unwrap();
        assert!(database.flush(WAIT).await.unwrap());
    }
    for bytes in [0, MIB] {
        let options = Options::default().with_max_block_cache_bytes(bytes);
        let opened = open_with(store.clone(), options).await.unwrap();
        assert_eq!(cost(&store, &opened, "n").await, (some("new"), 16 + 1), "{bytes}");
        let kept = if bytes == 0 { 0 } else { 16 };
        assert_eq!(
            cost(&store, &opened, "m").await,
            (some("old"), 40 + 1 - kept),
            "{bytes}"
        );
        assert_eq!(cost(&store, &opened, "x").await.0, None, "{bytes}");
    }
}

/// Moving the rows of large transactions takes a footer of each, for as many requests as it makes for their blocks.
#[tokio::test(start_paused = true)]
async fn a_flush_without_room_for_footers_asks_for_each_once() {
    let mut requests = Vec::new();
    for bytes in [0, MIB] {
        let (_dir, _, store, _) = through_store().await;
        let options = Options::default().with_max_block_cache_bytes(bytes);
        let database = open_with(store.clone(), options).await.unwrap();
        for key in ["a", "b", "c"] {
            database.commit(large(key, "v"), WAIT).await.unwrap();
        }
        let before = store.requests();
        assert!(database.flush(WAIT).await.unwrap());
        requests.push(store.requests() - before);
    }
    assert_eq!(requests[0], requests[1]);
}

/// Neither as data nor as absence, however many times it is read, and it is read again once it is
/// repaired.
#[tokio::test(start_paused = true)]
async fn a_damaged_block_is_not_kept() {
    let (_dir, backend, store, database) = through_store().await;
    let at = two_blocks(&backend, &database).await;
    let (sound, _) = backend.get(&at).await.unwrap();
    overwrite(backend.as_ref(), &at, damaged(&backend, &at).await).await;
    for _ in 0..3 {
        let before = store.requests();
        is_corrupt(&database, "a").await;
        assert!(store.requests() > before);
        assert_not_stored(database.commit(insert("a", "x"), WAIT).await, ErrorKind::Corrupt);
        assert_eq!(cost(&store, &database, "b").await.0, some(&"b".repeat(48 * 1024)));
    }
    overwrite(backend.as_ref(), &at, sound).await;
    let value = some(&"a".repeat(48 * 1024));
    assert_eq!(cost(&store, &database, "a").await, (value.clone(), 1));
    assert_eq!(cost(&store, &database, "a").await, (value, 0));
}

/// What was read before is still what the log names. All the rest is an error, as it is for
/// whoever hadn't read it.
#[tokio::test(start_paused = true)]
async fn an_object_lost_after_reading_a_block_only_gives_that_block() {
    for is_missing in [true, false] {
        let (_dir, backend, store, database) = through_store().await;
        let at = two_blocks(&backend, &database).await;
        let value = some(&"b".repeat(48 * 1024));
        assert_eq!(cost(&store, &database, "b").await, (value.clone(), 2));
        if is_missing {
            let _ = backend.delete(&at).await.unwrap();
        } else {
            overwrite(backend.as_ref(), &at, damaged(&backend, &at).await).await;
        }
        assert_eq!(cost(&store, &database, "b").await, (value, 0));
        is_corrupt(&database, "a").await;
        is_corrupt(&open(Arc::clone(&backend)).await.unwrap(), "a").await;
        assert_not_stored(database.commit(insert("a", "x"), WAIT).await, ErrorKind::Corrupt);
        assert_not_stored(database.commit(insert("b", "x"), WAIT).await, ErrorKind::Conflict);
    }
}

/// What a block was checked against is what the log said then. A checkpoint that gives the same object
/// other versions makes it damage, also for the handle that read it before.
#[tokio::test(start_paused = true)]
async fn a_block_is_not_taken_for_one_of_other_versions() {
    type Forge = fn(&mut (u64, u32), &mut (u64, u32));
    // The SST has `a` of the position 2 and `b` of 3.
    let forgeries: [(&str, Forge); 3] = [
        ("the same", |_, _| {}),
        ("without the newest", |_, newest| *newest = (2, 0)),
        ("without the oldest", |oldest, _| *oldest = (3, 0)),
    ];
    for (number, (what, forge)) in forgeries.into_iter().enumerate() {
        let (_dir, backend, store, behind) = through_store().await;
        put_row(&behind, "a", "1").await;
        put_row(&behind, "b", "2").await;
        assert!(behind.flush(WAIT).await.unwrap());
        let name = named(backend.as_ref()).await.pop().unwrap().name;
        assert_eq!(cost(&store, &behind, "a").await, (some("1"), 2), "{what}");

        let other = open(Arc::clone(&backend)).await.unwrap();
        put_row(&other, "z", "3").await;
        assert!(other.flush(WAIT).await.unwrap());
        other.checkpoint().await.unwrap();
        let at = another_checkpoint(&other).await;
        assert!(other.trim().await.unwrap() > 0);
        let mut wrong = stored(backend.as_ref(), at).await;
        let sst = wrong.sst.iter_mut().find(|sst| sst.name == name).unwrap();
        assert_eq!((sst.oldest, sst.newest), ((2, 0), (3, 0)));
        forge(&mut sst.oldest, &mut sst.newest);
        let key = checkpoint_key(at);
        overwrite(backend.as_ref(), &key, forged(at, &wrong)).await;

        assert_eq!(behind.latest().await.unwrap().lsn(), at, "{what}");
        let new = open(Arc::clone(&backend)).await.unwrap();
        for database in [&new, &behind] {
            if number == 0 {
                assert_eq!(cost(&store, database, "a").await.0, some("1"));
            } else {
                is_corrupt(database, "a").await;
            }
        }
    }
}

/// It reads the object whole and gives it up for good, so it goes by the store.
#[tokio::test(start_paused = true)]
async fn a_flush_does_not_go_by_what_is_kept() {
    for is_missing in [true, false] {
        let (_dir, backend, store, database) = through_store().await;
        database.commit(large("k", "v"), WAIT).await.unwrap();
        for key in ["k", "~padding"] {
            assert!(cost(&store, &database, key).await.0.is_some());
        }
        let at = sst_key(&data(backend.as_ref()).await[0].name);
        if is_missing {
            let _ = backend.delete(&at).await.unwrap();
        } else {
            overwrite(backend.as_ref(), &at, damaged(&backend, &at).await).await;
        }
        assert_eq!(cost(&store, &database, "k").await, (some("v"), 0));
        let error = database.flush(WAIT).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
        assert!(named(backend.as_ref()).await.is_empty());
    }
}
