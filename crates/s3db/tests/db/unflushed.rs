//! The limit on the memory of the rows that nobody has flushed: commits wait for a flush, and nothing else does.
//! The clock is paused but where several runtimes take part, so a wait that ends doesn't tell how long it took.

use super::commit::{WAIT, one, read, with_table};
use super::commit_faults::rival;
use super::flush::{insert, replace};
use super::idle_runtimes::runtime;
use super::log::{append, create_table, key, records, txn};
use super::open::{create, open, open_with};
use super::outcomes::{assert_not_stored, unknown};
use super::store::{Dying, Fault, Op, Store, redb};
use futures::future::join_all;
use s3db::db::{Batch, Database, Options};
use s3db::{Backend, ErrorKind};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};

const SHORT: Duration = Duration::from_secs(5);
const MIB: usize = 1024 * 1024;
/// As much as goes in a record rather than in an object of its own.
const VALUE: usize = 60 * 1024;

fn least() -> Options {
    Options::default().with_max_unflushed_bytes(16 * MIB)
}

async fn with_least() -> (tempfile::TempDir, Arc<dyn Backend>, Database) {
    let (dir, backend, _) = with_table().await;
    let database = open_with(Arc::clone(&backend), least()).await.unwrap();
    (dir, backend, database)
}

/// One that doesn't fit after [`fill_up`] with rows of [`VALUE`].
fn no_fit() -> Batch {
    sized("k", VALUE)
}

fn sized(key: &str, len: usize) -> Batch {
    let mut batch = Batch::new();
    batch.put("t", key, vec![b'v'; len]);
    batch
}

/// Commits rows with values of `len` bytes until there is no room for another one. Returns how many there were.
async fn fill_up(database: &Database, name: &str, len: usize) -> usize {
    for number in 0..1000 {
        if let Err(error) = database.commit(sized(&format!("{name}{number}"), len), SHORT).await {
            assert_not_stored(Err(error), ErrorKind::Overloaded);
            return number;
        }
    }
    panic!("there is no limit");
}

/// The bytes of the rows in the log of a database that was never flushed.
async fn logged(backend: &dyn Backend) -> usize {
    let txns = records(backend).await.into_iter().flat_map(|record| record.txns);
    let writes = txns.flat_map(|txn| txn.writes);
    writes
        .map(|(_, key, value)| key.len() + value.map_or(0, |value| value.len()))
        .sum()
}

#[tokio::test(start_paused = true)]
async fn commits_stop_at_the_limit_and_go_on_after_a_flush() {
    let (_dir, backend, database) = with_least().await;
    let count = fill_up(&database, "a", VALUE).await;
    let bytes = logged(backend.as_ref()).await;
    assert!((15 * MIB..=16 * MIB).contains(&bytes), "{bytes} bytes in {count} rows");
    let lsn = database.latest().await.unwrap().lsn();
    assert_eq!(
        records(backend.as_ref()).await.len() as u64,
        lsn,
        "nothing of it is stored"
    );
    let error = database.commit(sized("more", VALUE), SHORT).await.unwrap_err();
    assert!(format!("{error:#}").contains("flush"), "{error:#}");
    assert_eq!(read(&database.snapshot(), "t", "more").await, None);

    for round in 0..3 {
        assert!(database.flush(SHORT).await.unwrap(), "{round}");
        assert_eq!(fill_up(&database, "a", VALUE).await, count, "all of it is free again");
    }
    let opened = open(backend).await.unwrap().snapshot();
    assert_eq!(read(&opened, "t", "a0").await.unwrap().len(), VALUE);
}

#[tokio::test(start_paused = true)]
async fn those_that_wait_go_on_in_their_order() {
    let (_dir, _backend, database) = with_least().await;
    fill_up(&database, "a", VALUE).await;
    // The last ones would fit, and still don't overtake the first one.
    let database = &database;
    let commits = ["1", "2", "3"].map(|value| async move {
        let mut batch = sized("large", if value == "1" { VALUE } else { 1 });
        batch.put("t", "k", value);
        database.commit(batch, WAIT).await.unwrap()
    });
    let flush = async {
        sleep(SHORT).await;
        let before = database.latest().await.unwrap().lsn();
        assert!(database.flush(WAIT).await.unwrap());
        before
    };
    let (versions, before) = tokio::join!(join_all(commits), flush);
    assert!(versions.is_sorted() && versions[0].lsn() > before, "{versions:?}");
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "3");
}

#[tokio::test(start_paused = true)]
async fn the_flush_of_another_handle_is_enough() {
    let (_dir, backend, database) = with_least().await;
    fill_up(&database, "a", VALUE).await;
    let other = open(backend).await.unwrap();
    // This handle does nothing but commit, so nobody else follows the log for it.
    let (done, ()) = tokio::join!(database.commit(no_fit(), WAIT), async {
        sleep(SHORT * 10).await;
        assert!(other.flush(WAIT).await.unwrap());
    });
    done.unwrap();
    assert!(other.flush(WAIT).await.unwrap());
    fill_up(&database, "b", VALUE).await;
    assert!(other.flush(WAIT).await.unwrap());
    // Nor does it have to be waiting by then.
    database.commit(no_fit(), SHORT).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn while_it_waits_it_asks_the_store_now_and_then() {
    let (_dir, backend, _) = with_least().await;
    let store = Store::over(&backend);
    let database = open_with(store.clone(), least()).await.unwrap();
    fill_up(&database, "a", VALUE).await;
    let before = store.requests();
    let commits = (0..500).map(|number| {
        let database = &database;
        async move {
            sleep(Duration::from_millis(number * 10)).await;
            assert_not_stored(database.commit(no_fit(), WAIT).await, ErrorKind::Overloaded);
        }
    });
    let start = Instant::now();
    join_all(commits).await;
    let (asked, seconds) = (store.requests() - before, start.elapsed().as_secs());
    assert!((10..=900).contains(&asked), "{asked} requests in {seconds} s");
}

#[tokio::test(start_paused = true)]
async fn only_commits_wait() {
    let (_dir, backend, _) = with_least().await;
    let store = Store::over(&backend);
    // With the queue full of commits that wait there is no room in it for anything else either.
    let options = least().with_max_queued_commits(2);
    let database = open_with(store.clone(), options).await.unwrap();
    fill_up(&database, "a", VALUE).await;
    let next = database.snapshot().lsn() + 1;
    let waiting = join_all((0..5).map(|_| database.commit(no_fit(), WAIT)));
    let others = async {
        sleep(SHORT).await;
        assert_eq!(
            read(&database.latest().await.unwrap(), "t", "a0").await.unwrap().len(),
            VALUE
        );
        database.create_table("u", SHORT).await.unwrap();
        // One that is beaten to its position is served all the same.
        store.next(Op::Put, &key(next + 1), rival(&backend, "x"));
        database.create_table("w", SHORT).await.unwrap();
        store.next(Op::Put, &key(next + 3), Fault::Strand);
        store.next(Op::Get, &key(next + 3), Fault::Refuse);
        let error = database.create_table("x", SHORT).await.unwrap_err();
        assert!(database.settle(&unknown(&error), SHORT).await.unwrap());
        assert!(database.checkpoint().await.unwrap() > next);
        assert!(database.flush(SHORT).await.unwrap());
    };
    // Those that waited when the store refused have failed.
    let (waited, ()) = tokio::join!(waiting, others);
    for ended in waited {
        assert_not_stored(ended, ErrorKind::Refused);
    }
    database.commit(one("u", "k", "v"), SHORT).await.unwrap();
}

/// Each knows the whole log before its position, so together they don't write more than one would.
#[tokio::test(start_paused = true)]
async fn several_handles_have_the_limit_of_one() {
    let (_dir, backend, first) = with_least().await;
    let second = open_with(Arc::clone(&backend), least()).await.unwrap();
    let reader = open(Arc::clone(&backend)).await.unwrap();
    for number in 0..5 {
        for (name, database) in [("a", &first), ("d", &second)] {
            let batch = sized(&format!("{name}{number}"), VALUE);
            database.commit(batch, SHORT).await.unwrap();
        }
    }
    let commits = |database: Database, name: &'static str| async move {
        let commits = (0..400).map(|number| {
            let database = database.clone();
            async move {
                let ended = database.commit(sized(&format!("{name}{number}"), VALUE), SHORT).await;
                ended.is_ok()
            }
        });
        let ended = join_all(commits).await;
        assert!(ended.contains(&false), "{name}");
    };
    tokio::join!(commits(first, "b"), commits(second, "c"));
    let bytes = logged(backend.as_ref()).await;
    assert!((14 * MIB..=16 * MIB).contains(&bytes), "{bytes} bytes");
    assert_eq!(
        read(&reader.latest().await.unwrap(), "t", "a0").await.unwrap().len(),
        VALUE
    );
}

/// It can't refuse what is in the log, nor lose it.
#[tokio::test(start_paused = true)]
async fn a_handle_reads_what_others_wrote_over_its_own_limit() {
    let (_dir, backend, small) = with_least().await;
    let large = open(Arc::clone(&backend)).await.unwrap();
    for number in 0..400 {
        large.commit(sized(&format!("a{number}"), VALUE), SHORT).await.unwrap();
    }
    let opened = open_with(Arc::clone(&backend), least()).await.unwrap();
    for database in [&small, &opened] {
        let latest = database.latest().await.unwrap();
        assert_eq!(read(&latest, "t", "a399").await.unwrap().len(), VALUE);
        drop(latest);
        assert_not_stored(database.commit(one("t", "k", "v"), SHORT).await, ErrorKind::Overloaded);
    }
    assert!(opened.flush(WAIT).await.unwrap());
    opened.commit(insert("k", "v"), SHORT).await.unwrap();
    small.commit(one("t", "k", "w"), SHORT).await.unwrap();
}

/// Their rows aren't in memory, but where they are is, and a flush needs a part of each at once.
#[tokio::test(start_paused = true)]
async fn large_batches_count_too() {
    let (_dir, _backend, database) = with_least().await;
    let count = fill_up(&database, "a", 512 * 1024).await;
    assert!((10..=16).contains(&count), "{count}");
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(fill_up(&database, "b", 512 * 1024).await, count);
}

#[tokio::test(start_paused = true)]
async fn small_rows_count_as_what_they_take_up() {
    let (_dir, _backend, database) = with_least().await;
    let mut committed = 0;
    loop {
        let mut batch = Batch::new();
        for row in 0..1000 {
            batch.put("t", format!("{:08}", committed * 1000 + row), "");
        }
        if database.commit(batch, SHORT).await.is_err() {
            break;
        }
        committed += 1;
        assert!(committed < 200, "only their bytes count");
    }
    assert!(committed > 20, "{committed}");
    // Those that are replaced don't take up any more.
    assert!(database.flush(WAIT).await.unwrap());
    let mut last = database.commit(one("t", "k", ""), SHORT).await.unwrap();
    for _ in 0..100 {
        let mut batch = replace("k", "", last);
        for row in 0..1000 {
            batch.put("t", format!("{row:08}"), "");
        }
        last = database.commit(batch, SHORT).await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn any_batch_fits_in_the_least_there_can_be() {
    let (_dir, backend, database) = with_least().await;
    let less = Options::default().with_max_unflushed_bytes(16 * MIB - 1);
    let error = open_with(Arc::clone(&backend), less).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");

    fill_up(&database, "a", VALUE).await;
    assert!(database.flush(WAIT).await.unwrap());
    let mut biggest = Batch::new();
    for number in 0..16_u8 {
        biggest.put("t", [number], vec![b'v'; MIB - 1]);
    }
    database.commit(biggest, SHORT).await.unwrap();

    // Of the most tables, each with the longest key. It fails for what it is, and not for want of room.
    assert!(database.flush(WAIT).await.unwrap());
    let mut widest = Batch::new();
    for number in 0..10_000 {
        widest.put(format!("t{number}"), vec![b'k'; 1024], "");
    }
    assert_not_stored(database.commit(widest, SHORT).await, ErrorKind::NotFound);
}

#[tokio::test(start_paused = true)]
async fn what_a_snapshot_needs_takes_up_room_until_it_is_dropped() {
    let (_dir, _backend, database) = with_least().await;
    let count = fill_up(&database, "a", VALUE).await;
    let held = database.snapshot();
    assert!(database.flush(WAIT).await.unwrap());
    assert_not_stored(
        database.commit(sized("more", VALUE), SHORT).await,
        ErrorKind::Overloaded,
    );
    assert_eq!(read(&held, "t", "a0").await.unwrap().len(), VALUE);
    let (done, ()) = tokio::join!(database.commit(sized("more", VALUE), WAIT), async {
        sleep(SHORT).await;
        drop(held);
    });
    done.unwrap();
    assert_eq!(fill_up(&database, "b", VALUE).await, count - 1);
}

#[tokio::test(start_paused = true)]
async fn a_store_that_fails_meanwhile_leaves_nothing_behind() {
    let (_dir, backend, _) = with_least().await;
    let store = Store::over(&backend);
    let database = open_with(store.clone(), least()).await.unwrap();
    fill_up(&database, "a", VALUE).await;
    store.go_down(Dying::Before);
    assert_not_stored(database.commit(no_fit(), WAIT).await, ErrorKind::Overloaded);
    store.go_down(Dying::Refused);
    // It can't find out about any flush, and says why at once.
    let ended = timeout(SHORT, database.commit(no_fit(), WAIT)).await.unwrap();
    assert_not_stored(ended, ErrorKind::Refused);
    store.come_back();
    assert_not_stored(database.commit(no_fit(), SHORT).await, ErrorKind::Overloaded);
    assert!(database.flush(SHORT).await.unwrap());
    database.commit(insert("k", "v"), SHORT).await.unwrap();
}

/// By then it looks at the store every few seconds, and doesn't wait for the next time.
#[tokio::test(start_paused = true)]
async fn it_goes_on_as_soon_as_a_snapshot_makes_room() {
    let (_dir, _backend, database) = with_least().await;
    for round in 0..5 {
        fill_up(&database, "a", VALUE).await;
        let held = database.snapshot();
        assert!(database.flush(WAIT).await.unwrap());
        let commit = async {
            database.commit(no_fit(), WAIT).await.unwrap();
            Instant::now()
        };
        let (ended, dropped) = tokio::join!(commit, async {
            sleep(SHORT * 12).await;
            drop(held);
            Instant::now()
        });
        let took = ended - dropped;
        // Not the next look, which is seconds away; some requests, as a store may need several for one record.
        assert!(took < Duration::from_millis(100), "{took:?} in round {round}");
    }
}

/// The records of others may take the last room there was while a commit is on its way.
#[tokio::test(start_paused = true)]
async fn one_that_lost_its_position_needs_room_again() {
    let (_dir, backend, _) = with_least().await;
    let store = Store::over(&backend);
    let database = open_with(store.clone(), least()).await.unwrap();
    let count = fill_up(&database, "a", VALUE).await;
    assert!(database.flush(WAIT).await.unwrap());
    for number in 1..count {
        database
            .commit(sized(&format!("b{number}"), VALUE), SHORT)
            .await
            .unwrap();
    }
    let next = database.snapshot().lsn() + 1;
    let value = "x".repeat(VALUE);
    let inner = Arc::clone(&backend);
    let other = async move { append(inner.as_ref(), vec![txn(&[(1, "other", Some(&value))])], Vec::new()).await };
    store.next(Op::Put, &key(next), Fault::After(Box::pin(other)));
    assert_not_stored(database.commit(sized("k", VALUE), SHORT).await, ErrorKind::Overloaded);
    assert_eq!(records(backend.as_ref()).await.len() as u64, next);
    assert!(database.flush(WAIT).await.unwrap());
    database.commit(insert("k", "v"), SHORT).await.unwrap();
}

/// The task that waits for room is of the first runtime, which nobody drives any more.
#[test]
fn another_runtime_goes_on_waiting_for_room() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let first = runtime();
    let database = first.block_on(async {
        create(Arc::clone(&backend))
            .await
            .unwrap()
            .create_table("t", WAIT)
            .await
            .unwrap();
        let database = open_with(backend, least()).await.unwrap();
        // Too short for the wait of the last one, which stays with the task halfway.
        // One with room may also be late on a loaded machine: only the lack of room ends it.
        let mut is_full = false;
        for number in 0..400 {
            let batch = sized(&format!("a{number}"), VALUE);
            let ended = database.commit(batch, Duration::from_millis(200)).await;
            if matches!(&ended, Err(error) if ErrorKind::of(error) == ErrorKind::Overloaded) {
                is_full = true;
                break;
            }
        }
        assert!(is_full);
        database
    });
    runtime().block_on(async {
        let ended = tokio::join!(database.commit(no_fit(), Duration::from_secs(20)), async {
            sleep(Duration::from_millis(100)).await;
            database.flush(Duration::from_secs(20)).await.unwrap()
        });
        assert!(ended.1);
        ended.0.unwrap();
    });
}

/// None of those that are left needs the rows of the one that is dropped, however long they are kept.
#[tokio::test(start_paused = true)]
async fn an_older_snapshot_does_not_keep_the_rows_of_one_that_is_dropped() {
    let (_dir, _backend, database) = with_least().await;
    database.commit(one("t", "old", "x"), SHORT).await.unwrap();
    let oldest = database.snapshot();
    // Dropped before somebody waits for room, and while somebody does.
    for wait in [Duration::ZERO, SHORT * 12] {
        fill_up(&database, "a", VALUE).await;
        let held = database.snapshot();
        assert!(database.flush(WAIT).await.unwrap());
        let (ended, ()) = tokio::join!(
            async {
                sleep(SHORT).await;
                database.commit(no_fit(), WAIT).await
            },
            async {
                sleep(wait).await;
                drop(held);
            }
        );
        ended.unwrap();
        assert_eq!(read(&oldest, "t", "old").await.unwrap(), "x");
        assert_eq!(read(&oldest, "t", "a0").await, None);
    }
}

/// Those overtake the commit that waits, but not what it waits for.
#[tokio::test(start_paused = true)]
async fn changes_do_not_keep_it_from_learning_of_a_flush() {
    let (_dir, backend, _) = with_least().await;
    let store = Store::over(&backend);
    let database = open_with(store.clone(), least()).await.unwrap();
    fill_up(&database, "a", VALUE).await;
    let next = key(database.snapshot().lsn() + 1);
    assert!(open(backend).await.unwrap().flush(WAIT).await.unwrap());
    // It takes longer to be told than there is between one change and the next.
    for _ in 0..2000 {
        let late = Fault::ReplyAfter(Box::pin(sleep(Duration::from_millis(100))));
        store.next(Op::Get, &next, late);
    }
    let changes = async {
        loop {
            database.create_table("t", WAIT).await.unwrap();
            sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        ended = database.commit(no_fit(), SHORT) => drop(ended.unwrap()),
        () = changes => {}
    }
}

/// What a record says of its tables, and the footer of the object, are known by whoever reads the log. So whoever
/// writes it has to have counted as much.
#[tokio::test(start_paused = true)]
async fn large_batches_of_many_tables_do_not_go_over_the_limit() {
    const TABLES: usize = 3500;
    let (_dir, backend, database) = with_least().await;
    let tables = (0..TABLES).map(|table| create_table(&format!("t{table}")));
    append(backend.as_ref(), Vec::new(), tables.collect()).await;
    let mut committed = 0;
    let error = loop {
        let mut batch = Batch::new();
        for table in 0..TABLES {
            batch.put(format!("t{table}"), format!("{committed:0100}"), "");
        }
        match database.commit(batch, SHORT).await {
            Ok(_) => committed += 1,
            Err(error) => break error,
        }
    };
    assert_not_stored(Err(error), ErrorKind::Overloaded);
    let txns = records(backend.as_ref())
        .await
        .into_iter()
        .flat_map(|record| record.txns);
    let counts = txns.filter_map(|txn| txn.data).map(|data| {
        let tables = data.tables.iter().map(|(_, min, max, _)| min.len() + max.len() + 128);
        MIB + data.footer as usize + tables.sum::<usize>()
    });
    let bytes: usize = counts.sum();
    assert!(
        (12 * MIB..=16 * MIB).contains(&bytes),
        "{bytes} bytes in {committed} batches"
    );
}
