//! Flushing and dropping snapshots with more rows in memory than are gone over at once.

use crate::commit::{WAIT, one, read, with_table};
use crate::flush::has;
use crate::log::{Edit, Sst, append, create_table, txn};
use crate::open::{open, open_with};
use crate::sst::{blocks, named};
use futures::future::join_all;
use s3db::db::{Batch, Database, Options};
use s3db::{Backend, ErrorKind};
use serde_bytes::ByteBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Several times what is gone over at once.
const ROWS: usize = 5000;

pub fn name(row: usize) -> String {
    format!("{row:08}")
}

/// [`with_table`], with room in memory for more rows than there is by default.
pub async fn with_room() -> (tempfile::TempDir, Arc<dyn Backend>, Database) {
    let (dir, backend, _) = with_table().await;
    let options = Options::default().with_max_unflushed_bytes(1 << 30);
    let database = open_with(Arc::clone(&backend), options).await.unwrap();
    (dir, backend, database)
}

/// Commits `rows` of the table `t`, in batches that go in the log.
pub async fn fill(database: &Database, rows: std::ops::Range<usize>, value: &str) {
    let batches = rows.clone().step_by(1000).map(|first| {
        let mut batch = Batch::new();
        for row in first..rows.end.min(first + 1000) {
            batch.put("t", name(row), value);
        }
        batch
    });
    let batches: Vec<_> = batches.collect();
    for some in batches.chunks(50) {
        for done in join_all(some.iter().map(|batch| database.commit(batch.clone(), WAIT))).await {
            done.unwrap();
        }
    }
}

/// What a record says of an SST with rows of the record 2, from `min` to `max`. It isn't stored.
fn sst(number: usize, min: usize, max: usize) -> Sst {
    Sst {
        name: format!("00000000000000000002-{number:032x}.sst"),
        level: 0,
        bytes: 100,
        footer: 10,
        digest: ByteBuf::from([1; 32]),
        rows: 1,
        min: (1, ByteBuf::from(name(min))),
        max: (1, ByteBuf::from(name(max))),
        oldest: (2, 0),
        newest: (2, 0),
    }
}

/// SSTs that have all the `rows` of the record 2 but the one that is `lost`.
pub fn all_but(lost: Option<usize>, rows: usize) -> Vec<Sst> {
    let last = rows - 1;
    match lost {
        None => vec![sst(1, 0, last)],
        Some(0) => vec![sst(1, 1, last)],
        Some(lost) if lost == last => vec![sst(1, 0, last - 1)],
        Some(lost) => vec![sst(1, 0, lost - 1), sst(2, lost + 1, last)],
    }
}

/// Only one row is in no SST, in every place where going over them could have skipped it.
#[tokio::test]
async fn a_change_that_loses_one_row_of_many_is_not_applied() {
    let last = ROWS - 1;
    for lost in [
        None,
        Some(0),
        Some(1023),
        Some(1024),
        Some(1025),
        Some(2048),
        Some(last),
    ] {
        let (_dir, backend, database) = with_table().await;
        let names: Vec<_> = (0..ROWS).map(name).collect();
        let rows: Vec<_> = names.iter().map(|name| (1, name.as_str(), Some("x"))).collect();
        append(backend.as_ref(), vec![txn(&rows)], Vec::new()).await;
        let add = all_but(lost, ROWS);
        let change = Edit::Tables {
            from: 0,
            to: 2,
            remove: Vec::new(),
            add,
        };
        append(backend.as_ref(), Vec::new(), vec![change]).await;
        let latest = database.latest().await;
        match lost {
            None => assert_eq!(latest.unwrap().lsn(), 3),
            Some(_) => {
                let error = latest.unwrap_err();
                assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{lost:?}: {error:#}");
                assert_eq!(database.snapshot().lsn(), 2, "{lost:?}");
            }
        }
        assert_eq!(open(backend).await.is_err(), lost.is_some(), "{lost:?}");
    }
}

/// Of two changes in one record the second one starts where the first one ends.
#[tokio::test]
async fn each_change_of_a_record_is_checked() {
    for (to, is_lost) in [(2, false), (3, true)] {
        let (_dir, backend, database) = with_table().await;
        append(backend.as_ref(), Vec::new(), vec![create_table("u")]).await;
        append(backend.as_ref(), vec![txn(&[(1, "k", Some("v"))])], Vec::new()).await;
        let change = |from, to| Edit::Tables {
            from,
            to,
            remove: Vec::new(),
            add: Vec::new(),
        };
        append(backend.as_ref(), Vec::new(), vec![change(0, 2), change(2, to)]).await;
        assert_eq!(database.latest().await.is_err(), is_lost);
        if !is_lost {
            has(&database, &backend, &[("k", Some("v"))]).await;
        }
    }
}

/// Snapshots are taken, read and dropped by others all the while.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshots_keep_their_rows_while_many_are_flushed() {
    let (_dir, backend, database) = with_table().await;
    let database = Arc::new(database);
    fill(&database, 0..ROWS, "0").await;
    let first = database.snapshot();
    let is_over = Arc::new(AtomicBool::new(false));
    let readers = (0..3).map(|reader| {
        let (database, is_over) = (Arc::clone(&database), Arc::clone(&is_over));
        tokio::spawn(async move {
            let mut turn = reader;
            while !is_over.load(Ordering::Relaxed) {
                let snapshot = database.snapshot();
                turn = (turn + 1237) % ROWS;
                // Each round is one commit for each thousand rows, so these two go together.
                let (row, other) = (name(turn), name(turn / 1000 * 1000));
                let found = read(&snapshot, "t", &row).await;
                assert!(found.is_some(), "{row}");
                tokio::task::yield_now().await;
                assert_eq!(read(&snapshot, "t", &other).await, found, "{row}");
                assert_eq!(read(&snapshot, "t", &row).await, found, "{row}");
            }
        })
    });
    let readers: Vec<_> = readers.collect();
    let mut held = Vec::new();
    for round in 1..=6 {
        let value = round.to_string();
        let ((), flushed) = tokio::join!(fill(&database, 0..ROWS, &value), database.flush(WAIT));
        flushed.unwrap();
        held.push((database.snapshot(), value));
        database.flush(WAIT).await.unwrap();
        if round % 3 == 0 {
            held.remove(0);
        }
        for (snapshot, value) in &held {
            for row in (0..ROWS).step_by(97) {
                assert_eq!(read(snapshot, "t", &name(row)).await.as_ref(), Some(value));
            }
        }
    }
    is_over.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.await.unwrap();
    }
    for row in 0..ROWS {
        assert_eq!(read(&first, "t", &name(row)).await.unwrap(), "0");
    }
    drop((first, held));
    has(
        &database,
        &backend,
        &[(&name(0), Some("6")), (&name(ROWS - 1), Some("6"))],
    )
    .await;
}

/// The rows of the only SST that isn't in `known`, which it is added to.
async fn rows_of_new_sst(backend: &dyn Backend, known: &mut Vec<String>) -> Vec<(u32, String, Option<String>)> {
    let ssts = named(backend).await;
    let mut new = ssts.iter().filter(|sst| !known.contains(&sst.name));
    let (sst, None) = (new.next().unwrap(), new.next()) else {
        panic!("more than one SST is new");
    };
    known.push(sst.name.clone());
    let text = |bytes: &ByteBuf| String::from_utf8(bytes.to_vec()).unwrap();
    let rows = blocks(backend, sst).await.into_iter().flatten();
    rows.map(|row| (row.0, text(&row.1), row.4.as_ref().map(text)))
        .collect()
}

/// Whatever is lost here is lost for good, as nobody reads the log up to there any more. The rows in
/// memory are gone over in steps, and most of these have nothing to flush.
#[tokio::test]
async fn a_flush_stores_each_new_row_once_among_many_that_are_only_in_memory_for_a_snapshot() {
    let (_dir, backend, database) = with_table().await;
    for table in ["u", "v"] {
        database.create_table(table, WAIT).await.unwrap();
    }
    // The first table ends where a step does, and there is nothing behind the last one.
    let sizes = [("t", 4096), ("u", 1), ("v", 2500)];
    let mut rows = Vec::new();
    for (table, size) in sizes {
        rows.extend((0..size).map(|row| (table, name(row))));
    }
    for some in rows.chunks(1000) {
        let mut batch = Batch::new();
        for (table, key) in some {
            batch.put(*table, key.as_str(), "old");
        }
        database.commit(batch, WAIT).await.unwrap();
    }
    let old = database.snapshot();
    assert!(database.flush(WAIT).await.unwrap());
    let mut known = Vec::new();
    assert_eq!(rows_of_new_sst(backend.as_ref(), &mut known).await.len(), rows.len());

    let t = |numbers: &[usize]| numbers.iter().map(|row| (1, name(*row))).collect::<Vec<_>>();
    let rounds = [
        t(&[0]),
        t(&[1022]),
        t(&[1023]),
        t(&[1024]),
        t(&[1025]),
        t(&[4095]),
        // Behind all the others of its table, which weren't there before.
        t(&[4096]),
        vec![(2, name(0))],
        vec![(3, name(0))],
        vec![(3, name(2499))],
        vec![(3, name(2500))],
        // Each side of where the steps end, and in all the tables.
        [
            t(&[0, 1023, 1024, 2047, 2048, 4095]),
            vec![(2, name(0)), (3, name(0)), (3, name(2499))],
        ]
        .concat(),
        // More than a step to pass over, and then more than a step of them in a row.
        t(&(1500..4000).collect::<Vec<_>>()),
        t(&(0..4096).collect::<Vec<_>>()),
    ];
    for (round, changed) in rounds.into_iter().enumerate() {
        let mut expected = Vec::new();
        for (number, (table, key)) in changed.into_iter().enumerate() {
            // Deletions have to get there too, or the older row would be back.
            let value = (number % 3 != 1).then(|| format!("{round}"));
            expected.push((table, key, value));
        }
        for some in expected.chunks(1000) {
            let mut batch = Batch::new();
            for (table, key, value) in some {
                let table = sizes[*table as usize - 1].0;
                match value {
                    Some(value) => batch.put(table, key.as_str(), value.as_str()),
                    None => batch.delete(table, key.as_str()),
                };
            }
            database.commit(batch, WAIT).await.unwrap();
        }
        assert!(database.flush(WAIT).await.unwrap(), "{round}");
        let stored = rows_of_new_sst(backend.as_ref(), &mut known).await;
        assert!(
            stored == expected,
            "{round}: {} rows, not {}",
            stored.len(),
            expected.len()
        );
        assert!(!database.flush(WAIT).await.unwrap(), "{round}");
    }
    for (table, key) in rows.iter().step_by(311) {
        assert_eq!(read(&old, table, key).await.unwrap(), "old", "{table} {key}");
    }
}

/// Takes snapshots one after another until the result is called, which returns how many there were
/// and the longest waits for one.
fn watch(database: &Arc<Database>) -> impl FnOnce() -> (usize, Vec<Duration>) {
    let is_over = Arc::new(AtomicBool::new(false));
    let watcher = std::thread::spawn({
        let (database, is_over) = (Arc::clone(database), Arc::clone(&is_over));
        move || {
            let mut waits = Vec::new();
            while !is_over.load(Ordering::Relaxed) {
                let start = Instant::now();
                let snapshot = database.snapshot();
                waits.push(start.elapsed());
                drop(snapshot);
                std::thread::sleep(Duration::from_micros(50));
            }
            waits.sort_unstable();
            (waits.len(), waits.iter().rev().take(3).copied().collect())
        }
    });
    move || {
        is_over.store(true, Ordering::Relaxed);
        watcher.join().unwrap()
    }
}

/// Going over the rows of others that a flush has nothing to do with takes long too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn others_do_not_wait_until_a_flush_has_passed_over_many_rows() {
    let (_dir, _backend, database) = with_table().await;
    let database = Arc::new(database);
    fill(&database, 0..200_000, "x").await;
    let old = database.snapshot();
    assert!(database.flush(WAIT).await.unwrap());
    let mut least = f64::INFINITY;
    for round in 0..5 {
        database.commit(one("t", "later", "x"), WAIT).await.unwrap();
        let stop = watch(&database);
        let start = Instant::now();
        assert!(database.flush(WAIT).await.unwrap());
        let took = start.elapsed();
        let (_, waits) = stop();
        println!("{round}: {took:?}, longest waits {waits:?}");
        least = least.min(waits[0].as_secs_f64() / took.as_secs_f64());
    }
    drop(old);
    // It was almost half of each flush when they were gone over at once, in debug or not. The least of
    // all rounds, as in some of them the machine may be busy with something else.
    assert!(least < 0.2, "somebody waited for {least} of each flush");
}

/// The longest that others wait for the state while many rows leave the memory. Run it alone, with
/// `--release --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, not a test"]
async fn how_long_others_wait_while_many_rows_are_flushed() {
    const MANY: usize = 1_000_000;
    let (_dir, _backend, database) = with_room().await;
    let database = Arc::new(database);
    fill(&database, 0..MANY, "a value").await;
    // The rows stay for it, and it is the last one that needs them.
    let old = database.snapshot();
    let resident = || {
        let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
        let line = status.lines().find(|line| line.starts_with("VmRSS"));
        line.unwrap_or_default().to_string()
    };
    println!("{MANY} rows, {}", resident());
    let stop = watch(&database);
    let start = Instant::now();
    assert!(database.flush(WAIT).await.unwrap());
    println!("flush: {:?}, longest waits {:?}", start.elapsed(), stop());
    // The only one to flush, among all those that stay.
    database.commit(one("t", "later", "x"), WAIT).await.unwrap();
    let stop = watch(&database);
    let start = Instant::now();
    assert!(database.flush(WAIT).await.unwrap());
    println!("flush of one: {:?}, longest waits {:?}", start.elapsed(), stop());
    // A row that isn't in memory yet, to have some that stay.
    database.commit(one("t", "last", "x"), WAIT).await.unwrap();
    let stop = watch(&database);
    let start = Instant::now();
    drop(old);
    println!(
        "drop: {:?}, longest waits {:?}, {}",
        start.elapsed(),
        stop(),
        resident()
    );
}
