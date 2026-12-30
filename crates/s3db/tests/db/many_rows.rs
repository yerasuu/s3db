//! Flushing and dropping snapshots with more rows in memory than are gone over at once.

use crate::commit::{WAIT, one, read, with_table};
use crate::flush::has;
use crate::log::{Edit, Sst, append, create_table, txn};
use crate::open::open;
use futures::future::join_all;
use s3db::ErrorKind;
use s3db::db::{Batch, Database};
use serde_bytes::ByteBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Several times what is gone over at once.
const ROWS: usize = 5000;

fn name(row: usize) -> String {
    format!("{row:08}")
}

/// Commits `rows` of the table `t`, in batches that go in the log.
async fn fill(database: &Database, rows: std::ops::Range<usize>, value: &str) {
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

/// Only one row is in no SST, in every place where going over them could have skipped it.
#[tokio::test]
async fn a_change_that_loses_one_row_of_many_is_not_applied() {
    let sst = |number: usize, min: usize, max: usize| Sst {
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
    };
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
        let add = match lost {
            None => vec![sst(1, 0, last)],
            Some(0) => vec![sst(1, 1, last)],
            Some(lost) if lost == last => vec![sst(1, 0, last - 1)],
            Some(lost) => vec![sst(1, 0, lost - 1), sst(2, lost + 1, last)],
        };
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

/// The longest that others wait for the state while many rows leave the memory. Run it alone, with
/// `--release --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, not a test"]
async fn how_long_others_wait_while_many_rows_are_flushed() {
    const MANY: usize = 1_000_000;
    let (_dir, _backend, database) = with_table().await;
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
    let watch = || {
        let is_over = Arc::new(AtomicBool::new(false));
        let watcher = std::thread::spawn({
            let (database, is_over) = (Arc::clone(&database), Arc::clone(&is_over));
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
                (waits.len(), waits.iter().rev().take(3).copied().collect::<Vec<_>>())
            }
        });
        move || {
            is_over.store(true, Ordering::Relaxed);
            watcher.join().unwrap()
        }
    };
    let stop = watch();
    let start = Instant::now();
    assert!(database.flush(WAIT).await.unwrap());
    println!("flush: {:?}, longest waits {:?}", start.elapsed(), stop());
    // A row that isn't in memory yet, to have some that stay.
    database.commit(one("t", "later", "x"), WAIT).await.unwrap();
    let stop = watch();
    let start = Instant::now();
    drop(old);
    println!(
        "drop: {:?}, longest waits {:?}, {}",
        start.elapsed(),
        stop(),
        resident()
    );
}
