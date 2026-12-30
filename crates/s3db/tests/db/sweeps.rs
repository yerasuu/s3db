//! Freeing the rows that nobody needs in memory any more, which nobody waits for.

use crate::commit::{WAIT, one, read, with_table};
use crate::many_rows::{fill, name};
use crate::open::open;
use crate::stalls::{leave_behind, polls_of};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;
use tokio::runtime::{Builder, Runtime};

/// A runtime, and how many threads it has started for what blocks. It has no others.
fn counting() -> (Runtime, Arc<AtomicUsize>) {
    let started = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&started);
    let mut runtime = Builder::new_current_thread();
    runtime.enable_all().on_thread_start(move || {
        count.fetch_add(1, Ordering::Relaxed);
    });
    (runtime.build().unwrap(), started)
}

/// A runtime for the test itself.
fn runtime() -> Runtime {
    Builder::new_current_thread().enable_all().build().unwrap()
}

#[test]
fn few_rows_are_freed_without_another_thread() {
    for rows in [10, 1000] {
        let own = runtime();
        let (_dir, _backend, database) = own.block_on(with_table());
        let held = own.block_on(async {
            // Tables are gone over one after another, and this one has the last of the rows.
            database.create_table("u", WAIT).await.unwrap();
            database.commit(one("u", "k", "v"), WAIT).await.unwrap();
            fill(&database, 0..rows, "x").await;
            let held = database.snapshot();
            assert!(database.flush(WAIT).await.unwrap());
            held
        });
        let (other, started) = counting();
        let entered = other.enter();
        drop(held);
        drop(entered);
        // It waits for those that it started.
        drop(other);
        assert_eq!(started.load(Ordering::Relaxed), 0, "{rows} rows");
    }
}

/// A handle that catches up learns of one flush after another, faster than it goes over the rows that it
/// keeps for a snapshot.
#[test]
fn many_flushes_are_followed_by_few_passes_over_the_rows() {
    const FLUSHES: usize = 20;
    let own = runtime();
    let (_dir, _backend, behind, held) = own.block_on(async {
        let (dir, backend, database) = with_table().await;
        fill(&database, 0..200_000, "x").await;
        let behind = open(Arc::clone(&backend)).await.unwrap();
        let held = behind.snapshot();
        // With a jump the rows are out of the way of all but the passes.
        database.commit(one("t", "later", "x"), WAIT).await.unwrap();
        database.flush(WAIT).await.unwrap();
        leave_behind(&backend, &database, &behind).await;
        drop(behind.latest().await.unwrap());
        for flush in 0..FLUSHES {
            database
                .commit(one("t", "later", &flush.to_string()), WAIT)
                .await
                .unwrap();
            assert!(database.flush(WAIT).await.unwrap());
        }
        (dir, backend, behind, held)
    });
    let other = runtime();
    let start = Instant::now();
    let latest = other.block_on(behind.latest()).unwrap();
    let followed = start.elapsed();
    // It waits for the passes.
    drop(other);
    let whole = start.elapsed();
    println!("{FLUSHES} flushes: {followed:?}, and {whole:?} with the passes");
    // With a pass for each flush, all at once, it was almost all of it, and ten times as long.
    assert!(followed < whole / 2, "{followed:?} of {whole:?}");
    own.block_on(async {
        assert_eq!(read(&held, "t", &name(199_999)).await.unwrap(), "x");
        assert_eq!(read(&held, "t", "later").await, None);
        assert_eq!(read(&latest, "t", "later").await.unwrap(), (FLUSHES - 1).to_string());
    });
}

/// With a runtime for each job, whoever frees them may never get to start. A flush goes over all the rows
/// in memory, letting others go on every thousand or so, which tells how many there are.
#[test]
fn rows_are_freed_also_if_the_runtime_is_shut_down() {
    const MANY: usize = 100_000;
    // Each part has a runtime, as dropping one waits for whatever goes over the rows in it.
    let (_dir, _backend, database) = runtime().block_on(with_table());
    // The second time shows that the first one didn't leave it as if somebody were at it for good.
    for round in 0..2 {
        let polls = || {
            runtime().block_on(async {
                database
                    .commit(one("t", "later", &round.to_string()), WAIT)
                    .await
                    .unwrap();
                polls_of(database.flush(WAIT)).await
            })
        };
        let held = runtime().block_on(async {
            fill(&database, 0..MANY, "x").await;
            let held = database.snapshot();
            assert!(database.flush(WAIT).await.unwrap());
            held
        });
        let before = polls();
        assert!(before > MANY / 1024, "{before} polls");
        let other = runtime();
        let handle = other.handle().clone();
        drop(other);
        let entered = handle.enter();
        drop(held);
        drop(entered);
        let after = polls();
        assert!(after < before / 2, "round {round}: {after} polls, and {before} before");
    }
}
