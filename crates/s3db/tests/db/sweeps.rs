//! Freeing the rows that nobody needs in memory any more, which nobody waits for.

use crate::commit::{WAIT, one, read, with_table};
use crate::many_rows::{fill, name};
use crate::open::open;
use crate::stalls::{leave_behind, polls_of};
use s3db::db::{Database, Snapshot};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::runtime::{Builder, Runtime};

fn runtime() -> Runtime {
    Builder::new_current_thread().enable_all().build().unwrap()
}

/// How many steps a flush takes that has nothing to store. It goes over all the rows in memory, letting
/// others go on every thousand or so, which tells how many there are. It asks for none to be freed.
fn steps(database: &Database) -> usize {
    runtime().block_on(polls_of(async {
        assert!(!database.flush(WAIT).await.unwrap());
    }))
}

/// Waits until most of the rows are gone that took a flush so many steps `before`.
fn wait_until_freed(database: &Database, before: usize) {
    let start = Instant::now();
    loop {
        let now = steps(database);
        if now < before / 2 {
            return;
        }
        assert!(start.elapsed() < WAIT_FOR_ROWS, "{now} steps, and {before} before");
        std::thread::sleep(Duration::from_millis(20));
    }
}

const WAIT_FOR_ROWS: Duration = Duration::from_secs(10);

const MANY: usize = 100_000;

/// The last snapshot that needs [`MANY`] rows, which are flushed.
fn hold_many(database: &Database) -> (Snapshot, usize) {
    let held = runtime().block_on(async {
        fill(database, 0..MANY, "x").await;
        let held = database.snapshot();
        assert!(database.flush(WAIT).await.unwrap());
        held
    });
    let before = steps(database);
    assert!(before > MANY / 1024, "{before} steps");
    (held, before)
}

/// A handle that catches up learns of one flush after another, faster than it goes over the rows that it
/// keeps for a snapshot.
#[test]
fn many_flushes_are_followed_by_few_passes_over_the_rows() {
    const FLUSHES: usize = 20;
    let own = runtime();
    let (_dir, _backend, behind, free, held) = own.block_on(async {
        let (dir, backend, database) = with_table().await;
        fill(&database, 0..200_000, "x").await;
        let behind = open(Arc::clone(&backend)).await.unwrap();
        let free = open(Arc::clone(&backend)).await.unwrap();
        let held = behind.snapshot();
        // With a jump the rows are out of the way of all but the passes.
        database.commit(one("t", "later", "x"), WAIT).await.unwrap();
        database.flush(WAIT).await.unwrap();
        leave_behind(&backend, &database, &behind).await;
        drop(behind.latest().await.unwrap());
        drop(free.latest().await.unwrap());
        for flush in 0..FLUSHES {
            database
                .commit(one("t", "later", &flush.to_string()), WAIT)
                .await
                .unwrap();
            assert!(database.flush(WAIT).await.unwrap());
        }
        (dir, backend, behind, free, held)
    });
    // What it takes with no rows to go over.
    let start = Instant::now();
    drop(own.block_on(free.latest()).unwrap());
    let least = start.elapsed();
    let other = runtime();
    let start = Instant::now();
    let latest = other.block_on(behind.latest()).unwrap();
    let followed = start.elapsed();
    let start = Instant::now();
    drop(other);
    let dropped = start.elapsed();
    println!("{FLUSHES} flushes: {followed:?}, {least:?} without rows, and {dropped:?} to drop the runtime");
    // With a pass for each flush, all at once, it took some three hundred times as long.
    assert!(followed < least * 50, "{followed:?}, and {least:?} without rows");
    // It doesn't wait for the passes, which took several times as long as all the rest.
    assert!(
        dropped < followed,
        "{dropped:?} to drop the runtime, after {followed:?}"
    );
    own.block_on(async {
        assert_eq!(read(&held, "t", &name(199_999)).await.unwrap(), "x");
        assert_eq!(read(&held, "t", "later").await, None);
        assert_eq!(read(&latest, "t", "later").await.unwrap(), (FLUSHES - 1).to_string());
    });
}

/// With a runtime for each job there may be none by then.
#[test]
fn rows_are_freed_also_if_the_runtime_is_shut_down() {
    let (_dir, _backend, database) = runtime().block_on(with_table());
    // The second time shows that the first one didn't leave it as if somebody were at it for good.
    for _ in 0..2 {
        let (held, before) = hold_many(&database);
        let other = runtime();
        let handle = other.handle().clone();
        drop(other);
        let entered = handle.enter();
        let start = Instant::now();
        drop(held);
        let dropped = start.elapsed();
        drop(entered);
        wait_until_freed(&database, before);
        let freed = start.elapsed();
        println!("{dropped:?} to drop the snapshot, and {freed:?} until the rows were gone");
        // Whoever drops it doesn't do it all.
        assert!(dropped < freed / 4, "{dropped:?} of {freed:?}");
    }
}

/// Of a runtime whose threads for what blocks are all taken, for as long as this takes.
#[test]
fn a_runtime_without_threads_left_does_not_keep_the_rows_in_memory() {
    let (_dir, _backend, database) = runtime().block_on(with_table());
    let starved = Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let (release, wait) = std::sync::mpsc::channel::<()>();
    starved.spawn_blocking(move || wait.recv());
    let (held, before) = hold_many(&database);
    let entered = starved.enter();
    drop(held);
    drop(entered);
    // Asked for from another one, which has threads.
    let (held, again) = hold_many(&database);
    let other = runtime();
    let entered = other.enter();
    drop(held);
    drop(entered);
    wait_until_freed(&database, before.max(again));
    drop(release);
}
