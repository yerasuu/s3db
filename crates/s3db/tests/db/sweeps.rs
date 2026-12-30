//! Freeing the rows that nobody needs in memory any more, which nobody waits for.

use crate::commit::{WAIT, one, with_table};
use crate::many_rows::fill;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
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
    for (rows, threads) in [(10, 0), (1000, 0), (3000, 1)] {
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
        assert_eq!(started.load(Ordering::Relaxed), threads, "{rows} rows");
    }
}
