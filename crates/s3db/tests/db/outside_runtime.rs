//! Calls that are polled where there is no runtime of tokio. They end with an error, and those of others go on.

use super::bucket::Memory;
use super::commit::{WAIT, one};
use super::log::key;
use super::open::{create, open};
use super::outcomes::{assert_not_stored, hold, unknown};
use super::store::{Dying, Op, Store, cipher, objects, redb};
use anyhow::Result;
use futures::executor::block_on;
use s3db::db::{Database, DatabaseId, Unknown, Version};
use s3db::{Backend, ErrorKind};
use std::pin::Pin;
use std::sync::{Arc, mpsc};
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};

fn runtime() -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

async fn through_store() -> (Arc<Store>, Database) {
    let store = Store::over(&(Arc::new(Memory::default()) as Arc<dyn Backend>));
    let database = create(Arc::clone(&store) as Arc<dyn Backend>).await.unwrap();
    database.create_table("t", WAIT).await.unwrap();
    (store, database)
}

/// What `work` returns in a thread without a runtime. It fails if the thread panics, or hangs with something locked.
fn outside<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    let (sender, ended) = mpsc::channel();
    std::thread::spawn(move || sender.send(work()));
    ended
        .recv_timeout(Duration::from_secs(20))
        .expect("it hangs or panicked")
}

#[test]
fn a_write_outside_of_a_runtime_fails_and_leaves_a_handle_that_works() {
    let runtime = runtime();
    let (_store, database) = runtime.block_on(through_store());
    let lsn = database.snapshot().lsn();
    let calls = database.clone();
    let (committed, created, flushed, settled) = outside(move || {
        (
            block_on(calls.commit(one("t", "k", "outside"), WAIT)),
            block_on(calls.create_table("u", WAIT)),
            block_on(calls.flush(WAIT)),
            block_on(calls.settle(&Unknown::new(lsn + 1, [1; 16], [1; 32]), WAIT)),
        )
    });
    assert_not_stored(committed, ErrorKind::InvalidInput);
    assert_eq!(ErrorKind::of(&created.unwrap_err()), ErrorKind::InvalidInput);
    assert_eq!(ErrorKind::of(&flushed.unwrap_err()), ErrorKind::InvalidInput);
    // Anything else would read as an answer.
    assert_eq!(unknown(&settled.unwrap_err()).lsn(), lsn + 1);

    runtime.block_on(async {
        let next = tokio::time::timeout(WAIT / 20, database.commit(one("t", "k", "inside"), WAIT)).await;
        assert_eq!(next.unwrap().unwrap().lsn(), lsn + 1);
        assert!(database.flush(WAIT).await.unwrap());
    });
}

type Call = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// All that a handle does besides writing, on a database with a row in an object, and what creates and destroys one.
fn calls(backend: &Arc<dyn Backend>, database: &Database, id: DatabaseId) -> Vec<(&'static str, Call)> {
    let call =
        |work: fn(Arc<dyn Backend>, Database, DatabaseId) -> Call| work(Arc::clone(backend), database.clone(), id);
    vec![
        (
            "open",
            call(|backend, _, _| Box::pin(async { open(backend).await.map(drop) })),
        ),
        (
            "create",
            call(|backend, _, _| Box::pin(async { create(backend).await.map(drop) })),
        ),
        (
            "id_at",
            call(|backend, _, _| {
                Box::pin(async move { Database::id_at(backend.as_ref(), &cipher(), "app/main").await.map(drop) })
            }),
        ),
        (
            "latest",
            call(|_, database, _| Box::pin(async move { database.latest().await.map(drop) })),
        ),
        (
            "get",
            call(|_, database, _| Box::pin(async move { database.snapshot().get("t", "flushed").await.map(drop) })),
        ),
        (
            "checkpoint",
            call(|_, database, _| Box::pin(async move { database.checkpoint().await.map(drop) })),
        ),
        (
            "trim",
            call(|_, database, _| Box::pin(async move { database.trim().await.map(drop) })),
        ),
        (
            "destroy",
            call(|backend, _, id| Box::pin(Database::destroy(backend, cipher(), "app/main", id))),
        ),
        (
            "destroy_leaving_nothing",
            call(|backend, _, id| Box::pin(Database::destroy_leaving_nothing(backend, cipher(), "app/main", id))),
        ),
    ]
}

/// A database with two checkpoints, with the row `flushed` where only the store has it and `held` in memory. The handle
/// hasn't read the object.
async fn with_rows(backend: &Arc<dyn Backend>) -> Database {
    let database = create(Arc::clone(backend)).await.unwrap();
    database.create_table("t", WAIT).await.unwrap();
    for key in ["flushed", "more"] {
        database.commit(one("t", key, "1"), WAIT).await.unwrap();
        assert!(database.flush(WAIT).await.unwrap());
        database.checkpoint().await.unwrap();
    }
    database.commit(one("t", "held", "1"), WAIT).await.unwrap();
    open(Arc::clone(backend)).await.unwrap()
}

/// With a driver that needs one, which tokio would panic for.
#[test]
fn any_call_outside_of_a_runtime_fails_and_changes_nothing() {
    let runtime = runtime();
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let database = runtime.block_on(with_rows(&backend));
    let before = runtime.block_on(objects(backend.as_ref()));
    let (calls, held) = (calls(&backend, &database, database.id()), database.snapshot());
    let (ended, held) = outside(move || {
        let ended: Vec<_> = calls.into_iter().map(|(what, call)| (what, block_on(call))).collect();
        // It has it in memory.
        (ended, block_on(held.get("t", "held")))
    });
    for (what, ended) in ended {
        let error = ended.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{what}: {error:#}");
    }
    assert_eq!(held.unwrap().unwrap().value, b"1");
    assert_eq!(runtime.block_on(objects(backend.as_ref())), before);
    runtime.block_on(async {
        assert!(database.trim().await.unwrap() > 0);
        database.commit(one("t", "k", "inside"), WAIT).await.unwrap();
    });
}

/// Nothing can be waited for there, neither the store nor the others, and tokio panics for whoever tries.
#[test]
fn any_call_in_a_runtime_without_timers_fails_and_changes_nothing() {
    let runtime = runtime();
    let backend = Arc::new(Memory::default()) as Arc<dyn Backend>;
    let database = runtime.block_on(with_rows(&backend));
    let before = runtime.block_on(objects(backend.as_ref()));
    let (calls, writes) = (calls(&backend, &database, database.id()), database.clone());
    let next = database.snapshot().lsn() + 1;
    let (ended, committed, settled, held) = outside(move || {
        let bare = Builder::new_current_thread().build().unwrap();
        let mut ended: Vec<_> = calls
            .into_iter()
            .map(|(what, call)| (what, bare.block_on(call)))
            .collect();
        ended.push(("create_table", bare.block_on(writes.create_table("u", WAIT))));
        ended.push(("flush", bare.block_on(writes.flush(WAIT)).map(drop)));
        (
            ended,
            bare.block_on(writes.commit(one("t", "k", "bare"), WAIT)),
            bare.block_on(writes.settle(&Unknown::new(next, [1; 16], [1; 32]), WAIT)),
            bare.block_on(writes.snapshot().get("t", "held")),
        )
    });
    for (what, ended) in ended {
        let error = ended.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{what}: {error:#}");
        assert!(format!("{error:#}").contains("enable_time"), "{what}: {error:#}");
    }
    assert_not_stored(committed, ErrorKind::InvalidInput);
    assert_eq!(unknown(&settled.unwrap_err()).lsn(), next);
    assert_eq!(held.unwrap().unwrap().value, b"1");
    assert_eq!(runtime.block_on(objects(backend.as_ref())), before);
    runtime.block_on(async {
        assert_eq!(database.commit(one("t", "k", "1"), WAIT).await.unwrap().lsn(), next);
    });
}

/// Its handle still takes calls, and a timer of it is a panic.
#[test]
fn any_call_in_a_runtime_that_was_shut_down_fails() {
    for is_down in [false, true] {
        let (runtime, other) = (runtime(), runtime());
        let backend = Arc::new(Memory::default()) as Arc<dyn Backend>;
        let store = Store::over(&backend);
        let through = Arc::clone(&store) as Arc<dyn Backend>;
        let database = other.block_on(with_rows(&through));
        let gone = runtime.handle().clone();
        runtime.shutdown_background();
        if is_down {
            // So that they would wait before they try again.
            store.go_down(Dying::Before);
        }
        for (what, call) in calls(&through, &database, database.id()) {
            let gone = gone.clone();
            let error = outside(move || gone.block_on(call)).unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{what}: {error:#}");
        }
        let (writes, gone) = (database.clone(), gone.clone());
        let (committed, flushed) = outside(move || {
            (
                gone.block_on(writes.commit(one("t", "k", "gone"), WAIT)),
                gone.block_on(writes.flush(WAIT)),
            )
        });
        assert_not_stored(committed, ErrorKind::Unavailable);
        assert_eq!(ErrorKind::of(&flushed.unwrap_err()), ErrorKind::Unavailable);
        store.come_back();
        other.block_on(async {
            database.commit(one("t", "k", "inside"), WAIT).await.unwrap();
            assert!(database.flush(WAIT).await.unwrap());
        });
    }
}

/// While they wait for the store, or before they ask it again.
#[test]
fn a_call_whose_runtime_is_shut_down_halfway_fails() {
    for number in 0..9 {
        let (runtime, other) = (runtime(), runtime());
        let backend = Arc::new(Memory::default()) as Arc<dyn Backend>;
        let store = Store::over(&backend);
        let through = Arc::clone(&store) as Arc<dyn Backend>;
        let database = other.block_on(with_rows(&through));
        store.go_down(Dying::Before);
        let (what, call) = calls(&through, &database, database.id()).remove(number);
        let handle = runtime.handle().clone();
        let before = store.requests();
        let ended = outside(move || {
            let call = std::thread::spawn(move || handle.block_on(call));
            while store.requests() == before {
                std::thread::yield_now();
            }
            runtime.shutdown_background();
            call.join()
        });
        let error = ended.unwrap_or_else(|_| panic!("{what} panicked")).unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{what}: {error:#}");
        assert!(format!("{error:#}").contains("shut down"), "{what}: {error:#}");
    }
}

/// The task that commits is of a runtime that goes on, and the one of the call isn't there any more.
#[test]
fn a_commit_whose_runtime_is_shut_down_halfway_is_told_of_as_it_is() {
    const MOMENT: Duration = Duration::from_millis(50);
    for is_sent in [false, true] {
        let (runtime, other) = (runtime(), runtime());
        let (store, database) = other.block_on(through_store());
        let lsn = database.snapshot().lsn() + 1;
        let commit = |value: &'static str| {
            let database = database.clone();
            async move { database.commit(one("t", value, value), WAIT).await }
        };
        let ((release, held), (release_next, held_next)) = (hold(), hold());
        store.next(Op::Put, &key(lsn), held);
        let first = other.spawn(commit("first"));
        while store.has_faults() {
            std::thread::yield_now();
        }
        store.next(Op::Put, &key(lsn + 1), held_next);
        let (handle, second) = (runtime.handle().clone(), commit("second"));
        let second = std::thread::spawn(move || handle.block_on(second));
        std::thread::sleep(MOMENT);
        // Or the task would go on in the runtime of the second one.
        let third = other.spawn(commit("third"));
        std::thread::sleep(MOMENT);
        let end_first = || {
            release.send(()).unwrap();
            while store.has_faults() {
                std::thread::yield_now();
            }
            std::thread::sleep(MOMENT);
        };
        let mut end_first = Some(end_first);
        if is_sent {
            end_first.take().unwrap()();
        }
        runtime.shutdown_background();
        let second = outside(move || second.join()).expect("it panicked");
        if let Some(end_first) = end_first {
            end_first();
        }
        release_next.send(()).unwrap();
        if is_sent {
            let unknown = unknown(&second.unwrap_err());
            assert_eq!(unknown.lsn(), lsn + 1);
            assert!(other.block_on(database.settle(&unknown, WAIT)).unwrap());
        } else {
            assert_not_stored(second, ErrorKind::Unavailable);
        }
        other.block_on(async {
            assert_eq!(first.await.unwrap().unwrap().lsn(), lsn);
            assert_eq!(third.await.unwrap().unwrap().lsn(), lsn + 1);
            let second = database.snapshot().get("t", "second").await.unwrap();
            assert_eq!(second.is_some(), is_sent);
        });
    }
}

/// One that was sent may be stored, and one that waited for it isn't.
#[test]
fn a_commit_that_leaves_its_runtime_halfway_is_told_of_as_it_is() {
    type Call = Pin<Box<dyn Future<Output = Result<Version>> + Send>>;
    let runtime = runtime();
    let (store, database) = runtime.block_on(through_store());
    let lsn = database.snapshot().lsn() + 1;
    let (release, held) = hold();
    store.next(Op::Put, &key(lsn), held);
    let commit = |value: &'static str| -> Call {
        let database = database.clone();
        Box::pin(async move { database.commit(one("t", value, value), WAIT).await })
    };
    let (mut sent, mut queued) = (commit("sent"), commit("queued"));
    runtime.block_on(async {
        assert!(futures::poll!(sent.as_mut()).is_pending());
        while store.has_faults() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(futures::poll!(queued.as_mut()).is_pending());
    });
    let (sent, queued) = outside(move || (block_on(sent), block_on(queued)));
    let sent = unknown(&sent.unwrap_err());
    assert_eq!(sent.lsn(), lsn);
    assert_not_stored(queued, ErrorKind::InvalidInput);

    release.send(()).unwrap();
    runtime.block_on(async {
        assert!(database.settle(&sent, WAIT).await.unwrap());
        let next = database.commit(one("t", "next", "1"), WAIT).await.unwrap();
        assert_eq!(next.lsn(), lsn + 1);
        let latest = database.latest().await.unwrap();
        assert!(latest.get("t", "sent").await.unwrap().is_some());
        assert!(latest.get("t", "queued").await.unwrap().is_none());
    });
}
