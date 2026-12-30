//! Calls that are polled where there is no runtime of tokio. They end with an error, and those of others go on.

use crate::bucket::Memory;
use crate::commit::{WAIT, one};
use crate::log::key;
use crate::open::create;
use crate::outcomes::{assert_not_stored, hold, unknown};
use crate::store::{Op, Store};
use anyhow::Result;
use futures::executor::block_on;
use s3db::db::{Database, Unknown, Version};
use s3db::{Backend, ErrorKind};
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

/// One that was sent may be stored, and one that waited for it isn't.
#[test]
fn a_commit_that_leaves_its_runtime_halfway_is_told_of_as_it_is() {
    type Call = std::pin::Pin<Box<dyn Future<Output = Result<Version>> + Send>>;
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
