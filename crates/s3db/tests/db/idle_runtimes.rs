//! Handles that are used from several runtimes, one of which stops being driven with work halfway. A runtime
//! like that is alive, so nothing in it ends or fails: it just doesn't go on.

use crate::bucket::Memory;
use crate::commit::{WAIT, one, read};
use crate::flush::{insert, replace};
use crate::large::large;
use crate::log::{key, records};
use crate::open::{create, open, open_with};
use crate::outcomes::{hold, unknown};
use crate::store::{Fault, Op, Store};
use anyhow::Result;
use s3db::db::{Database, Options, Version};
use s3db::{Backend, Cas, DeleteOutcome, ErrorKind, ListPage};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::Semaphore;

/// Far more than it takes to go on without a runtime, and far less than a request is waited for.
const SOON: Duration = Duration::from_secs(20);

type Call<T> = Pin<Box<dyn Future<Output = Result<T>>>>;

pub fn runtime() -> Runtime {
    Builder::new_current_thread().enable_all().build().unwrap()
}

/// A store that takes a few turns to answer, so that a runtime can be left at any point of a request, and that
/// takes only so many at once.
#[derive(Debug)]
struct Turns {
    inner: Arc<dyn Backend>,
    permits: Semaphore,
    /// Requests that write to the log and that somebody still waits for.
    writing: AtomicUsize,
    /// The parts of objects that were asked for.
    parts: Mutex<Vec<(String, u64)>>,
    /// How long each request takes, once it is set.
    delay: OnceLock<Duration>,
}

struct Writing<'a>(&'a AtomicUsize);

impl<'a> Writing<'a> {
    fn new(count: &'a AtomicUsize) -> Self {
        assert_eq!(count.fetch_add(1, Ordering::SeqCst), 0, "two records are sent at once");
        Writing(count)
    }
}

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Turns {
    fn over(inner: &Arc<dyn Backend>) -> Arc<dyn Backend> {
        Arc::new(Turns {
            inner: Arc::clone(inner),
            // As many as the uploads of a runtime that stops can take. One more is for the reads of callers that
            // stopped halfway themselves, which nobody can take from them.
            permits: Semaphore::new(3),
            writing: AtomicUsize::new(0),
            parts: Mutex::default(),
            delay: OnceLock::new(),
        })
    }

    async fn run<T>(&self, request: impl Future<Output = T>) -> T {
        let _permit = self.permits.acquire().await.unwrap();
        tokio::task::yield_now().await;
        if let Some(delay) = self.delay.get() {
            tokio::time::sleep(*delay).await;
        }
        let answer = request.await;
        tokio::task::yield_now().await;
        answer
    }
}

#[async_trait::async_trait]
impl Backend for Turns {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.run(self.inner.get(key)).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let _writing = key.contains("/log/").then(|| Writing::new(&self.writing));
        self.run(self.inner.put_cas(key, body, expected_etag)).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.run(self.inner.delete(key)).await
    }

    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        self.run(self.inner.delete_cas(key, etag)).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.run(self.inner.delete_many(keys)).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.run(self.inner.list_prefix(prefix)).await
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        self.run(self.inner.list_page(prefix, after, limit)).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.parts.lock().unwrap().push((key.to_string(), offset));
        self.run(self.inner.get_range(key, offset, len)).await
    }
}

/// A database with the table `t`, and the row `old` where only the store has it. The handle hasn't read
/// anything of it yet.
async fn with_old_row() -> (Arc<dyn Backend>, Version) {
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    let database = create(Arc::clone(&backend)).await.unwrap();
    database.create_table("t", WAIT).await.unwrap();
    let old = database.commit(one("t", "old", "0"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    (backend, old)
}

async fn at_once(backend: Arc<dyn Backend>) -> Database {
    let options = Options::default().with_batch_wait(Duration::ZERO);
    open_with(backend, options).await.unwrap()
}

fn call<T, F>(database: &Database, work: impl FnOnce(Database) -> F) -> Call<T>
where
    F: Future<Output = Result<T>> + 'static,
{
    Box::pin(work(database.clone()))
}

/// Polls all of `calls` once, and then lets the tasks of the runtime have so many turns.
async fn begin<T>(calls: &mut [Call<T>], turns: usize) {
    for call in calls {
        assert!(futures::poll!(call.as_mut()).is_pending());
    }
    for _ in 0..turns {
        tokio::task::yield_now().await;
    }
}

/// What becomes of the callers of the runtime that stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Callers {
    /// They wait for as long as it takes, and get to poll again in another runtime.
    Move,
    /// The same, in their own runtime, once the others have ended.
    Stay,
    Leave,
    /// Like [`Self::Move`], and their runtime is shut down.
    Escape,
}

fn stop(runtime: Runtime, callers: Callers) -> Option<Runtime> {
    // Otherwise it is dropped here.
    (callers != Callers::Escape).then_some(runtime)
}

/// Commits of every kind in a runtime that stops after so many turns, and then all that a handle does in
/// another one. With a rival, the first position that the handle knows of is taken.
fn stop_after(turns: usize, callers: Callers, has_rival: bool) {
    let at = format!("{callers:?} after {turns} turns, with a rival: {has_rival}");
    let (stopped, other) = (runtime(), runtime());
    let (backend, database, old) = other.block_on(async {
        let (backend, old) = with_old_row().await;
        let database = at_once(Turns::over(&backend)).await;
        if has_rival {
            let rival = open(Arc::clone(&backend)).await.unwrap();
            rival.commit(one("t", "rival", "0"), WAIT).await.unwrap();
        }
        (backend, database, old)
    });
    let batches = vec![
        one("t", "first", "1"),
        large("large", "2"),
        // The store has to be asked.
        replace("old", "3", old),
        large("larger", "4"),
        large("largest", "5"),
        insert("last", "6"),
    ];
    let rows = [
        ("first", "1"),
        ("large", "2"),
        ("old", "3"),
        ("larger", "4"),
        ("largest", "5"),
        ("last", "6"),
    ];
    let calls = batches
        .into_iter()
        .map(|batch| call(&database, |database| async move { database.commit(batch, WAIT).await }));
    let mut calls: Vec<_> = calls.collect();
    stopped.block_on(begin(&mut calls, turns));
    if callers == Callers::Leave {
        calls.clear();
    }
    let stopped = stop(stopped, callers);

    other.block_on(async {
        let mut batch = one("t", "after", "7");
        batch.require_absent("t", "after");
        let (after, table) = tokio::join!(database.commit(batch, SOON), database.create_table("more", SOON));
        let after = after.unwrap_or_else(|error| panic!("{at}: {error:#}"));
        table.unwrap_or_else(|error| panic!("{at}: {error:#}"));
        assert!(database.flush(SOON).await.unwrap(), "{at}");
        let latest = database.latest().await.unwrap();
        assert_eq!(latest.get("t", "after").await.unwrap().unwrap().version, after, "{at}");
    });
    let driving = stopped.as_ref().filter(|_| callers == Callers::Stay).unwrap_or(&other);
    driving.block_on(async {
        let mut before = None;
        let latest = database.latest().await.unwrap();
        for (call, (row, value)) in calls.into_iter().zip(rows) {
            let version = call.await.unwrap_or_else(|error| panic!("{row}, {at}: {error:#}"));
            assert!(before < Some(version), "{row}, {at}");
            before = Some(version);
            let stored = latest.get("t", row).await.unwrap().unwrap();
            assert_eq!(
                (stored.version, stored.value.as_slice()),
                (version, value.as_bytes()),
                "{row}, {at}"
            );
        }
        assert!(before < Some(latest.get("t", "after").await.unwrap().unwrap().version));
        database.commit(one("t", "end", "8"), SOON).await.unwrap();
        let reopened = open(backend).await.unwrap().snapshot();
        assert_eq!(read(&reopened, "t", "end").await.unwrap(), "8", "{at}");
    });
}

#[test]
fn a_runtime_that_stops_at_any_point_of_a_commit_does_not_stop_the_others() {
    for callers in [Callers::Move, Callers::Stay, Callers::Leave, Callers::Escape] {
        for has_rival in [false, true] {
            // More than it takes to end all of them.
            std::thread::scope(|scope| {
                for turns in 0..32 {
                    scope.spawn(move || stop_after(turns, callers, has_rival));
                }
            });
        }
    }
}

/// With threads of its own, it goes on running for a while after some of its tasks are gone.
#[test]
fn a_runtime_that_is_shut_down_while_it_runs_fails_no_call_of_others() {
    let other = runtime();
    for round in 0..150 {
        let committing = Builder::new_multi_thread()
            .worker_threads(3)
            .enable_all()
            .build()
            .unwrap();
        other.block_on(async {
            let database = at_once(Turns::over(&with_old_row().await.0)).await;
            let own = database.clone();
            let own = committing.spawn(async move { own.commit(large("own", "0"), WAIT).await });
            let batches = [large("a", "1"), insert("b", "2"), large("c", "3"), large("d", "4")];
            let calls = batches.map(|batch| database.commit(batch, SOON));
            let shut_down = async {
                let time = std::time::Instant::now();
                while time.elapsed() < Duration::from_micros(round * 20) {
                    tokio::task::yield_now().await;
                }
                committing.shutdown_background();
            };
            let (versions, ()) = tokio::join!(futures::future::join_all(calls), shut_down);
            let mut before = None;
            for (version, key) in versions.into_iter().zip(["a", "b", "c", "d"]) {
                let version = version.unwrap_or_else(|error| panic!("{key} in round {round}: {error:#}"));
                assert!(before < Some(version), "{key} in round {round}");
                before = Some(version);
            }
            // Its caller was dropped with the runtime, unless it was polled before that.
            if let Ok(Err(error)) = own.await {
                let kind = ErrorKind::of(&error);
                assert!(
                    [ErrorKind::Unavailable, ErrorKind::Unconfirmed].contains(&kind),
                    "{error:#}"
                );
            }
        });
    }
}

/// With the request on its way when the runtime stops: before the store has it, or with its reply still to come.
#[test]
fn a_record_that_was_on_its_way_is_told_of_as_it_is() {
    for is_stored in [false, true] {
        for is_beaten in [false, true] {
            let (stopped, other) = (runtime(), runtime());
            let (backend, store, database, rival) = other.block_on(async {
                let (backend, _) = with_old_row().await;
                let store = Store::over(&backend);
                let rival = open(Arc::clone(&backend)).await.unwrap();
                let database = at_once(Arc::clone(&store) as Arc<dyn Backend>).await;
                (backend, store, database, rival)
            });
            let next = database.snapshot().lsn() + 1;
            store.next(
                Op::Put,
                &key(next),
                match is_stored {
                    true => Fault::ReplyAfter(Box::pin(std::future::pending())),
                    false => Fault::After(Box::pin(std::future::pending())),
                },
            );
            let mut sent = [call(&database, |database| async move {
                database.commit(one("t", "sent", "1"), WAIT).await
            })];
            stopped.block_on(async {
                begin(&mut sent, 0).await;
                while store.has_faults() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                // The store does its part in a thread of its own.
                tokio::time::sleep(Duration::from_millis(50)).await;
            });
            other.block_on(async {
                if is_beaten {
                    rival.commit(one("t", "rival", "2"), SOON).await.unwrap();
                }
                let after = database.commit(one("t", "after", "3"), SOON).await.unwrap();
                let [sent] = sent;
                let sent = sent.await.unwrap();
                assert_eq!(sent.lsn(), next + u64::from(is_beaten && !is_stored));
                assert!(sent < after);
                assert!(database.flush(SOON).await.unwrap());
                let latest = open(Arc::clone(&backend)).await.unwrap().snapshot();
                assert_eq!(latest.get("t", "sent").await.unwrap().unwrap().version, sent);
                assert_eq!(latest.get("t", "after").await.unwrap().unwrap().version, after);
                let txns = records(backend.as_ref())
                    .await
                    .into_iter()
                    .flat_map(|record| record.txns);
                assert_eq!(txns.count(), 3 + usize::from(is_beaten), "none is there twice");
            });
        }
    }
}

/// Neither do calls that can't wait for long: what one of them finds out is of use to the next.
#[test]
fn calls_with_short_timeouts_get_past_a_runtime_that_stopped() {
    const SHORT: Duration = Duration::from_millis(40);
    let (stopped, other) = (runtime(), runtime());
    let (store, database) = other.block_on(async {
        let store = Store::over(&with_old_row().await.0);
        let database = at_once(Arc::clone(&store) as Arc<dyn Backend>).await;
        (store, database)
    });
    let (_never, held) = hold();
    store.next(Op::Put, &key(database.snapshot().lsn() + 1), held);
    let mut calls = [call(&database, |database| async move {
        database.commit(one("t", "k", "stopped"), WAIT).await
    })];
    stopped.block_on(async {
        begin(&mut calls, 0).await;
        while store.has_faults() {
            tokio::task::yield_now().await;
        }
    });
    other.block_on(async {
        let start = std::time::Instant::now();
        while let Err(error) = database.commit(one("t", "k", "other"), SHORT).await {
            if ErrorKind::of(&error) == ErrorKind::Unconfirmed {
                let unknown = unknown(&error);
                database.settle(&unknown, SOON).await.unwrap();
            }
            assert!(start.elapsed() < SOON, "{error:#}");
        }
    });
}

/// What was in doubt when the runtime stopped can be settled, also by the handle that sent it.
#[test]
fn an_unknown_commit_of_a_runtime_that_stopped_is_settled() {
    for _ in 0..3 {
        let (stopped, other) = (runtime(), runtime());
        let (backend, store, database) = other.block_on(async {
            let (backend, _) = with_old_row().await;
            let store = Store::over(&backend);
            let database = at_once(Arc::clone(&store) as Arc<dyn Backend>).await;
            (backend, store, database)
        });
        let lsn = database.snapshot().lsn() + 1;
        let (_never, held) = hold();
        store.next(Op::Put, &key(lsn), held);
        // Long enough to get as far as the request also on a loaded machine.
        let mut calls = [call(&database, |database| async move {
            database.commit(one("t", "k", "first"), Duration::from_secs(1)).await
        })];
        let error = stopped.block_on(async {
            begin(&mut calls, 0).await;
            let [call] = calls;
            call.await.unwrap_err()
        });
        let unknown = unknown(&error);
        assert_eq!(unknown.lsn(), lsn);
        other.block_on(async {
            let is_stored = database.settle(&unknown, SOON).await.unwrap();
            let latest = open(backend).await.unwrap().snapshot();
            assert_eq!(latest.get("t", "k").await.unwrap().is_some(), is_stored);
        });
    }
}

/// Reading a footer is shared by all who need it, and one of them may be a read that nobody goes on with.
#[test]
fn a_read_that_stopped_halfway_does_not_stop_commits_nor_flushes() {
    let (stopped, other) = (runtime(), runtime());
    for turns in 0..8 {
        let (database, old) = other.block_on(async {
            let (backend, old) = with_old_row().await;
            (at_once(Turns::over(&backend)).await, old)
        });
        let mut reads: Vec<_> = (0..2)
            .map(|_| {
                call(&database, |database| async move {
                    database.snapshot().get("t", "old").await
                })
            })
            .collect();
        stopped.block_on(begin(&mut reads, 0));
        stopped.block_on(async {
            for _ in 0..turns {
                for read in &mut reads {
                    if futures::poll!(read.as_mut()).is_ready() {
                        *read = Box::pin(std::future::pending());
                    }
                }
            }
        });
        other.block_on(async {
            let version = database.commit(replace("old", "1", old), SOON).await.unwrap();
            assert_eq!(
                database.snapshot().get("t", "old").await.unwrap().unwrap().version,
                version
            );
            assert!(database.flush(SOON).await.unwrap());
        });
    }
}

/// Of all that wait for it only one goes on instead.
#[test]
fn a_read_that_stopped_halfway_is_replaced_by_one_of_those_that_wait() {
    let (stopped, other) = (runtime(), runtime());
    let turns = other.block_on(async { Turns::over(&with_old_row().await.0) });
    let database = other.block_on(at_once(Arc::clone(&turns)));
    let read = |database: Database| async move { database.snapshot().get("t", "old").await };
    let mut reads = [call(&database, read)];
    stopped.block_on(begin(&mut reads, 0));
    let turns = turns.as_any().downcast_ref::<Turns>().unwrap();
    let footer = turns.parts.lock().unwrap().last().unwrap().clone();
    other.block_on(async {
        let reads = (0..20).map(|_| call(&database, read));
        for row in futures::future::join_all(reads).await {
            assert_eq!(row.unwrap().unwrap().value, b"0");
        }
    });
    let parts = turns.parts.lock().unwrap();
    let count = parts.iter().filter(|part| **part == footer).count();
    // The second one may be slow too, with the machine busy.
    assert!((2..6).contains(&count), "read {count} times");
}

/// Neither when it is dropped later on, inside another runtime or not, nor when the handle is.
#[test]
fn a_runtime_that_stopped_and_its_handle_can_be_dropped_in_any_order() {
    for is_dropped_first in [true, false] {
        let (stopped, other) = (runtime(), runtime());
        let (backend, store, database) = other.block_on(async {
            let (backend, _) = with_old_row().await;
            let store = Store::over(&backend);
            let database = at_once(Arc::clone(&store) as Arc<dyn Backend>).await;
            (backend, store, database)
        });
        let (_never, held) = hold();
        store.next(Op::Put, &key(database.snapshot().lsn() + 1), held);
        let mut calls = [call(&database, |database| async move {
            database.commit(one("t", "k", "first"), WAIT).await
        })];
        stopped.block_on(async {
            begin(&mut calls, 0).await;
            while store.has_faults() {
                tokio::task::yield_now().await;
            }
        });
        other.block_on(async {
            database.commit(one("t", "k", "second"), SOON).await.unwrap();
            if is_dropped_first {
                stopped.shutdown_background();
                database.commit(one("t", "k", "third"), SOON).await.unwrap();
                drop(database);
            } else {
                drop(database);
                stopped.shutdown_background();
            }
            let [first] = calls;
            first.await.unwrap();
            let last = read(&open(backend).await.unwrap().snapshot(), "t", "k").await.unwrap();
            assert_eq!(last, if is_dropped_first { "third" } else { "second" });
        });
    }
}

/// Several threads add to the same counter, each with a runtime that it leaves now and then with calls halfway.
#[test]
fn runtimes_that_stop_all_the_time_lose_nothing() {
    const THREADS: usize = 4;
    const ROUNDS: usize = 12;
    let other = runtime();
    let (backend, database) = other.block_on(async {
        let (backend, _) = with_old_row().await;
        (Arc::clone(&backend), at_once(Turns::over(&backend)).await)
    });
    let versions: Vec<_> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..THREADS)
            .map(|thread| {
                let database = &database;
                scope.spawn(move || {
                    let mut own = runtime();
                    let mut versions = Vec::new();
                    for round in 0..ROUNDS {
                        let calls = ["a", "b"].map(|name| {
                            let key = format!("{thread}-{round}-{name}");
                            call(database, |database| async move {
                                let batch = match name {
                                    "a" => insert(&key, "x"),
                                    _ => large(&key, "x"),
                                };
                                Ok((key, database.commit(batch, WAIT).await?))
                            })
                        });
                        let mut calls = Vec::from(calls);
                        own.block_on(begin(&mut calls, (thread * 7 + round * 5) % 23));
                        if round % 3 == thread % 3 {
                            std::thread::sleep(Duration::from_millis(400));
                        } else if round % 3 == (thread + 1) % 3 {
                            // The one before is shut down, and its callers go on in another.
                            own = runtime();
                        }
                        for call in calls {
                            versions.push(own.block_on(call).unwrap());
                        }
                    }
                    versions
                })
            })
            .collect();
        threads.into_iter().map(|thread| thread.join().unwrap()).collect()
    });
    let versions = versions.concat();
    other.block_on(async {
        assert_eq!(versions.len(), THREADS * ROUNDS * 2);
        let latest = open(Arc::clone(&backend)).await.unwrap().snapshot();
        for (key, version) in versions {
            assert_eq!(latest.get("t", &key).await.unwrap().unwrap().version, version, "{key}");
        }
        let txns = records(backend.as_ref())
            .await
            .into_iter()
            .flat_map(|record| record.txns);
        assert_eq!(txns.count(), 1 + THREADS * ROUNDS * 2, "none is there twice");
    });
}

/// One that nobody drives once its call returns, as with a `block_on` for each, leaves the others their turn at once:
/// they don't have to find out each time.
#[test]
fn a_runtime_whose_calls_have_ended_does_not_keep_others_waiting() {
    const ROUNDS: usize = 16;
    let (own, other) = (runtime(), runtime());
    let database = other.block_on(async { at_once(Turns::over(&with_old_row().await.0)).await });
    let commit = |batch| call(&database, |database| async move { database.commit(batch, SOON).await });
    for kind in ["small", "large", "broken"] {
        let mut waited = Duration::ZERO;
        for round in 0..ROUNDS {
            let key = format!("{kind}-{round}");
            let mut first = [commit(match kind {
                "small" => insert(&key, "1"),
                "large" => large(&key, "1"),
                // It is there already.
                _ => insert("old", "1"),
            })];
            let mut second = [commit(insert(&format!("{key}-second"), "2"))];
            own.block_on(begin(&mut first, round % 8));
            other.block_on(begin(&mut second, 0));
            let ([first], [second]) = (first, second);
            let first = own.block_on(first);
            assert_eq!(first.is_err(), kind == "broken");
            let start = std::time::Instant::now();
            let second = other.block_on(second).unwrap();
            waited += start.elapsed();
            assert!(first.is_err() || first.unwrap() < second);
        }
        // Finding out once takes half of this.
        assert!(waited < Duration::from_secs(1), "{kind}: {waited:?}");
    }
}

/// Each is late for longer than it takes to go on without it, and has no time to do anything with what it takes from
/// the other before that one is back.
#[test]
fn runtimes_that_are_late_by_turns_get_somewhere() {
    const TURN: Duration = Duration::from_millis(600);
    let runtimes = [runtime(), runtime()];
    let backend = runtimes[0].block_on(async { Turns::over(&with_old_row().await.0) });
    let database = runtimes[0].block_on(at_once(Arc::clone(&backend)));
    let turns = backend.as_any().downcast_ref::<Turns>().unwrap();
    turns.delay.set(Duration::from_millis(700)).unwrap();
    let mut calls = ["a", "b"].map(|key| {
        let work = |database: Database| async move { database.commit(insert(key, "x"), WAIT).await };
        Some(call(&database, work))
    });
    for turn in 0..24 {
        let own = &mut calls[turn % 2];
        runtimes[turn % 2].block_on(async {
            let ended = match own {
                Some(call) => tokio::time::timeout(TURN, call).await.ok(),
                None => {
                    tokio::time::sleep(TURN).await;
                    None
                }
            };
            if let Some(ended) = ended {
                ended.unwrap();
                *own = None;
            }
        });
        if calls.iter().all(Option::is_none) {
            return;
        }
    }
    panic!("they take it from each other for good");
}

/// A call that began in a runtime that isn't there any more, or that nobody drives, goes on in another one: it
/// waits for no longer than it was told to, and sees to it that somebody commits.
#[test]
fn a_call_that_moves_to_another_runtime_keeps_its_timeout() {
    const SHORT: Duration = Duration::from_millis(600);
    for (timeout, is_shut_down) in [(SHORT, false), (SHORT, true), (SOON, false)] {
        let (committing, first, second) = (runtime(), runtime(), runtime());
        let (store, database) = second.block_on(async {
            let store = Store::over(&with_old_row().await.0);
            let database = at_once(Arc::clone(&store) as Arc<dyn Backend>).await;
            (store, database)
        });
        let lsn = database.snapshot().lsn() + 1;
        // The second one is for whoever goes on with it.
        let (_never, held) = hold();
        store.next(Op::Put, &key(lsn), held);
        let (_never_either, held) = hold();
        if timeout == SHORT {
            store.next(Op::Get, &key(lsn), held);
        }
        let commit = |value: &'static str, timeout| {
            call(&database, move |database| async move {
                database.commit(one("t", value, value), timeout).await
            })
        };
        let mut sent = [commit("sent", WAIT)];
        committing.block_on(begin(&mut sent, 3));
        let mut moved = [commit("moved", timeout)];
        first.block_on(begin(&mut moved, 3));
        if is_shut_down {
            drop(first);
        }
        let [moved] = moved;
        let start = std::time::Instant::now();
        let ended = second.block_on(moved);
        assert!(start.elapsed() < SOON / 2);
        if timeout == SHORT {
            assert_eq!(ErrorKind::of(&ended.unwrap_err()), ErrorKind::Unavailable);
        } else {
            let [sent] = sent;
            assert!(second.block_on(sent).unwrap() < ended.unwrap());
        }
    }
}
