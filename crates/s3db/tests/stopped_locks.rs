//! Calls left halfway in a runtime that nobody drives any more, by those who keep something locked: the engines on local
//! disk and the LSM tables. Whatever such a call had must not keep others out for good, nor may it undo what they did
//! if somebody goes on with it later.

#![allow(deprecated)]

use anyhow::{Context, Result};
use s3db::{
    Acknowledge, Backend, CacheBacking, CacheConfig, CachedBackend, Cas, Cipher, CipherAlgorithm, DeleteOutcome,
    ErrorKind, LocalBackend, LocalEngine, LocalParams, SpooledBackend, Table, TableConfig, WriterAccess, WriterLease,
};
use std::collections::HashMap;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::Semaphore;

/// `crate::not_over_ballots!(why, test)`: a test that `s3_semantics`, which mounts this file over ballots, ignores. By
/// the path it is the one of that binary there, and this one where this file is the binary.
#[allow(unused_macros)]
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}
#[allow(unused_imports)]
pub(crate) use not_over_ballots;

/// For calls that would otherwise hang.
const PATIENCE: Duration = Duration::from_secs(20);
const MAX_STEPS: usize = 200;

type Call<T> = Pin<Box<dyn Future<Output = T>>>;

fn single() -> Runtime {
    Builder::new_current_thread().enable_all().build().unwrap()
}

/// Goes on with `call` in `runtime` as many times as `steps` says, each once it is woken or after a moment, as it may
/// wait for something that doesn't come. What it returned, if it ended.
fn begin<T>(runtime: &Runtime, call: &mut Call<T>, steps: usize) -> Option<T> {
    (0..steps).find_map(|_| one_step(runtime, call, Duration::from_millis(3)))
}

/// Polls `call` once, and then drives `runtime` without it until it is woken, `limit` at most. What wakes it may be a
/// task of that runtime, such as the connection to a server that it asked something: on a thread that only slept, that
/// one would never get to send the request.
fn one_step<T>(runtime: &Runtime, call: &mut Call<T>, limit: Duration) -> Option<T> {
    runtime.block_on(async {
        let mut is_polled = false;
        let step = std::future::poll_fn(|context| {
            if std::mem::replace(&mut is_polled, true) {
                return Poll::Ready(None);
            }
            call.as_mut().poll(context).map(Some)
        });
        tokio::time::timeout(limit, step).await.ok().flatten()
    })
}

#[track_caller]
fn ends<T>(runtime: &Runtime, what: &str, call: impl Future<Output = T>) -> T {
    let ended = runtime.block_on(async { tokio::time::timeout(PATIENCE, call).await });
    ended.unwrap_or_else(|_| panic!("{what} waits for a call that nobody goes on with"))
}

fn local(dir: &Path, engine: LocalEngine) -> Arc<LocalBackend> {
    let root = dir.join("bucket").to_string_lossy().into_owned();
    Arc::new(LocalBackend::new(&LocalParams::new(root, engine)))
}

/// Leaves the call that `begins` makes, given a key and its etag, at every step it has. Then a client of the same
/// backend and one of another use that key and create others.
fn is_left_at_every_step(engine: LocalEngine, begins: impl Fn(Arc<LocalBackend>, String) -> Call<Result<bool>>) {
    for step in 1..MAX_STEPS {
        let dir = tempfile::tempdir().unwrap();
        let (stopped, driven) = (single(), single());
        let db = local(dir.path(), engine);
        let etag = ends(&driven, "the first write", async {
            assert_eq!(db.put_cas("n/k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
            db.get("n/k").await.unwrap().1.unwrap()
        });
        let mut left = begins(db.clone(), etag.clone());
        // Nothing that it waits for fails to come, so a busy machine only makes the steps longer, not more.
        if (0..step).any(|_| one_step(&stopped, &mut left, PATIENCE).is_some()) {
            return;
        }
        let what = format!("{engine:?}, left after {step} steps:");
        // A `redb` file takes one handle at a time in a process.
        let clients = match engine {
            LocalEngine::Files => vec![db.clone(), local(dir.path(), engine)],
            _ => vec![db.clone()],
        };
        for (number, client) in clients.iter().enumerate() {
            ends(&driven, &format!("{what} a read"), client.get("n/k")).unwrap();
            let other = format!("m{number}/k");
            let created = ends(
                &driven,
                &format!("{what} a creation"),
                client.put_cas(&other, vec![1], None),
            );
            assert_eq!(created.unwrap(), Cas::Ok);
            let deleted = ends(&driven, &format!("{what} a delete"), client.delete(&other));
            deleted.unwrap().ensure_complete().unwrap();
        }
        let written = ends(&driven, &format!("{what} a write"), async {
            db.put_cas("n/k", b"v2".to_vec(), Some(&etag)).await.unwrap()
        });
        // Somebody goes on with it after all.
        let was_applied = ends(&stopped, &format!("{what} what is left"), left).unwrap();
        assert_ne!(was_applied, written == Cas::Ok, "{what} both changed the same version");
        let (body, _) = ends(&driven, "the last read", db.get("n/k")).unwrap();
        assert_eq!(body == b"v2", written == Cas::Ok, "{what} {body:?}");
    }
    panic!("the call never ended");
}

fn a_write_of_the_same_version(engine: LocalEngine) {
    is_left_at_every_step(engine, |db, etag| {
        Box::pin(async move { Ok(db.put_cas("n/k", b"left".to_vec(), Some(&etag)).await? == Cas::Ok) })
    });
}

#[test]
fn a_write_left_halfway_in_the_files_engine_keeps_nobody_out() {
    a_write_of_the_same_version(LocalEngine::Files);
}

#[test]
fn a_write_left_halfway_in_the_redb_engine_keeps_nobody_out() {
    a_write_of_the_same_version(LocalEngine::Redb);
}

#[test]
fn a_delete_left_halfway_in_the_files_engine_keeps_nobody_out() {
    is_left_at_every_step(LocalEngine::Files, |db, etag| {
        Box::pin(async move { Ok(db.delete_cas("n/k", &etag).await? == Cas::Ok) })
    });
}

/// Of the lock of the whole bucket too, which a creation takes for its directory.
#[test]
fn a_creation_left_halfway_in_the_files_engine_keeps_nobody_out() {
    is_left_at_every_step(LocalEngine::Files, |db, _| {
        Box::pin(async move {
            assert_eq!(db.put_cas("new/dir/k", b"v".to_vec(), None).await?, Cas::Ok);
            Ok(false)
        })
    });
}

#[test]
fn a_read_left_halfway_in_the_files_engine_keeps_nobody_out() {
    is_left_at_every_step(LocalEngine::Files, |db, _| {
        Box::pin(async move { db.get("n/k").await.map(|_| false) })
    });
}

/// Nobody has written with that backend before, which over ballots is when it tries the store out, one call for all.
#[test]
fn a_first_write_left_halfway_keeps_nobody_out() {
    for step in (1..).step_by(9) {
        let dir = tempfile::tempdir().unwrap();
        let (stopped, driven) = (single(), single());
        let db = local(dir.path(), LocalEngine::Redb);
        let own = db.clone();
        let mut left: Call<_> = Box::pin(async move { own.put_cas("left", vec![1], None).await });
        let ended = (0..step).find_map(|_| one_step(&stopped, &mut left, PATIENCE));
        let what = format!("left after {step} steps:");
        let written = ends(&driven, &format!("{what} a write"), db.put_cas("k", vec![2], None));
        assert_eq!(written.unwrap(), Cas::Ok, "{what}");
        let has_ended = ended.is_some();
        let late = ended.unwrap_or_else(|| ends(&stopped, &format!("{what} what is left"), left));
        assert_eq!(late.unwrap(), Cas::Ok, "{what}");
        for (key, value) in [("left", 1), ("k", 2)] {
            assert_eq!(ends(&driven, "a read", db.get(key)).unwrap().0, [value], "{what} {key}");
        }
        if has_ended {
            return;
        }
    }
}

crate::not_over_ballots! {
    "it takes a lock file of the files engine",
/// They are first in line, so the lock goes to one of them once it is free.
#[test]
fn calls_left_waiting_for_a_key_of_the_files_engine_are_passed_by() {
    let dir = tempfile::tempdir().unwrap();
    let (stopped, driven) = (single(), single());
    let db = local(dir.path(), LocalEngine::Files);
    assert_eq!(
        ends(&driven, "a write", db.put_cas("k", vec![1], None)).unwrap(),
        Cas::Ok
    );
    let lock_path = dir.path().join("bucket/k.s3dblock");
    let theirs = std::fs::File::options().write(true).open(lock_path).unwrap();
    theirs.lock().unwrap();
    let mut waiting: Vec<Call<Result<DeleteOutcome>>> = Vec::new();
    for _ in 0..5 {
        let db = db.clone();
        let mut call: Call<_> = Box::pin(async move { db.delete("k").await });
        assert!(begin(&stopped, &mut call, 20).is_none());
        waiting.push(call);
    }
    drop(theirs);
    assert_eq!(ends(&driven, "a read", db.get("k")).unwrap().0, [1]);
    for call in waiting {
        ends(&stopped, "one of them", call).unwrap().ensure_complete().unwrap();
    }
    assert_eq!(ends(&driven, "a read", db.get("k")).unwrap().1, None);
}
}

/// Opening the file is the first thing that anybody does with it.
#[test]
fn a_redb_file_that_was_being_opened_opens_for_others() {
    let (stopped, driven) = (single(), single());
    let dir = tempfile::tempdir().unwrap();
    let db = local(dir.path(), LocalEngine::Redb);
    let own = db.clone();
    let mut left: Call<_> = Box::pin(async move { own.get("k").await });
    assert!(begin(&stopped, &mut left, 1).is_none());
    assert_eq!(
        ends(&driven, "a write", db.put_cas("k", vec![1], None)).unwrap(),
        Cas::Ok
    );
    ends(&stopped, "the first one", left).unwrap();

    let mut config = CacheConfig::default();
    config.backing = CacheBacking::redb(dir.path().join("cache"));
    let cached = Arc::new(CachedBackend::new(db, config));
    let own = cached.clone();
    let mut left: Call<_> = Box::pin(async move { own.get("k").await });
    for steps in 1..10 {
        if begin(&stopped, &mut left, 1).is_some() {
            break;
        }
        let read = ends(&driven, &format!("a cached read after {steps} steps"), cached.get("k"));
        assert_eq!(read.unwrap().0, [1]);
    }
}

#[test]
fn a_spool_file_that_was_being_used_is_there_for_others() {
    for step in 1..MAX_STEPS {
        let dir = tempfile::tempdir().unwrap();
        let (stopped, driven) = (single(), single());
        let spool = Arc::new(SpooledBackend::new(Store::new(), dir.path().join("spool")));
        let own = spool.clone();
        let mut left: Call<_> = Box::pin(async move { own.enqueue("left", vec![1], None).await });
        let has_ended = begin(&stopped, &mut left, step).is_some();
        ends(&driven, "queueing", spool.enqueue("k", vec![2], None)).unwrap();
        let _ = ends(&driven, "a sweep", spool.recover_pending()).unwrap();
        assert_eq!(ends(&driven, "a read", spool.get("k")).unwrap().0, [2]);
        if has_ended {
            return;
        }
        ends(&stopped, "the first one", left).unwrap();
    }
    panic!("it never ended");
}

/// Keeps its objects in memory, and what is asked of it waiting if told to.
#[derive(Debug)]
struct Store {
    objects: Mutex<HashMap<String, (u64, Vec<u8>)>>,
    /// Part of the keys of the requests that wait, before they do anything.
    held: Mutex<Option<&'static str>>,
    /// Whether those wait with their answer in hand instead.
    is_answer_held: AtomicBool,
    gate: Semaphore,
}

impl Store {
    fn new() -> Arc<Self> {
        Arc::new(Store {
            objects: Mutex::default(),
            held: Mutex::default(),
            is_answer_held: AtomicBool::new(false),
            gate: Semaphore::new(0),
        })
    }

    fn hold(&self, part: &'static str, is_answer_held: bool) {
        self.is_answer_held.store(is_answer_held, Ordering::SeqCst);
        *self.held.lock().unwrap() = Some(part);
    }

    /// Those that come from now on don't wait. The ones that do go on doing so.
    fn hold_no_more(&self) {
        *self.held.lock().unwrap() = None;
    }

    async fn answer<T>(&self, key: &str, request: impl FnOnce(&mut HashMap<String, (u64, Vec<u8>)>) -> T) -> T {
        let is_held = self.held.lock().unwrap().is_some_and(|part| key.contains(part));
        let is_answer_held = self.is_answer_held.load(Ordering::SeqCst);
        if is_held && !is_answer_held {
            self.gate.acquire().await.unwrap().forget();
        }
        let answer = request(&mut self.objects.lock().unwrap());
        if is_held && is_answer_held {
            self.gate.acquire().await.unwrap().forget();
        }
        answer
    }
}

#[async_trait::async_trait]
impl Backend for Store {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        let found = self.answer(key, |objects| objects.get(key).cloned()).await;
        Ok(found.map_or((Vec::new(), None), |(version, body)| (body, Some(version.to_string()))))
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let put = |objects: &mut HashMap<String, (u64, Vec<u8>)>| {
            let version = objects.get(key).map(|(version, _)| *version);
            if version.map(|version| version.to_string()).as_deref() != expected_etag {
                return Cas::Conflict;
            }
            objects.insert(key.to_string(), (version.unwrap_or(0) + 1, body));
            Cas::Ok
        };
        Ok(self.answer(key, put).await)
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.delete_many(&[key.to_string()]).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        let mut objects = self.objects.lock().unwrap();
        if objects.get(key).is_none_or(|(version, _)| version.to_string() != etag) {
            return Ok(Cas::Conflict);
        }
        objects.remove(key);
        Ok(Cas::Ok)
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let mut objects = self.objects.lock().unwrap();
        keys.iter().for_each(|key| drop(objects.remove(key)));
        let mut outcome = DeleteOutcome::default();
        (outcome.attempted, outcome.confirmed) = (keys.len(), keys.len());
        Ok(outcome)
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let objects = self.objects.lock().unwrap();
        let found = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        let mut found: Vec<_> = found.map(|(key, (_, body))| (key.clone(), body.len() as u64)).collect();
        found.sort();
        Ok(found)
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        let (_, body) = self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .cloned()
            .context("no such object")?;
        Ok(body[offset as usize..][..len as usize].to_vec())
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, _key: &str, _source: &Path) -> Result<()> {
        anyhow::bail!("not of any use here")
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, _key: &str, _dest: &Path) -> Result<()> {
        anyhow::bail!("not of any use here")
    }
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

fn config(store: &Arc<Store>, dir: &Path) -> TableConfig {
    TableConfig::new(store.clone(), cipher(), "t", dir.join("t.wal"))
}

async fn open(store: &Arc<Store>, dir: &Path, acknowledge: Acknowledge) -> Arc<Table> {
    let table = Table::open(config(store, dir), WriterAccess::SingleProcess, acknowledge).await;
    Arc::new(table.unwrap())
}

fn row(key: &str, value: &str) -> (Vec<u8>, Vec<u8>) {
    (key.as_bytes().to_vec(), value.as_bytes().to_vec())
}

/// Leaves a flush at each request it makes, before it is carried out and after. Whoever comes next publishes its rows
/// with newer ones over them, and going on with it changes nothing of that.
#[test]
fn a_flush_left_halfway_stops_no_other_and_undoes_none() {
    for acknowledge in [Acknowledge::InLocalLog, Acknowledge::InBucket] {
        for (part, is_answer_held) in [
            ("MANIFEST", false),
            ("MANIFEST", true),
            ("/sst/", false),
            ("/sst/", true),
        ] {
            let what = format!("{acknowledge:?}, held at {part}, answered: {is_answer_held}:");
            let dir = tempfile::tempdir().unwrap();
            let (stopped, driven) = (single(), single());
            let store = Store::new();
            let table = driven.block_on(open(&store, dir.path(), acknowledge));
            let own = table.clone();
            store.hold(part, is_answer_held);
            let mut left: Call<Result<()>> = Box::pin(async move {
                own.put(b"a".to_vec(), b"old".to_vec()).await?;
                own.flush().await.map(drop)
            });
            assert!(begin(&stopped, &mut left, 40).is_none(), "{what} it isn't held");
            store.hold_no_more();

            ends(
                &driven,
                &format!("{what} a write"),
                table.put(b"a".to_vec(), b"new".to_vec()),
            )
            .unwrap();
            ends(&driven, &format!("{what} a flush"), table.flush()).unwrap();
            ends(&driven, &format!("{what} a renewal"), table.renew_lease()).unwrap();
            ends(
                &driven,
                &format!("{what} a write"),
                table.put(b"b".to_vec(), b"1".to_vec()),
            )
            .unwrap();
            let expected = vec![row("a", "new"), row("b", "1")];
            assert_eq!(
                ends(&driven, "a scan", table.scan(None, None)).unwrap(),
                expected,
                "{what}"
            );

            store.gate.add_permits(100);
            // Its rows are published, by itself or by the others. It may not know.
            if let Err(error) = ends(&stopped, &format!("{what} what is left"), left) {
                assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{what} {error:#}");
            }
            assert_eq!(
                ends(&driven, "a scan", table.scan(None, None)).unwrap(),
                expected,
                "{what}"
            );
            // Nor did it take the log of rows that are only there.
            drop(table);
            let table = driven.block_on(open(&store, dir.path(), acknowledge));
            assert_eq!(
                driven.block_on(table.scan(None, None)).unwrap(),
                expected,
                "{what} opened again"
            );
        }
    }
}

#[test]
fn writes_left_halfway_in_the_log_of_a_table_stop_no_other() {
    for step in 1..MAX_STEPS {
        let dir = tempfile::tempdir().unwrap();
        let (stopped, driven) = (single(), single());
        let store = Store::new();
        let table = driven.block_on(open(&store, dir.path(), Acknowledge::InLocalLog));
        let mut calls: Vec<Call<Result<()>>> = Vec::new();
        for _ in 0..3 {
            let own = table.clone();
            calls.push(Box::pin(async move { own.put(b"a".to_vec(), b"left".to_vec()).await }));
        }
        let ended = calls.iter_mut().filter_map(|call| begin(&stopped, call, step)).count();
        for number in 0..3 {
            let put = table.put(vec![b'b', number], vec![number]);
            ends(&driven, &format!("a write after {step} steps"), put).unwrap();
        }
        ends(&driven, "a read", table.get(b"a")).unwrap();
        ends(&driven, "a flush", table.flush()).unwrap();
        if ended == calls.len() {
            return;
        }
        for call in calls.into_iter().skip(ended) {
            ends(&stopped, "one of them", call).unwrap();
        }
        assert_eq!(
            ends(&driven, "a read", table.get(b"a")).unwrap(),
            Some(b"left".to_vec())
        );
    }
    panic!("they never ended");
}

/// A scan keeps flushes from taking rows while it reads the manifest, if they don't leave it time to.
#[test]
fn a_scan_left_halfway_stops_no_flush() {
    let dir = tempfile::tempdir().unwrap();
    let (stopped, driven) = (single(), single());
    let store = Store::new();
    let table = driven.block_on(open(&store, dir.path(), Acknowledge::InLocalLog));
    let own = table.clone();
    let mut left: Call<_> = Box::pin(async move { own.scan(None, None).await });
    for round in 0..8u8 {
        store.hold("MANIFEST", true);
        assert!(begin(&stopped, &mut left, 1).is_none());
        store.hold_no_more();
        ends(&driven, "a write", table.put(vec![round], vec![round])).unwrap();
        ends(&driven, "a flush", table.flush()).unwrap();
        store.gate.add_permits(1);
    }
    let scanned = ends(&stopped, "the scan", left).unwrap();
    let whole: Vec<_> = (0..scanned.len() as u8)
        .map(|round| (vec![round], vec![round]))
        .collect();
    assert_eq!(scanned, whole, "rows of different moments");
}

/// Opens the table of [`config`] while `left` is halfway, writes to it and has `left` go on, which must change nothing.
#[track_caller]
fn opens_next_to<T>(
    store: &Arc<Store>,
    dir: &Path,
    [stopped, driven]: [&Runtime; 2],
    left: Call<Result<T>>,
    what: &str,
) {
    let access = WriterAccess::SingleProcess;
    let opening = Table::open(config(store, dir), access, Acknowledge::InLocalLog);
    let table = ends(driven, what, opening).unwrap();
    ends(driven, what, table.put(b"b".to_vec(), vec![2])).unwrap();
    let Err(refused) = ends(stopped, what, left) else {
        panic!("{what}: two have the log");
    };
    assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{what}: {refused:#}");
    ends(driven, what, table.put(b"c".to_vec(), vec![3])).unwrap();
    ends(driven, what, table.flush()).unwrap();
    drop(table);
    let table = driven.block_on(open(store, dir, Acknowledge::InLocalLog));
    let rows = [
        (b"a".to_vec(), vec![1]),
        (b"b".to_vec(), vec![2]),
        (b"c".to_vec(), vec![3]),
    ];
    assert_eq!(driven.block_on(table.scan(None, None)).unwrap(), rows, "{what}");
}

/// One acknowledged row, in the log alone.
async fn log_one_row(store: &Arc<Store>, dir: &Path) {
    let table = open(store, dir, Acknowledge::InLocalLog).await;
    table.put(b"a".to_vec(), vec![1]).await.unwrap();
}

#[test]
fn an_open_left_halfway_keeps_nobody_from_the_table() {
    for step in 1..MAX_STEPS {
        let dir = tempfile::tempdir().unwrap();
        let (stopped, driven) = (single(), single());
        let store = Store::new();
        driven.block_on(log_one_row(&store, dir.path()));
        let access = WriterAccess::SingleProcess;
        let opening = Table::open(config(&store, dir.path()), access, Acknowledge::InLocalLog);
        let mut left: Call<Result<Table>> = Box::pin(opening);
        if let Some(opened) = begin(&stopped, &mut left, step) {
            opened.unwrap();
            assert!(step > 5, "it was never left with the log");
            return;
        }
        let what = format!("an open after {step} steps of another");
        opens_next_to(&store, dir.path(), [&stopped, &driven], left, &what);
    }
    panic!("it never ended");
}

#[test]
fn an_open_left_at_a_request_keeps_nobody_from_the_table() {
    for (part, is_answer_held) in [
        ("LEASE", false),
        ("LEASE", true),
        ("MANIFEST", false),
        ("MANIFEST", true),
    ] {
        // The first request of each kind, and later ones.
        for passed in 0..3 {
            let dir = tempfile::tempdir().unwrap();
            let (stopped, driven) = (single(), single());
            let store = Store::new();
            driven.block_on(log_one_row(&store, dir.path()));
            store.hold(part, is_answer_held);
            store.gate.add_permits(passed);
            let access = WriterAccess::SingleProcess;
            let opening = Table::open(config(&store, dir.path()), access, Acknowledge::InLocalLog);
            let mut left: Call<Result<Table>> = Box::pin(opening);
            if begin(&stopped, &mut left, 40).is_some() {
                assert!(passed > 0, "{part} was never asked for");
                continue;
            }
            store.hold_no_more();
            let what = format!("an open next to one at request {passed} of {part}, answered: {is_answer_held}");
            // Whatever it asked for may be done, in part or as a whole, and nobody has told it.
            store.gate.add_permits(100);
            opens_next_to(&store, dir.path(), [&stopped, &driven], left, &what);
        }
    }
}

#[test]
fn a_log_that_was_being_read_opens_for_others() {
    type Read = fn(TableConfig) -> Call<Result<()>>;
    let reads: [Read; 2] = [
        |config| Box::pin(async move { Table::read_log(&config).await.map(drop) }),
        |config| Box::pin(async move { Table::salvage_log(&config).await.map(drop) }),
    ];
    for read in reads {
        for step in 1..MAX_STEPS {
            let dir = tempfile::tempdir().unwrap();
            let (stopped, driven) = (single(), single());
            let store = Store::new();
            driven.block_on(log_one_row(&store, dir.path()));
            let mut left = read(config(&store, dir.path()));
            if begin(&stopped, &mut left, step).is_some() {
                break;
            }
            let what = format!("an open after {step} steps of a read");
            opens_next_to(&store, dir.path(), [&stopped, &driven], left, &what);
        }
    }
}

/// Neither a table nor an open that takes its time is taken for one that nobody goes on with.
#[test]
fn a_log_in_use_is_still_refused_to_others() {
    let dir = tempfile::tempdir().unwrap();
    let (stopped, driven) = (single(), single());
    let store = Store::new();
    let refused = |what: &str| {
        let access = WriterAccess::SingleProcess;
        let opening = Table::open(config(&store, dir.path()), access, Acknowledge::InLocalLog);
        let Err(refused) = ends(&driven, what, opening) else {
            panic!("{what}: two have the log");
        };
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{what}: {refused:#}");
    };
    let table = stopped.block_on(open(&store, dir.path(), Acknowledge::InLocalLog));
    refused("next to a table whose runtime nobody drives");
    drop(table);

    store.hold("MANIFEST", false);
    let (slow_store, path) = (store.clone(), dir.path().to_path_buf());
    let slow = std::thread::spawn(move || {
        let runtime = single();
        runtime.block_on(open(&slow_store, &path, Acknowledge::InLocalLog))
    });
    // For it to get to that request.
    std::thread::sleep(Duration::from_secs(1));
    refused("next to a slow open");
    store.hold_no_more();
    store.gate.add_permits(100);
    slow.join().unwrap();
}

#[test]
fn a_renewal_left_halfway_stops_no_write_and_no_release() {
    for is_answer_held in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (stopped, driven) = (single(), single());
        let store = Store::new();
        let ttl = Duration::from_secs(600);
        let lease = |holder: &'static str| {
            let store = store.clone();
            async move { WriterLease::acquire(store.as_ref(), &cipher(), "t", holder, ttl).await }
        };
        let access = WriterAccess::Leased(driven.block_on(lease("first")).unwrap());
        let opened = driven.block_on(Table::open(config(&store, dir.path()), access, Acknowledge::InLocalLog));
        let table = Arc::new(opened.unwrap());
        let own = table.clone();
        store.hold("LEASE", is_answer_held);
        let mut left: Call<_> = Box::pin(async move { own.renew_lease().await });
        assert!(begin(&stopped, &mut left, 5).is_none());
        store.hold_no_more();

        ends(&driven, "a write", table.put(b"a".to_vec(), vec![1])).unwrap();
        ends(&driven, "a renewal", table.renew_lease()).unwrap();
        ends(&driven, "a flush", table.flush()).unwrap();
        ends(&driven, "a release", table.release_lease());
        assert_eq!(driven.block_on(table.lease_holder()).unwrap(), None);
        store.gate.add_permits(100);
        ends(&stopped, "the first renewal", left).unwrap_err();
        // It didn't take it again.
        assert_eq!(driven.block_on(table.lease_holder()).unwrap(), None);
        driven.block_on(lease("second")).unwrap();
    }
}
