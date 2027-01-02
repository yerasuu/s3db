//! Callers that take up every thread that a runtime has for what blocks, each waiting there for a call to this crate,
//! which has work of its own for those threads.

#![allow(deprecated)]

use s3db::key_rotation::{get_or_create_keyring, rotate, scan_key_usage};
use s3db::{
    Acknowledge, AtomicBackend, Backend, BackendConfig, BatchOp, BatchOutcome, CacheBacking, CacheConfig,
    CachedBackend, Cas, Cipher, CipherAlgorithm, CompressionStrategy, ErrorKind, FilesBackend, LocalBackend,
    LocalEngine, LocalParams, RangeBackend, RedbBackend, S3Params, SpooledBackend, Table, TableConfig, WriterAccess,
    build_backend,
};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::sync::{Arc, Barrier, mpsc};
use std::time::{Duration, Instant, SystemTime};
use tokio::runtime::{Builder, Handle, Runtime};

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
const PATIENCE: Duration = Duration::from_secs(60);
const ENGINES: [LocalEngine; 2] = [LocalEngine::Files, LocalEngine::Redb];

fn runtime(blocking_threads: usize) -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(blocking_threads)
        .enable_all()
        .build()
        .unwrap()
}

/// What `call` returns to each of `callers`, which have all the threads for what blocks and wait there. It is given the
/// number of its caller.
#[track_caller]
fn from_all_threads<T, F>(callers: usize, call: F) -> Vec<T>
where
    T: Send + 'static,
    F: AsyncFn(usize) -> T + Clone + Send + 'static,
{
    let full = runtime(callers);
    let (sender, ended) = mpsc::channel();
    // None starts before all the threads are taken.
    let all = Arc::new(Barrier::new(callers));
    for caller in 0..callers {
        let (handle, sender, all, call) = (full.handle().clone(), sender.clone(), Arc::clone(&all), call.clone());
        full.spawn_blocking(move || {
            all.wait();
            sender.send(handle.block_on(call(caller)))
        });
    }
    drop(sender);
    let deadline = Instant::now() + PATIENCE;
    let left = || deadline.saturating_duration_since(Instant::now());
    let results: Vec<T> = std::iter::from_fn(|| ended.recv_timeout(left()).ok()).collect();
    // Or it would wait for the callers, who may be there for good.
    full.shutdown_background();
    assert_eq!(results.len(), callers, "a call hangs, or panicked");
    results
}

#[track_caller]
fn from_the_only_thread(call: impl AsyncFn() + Clone + Send + 'static) {
    from_all_threads(1, async move |_| call().await);
}

fn params(root: &Path, engine: LocalEngine) -> LocalParams {
    LocalParams::new(root.to_string_lossy().into_owned(), engine)
}

fn local(root: &Path, engine: LocalEngine) -> Arc<LocalBackend> {
    Arc::new(LocalBackend::new(&params(root, engine)))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

#[test]
fn every_call_of_the_local_engines_returns() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let db = local(dir.path(), engine);
        from_the_only_thread(async move || {
            assert_eq!(db.put_cas("a/k", b"first".to_vec(), None).await.unwrap(), Cas::Ok);
            assert_eq!(db.put_cas("a/k", b"late".to_vec(), None).await.unwrap(), Cas::Conflict);
            assert_eq!(db.put_cas("b", b"other".to_vec(), None).await.unwrap(), Cas::Ok);
            let (body, etag) = db.get("a/k").await.unwrap();
            assert_eq!(body, b"first");
            assert_eq!(db.get_range("a/k", 1, 3).await.unwrap(), b"irs");
            assert!(db.get_range("a/k", 1, 9).await.is_err());
            let listed = [("a/k".to_string(), 5), ("b".to_string(), 5)];
            assert_eq!(db.list_prefix("").await.unwrap(), listed);
            assert_eq!(db.list_page("", None, 1).await.unwrap().entries, listed[..1]);
            assert_eq!(db.delete_cas("a/k", &etag.unwrap()).await.unwrap(), Cas::Ok);
            db.delete("b").await.unwrap().ensure_complete().unwrap();
            db.delete_many(&["b".to_string()])
                .await
                .unwrap()
                .ensure_complete()
                .unwrap();
            assert_eq!(db.get("a/k").await.unwrap(), (Vec::new(), None));
        });
    }
}

#[test]
fn the_counters_of_the_files_engine_are_repaired() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(FilesBackend::new(&params(dir.path(), LocalEngine::Files)));
    let counter = dir.path().join("k.s3dbrev");
    from_the_only_thread(async move || {
        assert_eq!(db.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
        std::fs::write(&counter, "damaged").unwrap();
        assert_eq!(db.repair_counters().await.unwrap().damaged, ["k"]);
        assert_eq!(db.get("k").await.unwrap().0, b"v");
        assert!(db.etag_floor().await.unwrap() > 0);
    });
}

#[test]
fn batches_and_ranges_of_the_redb_engine_return() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(RedbBackend::new(&params(dir.path(), LocalEngine::Redb)));
    from_the_only_thread(async move || {
        let put = |key: &str| BatchOp::put(key.into(), key.into(), None);
        let applied = db.commit_batch(vec![put("a"), put("b")]).await.unwrap();
        assert_eq!(applied, BatchOutcome::Applied);
        assert_eq!(db.range("a", "b").await.unwrap(), [("a".to_string(), b"a".to_vec())]);
    });
}

crate::not_over_ballots! {
    "migrate_files reads a directory as the files engine left it, and what was written here is in the fake",
/// It reads the files from the thread that writes the database.
#[test]
fn a_directory_is_migrated() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    from_the_only_thread(async move || {
        let files = local(&root, LocalEngine::Files);
        assert_eq!(files.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
        let before = files.get("k").await.unwrap();
        let redb = RedbBackend::new(&params(&root, LocalEngine::Redb));
        assert_eq!(redb.migrate_files(vec!["k".into()]).await.unwrap(), 1);
        assert_eq!(redb.get("k").await.unwrap(), before);
    });
}
}

crate::not_over_ballots! {
    "migrate_files reads a directory as the files engine left it, and what was written here is in the fake",
/// More than are rescued at once, each of which reads its files while it has the thread that writes the database.
#[test]
fn many_directories_are_migrated_at_once() {
    const DIRECTORIES: usize = 40;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    let of = move |at: usize| root.join(at.to_string());
    let keys = || (0..5).map(|key| format!("k{key}")).collect::<Vec<_>>();
    let roots = of.clone();
    runtime(4).block_on(async {
        for at in 0..DIRECTORIES {
            let files = local(&roots(at), LocalEngine::Files);
            for key in keys() {
                assert_eq!(files.put_cas(&key, b"v".to_vec(), None).await.unwrap(), Cas::Ok);
            }
        }
    });
    let migrated = from_all_threads(DIRECTORIES, async move |at| {
        let redb = RedbBackend::new(&params(&of(at), LocalEngine::Redb));
        redb.migrate_files(keys()).await.unwrap()
    });
    assert_eq!(migrated, [5; DIRECTORIES]);
}
}

#[test]
fn the_caches_on_disk_return() {
    let dir = tempfile::tempdir().unwrap();
    let cached = |backing| {
        let inner = local(&dir.path().join("bucket"), LocalEngine::Redb);
        CachedBackend::new(inner, CacheConfig::default().with_backing(backing))
    };
    for backing in [
        CacheBacking::disk(dir.path().join("disk")),
        CacheBacking::redb(dir.path().join("redb")),
    ] {
        let db = Arc::new(cached(backing));
        from_the_only_thread(async move || {
            // It may be there already.
            let _ = db.put_cas("k", b"v".to_vec(), None).await.unwrap();
            for _ in 0..3 {
                assert_eq!(db.get("k").await.unwrap().0, b"v");
            }
        });
    }
}

#[test]
fn queued_writes_are_recorded_and_delivered() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = local(&dir.path().join("bucket"), LocalEngine::Redb);
    let root = dir.path().join("spool");
    from_the_only_thread(async move || {
        let db = SpooledBackend::new(bucket.clone(), &root);
        assert_eq!(db.put_cas("direct", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
        db.enqueue("own", b"v".to_vec(), None).await.unwrap();
        assert_eq!(db.recover_pending().await.unwrap().resolved, 1);

        // Another one's, that is gone with a write that can't be delivered and one that can.
        db.enqueue("orphaned", b"v".to_vec(), None).await.unwrap();
        db.enqueue("direct", b"late".to_vec(), None).await.unwrap();
        drop(db);
        for file in std::fs::read_dir(&root).unwrap() {
            let path = file.unwrap().path();
            if path.is_file() {
                let old = SystemTime::now() - Duration::from_secs(3600);
                let file = std::fs::File::options().write(true).open(path).unwrap();
                file.set_modified(old).unwrap();
            }
        }
        let db = SpooledBackend::new(bucket.clone(), &root);
        let report = db.recover_pending().await.unwrap();
        assert_eq!((report.resolved, report.set_aside), (1, 1));
        assert_eq!(bucket.get("orphaned").await.unwrap().0, b"v");
        assert_eq!(bucket.get("direct").await.unwrap().0, b"v");
    });
}

/// A write that was set aside and one that is queued, both sealed under the key that is asked for.
#[test]
fn the_spool_is_searched_for_a_key() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = local(&dir.path().join("bucket"), LocalEngine::Redb);
    let root = dir.path().join("spool");
    from_the_only_thread(async move || {
        let db = SpooledBackend::new(bucket.clone(), &root);
        let mut ring = get_or_create_keyring(&db, "p1", &HashMap::new()).await.unwrap();
        let old = ring.active_key_id().to_string();
        assert_eq!(db.put_cas("taken", b"1".to_vec(), None).await.unwrap(), Cas::Ok);
        for key in ["taken", "queued"] {
            let sealed = ring.active_only().seal(key, b"2", CompressionStrategy::None).unwrap();
            db.enqueue(key, sealed, None).await.unwrap();
            if key == "taken" {
                assert_eq!(db.recover_pending().await.unwrap().set_aside, 1);
            }
        }
        rotate(&db, &mut ring, "p2").await.unwrap();
        let usage = scan_key_usage(&db, &ring, &old, "").await.unwrap();
        assert!(!usage.is_unused(), "{usage:?}");
    });
}

#[test]
fn a_table_is_written_flushed_and_opened_again() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = local(&dir.path().join("bucket"), LocalEngine::Redb);
    let log = dir.path().join("logs/t.wal");
    let config = move || TableConfig::new(bucket.clone(), cipher(), "t", log.clone());
    from_the_only_thread(async move || {
        let open = async || {
            Table::open(config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
                .await
                .unwrap()
        };
        let table = open().await;
        table.put(b"flushed".to_vec(), b"1".to_vec()).await.unwrap();
        assert!(table.flush().await.unwrap().is_some());
        table.put(b"logged".to_vec(), b"2".to_vec()).await.unwrap();
        drop(table);
        assert_eq!(Table::read_log(&config()).await.unwrap().rows.len(), 1);
        let table = open().await;
        assert_eq!(table.get(b"flushed").await.unwrap(), Some(b"1".to_vec()));
        assert_eq!(table.get(b"logged").await.unwrap(), Some(b"2".to_vec()));
    });
}

/// More than are rescued at once, over one key: each has its turn, and its change is made once.
#[test]
fn many_callers_at_once_all_get_to_write_once() {
    const CALLERS: usize = 40;
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let db = local(dir.path(), engine);
        let writing = db.clone();
        from_all_threads(CALLERS, async move |caller| {
            loop {
                let (mut body, etag) = writing.get("n").await.unwrap();
                let caller = u8::try_from(caller).unwrap();
                // By an earlier attempt that nobody could tell it of.
                if body.contains(&caller) {
                    return;
                }
                body.push(caller);
                match writing.put_cas("n", body, etag.as_deref()).await {
                    Ok(Cas::Ok) => return,
                    Ok(Cas::Conflict) => {}
                    // Where others can write over it many times before it looks, as over ballots on a server that takes no
                    // time to answer. They keep what it wrote.
                    Err(error) => assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}"),
                }
            }
        });
        let mut written = runtime(1).block_on(db.get("n")).unwrap().0;
        written.sort_unstable();
        assert!(written.into_iter().eq(0..CALLERS as u8), "{engine:?}");
    }
}

/// Holds the only thread of `runtime` until what this returns is dropped.
fn take_the_thread(runtime: &Handle) -> mpsc::Sender<()> {
    let (gate, opened) = mpsc::channel::<()>();
    let (sender, taken) = mpsc::channel();
    runtime.spawn_blocking(move || {
        sender.send(()).unwrap();
        let _ = opened.recv();
    });
    taken.recv().unwrap();
    gate
}

crate::not_over_ballots! {
    "only a local engine goes on with a write that nobody polls",
/// What a call has begun is done though nobody polls it any more, and lets go of the lock it has. One that is dropped
/// would write nothing.
#[test]
fn a_call_that_is_not_polled_is_done_without_the_pool() {
    let dir = tempfile::tempdir().unwrap();
    let db = local(dir.path(), LocalEngine::Redb);
    let full = runtime(1);
    full.block_on(db.get("k")).unwrap();
    let gate = take_the_thread(full.handle());
    let mut call = db.put_cas("k", b"v".to_vec(), None);
    full.block_on(async { assert!(futures::poll!(&mut call).is_pending()) });
    let other = runtime(1);
    let deadline = Instant::now() + PATIENCE;
    while other.block_on(db.get("k")).unwrap().0 != b"v" {
        assert!(Instant::now() < deadline, "the write was never done");
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(gate);
    // Its turn on the pool comes now, and must not write again.
    let etag = other.block_on(db.get("k")).unwrap().1;
    full.block_on(db.get("k")).unwrap();
    assert_eq!(other.block_on(db.get("k")).unwrap().1, etag);
    assert_eq!(full.block_on(call).unwrap(), Cas::Ok);
}
}

/// Every connection that is opened takes a lookup of the host, unlike with an endpoint given by its address.
#[test]
fn the_host_of_the_endpoint_is_looked_up() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut s3 = S3Params::new("b", "AKIDEXAMPLE", "secret".to_string().into());
    s3.endpoint_url = Some(format!("http://localhost:{}", listener.local_addr().unwrap().port()));
    s3.path_style = true;
    s3.allow_insecure_http = true;
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let mut socket = socket.unwrap();
            // One request for each connection, some of which are closed without any. It has no body, so it ends with
            // its head.
            let mut head = Vec::new();
            let mut byte = [0];
            while !head.ends_with(b"\r\n\r\n") && socket.read_exact(&mut byte).is_ok() {
                head.push(byte[0]);
            }
            let reply = "HTTP/1.1 200 OK\r\nETag: \"1\"\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbody";
            let _ = socket.write_all(reply.as_bytes());
        }
    });
    let db = build_backend(&BackendConfig::S3(s3)).unwrap();
    let started = Instant::now();
    let read = from_all_threads(4, async move |_| {
        futures::future::join_all((0..8).map(|_| db.get("k"))).await
    });
    for read in read.into_iter().flatten() {
        assert_eq!(read.unwrap().0, b"body");
    }
    // What a connection has is 10 seconds.
    assert!(started.elapsed() < Duration::from_secs(8), "{:?}", started.elapsed());
}

#[cfg(feature = "streaming")]
mod streaming {
    use super::*;
    use s3db::{ResilienceConfig, ThrottledBackend};
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    /// Doesn't wait for its threads when dropped, or a test that fails for one that is stuck wouldn't end.
    struct Background(Option<Runtime>);

    impl Background {
        fn new(runtime: Runtime) -> Self {
            Background(Some(runtime))
        }
    }

    impl std::ops::Deref for Background {
        type Target = Runtime;

        fn deref(&self) -> &Runtime {
            self.0.as_ref().unwrap()
        }
    }

    impl Drop for Background {
        fn drop(&mut self) {
            if let Some(runtime) = self.0.take() {
                runtime.shutdown_background();
            }
        }
    }

    /// Of more than one part, with something else in each.
    fn body() -> Vec<u8> {
        (0..700_001u32).map(|at| (at / 251) as u8).collect()
    }

    async fn assert_streams(db: &dyn Backend, dir: &Path) {
        let (source, dest) = (dir.join("source"), dir.join("dest"));
        std::fs::write(&source, body()).unwrap();
        db.put_stream("k", &source).await.unwrap();
        db.get_stream("k", &dest).await.unwrap();
        assert!(std::fs::read(&dest).unwrap() == body());
        let mut received = Vec::new();
        db.get_stream_to("k", &mut received).await.unwrap();
        assert!(received == body());
    }

    #[test]
    fn files_go_in_and_out_of_the_local_engines() {
        for engine in ENGINES {
            let dir = tempfile::tempdir().unwrap();
            let db = local(&dir.path().join("bucket"), engine);
            // The second one passes a download on from a file.
            let throttled = Arc::new(ThrottledBackend::new(db.clone(), &ResilienceConfig::default()));
            let dbs: [Arc<dyn Backend>; 2] = [db, throttled];
            let root = dir.path().to_path_buf();
            from_the_only_thread(async move || {
                for db in &dbs {
                    assert_streams(db.as_ref(), &root).await;
                }
            });
        }
    }

    /// Takes what a request sends, and the bytes it frames if it does.
    async fn read_request(socket: &mut TcpStream) -> Option<(String, Vec<u8>)> {
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(socket.read_u8().await.ok()?);
        }
        let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
        let len = head.lines().find_map(|line| line.strip_prefix("content-length:"));
        let mut sent = vec![0; len.map_or(0, |len| len.trim().parse().unwrap())];
        socket.read_exact(&mut sent).await.ok()?;
        if !head.contains("x-amz-decoded-content-length") {
            return Some((head, sent));
        }
        let (mut framed, mut body) = (sent.as_slice(), Vec::new());
        loop {
            let end = framed.windows(2).position(|at| at == b"\r\n").unwrap();
            let size = std::str::from_utf8(&framed[..end]).unwrap();
            let size = usize::from_str_radix(size.split(';').next().unwrap(), 16).unwrap();
            if size == 0 {
                return Some((head, body));
            }
            body.extend_from_slice(&framed[end + 2..][..size]);
            framed = &framed[end + 2 + size + 2..];
        }
    }

    async fn serve(mut socket: TcpStream, object: Arc<Mutex<Vec<u8>>>) {
        while let Some((head, sent)) = read_request(&mut socket).await {
            // Asked for before the first upload: whether the bucket is written in another way.
            if head.contains("/.conf/s3-arbitration.json") {
                let answer = b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
                if socket.write_all(answer).await.is_err() {
                    return;
                }
                continue;
            }
            let mut reply = Vec::new();
            if head.starts_with("put") {
                *object.lock().unwrap() = sent;
            } else {
                reply = object.lock().unwrap().clone();
            }
            let answer = format!(
                "HTTP/1.1 200 OK\r\nETag: \"1\"\r\nContent-Length: {}\r\n\r\n",
                reply.len()
            );
            if head.starts_with("head") {
                reply.clear();
            }
            if socket.write_all(&[answer.as_bytes(), &reply].concat()).await.is_err() {
                return;
            }
        }
    }

    #[test]
    fn files_go_in_and_out_of_s3() {
        let server = runtime(1);
        let listener = server.block_on(tokio::net::TcpListener::bind("127.0.0.1:0")).unwrap();
        let mut s3 = S3Params::new("b", "AKIDEXAMPLE", "secret".to_string().into());
        s3.endpoint_url = Some(format!("http://{}", listener.local_addr().unwrap()));
        s3.path_style = true;
        s3.allow_insecure_http = true;
        server.spawn(async move {
            let object = Arc::default();
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(serve(socket, Arc::clone(&object)));
            }
        });
        let db = build_backend(&BackendConfig::S3(s3)).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        from_the_only_thread(async move || assert_streams(db.as_ref(), &root).await);
    }

    /// More than are rescued at once. Whoever is to read them may be waiting for something else of ours.
    #[test]
    fn downloads_into_pipes_that_nobody_reads_take_no_thread() {
        const PIPES: usize = 40;
        for engine in ENGINES {
            let dir = tempfile::tempdir().unwrap();
            let db = local(&dir.path().join("bucket"), engine);
            let full = Background::new(runtime(1));
            // More than a pipe holds.
            let stored = full.block_on(db.put_cas("k", body(), None));
            assert_eq!(stored.unwrap(), Cas::Ok);
            let paths: Vec<_> = (0..PIPES).map(|at| dir.path().join(format!("pipe-{at}"))).collect();
            let made = std::process::Command::new("mkfifo").args(&paths).status().unwrap();
            assert!(made.success());
            let _gate = take_the_thread(full.handle());
            let start = |path: &std::path::PathBuf| {
                let (db, path) = (db.clone(), path.clone());
                full.spawn(async move { db.get_stream("k", &path).await })
            };
            let (unopened, unread) = paths.split_at(PIPES / 2);
            let mut downloads: Vec<_> = paths.iter().map(start).collect();
            let (sender, opened) = mpsc::channel();
            let to_open = unread.to_vec();
            std::thread::spawn(move || {
                for path in to_open {
                    let mut pipe = std::fs::File::open(path).unwrap();
                    let mut first = [0];
                    pipe.read_exact(&mut first).unwrap();
                    sender.send((pipe, first)).unwrap();
                }
            });
            let pipes: Vec<_> = std::iter::from_fn(|| opened.recv_timeout(PATIENCE).ok()).collect();
            assert_eq!(
                pipes.len(),
                unread.len(),
                "{engine:?}: no thread is left for the others"
            );
            let read = full.block_on(async { tokio::time::timeout(PATIENCE, db.get("k")).await });
            assert!(read.expect("no thread is left").unwrap().0 == body());

            // Each has everything, in whatever order they are read.
            for (mut pipe, first) in pipes.into_iter().rev() {
                let mut received = first.to_vec();
                pipe.read_to_end(&mut received).unwrap();
                assert!(received == body(), "{engine:?}");
            }
            for path in unopened.iter().rev() {
                assert!(std::fs::read(path).unwrap() == body(), "{engine:?}");
            }
            for download in downloads.drain(..) {
                full.block_on(download).unwrap().unwrap();
            }
        }
    }

    /// Nor does one go on once its call was dropped: whoever opens the pipe later gets nothing of it.
    #[test]
    fn a_dropped_download_into_a_pipe_ends() {
        let dir = tempfile::tempdir().unwrap();
        let db = local(&dir.path().join("bucket"), LocalEngine::Files);
        let runtime = Background::new(runtime(1));
        assert_eq!(runtime.block_on(db.put_cas("k", body(), None)).unwrap(), Cas::Ok);
        let pipe = dir.path().join("pipe");
        let made = std::process::Command::new("mkfifo").arg(&pipe).status().unwrap();
        assert!(made.success());
        let limited = async { tokio::time::timeout(Duration::from_millis(200), db.get_stream("k", &pipe)).await };
        assert!(runtime.block_on(limited).is_err());
        // Its only thread is free.
        let (sender, ended) = mpsc::channel();
        runtime.spawn_blocking(move || sender.send(()));
        ended.recv_timeout(PATIENCE).expect("the download still has the thread");
    }

    /// The pool gets its thread back while a rescued job is under way: that must hold up a paused clock as one of the
    /// pool does, or every time limit is over at once.
    #[test]
    fn a_paused_clock_waits_for_a_rescued_job() {
        let paused = Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let gate = take_the_thread(paused.handle());
        let (sender, sent) = mpsc::channel();
        let other = std::thread::spawn(move || {
            // By then the job waits for somebody else.
            std::thread::sleep(Duration::from_millis(500));
            drop(gate);
            std::thread::sleep(Duration::from_millis(500));
            sender.send(()).unwrap();
        });
        let job = s3db_crypto::blocking::run(move || sent.recv());
        let limited = async { tokio::time::timeout(Duration::from_secs(3600), job).await };
        let ended = paused.block_on(limited);
        assert!(ended.is_ok(), "the clock went on");
        ended.unwrap().unwrap().unwrap();
        other.join().unwrap();
    }
}
