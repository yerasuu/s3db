//! What the suites take for the local engine: the S3 driver with ballots, over a bucket of the fake for each
//! directory. Every call is passed on, those that `Backend` would answer by itself too.

use anyhow::Result;
use s3db::arbitration::sweep;
use s3db::atomic::AtomicBackend;
use s3db::range::RangeBackend;
use s3db::{Backend, Cas, DeleteOutcome, ListPage, LocalEngine, LocalParams, SpooledBackend, build_backend};
use std::collections::HashMap;
use std::future::Future;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;
use tokio::runtime::Runtime;

use super::super::{Endpoint, Fake, Served, config_at};

/// The fakes outlive the runtime of the test that starts them, and are started by functions that are not `async`. Each
/// is served by one thread, since a fake looks at a condition and stores as two steps, which only a single thread keeps
/// together; there are several threads so that the tests of a run don't all wait for one.
static SERVERS: LazyLock<Vec<Runtime>> = LazyLock::new(|| {
    let count = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
    std::iter::repeat_with(server).take(count).collect()
});

fn server() -> Runtime {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime.worker_threads(1).enable_all().build().unwrap()
}

/// As a directory keeps what was written to it, so does its bucket, and it lasts as long as the directory does.
static BUCKETS: LazyLock<Mutex<HashMap<String, Bucket>>> = LazyLock::new(Mutex::default);

struct Bucket {
    address: SocketAddr,
    /// `None` if another process serves it.
    _fake: Option<Served>,
}

/// Says in a directory where its bucket is, for the processes that a test starts on the same one.
const ADDRESS: &str = ".fake-address";

fn bucket_of(directory: &str) -> SocketAddr {
    let mut buckets = BUCKETS.lock().unwrap();
    if let Some(bucket) = buckets.get(directory) {
        return bucket.address;
    }
    close_removed(&mut buckets);
    let told = Path::new(directory).join(ADDRESS);
    let address = std::fs::read_to_string(&told).ok().map(|told| told.parse().unwrap());
    // A directory that was moved takes its bucket with it.
    let moved_from = address.and_then(|address| {
        let mut gone = buckets.iter().filter(|(from, _)| !Path::new(from).exists());
        Some(gone.find(|(_, bucket)| bucket.address == address)?.0.clone())
    });
    let moved = moved_from.and_then(|from| buckets.remove(&from));
    let bucket = match (moved, address) {
        (Some(bucket), _) => bucket,
        (None, Some(address)) => Bucket { address, _fake: None },
        (None, None) => {
            let fake = serve();
            std::fs::create_dir_all(directory).unwrap();
            std::fs::write(told, fake.addr.to_string()).unwrap();
            Bucket {
                address: fake.addr,
                _fake: Some(fake),
            }
        }
    };
    let address = bucket.address;
    buckets.insert(directory.to_string(), bucket);
    address
}

/// Every fake holds a listener open, and a run makes more buckets than a process may have descriptors: those of tests
/// that are over, as their temporary directory is gone, are closed before another one is made. One that is only moved
/// about within that directory is kept.
fn close_removed(buckets: &mut HashMap<String, Bucket>) {
    let temporary = std::env::temp_dir();
    buckets.retain(|directory, _| {
        let directory = Path::new(directory);
        let within = directory.strip_prefix(&temporary).ok();
        match within.and_then(|within| within.components().next()) {
            Some(of_the_test) => temporary.join(of_the_test).exists(),
            None => directory.exists(),
        }
    });
}

fn serve() -> Served {
    static STARTED: AtomicUsize = AtomicUsize::new(0);
    let (started, fake) = mpsc::channel();
    SERVERS[STARTED.fetch_add(1, Ordering::Relaxed) % SERVERS.len()].spawn(async move {
        // `ok`, as only a panic of the caller would have dropped the other end.
        started.send(start().await).ok();
    });
    fake.recv().unwrap()
}

async fn start() -> Served {
    let (fake, _) = Fake::start(Endpoint::TakesOverlapping("if-none-match")).await;
    fake.gives_md5.store(true, Ordering::Relaxed);
    fake.page.store(1000, Ordering::Relaxed);
    fake.says_stored_at.store(true, Ordering::Relaxed);
    fake
}

/// A paused clock jumps to the next timer whenever the runtime has only a socket to wait for, and that timer is the
/// driver's own timeout. A blocking task holds it back, as the calls of the local engines do by being one. A request to
/// the fake is over in far less than [`UNDER_WAY`], so tests that time things see no time pass in it. One that takes
/// longer is taken to be in one of the waits of the driver, and from then on virtual time passes, so that it ends.
///
/// Only while the fake at `address` answers, though: its thread may be at a large request of another test, or get no
/// processor for seconds, and virtual time passes faster than that. A commit would run out of its timeout without
/// anything having failed.
async fn held<T>(address: SocketAddr, call: impl Future<Output = T>) -> T {
    let ticking = async {
        let mut wait = UNDER_WAY;
        let mut connection = None;
        loop {
            let (done, waiting) = mpsc::channel::<()>();
            let waited = tokio::task::spawn_blocking(move || {
                // Nothing is ever sent: it ends after the wait, or when `done` goes with a finished call.
                match waiting.recv_timeout(wait) {
                    Err(RecvTimeoutError::Timeout) => answered(address, connection).ok(),
                    Ok(()) | Err(RecvTimeoutError::Disconnected) => None,
                }
            });
            connection = waited.await.ok().flatten();
            drop(done);
            tokio::time::sleep(Duration::from_millis(10)).await;
            wait = Duration::from_millis(5);
        }
    };
    tokio::select! {
        out = call => out,
        () = ticking => unreachable!("it has no end"),
    }
}

/// Waits until the fake answers a request of no account, and gives back the connection for the next one.
///
/// # Errors
///
/// If it is gone, or stuck for good. Then time has to pass, or the call would never end.
fn answered(address: SocketAddr, connection: Option<TcpStream>) -> io::Result<TcpStream> {
    let mut connection = match connection {
        Some(connection) => connection,
        None => TcpStream::connect(address)?,
    };
    connection.set_read_timeout(Some(Duration::from_secs(60)))?;
    // The fake looks at the time that a request is signed with, and this one isn't.
    connection.write_all(b"HEAD /b/.answers HTTP/1.1\r\nx-amz-date: none\r\n\r\n")?;
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        connection.read_exact(&mut byte)?;
        head.extend(byte);
    }
    Ok(connection)
}

const UNDER_WAY: Duration = Duration::from_millis(250);

/// One of every so many reads has a sweep before it, which nothing that a suite does may notice.
const READS_PER_SWEEP: usize = 16;

#[derive(Debug, Clone)]
pub(crate) struct LocalBackend {
    address: SocketAddr,
    s3: Arc<dyn Backend>,
    reads: Arc<AtomicUsize>,
}

impl LocalBackend {
    /// The engine that `params` asks for is of no account here.
    pub(crate) fn new(params: &LocalParams) -> Self {
        let address = bucket_of(&params.bucket);
        let config = config_at(address, &[], "experimental_arbitration = 'ballots'");
        LocalBackend {
            address,
            s3: build_backend(&config).unwrap(),
            reads: Arc::default(),
        }
    }

    async fn held<T>(&self, call: impl Future<Output = T>) -> T {
        held(self.address, call).await
    }
}

#[async_trait::async_trait]
impl Backend for LocalBackend {
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        if self.reads.fetch_add(1, Ordering::Relaxed) % READS_PER_SWEEP == READS_PER_SWEEP - 1 {
            let swept = self.held(sweep(&*self.s3)).await?;
            assert!(swept.is_complete(), "{swept:?}");
        }
        self.held(self.s3.get(key)).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.held(self.s3.put_cas(key, body, expected_etag)).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.held(self.s3.delete(key)).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.held(self.s3.delete_many(keys)).await
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.held(self.s3.delete_cas(key, expected_etag)).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.held(self.s3.list_prefix(prefix)).await
    }

    fn max_list_bytes(&self) -> u64 {
        self.s3.max_list_bytes()
    }

    async fn hides_nested_keys(&self) -> Result<bool> {
        self.held(self.s3.hides_nested_keys()).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.held(self.s3.get_range(key, offset, len)).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.held(self.s3.put_stream(key, source)).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.held(self.s3.get_stream(key, dest)).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream_to(&self, key: &str, dest: &mut (dyn tokio::io::AsyncWrite + Send + Unpin)) -> Result<()> {
        self.held(self.s3.get_stream_to(key, dest)).await
    }

    fn evict(&self, key: &str) {
        self.s3.evict(key);
    }

    async fn get_uncached(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.held(self.s3.get_uncached(key)).await
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self.s3.as_any()
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        self.held(self.s3.list_page(prefix, after, limit)).await
    }

    fn as_atomic(&self) -> Option<&dyn AtomicBackend> {
        self.s3.as_atomic()
    }

    fn as_range(&self) -> Option<&dyn RangeBackend> {
        self.s3.as_range()
    }

    fn as_spool(&self) -> Option<&SpooledBackend> {
        self.s3.as_spool()
    }
}

/// A commit with a timeout would fail without the store having failed, as it once did with all the tests of this binary
/// running at once.
#[tokio::test(start_paused = true)]
async fn no_time_passes_while_the_fake_is_busy() {
    const BUSY: Duration = Duration::from_secs(2);
    // Of its own, as the others are shared with the rest of the tests. A runtime can't be dropped in another one.
    let server: &Runtime = Box::leak(Box::new(server()));
    let fake = server.spawn(start()).await.unwrap();
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join(ADDRESS), fake.addr.to_string()).unwrap();
    let params = LocalParams::new(directory.path().to_string_lossy().into_owned(), LocalEngine::Redb);
    let backend = LocalBackend::new(&params);
    assert_eq!(backend.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);

    let (real, paused) = (std::time::Instant::now(), tokio::time::Instant::now());
    let (begins, begun) = mpsc::channel();
    server.spawn(async move {
        begins.send(()).unwrap();
        std::thread::sleep(BUSY);
    });
    begun.recv().unwrap();
    assert_eq!(backend.get("k").await.unwrap().0, b"v");
    assert!(real.elapsed() >= BUSY);
    assert!(paused.elapsed() < BUSY / 4, "{:?}", paused.elapsed());
}
