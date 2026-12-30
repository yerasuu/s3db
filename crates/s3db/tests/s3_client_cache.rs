//! When the S3 driver drops the client it keeps for each runtime, told by the only thing that shows from outside:
//! its connections are closed.

use s3db::config::S3Params;
use s3db::{Backend, S3Backend};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tokio::runtime::{Builder, Runtime};

/// How many runtimes have their client kept at most.
const KEPT_CLIENTS: usize = 512;

/// A connection that was asked for `key` first.
struct Connection {
    key: String,
    is_closed: Arc<AtomicBool>,
}

/// Keeps its connections open for as long as the client does.
#[derive(Clone, Default)]
struct Server(Arc<Mutex<Vec<Connection>>>);

impl Server {
    fn start() -> (Self, Arc<S3Backend>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = Server::default();
        let connections = server.clone();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let connections = connections.clone();
                thread::spawn(move || connections.serve(stream.unwrap()));
            }
        });
        let mut params = S3Params::new("bucket", "test", "test".to_string().into());
        params.region = Some("us-east-1".into());
        params.endpoint_url = Some(format!("http://{address}"));
        params.path_style = true;
        params.allow_insecure_http = true;
        (server, Arc::new(S3Backend::new(&params).unwrap()))
    }

    fn serve(&self, mut stream: TcpStream) {
        let is_closed = Arc::new(AtomicBool::new(false));
        let mut is_listed = false;
        let mut request = Vec::new();
        let mut chunk = [0; 4096];
        loop {
            let read = stream.read(&mut chunk).unwrap_or(0);
            if read == 0 {
                break;
            }
            request.extend_from_slice(&chunk[..read]);
            // Only reads are sent here, which have no body.
            if !request.ends_with(b"\r\n\r\n") {
                continue;
            }
            if !is_listed {
                let line = String::from_utf8_lossy(&request);
                let path = line.split([' ', '?']).nth(1).unwrap_or_default();
                self.0.lock().unwrap().push(Connection {
                    key: path.rsplit('/').next().unwrap_or_default().to_string(),
                    is_closed: is_closed.clone(),
                });
                is_listed = true;
            }
            request.clear();
            let response = b"HTTP/1.1 200 x\r\ncontent-length: 1\r\netag: \"1\"\r\n\r\nx";
            if stream.write_all(response).is_err() {
                break;
            }
        }
        is_closed.store(true, Ordering::SeqCst);
    }

    /// The one connection that `key` was asked for on.
    fn connection(&self, key: &str) -> Arc<AtomicBool> {
        let connections = self.0.lock().unwrap();
        let mut found = connections.iter().filter(|connection| connection.key == key);
        let connection = found.next().expect("no connection asked for it");
        assert!(
            found.next().is_none(),
            "{key} was asked for on more than one connection"
        );
        connection.is_closed.clone()
    }
}

/// With a thread of its own, which goes on with its connections while the test uses other runtimes.
fn driven() -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

fn get(runtime: &Runtime, store: &S3Backend, key: &str) {
    assert_eq!(runtime.block_on(store.get(key)).unwrap().0, b"x");
}

fn closes(is_closed: &AtomicBool) -> bool {
    let until = Instant::now() + Duration::from_secs(10);
    while !is_closed.load(Ordering::SeqCst) && Instant::now() < until {
        thread::sleep(Duration::from_millis(10));
    }
    is_closed.load(Ordering::SeqCst)
}

fn get_once(store: &S3Backend) {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    get(&runtime, store, "other");
}

#[test]
fn one_client_more_than_are_kept_drops_the_least_recently_used_one() {
    let (server, store) = Server::start();
    let (first, second) = (driven(), driven());
    get(&first, &store, "first");
    get(&second, &store, "second");
    for _ in 2..KEPT_CLIENTS {
        get_once(&store);
    }
    let (of_first, of_second) = (server.connection("first"), server.connection("second"));
    assert!(!of_first.load(Ordering::SeqCst) && !of_second.load(Ordering::SeqCst));
    get_once(&store);
    assert!(closes(&of_first), "a client over the cap is still kept");
    assert!(!of_second.load(Ordering::SeqCst), "more than one client was dropped");
}

/// The HTTP client closes an idle connection too, at the first check of every 90 s that finds it idle for that
/// long. One that was used a while after the first check was set up outlives its 90 s until the second, at 180 s,
/// which leaves time to see that it is the cache that drops it.
#[test]
fn a_client_unused_for_90_seconds_is_dropped() {
    let (server, store) = Server::start();
    let (idle, used, other) = (driven(), driven(), driven());
    let start = Instant::now();
    let wait_until = |seconds| thread::sleep(Duration::from_secs(seconds).saturating_sub(start.elapsed()));
    get(&idle, &store, "idle");
    wait_until(5);
    get(&idle, &store, "idle");
    wait_until(60);
    get(&used, &store, "used");
    wait_until(97);
    let (of_idle, of_used) = (server.connection("idle"), server.connection("used"));
    assert!(!of_idle.load(Ordering::SeqCst), "closed before the cache had a say");
    get(&other, &store, "other");
    assert!(closes(&of_idle), "an idle client is still kept");
    assert!(!of_used.load(Ordering::SeqCst), "a client in use was dropped");
    assert!(
        start.elapsed() < Duration::from_secs(170),
        "too slow to tell who closed it"
    );
}
