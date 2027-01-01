//! What `Backend::put_stream` takes as a source: a regular file that has the length it says, from its first byte to the
//! last one sent. Anything else would be stored cut short, or empty, and reported as stored.
#![cfg(feature = "streaming")]
#![allow(deprecated)]

use s3db::{
    Backend, CacheConfig, CachedBackend, Cas, ErrorKind, InMemoryMetrics, LocalBackend, LocalEngine, LocalParams,
    RequestCache, ResilienceConfig, RetryBackend, S3Backend, S3Params, SpooledBackend, ThrottledBackend,
    build_resilient_backend,
};
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Far more than a call takes that doesn't wait for anybody.
const PATIENCE: Duration = Duration::from_secs(20);
/// More than the client and the sockets can have taken before the server reads the body.
const LARGE: u64 = 64 << 20;

fn local(root: &Path, engine: LocalEngine) -> Arc<dyn Backend> {
    let root = root.to_string_lossy().into_owned();
    Arc::new(LocalBackend::new(&LocalParams::new(root, engine)))
}

/// Every driver there is without a server, and every wrapper over one of them.
fn backends(dir: &Path) -> Vec<(&'static str, Arc<dyn Backend>)> {
    let under = |name: &str| local(&dir.join(name), LocalEngine::Files);
    let mut config = ResilienceConfig::default();
    config.local_dir = dir.join("resilient");
    let metrics = Arc::new(InMemoryMetrics::default());
    vec![
        ("files", under("files")),
        ("redb", local(&dir.join("redb"), LocalEngine::Redb)),
        (
            "retry",
            Arc::new(RetryBackend::new(under("retry"), 3, Duration::from_millis(1))),
        ),
        (
            "throttled",
            Arc::new(ThrottledBackend::new(under("throttled"), &ResilienceConfig::default())),
        ),
        (
            "cached",
            Arc::new(CachedBackend::new(under("cached"), CacheConfig::default())),
        ),
        ("request cache", Arc::new(RequestCache::new(under("request")))),
        (
            "spooled",
            Arc::new(SpooledBackend::new(under("spooled"), dir.join("spool"))),
        ),
        (
            "resilient",
            build_resilient_backend(under("inner"), config, metrics).backend,
        ),
    ]
}

fn mkfifo(path: &Path) {
    let made = std::process::Command::new("mkfifo").arg(path).status().unwrap();
    assert!(made.success());
}

/// The error of uploading `source`, which must come without waiting for anybody.
async fn refusal(backend: &Arc<dyn Backend>, source: &Path) -> anyhow::Error {
    let (uploading, path) = (Arc::clone(backend), source.to_path_buf());
    let call = tokio::spawn(async move { uploading.put_stream("k", &path).await });
    let Ok(ended) = tokio::time::timeout(PATIENCE, call).await else {
        // Lets whoever waits for a writer go, or the test would never end.
        drop(OpenOptions::new().read(true).write(true).open(source));
        panic!("{backend:?} waits for {}", source.display());
    };
    ended
        .unwrap()
        .expect_err(&format!("{backend:?} took {}", source.display()))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_source_that_is_not_a_regular_file_is_refused_and_stores_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (pipe, socket) = (dir.path().join("pipe"), dir.path().join("socket"));
    mkfifo(&pipe);
    let _listening = UnixListener::bind(&socket).unwrap();
    let sources = [pipe, socket, PathBuf::from("/dev/null"), dir.path().to_path_buf()];
    for (name, backend) in backends(dir.path()) {
        assert_eq!(backend.put_cas("k", b"old".to_vec(), None).await.unwrap(), Cas::Ok);
        for source in &sources {
            let error = refusal(&backend, source).await;
            assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{name}: {error:#}");
            assert_eq!(
                backend.get("k").await.unwrap().0,
                b"old",
                "{name}: {}",
                source.display()
            );
        }
    }
}

/// A pipe that has something to say is no better: its length is not known before it ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_pipe_with_a_writer_is_refused_too() {
    let dir = tempfile::tempdir().unwrap();
    let pipe = dir.path().join("pipe");
    mkfifo(&pipe);
    let mut writer = OpenOptions::new().read(true).write(true).open(&pipe).unwrap();
    writer.write_all(b"piped").unwrap();
    for (name, backend) in backends(dir.path()) {
        let error = refusal(&backend, &pipe).await;
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{name}: {error:#}");
    }
}

/// `/proc` has regular files that say they are empty.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_is_longer_than_it_says_is_not_stored() {
    let dir = tempfile::tempdir().unwrap();
    let source = Path::new("/proc/self/status");
    for (name, backend) in backends(dir.path()) {
        let error = refusal(&backend, source).await;
        assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{name}: {error:#}");
        assert_eq!(backend.get("k").await.unwrap().1, None, "{name}");
    }
    let server = Server::start(|| {});
    let s3: Arc<dyn Backend> = Arc::new(server.backend());
    let error = refusal(&s3, source).await;
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
    assert!(server.uploads().is_empty());
}

#[tokio::test]
async fn s3_refuses_a_source_that_is_not_a_regular_file_before_any_request() {
    let dir = tempfile::tempdir().unwrap();
    let pipe = dir.path().join("pipe");
    mkfifo(&pipe);
    let server = Server::start(|| {});
    let s3: Arc<dyn Backend> = Arc::new(server.backend());
    for source in [&pipe, Path::new("/dev/null"), dir.path()] {
        let error = refusal(&s3, source).await;
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
    }
    assert!(server.uploads().is_empty());
}

/// Uploads a file that `change` changes once the server has the head of the request, and before it reads the body.
async fn upload_a_changing_file(change: impl Fn(&File) + Send + Sync + 'static) {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    File::create(&source).unwrap().set_len(LARGE).unwrap();
    let file = OpenOptions::new().write(true).open(&source).unwrap();
    let server = Server::start(move || change(&file));
    let s3: Arc<dyn Backend> = Arc::new(server.backend());
    let error = refusal(&s3, &source).await;
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
    let uploads = server.uploads();
    assert!(!uploads.is_empty());
    // An upload that the server never got whole stores nothing.
    assert!(uploads.iter().all(|whole| !whole), "{uploads:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_grows_while_it_is_sent_is_not_stored_cut_short() {
    upload_a_changing_file(|file| file.set_len(LARGE + 1).unwrap()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_shrinks_while_it_is_sent_is_not_stored() {
    upload_a_changing_file(|file| file.set_len(LARGE / 2).unwrap()).await;
}

/// An S3 that takes uploads, and tells which of them it got whole.
struct Server {
    address: std::net::SocketAddr,
    /// One per `PUT`: whether its whole body arrived.
    uploads: Arc<Mutex<Vec<bool>>>,
}

impl Server {
    fn start(meanwhile: impl Fn() + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let server = Server {
            address: listener.local_addr().unwrap(),
            uploads: Arc::default(),
        };
        let (uploads, meanwhile) = (Arc::clone(&server.uploads), Arc::new(meanwhile));
        std::thread::spawn(move || {
            let stored = Arc::new(Mutex::new(0));
            for socket in listener.incoming() {
                let (uploads, meanwhile, stored) = (uploads.clone(), meanwhile.clone(), stored.clone());
                std::thread::spawn(move || answer(socket.unwrap(), &uploads, &stored, meanwhile.as_ref()));
            }
        });
        server
    }

    fn backend(&self) -> S3Backend {
        let mut params = S3Params::new("b", "AKIDEXAMPLE", "secret".to_string().into());
        params.endpoint_url = Some(format!("http://{}", self.address));
        params.path_style = true;
        params.allow_insecure_http = true;
        S3Backend::new(&params).unwrap()
    }

    fn uploads(&self) -> Vec<bool> {
        self.uploads.lock().unwrap().clone()
    }
}

fn answer(mut socket: TcpStream, uploads: &Mutex<Vec<bool>>, stored: &Mutex<u64>, meanwhile: &dyn Fn()) -> Option<()> {
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") {
        socket.read_exact(&mut byte).ok()?;
        head.push(byte[0]);
    }
    let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
    let number = |name: &str| -> Option<u64> {
        let value = head
            .lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))?;
        value.trim().parse().ok()
    };
    let response = if head.contains("/.conf/s3-delete-probe/") {
        // The driver's check for conditional writes, which isn't passed: the uploads go without any.
        let length = number("content-length").unwrap_or(0);
        std::io::copy(&mut (&socket).take(length), &mut std::io::sink()).ok()?;
        "HTTP/1.1 200 OK\r\nETag: \"1\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
    } else if head.contains("/.conf/s3-arbitration.json") {
        // Asked for before the first upload: whether the bucket is written in another way.
        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
    } else if head.starts_with("put") {
        let at = {
            let mut uploads = uploads.lock().unwrap();
            uploads.push(false);
            uploads.len() - 1
        };
        if head.contains("expect: 100-continue") {
            socket.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").ok()?;
        }
        meanwhile();
        let length = number("content-length")?;
        let read = std::io::copy(&mut (&socket).take(length), &mut std::io::sink()).ok()?;
        if read < length {
            return None;
        }
        uploads.lock().unwrap()[at] = true;
        *stored.lock().unwrap() = number("x-amz-decoded-content-length").unwrap_or(length);
        "HTTP/1.1 200 OK\r\nETag: \"1\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
    } else {
        let length = *stored.lock().unwrap();
        format!("HTTP/1.1 200 OK\r\nETag: \"1\"\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n")
    };
    socket.write_all(response.as_bytes()).ok()
}
