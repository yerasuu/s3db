//! How much of an answer the S3 driver takes into memory, whatever the endpoint says or sends.

use s3db::backend::is_permanent;
use s3db::{Backend, BackendConfig, ErrorKind, build_backend};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const MIB: usize = 1024 * 1024;
/// The lowest one that can be configured.
const LIMIT: usize = 32 * MIB;
/// How much the client is allowed not to want and still be sent: what fits in the buffers of a connection.
const BUFFERED: usize = 16 * MIB;

/// How the length of a body of `usize` bytes is given.
#[derive(Clone, Copy)]
enum Length {
    Declared,
    Unknown,
    /// Along with this one, which is wrong.
    Lie(usize),
}

/// Answers every `GET` with that many bytes, and any other request with nothing. The counter is of the bytes that were
/// taken off its hands.
fn serve(size: usize, length: Length) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let sent = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&sent);
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let counter = Arc::clone(&counter);
            std::thread::spawn(move || answer(socket.unwrap(), size, length, &counter));
        }
    });
    (endpoint, sent)
}

fn answer(mut socket: TcpStream, size: usize, length: Length, sent: &AtomicUsize) -> Option<()> {
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") {
        socket.read_exact(&mut byte).ok()?;
        head.push(byte[0]);
    }
    let framing = match length {
        Length::Declared => format!("Content-Length: {size}"),
        Length::Unknown => "Transfer-Encoding: chunked".to_string(),
        Length::Lie(said) => format!("Content-Length: {said}\r\nTransfer-Encoding: chunked"),
    };
    let head = format!("HTTP/1.1 200 OK\r\nETag: \"1\"\r\nConnection: close\r\n{framing}\r\n\r\n");
    socket.write_all(head.as_bytes()).ok()?;
    let part = vec![7; MIB];
    let mut left = size;
    while left > 0 {
        let part = &part[..left.min(MIB)];
        match length {
            Length::Declared => socket.write_all(part).ok()?,
            _ => {
                write!(socket, "{:x}\r\n", part.len()).ok()?;
                socket.write_all(part).ok()?;
                socket.write_all(b"\r\n").ok()?;
            }
        }
        sent.fetch_add(part.len(), Ordering::SeqCst);
        left -= part.len();
    }
    if !matches!(length, Length::Declared) {
        socket.write_all(b"0\r\n\r\n").ok()?;
    }
    Some(())
}

fn config(endpoint: &str, more: &str) -> BackendConfig {
    let text = format!(
        "driver = 's3'\nbucket = 'b'\naccess_key_id = 'AKIDEXAMPLE'\nsecret_access_key = 'secret'\n\
         endpoint_url = '{endpoint}'\npath_style = true\nallow_insecure_http = true\n{more}"
    );
    toml::from_str(&text).unwrap()
}

fn connect(endpoint: &str) -> Arc<dyn Backend> {
    build_backend(&config(endpoint, &format!("max_get_bytes = {LIMIT}"))).unwrap()
}

#[tokio::test]
async fn an_object_over_the_limit_is_an_error_and_is_not_downloaded() {
    let (endpoint, sent) = serve(3 * LIMIT, Length::Declared);
    let error = connect(&endpoint).get("k").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    // Or a retry would download it again, as far as it got.
    assert!(is_permanent(&error), "{error:#}");
    assert!(format!("{error:#}").contains("max_get_bytes"), "{error:#}");
    let sent = sent.load(Ordering::SeqCst);
    assert!(sent < BUFFERED, "{sent}");
}

#[tokio::test]
async fn the_limit_holds_whatever_length_the_server_gives() {
    for length in [Length::Unknown, Length::Lie(5)] {
        let (endpoint, sent) = serve(3 * LIMIT, length);
        let error = connect(&endpoint).get("k").await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        let sent = sent.load(Ordering::SeqCst);
        assert!(sent < LIMIT + BUFFERED, "{sent}");
    }
}

#[tokio::test]
async fn an_object_as_large_as_the_limit_is_read() {
    for length in [Length::Declared, Length::Unknown] {
        let (endpoint, _) = serve(LIMIT, length);
        let (body, etag) = connect(&endpoint).get("k").await.unwrap();
        assert!(body == vec![7; LIMIT]);
        assert_eq!(etag.as_deref(), Some("\"1\""));
    }
}

#[tokio::test]
async fn a_limit_that_is_raised_lets_a_larger_object_through() {
    let (endpoint, _) = serve(LIMIT + 1, Length::Declared);
    assert!(connect(&endpoint).get("k").await.is_err());
    let raised = build_backend(&config(&endpoint, &format!("max_get_bytes = {}", LIMIT + 1))).unwrap();
    assert_eq!(raised.get("k").await.unwrap().0.len(), LIMIT + 1);
}

/// Without a server that cuts it, a range is the whole object.
#[tokio::test]
async fn a_range_takes_no_more_than_was_asked_for() {
    for length in [Length::Declared, Length::Unknown] {
        let (endpoint, sent) = serve(3 * LIMIT, length);
        assert!(connect(&endpoint).get_range("k", 0, 10).await.is_err());
        let sent = sent.load(Ordering::SeqCst);
        assert!(sent < BUFFERED, "{sent}");
    }
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_download_to_a_file_has_no_limit() {
    let (endpoint, _) = serve(LIMIT + 1, Length::Declared);
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("dest");
    connect(&endpoint).get_stream("k", &dest).await.unwrap();
    assert_eq!(std::fs::metadata(&dest).unwrap().len(), LIMIT as u64 + 1);
}

/// Below that some of what this crate stores couldn't be read back.
#[test]
fn a_limit_too_low_for_the_objects_of_this_crate_is_refused() {
    let r2 = "driver = 'r2'\nbucket = 'b'\naccount_id = 'a'\naccess_key_id = 'k'\nsecret_access_key = 's'\n";
    for (low, accepted) in [(0, false), (LIMIT - 1, false), (LIMIT, true)] {
        let limit = format!("max_get_bytes = {low}");
        for config in [
            config("http://127.0.0.1:1", &limit),
            toml::from_str(&(r2.to_string() + &limit)).unwrap(),
        ] {
            let built = build_backend(&config);
            assert_eq!(built.is_ok(), accepted, "{low}");
            if let Err(error) = built {
                assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
            }
        }
    }
}
