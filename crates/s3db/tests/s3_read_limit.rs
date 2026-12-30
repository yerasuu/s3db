//! How much of an answer the S3 driver takes into memory, whatever the endpoint says or sends.

use s3db::backend::is_permanent;
use s3db::{Backend, BackendConfig, ErrorKind, build_backend};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;

const MIB: usize = 1024 * 1024;
/// The lowest one that can be configured.
const LIMIT: usize = 32 * MIB;

/// How the length of a body of `usize` bytes is given.
#[derive(Clone, Copy)]
enum Length {
    Declared,
    Unknown,
    /// Along with this one, which is wrong.
    Lie(usize),
}

/// Answers every request with an object of `size` bytes, of which it only sends the first `sent`, and then nothing more
/// until the client leaves: one that wants the rest gets another error, for a transfer that doesn't move. How much of
/// it a client reads can't be told from how much could be sent, as the system takes tens of megabytes on its own.
fn serve(size: usize, sent: usize, length: Length) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            std::thread::spawn(move || answer(socket.unwrap(), size, sent, length));
        }
    });
    endpoint
}

fn answer(mut socket: TcpStream, size: usize, sent: usize, length: Length) -> Option<()> {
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
    for part in vec![7; sent].chunks(MIB) {
        match length {
            Length::Declared => socket.write_all(part).ok()?,
            _ => {
                write!(socket, "{:x}\r\n", part.len()).ok()?;
                socket.write_all(part).ok()?;
                socket.write_all(b"\r\n").ok()?;
            }
        }
    }
    if sent < size {
        // Ends when the client closes the connection.
        socket.read_exact(&mut byte).ok()?;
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
    let endpoint = serve(LIMIT + 1, 0, Length::Declared);
    let error = connect(&endpoint).get("k").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    // Or a retry would download it again, as far as it got.
    assert!(is_permanent(&error), "{error:#}");
    assert!(format!("{error:#}").contains("max_get_bytes"), "{error:#}");
}

#[tokio::test]
async fn the_limit_holds_whatever_length_the_server_gives() {
    for length in [Length::Unknown, Length::Lie(5)] {
        let endpoint = serve(3 * LIMIT, LIMIT + 1, length);
        let error = connect(&endpoint).get("k").await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    }
}

#[tokio::test]
async fn an_object_as_large_as_the_limit_is_read() {
    for length in [Length::Declared, Length::Unknown] {
        let endpoint = serve(LIMIT, LIMIT, length);
        let (body, etag) = connect(&endpoint).get("k").await.unwrap();
        assert!(body == vec![7; LIMIT]);
        assert_eq!(etag.as_deref(), Some("\"1\""));
    }
}

#[tokio::test]
async fn a_limit_that_is_raised_lets_a_larger_object_through() {
    let endpoint = serve(LIMIT + 1, LIMIT + 1, Length::Declared);
    assert!(connect(&endpoint).get("k").await.is_err());
    let raised = build_backend(&config(&endpoint, &format!("max_get_bytes = {}", LIMIT + 1))).unwrap();
    assert_eq!(raised.get("k").await.unwrap().0.len(), LIMIT + 1);
}

/// Without a server that cuts it, a range is the whole object.
#[tokio::test]
async fn a_range_takes_no_more_than_was_asked_for() {
    for (length, sent) in [(Length::Declared, 0), (Length::Unknown, 11)] {
        let endpoint = serve(3 * LIMIT, sent, length);
        let error = connect(&endpoint).get_range("k", 0, 10).await.unwrap_err();
        assert!(format!("{error:#}").contains("more than the 10 bytes"), "{error:#}");
    }
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_download_to_a_file_has_no_limit() {
    let endpoint = serve(LIMIT + 1, LIMIT + 1, Length::Declared);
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
