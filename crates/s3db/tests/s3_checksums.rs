//! What the `s3` driver does with a download that isn't what the checksum of the store is of.

use s3db::backend::is_permanent;
use s3db::{Backend, ErrorKind, RetryBackend, S3Backend, S3Params};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const BODY: &[u8; 9] = b"123456789";
/// What every description of the CRC32 gives as the one of those digits.
const CRC32: &str = "y/Q5Jg==";

/// Answers every `GET` with [`BODY`], damaged on its way the first `damaged` times. The counter is of the requests.
fn serve(damaged: usize) -> (S3Backend, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut params = S3Params::new("b", "AKIDEXAMPLE", "secret".to_string().into());
    params.endpoint_url = Some(format!("http://{}", listener.local_addr().unwrap()));
    params.path_style = true;
    params.allow_insecure_http = true;
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&requests);
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            // One that the client closes unused is no request.
            let _ = answer(socket.unwrap(), damaged, &counter);
        }
    });
    (S3Backend::new(&params).unwrap(), requests)
}

fn answer(mut socket: TcpStream, damaged: usize, requests: &AtomicUsize) -> Option<()> {
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") {
        socket.read_exact(&mut byte).ok()?;
        head.push(byte[0]);
    }
    let mut body = *BODY;
    if requests.fetch_add(1, Ordering::SeqCst) < damaged {
        body[0] ^= 1;
    }
    let head = format!(
        "HTTP/1.1 200 OK\r\nETag: \"1\"\r\nConnection: close\r\nx-amz-checksum-crc32: {CRC32}\r\n\
         Content-Length: {}\r\n\r\n",
        body.len()
    );
    socket.write_all(head.as_bytes()).ok()?;
    socket.write_all(&body).ok()
}

#[track_caller]
fn assert_damaged(error: &anyhow::Error) {
    assert_eq!(ErrorKind::of(error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(!is_permanent(error), "{error:#}");
}

#[tokio::test]
async fn a_damaged_download_is_not_returned_and_is_repeated() {
    let (s3, requests) = serve(1);
    assert_damaged(&s3.get("k").await.unwrap_err());
    assert_eq!(requests.load(Ordering::SeqCst), 1);

    let (s3, requests) = serve(1);
    let s3 = RetryBackend::new(Arc::new(s3), 2, Duration::from_millis(1));
    assert_eq!(s3.get("k").await.unwrap().0, BODY);
    assert_eq!(requests.load(Ordering::SeqCst), 2);
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_damaged_download_to_a_file_is_repeated_by_the_driver() {
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("dest");
    std::fs::write(&dest, "old").unwrap();

    let (s3, requests) = serve(usize::MAX);
    assert_damaged(&s3.get_stream("k", &dest).await.unwrap_err());
    assert_eq!(requests.load(Ordering::SeqCst), 4);
    assert_eq!(std::fs::read(&dest).unwrap(), b"old");

    let (s3, requests) = serve(1);
    s3.get_stream("k", &dest).await.unwrap();
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    assert_eq!(std::fs::read(&dest).unwrap(), BODY);
}

/// What these got can't be taken back.
#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_damaged_download_to_a_writer_or_a_device_is_not_repeated() {
    let (s3, requests) = serve(1);
    assert_damaged(&s3.get_stream_to("k", &mut Vec::new()).await.unwrap_err());
    assert_eq!(requests.load(Ordering::SeqCst), 1);

    let (s3, requests) = serve(1);
    let device = std::path::Path::new("/dev/null");
    assert_damaged(&s3.get_stream("k", device).await.unwrap_err());
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}
