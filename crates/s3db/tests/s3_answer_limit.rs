//! How much the S3 driver takes into memory of the answers that aren't objects: listings, batch deletes and errors.

use s3db::backend::is_permanent;
use s3db::{Backend, BackendConfig, ErrorKind, RetryBackend, S3Params, build_backend};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::{Duration, Instant};

const MIB: usize = 1024 * 1024;
/// What is allowed for a page of a listing and for the answer to a batch delete.
const KEYS_LIMIT: usize = 8 * MIB;
/// What is allowed for any other answer.
const OTHER_LIMIT: usize = MIB;
/// Far more than it takes, and less than the client gives a server that doesn't finish its answer.
const PROMPT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug)]
enum Length {
    Declared,
    Unknown,
}

const LENGTHS: [Length; 2] = [Length::Declared, Length::Unknown];

/// Gives every request the same answer.
fn serve(status: u16, length: Length, body: Vec<u8>) -> Arc<dyn Backend> {
    serve_part(status, length, body.len(), body)
}

/// Answers with more than `limit` bytes, but sends no more than what a client needs to know that, and then nothing
/// until it leaves: one that wants the rest waits. How much of an answer a client reads can't be told from how much
/// could be sent, as the system takes tens of megabytes on its own.
fn serve_without_end(status: u16, length: Length, limit: usize) -> Arc<dyn Backend> {
    let sent = match length {
        Length::Declared => 0,
        Length::Unknown => limit + 1,
    };
    serve_part(status, length, limit + 2, vec![b' '; sent])
}

/// An answer of `size` bytes that stops after those of `body`.
fn serve_part(status: u16, length: Length, size: usize, body: Vec<u8>) -> Arc<dyn Backend> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut params = S3Params::new("b", "AKIDEXAMPLE", "secret".to_string().into());
    params.endpoint_url = Some(format!("http://{}", listener.local_addr().unwrap()));
    params.path_style = true;
    params.allow_insecure_http = true;
    let body = Arc::new(body);
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let body = Arc::clone(&body);
            std::thread::spawn(move || answer(socket.unwrap(), status, length, size, &body));
        }
    });
    let s3 = build_backend(&BackendConfig::S3(params)).unwrap();
    // Under it each request is sent once.
    Arc::new(RetryBackend::new(s3, 0, Duration::from_millis(1)))
}

fn answer(mut socket: TcpStream, status: u16, length: Length, size: usize, body: &[u8]) -> Option<()> {
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") {
        socket.read_exact(&mut byte).ok()?;
        head.push(byte[0]);
    }
    let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
    let declared = head.lines().find_map(|line| line.strip_prefix("content-length: "));
    let mut request = vec![0; declared.map_or(0, |length| length.parse().unwrap())];
    socket.read_exact(&mut request).ok()?;
    let framing = match length {
        Length::Declared => format!("Content-Length: {size}"),
        Length::Unknown => "Transfer-Encoding: chunked".to_string(),
    };
    let head = format!("HTTP/1.1 {status} Status\r\nConnection: close\r\n{framing}\r\n\r\n");
    socket.write_all(head.as_bytes()).ok()?;
    for part in body.chunks(MIB) {
        match length {
            Length::Declared => socket.write_all(part).ok()?,
            Length::Unknown => {
                write!(socket, "{:x}\r\n", part.len()).ok()?;
                socket.write_all(part).ok()?;
                socket.write_all(b"\r\n").ok()?;
            }
        }
    }
    if body.len() < size {
        // Ends when the client closes the connection.
        socket.read_exact(&mut byte).ok()?;
    }
    if matches!(length, Length::Unknown) {
        socket.write_all(b"0\r\n\r\n").ok()?;
    }
    Some(())
}

#[tokio::test]
async fn a_listing_without_end_is_an_error_and_is_not_read() {
    for length in LENGTHS {
        let s3 = serve_without_end(200, length, KEYS_LIMIT);
        for error in [
            s3.list_prefix("p/").await.unwrap_err(),
            s3.list_page("p/", None, 10).await.unwrap_err(),
        ] {
            assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
            assert!(format!("{error:#}").contains("the most that is read"), "{error:#}");
        }
    }
}

/// Each element takes many times its text once the SDK has parsed it: 8 MiB of the shortest ones, some 190 MiB.
#[tokio::test]
async fn a_page_of_more_elements_than_a_thousand_keys_have_is_an_error() {
    for element in ["<Contents/>", "<Contents></Contents>", "<CommonPrefixes/>"] {
        let entries = element.repeat(100_000);
        let page = format!("<ListBucketResult><IsTruncated>false</IsTruncated>{entries}</ListBucketResult>");
        let s3 = serve(200, Length::Unknown, page.into_bytes());
        let error = s3.list_prefix("").await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{element}: {error:#}");
    }
    let answer = format!("<DeleteResult>{}</DeleteResult>", "<Error/>".repeat(100_000));
    let s3 = serve(200, Length::Unknown, answer.into_bytes());
    let error = s3.delete_many(&["k".to_string()]).await.unwrap_err();
    assert!(!is_permanent(&error), "{error:#}");
}

/// Of an endpoint that takes no notice of `encoding-type=url`, each key as long as it gets in XML.
#[tokio::test]
async fn the_longest_page_that_s3_can_send_is_read() {
    let key = |at: usize| format!("{at:04}{}", "\"".repeat(1020));
    let entries: String = (0..1000)
        .map(|at| {
            let key = key(at).replace('"', "&quot;");
            format!(
                "<Contents><Key>{key}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>\
                 <ETag>&quot;0123456789abcdef0123456789abcdef&quot;</ETag><Size>7</Size>\
                 <StorageClass>STANDARD</StorageClass>{}</Contents>",
                concat!(
                    "<ChecksumAlgorithm>CRC32</ChecksumAlgorithm><ChecksumType>FULL_OBJECT</ChecksumType>",
                    "<Owner><ID>1</ID><DisplayName>o</DisplayName></Owner>",
                    "<RestoreStatus><IsRestoreInProgress>false</IsRestoreInProgress>",
                    "<RestoreExpiryDate>2026-01-01T00:00:00.000Z</RestoreExpiryDate></RestoreStatus>",
                )
            )
        })
        .collect();
    let page = format!("<ListBucketResult><IsTruncated>false</IsTruncated>{entries}</ListBucketResult>");
    let s3 = serve(200, Length::Declared, page.into_bytes());
    let listed = s3.list_prefix("").await.unwrap();
    assert_eq!(listed.len(), 1000);
    assert_eq!(listed[999], (key(999), 7));
}

#[tokio::test]
async fn an_error_without_end_is_not_read() {
    for status in [403, 404, 409, 503] {
        for length in LENGTHS {
            let s3 = serve_without_end(status, length, OTHER_LIMIT);
            let started = Instant::now();
            let context = format!("{status} {length:?}");
            // Nor taken for the answer that the key isn't there: it may be the bucket that isn't.
            let error = s3.get("k").await.unwrap_err();
            assert_eq!(is_permanent(&error), status == 403, "{context}: {error:#}");
            s3.list_prefix("").await.unwrap_err();
            s3.get_range("k", 0, 1).await.unwrap_err();
            s3.delete_many(&["k".to_string()]).await.unwrap_err();
            assert_eq!(s3.delete("k").await.unwrap().confirmed, 0, "{context}");
            assert!(started.elapsed() < PROMPT, "{context}: it waited for the rest");
        }
    }
}

/// It may have deleted the objects, which a permanent error would deny.
#[tokio::test]
async fn a_batch_delete_with_an_answer_too_long_is_in_doubt() {
    let s3 = serve_without_end(200, Length::Unknown, KEYS_LIMIT);
    let error = s3.delete_many(&["k".to_string()]).await.unwrap_err();
    assert!(!is_permanent(&error), "{error:#}");
    assert!(format!("{error:#}").contains("the most that is read"), "{error:#}");
}

#[tokio::test]
async fn a_long_error_within_the_limit_is_told_apart() {
    let body = format!(
        "<Error><Code>NoSuchKey</Code><Message>{}</Message></Error>",
        "x".repeat(MIB / 2)
    );
    let s3 = serve(404, Length::Unknown, body.into_bytes());
    assert_eq!(s3.get("k").await.unwrap(), (Vec::new(), None));
}
