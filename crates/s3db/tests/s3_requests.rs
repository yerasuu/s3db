//! What the S3 driver puts on the wire, against a local server that answers
//! whatever each test needs.

use s3db::config::S3Params;
use s3db::resilience::RetryBackend;
use s3db::{Backend, Cas, DeleteOutcome, S3Backend};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// The request lines and bodies the server has been sent.
type Seen = Arc<Mutex<Vec<(String, String)>>>;

/// Answers the `n`th request with `reply(n)`: a status and a body.
async fn server(reply: impl Fn(usize) -> (u16, String) + Send + 'static) -> (S3Backend, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let seen = Seen::default();
    let log = seen.clone();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0u8; 4096];
            let (line, body) = loop {
                let read = stream.read(&mut chunk).await.unwrap();
                assert!(read > 0, "the request ended early");
                request.extend_from_slice(&chunk[..read]);
                let text = String::from_utf8_lossy(&request);
                let Some((head, body)) = text.split_once("\r\n\r\n") else {
                    continue;
                };
                let length = head
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .map_or(0, |(_, value)| value.trim().parse::<usize>().unwrap());
                if body.len() >= length {
                    break (head.lines().next().unwrap().to_string(), body.to_string());
                }
            };
            let n = {
                let mut log = log.lock().unwrap();
                log.push((line, body));
                log.len() - 1
            };
            let (status, body) = reply(n);
            let response = format!(
                "HTTP/1.1 {status} x\r\ncontent-type: application/xml\r\ncontent-length: {}\r\n\
                 connection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    let backend = S3Backend::new(&S3Params {
        bucket: "b".to_string(),
        region: Some("us-east-1".to_string()),
        endpoint_url: Some(format!("http://{address}")),
        access_key_id: "AKIA".to_string(),
        secret_access_key: "s3cret".to_string().into(),
        path_style: true,
        allow_insecure_http: true,
    })
    .unwrap();
    (backend, seen)
}

fn retrying(backend: S3Backend) -> RetryBackend {
    RetryBackend::new(Arc::new(backend), 2, Duration::from_millis(1))
}

fn unavailable(_: usize) -> (u16, String) {
    (503, "<Error><Code>SlowDown</Code></Error>".to_string())
}

#[tokio::test]
async fn a_delete_the_retry_layer_retries_is_not_retried_by_the_driver_too() {
    let (backend, seen) = server(unavailable).await;
    let outcome = retrying(backend).delete("k").await.unwrap();
    assert_eq!(
        outcome,
        DeleteOutcome {
            attempted: 1,
            confirmed: 0
        }
    );
    assert_eq!(seen.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn a_bare_driver_still_retries_a_delete() {
    let (backend, seen) = server(unavailable).await;
    backend.delete("k").await.unwrap();
    assert_eq!(seen.lock().unwrap().len(), 4);
}

/// Runs every kind of buffered read and listing against `backend`, which has to
/// fail them all, and returns how many requests each took.
async fn requests_per_read(backend: &dyn Backend, seen: &Seen) -> [usize; 4] {
    let taken = || std::mem::take(&mut *seen.lock().unwrap()).len();
    assert!(backend.get("k").await.is_err());
    let get = taken();
    assert!(backend.get_range("k", 0, 4).await.is_err());
    let get_range = taken();
    assert!(backend.list_prefix("p/").await.is_err());
    let list_prefix = taken();
    assert!(backend.list_page("p/", None, 10).await.is_err());
    [get, get_range, list_prefix, taken()]
}

#[tokio::test]
async fn a_read_the_retry_layer_retries_is_not_retried_by_the_driver_too() {
    let (backend, seen) = server(unavailable).await;
    assert_eq!(requests_per_read(&retrying(backend), &seen).await, [3; 4]);
}

#[tokio::test]
async fn a_read_nobody_else_retries_is_still_retried_by_the_driver() {
    let (backend, seen) = server(unavailable).await;
    assert_eq!(requests_per_read(&backend, &seen).await, [4; 4]);
    let not_retrying = RetryBackend::new(Arc::new(backend), 0, Duration::from_millis(1));
    assert_eq!(requests_per_read(&not_retrying, &seen).await, [4; 4]);
}

/// The read that settles whether a write with a lost reply had landed.
#[tokio::test]
async fn the_read_confirming_a_write_is_not_retried_by_the_driver_too() {
    let (backend, seen) = server(|n| match n {
        0 => unavailable(n),
        1 => (412, "<Error><Code>PreconditionFailed</Code></Error>".to_string()),
        _ => unavailable(n),
    })
    .await;
    let written = retrying(backend).put_cas("k", b"v".to_vec(), None).await.unwrap();
    assert_eq!(written, Cas::Conflict);
    // Two writes and three reads.
    assert_eq!(seen.lock().unwrap().len(), 5);
}

#[tokio::test]
async fn a_failed_later_page_does_not_start_the_listing_again() {
    let (backend, seen) = server(|n| match n {
        0 => (
            200,
            "<ListBucketResult><IsTruncated>true</IsTruncated>\
             <NextContinuationToken>next</NextContinuationToken>\
             <Contents><Key>p/a</Key><Size>3</Size></Contents></ListBucketResult>"
                .to_string(),
        ),
        1 => unavailable(n),
        _ => (200, listing("", "p/b")),
    })
    .await;
    let listed = retrying(backend).list_prefix("p/").await.unwrap();
    assert_eq!(listed, [("p/a".to_string(), 3), ("p/b".to_string(), 3)]);
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 3);
    assert!(seen[2].0.contains("continuation-token=next"), "{}", seen[2].0);
}

#[tokio::test]
async fn a_retried_batch_delete_sends_only_the_keys_that_failed() {
    let (backend, seen) = server(|n| {
        let result = if n == 0 {
            "<Deleted><Key>first</Key></Deleted><Error><Key>second</Key><Code>InternalError</Code></Error>"
        } else {
            "<Deleted><Key>second</Key></Deleted>"
        };
        (200, format!("<DeleteResult>{result}</DeleteResult>"))
    })
    .await;
    let keys = ["first".to_string(), "second".to_string()];
    let outcome = retrying(backend).delete_many(&keys).await.unwrap();
    assert_eq!(
        outcome,
        DeleteOutcome {
            attempted: 2,
            confirmed: 2
        }
    );
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert!(seen[1].1.contains("<Key>second</Key>"), "{}", seen[1].1);
    assert!(!seen[1].1.contains("first"), "{}", seen[1].1);
}

fn listing(encoding: &str, key: &str) -> String {
    format!(
        "<ListBucketResult><IsTruncated>false</IsTruncated>{encoding}\
         <Contents><Key>{key}</Key><Size>3</Size></Contents></ListBucketResult>"
    )
}

#[tokio::test]
async fn a_listing_asks_for_encoded_keys_and_decodes_them() {
    let (backend, seen) = server(|_| {
        let body = listing("<EncodingType>url</EncodingType>", "p/a+b%2B%EF%BF%BF");
        (200, body)
    })
    .await;
    let listed = backend.list_prefix("p/").await.unwrap();
    assert_eq!(listed, [("p/a b+\u{ffff}".to_string(), 3)]);
    let line = &seen.lock().unwrap()[0].0;
    assert!(line.contains("encoding-type=url"), "{line}");
}

#[tokio::test]
async fn a_listing_an_endpoint_did_not_encode_is_taken_as_it_comes() {
    let (backend, _) = server(|_| (200, listing("", "p/100%+"))).await;
    let page = backend.list_page("p/", None, 10).await.unwrap();
    assert_eq!(page.entries, [("p/100%+".to_string(), 3)]);
}
