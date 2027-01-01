//! What the S3 driver puts on the wire, against a local server that answers
//! whatever each test needs.

use s3db::backend::is_permanent;
use s3db::config::S3Params;
use s3db::db::{Database, NewDatabase, Options};
use s3db::resilience::RetryBackend;
use s3db::{Backend, Cas, Cipher, DeleteOutcome, ErrorKind, RecoveryReport, S3Backend, SpooledBackend};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// The request lines and bodies the server has been sent.
type Seen = Arc<Mutex<Vec<(String, String)>>>;

/// Answers the `n`th request with `reply(n)`: a status and a body. The driver's check for
/// conditional writes is passed and isn't counted.
async fn server(reply: impl Fn(usize) -> (u16, String) + Send + 'static) -> (S3Backend, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let seen = Seen::default();
    let log = seen.clone();
    tokio::spawn(async move {
        // How often each object of the driver's check was written.
        let mut probes = HashMap::<String, usize>::new();
        'connections: loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0u8; 4096];
            let (line, head, body) = loop {
                let read = stream.read(&mut chunk).await.unwrap();
                // A client may open a connection and close it unused, which mustn't end the server.
                if read == 0 && request.is_empty() {
                    continue 'connections;
                }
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
                    break (
                        head.lines().next().unwrap().to_string(),
                        head.to_ascii_lowercase(),
                        body.to_string(),
                    );
                }
            };
            let mut etag = String::new();
            let (status, body) = if line.contains("/.conf/s3-delete-probe/put-") {
                let target = line.split([' ', '?']).nth(1).unwrap().to_string();
                let writes = probes.entry(target).or_default();
                let is_stale = match head.split_once("\nif-match:") {
                    Some((_, named)) => !named.trim_start().starts_with(&format!("\"probe-{writes}\"")),
                    None => head.contains("\nif-none-match:") && *writes > 0,
                };
                *writes += usize::from(line.starts_with("PUT") && !is_stale);
                etag = format!("etag: \"probe-{writes}\"\r\n");
                (if is_stale { 412 } else { 200 }, String::new())
            } else if line.contains("/.conf/s3-arbitration.json") {
                // The driver asks for it before its first write. It isn't in the log either.
                (404, "<Error><Code>NoSuchKey</Code></Error>".to_string())
            } else {
                let n = {
                    let mut log = log.lock().unwrap();
                    log.push((line, body));
                    log.len() - 1
                };
                reply(n)
            };
            let response = format!(
                "HTTP/1.1 {status} x\r\ncontent-type: application/xml\r\ncontent-length: {}\r\n\
                 {etag}connection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    let backend = S3Backend::new(&{
        let mut built = S3Params::new("b", "AKIA", "s3cret".to_string().into());
        built.region = Some("us-east-1".to_string());
        built.endpoint_url = Some(format!("http://{address}"));
        built.path_style = true;
        built.allow_insecure_http = true;
        built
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
    assert_eq!(outcome, DeleteOutcome::new(1, 0));
    assert_eq!(seen.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn a_bare_driver_still_retries_a_delete() {
    let (backend, seen) = server(unavailable).await;
    let outcome = backend.delete("k").await.unwrap();
    assert_eq!(outcome, DeleteOutcome::new(1, 0));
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
        // Whether it was a marker that the write met.
        2 => (404, String::new()),
        _ => unavailable(n),
    })
    .await;
    let written = retrying(backend).put_cas("k", b"v".to_vec(), None).await;
    assert!(written.is_err(), "{written:?}");
    // Two writes, a look at what the second one met and three reads.
    assert_eq!(seen.lock().unwrap().len(), 6);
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
    assert_eq!(outcome, DeleteOutcome::new(2, 2));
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

/// One byte over the limit, and under it in characters.
fn too_long() -> String {
    format!("{}\u{e9}", "k".repeat(1023))
}

#[tokio::test]
async fn a_write_to_a_key_too_long_for_s3_is_never_sent() {
    let (backend, seen) = server(|_| (200, String::new())).await;
    let error = backend.put_cas(&too_long(), b"v".to_vec(), None).await.unwrap_err();
    assert_eq!(s3db::ErrorKind::of(&error), s3db::ErrorKind::Refused, "{error:#}");
    assert!(
        backend
            .put_cas(&too_long(), b"v".to_vec(), Some("\"e\""))
            .await
            .is_err()
    );
    assert!(seen.lock().unwrap().is_empty());

    let longest = "k".repeat(1024);
    assert_eq!(backend.put_cas(&longest, b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn an_upload_that_ends_up_short_is_unconfirmed() {
    // Nothing is there, the upload is acknowledged, and the object asked for after it is a byte long.
    let (backend, _) = server(|n| match n {
        0 => (404, String::new()),
        1 => (200, String::new()),
        _ => (200, "x".to_string()),
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    std::fs::write(&source, b"four").unwrap();
    let error = backend.put_stream("k", &source).await.unwrap_err();
    assert_eq!(s3db::ErrorKind::of(&error), s3db::ErrorKind::Unconfirmed, "{error:#}");
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn an_upload_that_always_arrives_damaged_is_given_up_on() {
    // Before each attempt it looks at what is there.
    let (backend, seen) = server(|n| match n % 2 {
        0 => (404, String::new()),
        _ => (400, "<Error><Code>BadDigest</Code></Error>".to_string()),
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    std::fs::write(&source, b"four").unwrap();
    assert!(backend.put_stream("k", &source).await.is_err());
    let sent = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|(line, _)| line.starts_with("PUT"))
        .count();
    assert_eq!(sent, 4);
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn an_upload_to_a_key_too_long_for_s3_is_never_sent() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    std::fs::write(&source, b"v").unwrap();
    let (backend, seen) = server(|_| (400, String::new())).await;
    assert!(backend.put_stream(&too_long(), &source).await.is_err());
    assert!(seen.lock().unwrap().is_empty());
}

fn key_too_long(_: usize) -> (u16, String) {
    (400, "<Error><Code>KeyTooLongError</Code></Error>".to_string())
}

#[tokio::test]
async fn a_write_to_a_key_too_long_for_s3_does_not_stay_queued() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = server(key_too_long).await;
    let spooled = SpooledBackend::new(Arc::new(retrying(backend)), dir.path());
    assert!(spooled.put_cas(&too_long(), b"v".to_vec(), None).await.is_err());
    assert_eq!(spooled.recover_pending().await.unwrap(), RecoveryReport::default());
}

/// Queued, it is only known to be impossible once it is sent.
#[tokio::test]
async fn a_queued_write_to_a_key_too_long_for_s3_is_set_aside() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let (backend, _) = server(key_too_long).await;
    let spooled = SpooledBackend::new(Arc::new(backend), &root);
    spooled.enqueue(&too_long(), b"v".to_vec(), None).await.unwrap();
    let report = spooled.recover_pending().await.unwrap();

    assert_eq!((report.resolved, report.still_pending, report.set_aside), (0, 0, 1));
    assert_eq!(std::fs::read_dir(root.join("rejected")).unwrap().count(), 1);
    assert_eq!(spooled.recover_pending().await.unwrap(), RecoveryReport::default());
}

#[tokio::test]
async fn a_forbidden_write_stays_queued_until_the_credentials_are_fixed() {
    let dir = tempfile::tempdir().unwrap();
    // The read and the write of one sweep.
    let (backend, seen) = server(|n| match n {
        0..2 => (403, "<Error><Code>AccessDenied</Code></Error>".to_string()),
        2 => (404, "<Error><Code>NoSuchKey</Code></Error>".to_string()),
        _ => (200, String::new()),
    })
    .await;
    let spooled = SpooledBackend::new(Arc::new(backend), dir.path());
    spooled.enqueue("k", b"v".to_vec(), None).await.unwrap();

    let swept = spooled.recover_pending().await.unwrap();
    assert_eq!((swept.resolved, swept.still_pending), (0, 1));
    let swept = spooled.recover_pending().await.unwrap();
    assert_eq!((swept.resolved, swept.still_pending), (1, 0));
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 4);
    assert!(seen[3].0.starts_with("PUT /b/k"), "{}", seen[3].0);
}

/// S3 has no `Range` for no bytes, so the driver asks for the object's size.
#[tokio::test]
async fn an_empty_range_is_an_empty_result_within_the_object() {
    let (backend, seen) = server(|_| (200, "short".to_string())).await;
    for offset in [0, 5] {
        assert_eq!(backend.get_range("k", offset, 0).await.unwrap(), b"");
    }
    let error = backend.get_range("k", 6, 0).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
    assert!(is_permanent(&error), "{error:#}");
    assert_eq!(seen.lock().unwrap().len(), 3);
}

/// The whole object, whatever was asked for: its bytes from the start would pass
/// for the ones at `offset` when there are `len` of them.
#[tokio::test]
async fn an_ignored_range_past_the_end_is_not_answered_with_other_bytes() {
    let (backend, _) = server(|_| (200, "short".to_string())).await;
    let error = backend.get_range("k", 2, 5).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
}

#[tokio::test]
async fn an_empty_range_of_a_missing_key_is_not_found() {
    let (backend, seen) = server(|_| (404, "<Error><Code>NoSuchKey</Code></Error>".to_string())).await;
    let error = retrying(backend).get_range("k", 0, 0).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::NotFound, "{error:#}");
    assert_eq!(seen.lock().unwrap().len(), 1);

    let (backend, _) = server(|_| (404, "<Error><Code>NoSuchBucket</Code></Error>".to_string())).await;
    let error = backend.get_range("k", 0, 0).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
}

/// Nothing is ever deleted in the log of a database, so whoever loses a position has nothing to
/// look for there. A look that failed would take the place of the conflict, too.
#[tokio::test]
async fn losing_a_position_of_the_log_sends_no_head() {
    let missing = || (404, "<Error><Code>NoSuchKey</Code></Error>".to_string());
    let (backend, seen) = server(move |n| match n {
        // `FORMAT`, the first record and what is above the root.
        0 | 1 | 5 => missing(),
        // The checkpoints, the records and the SSTs.
        2..=4 => (
            200,
            "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>".to_string(),
        ),
        // `FORMAT` is written. A log that nobody could write to yet isn't read.
        6 => (200, String::new()),
        7 => (412, "<Error><Code>PreconditionFailed</Code></Error>".to_string()),
        8 => missing(),
        _ => (200, String::new()),
    })
    .await;
    let cipher = Arc::new(Cipher::disabled());
    let new = NewDatabase::new(1).with_retention(1);
    let database = Database::open_or_create(Arc::new(backend), cipher, "app", new, Options::default());
    let database = database.await.unwrap();
    database.create_table("t", Duration::from_secs(60)).await.unwrap();
    let seen = seen.lock().unwrap();
    let sent: Vec<_> = seen[7..]
        .iter()
        .map(|(line, _)| line.split(['?', ' ']).next().unwrap())
        .collect();
    assert_eq!(sent, ["PUT", "GET", "PUT"]);
}
