//! What goes over a listing page by page and keeps the names has to have the limit of a listing that is asked for at
//! once: neither the server nor whoever can write to the bucket is to decide how much memory it takes.

#![allow(deprecated)] // the `files` engine

use s3db::backend::is_permanent;
use s3db::cache::CacheConfig;
use s3db::config::LocalEngine;
use s3db::{
    Backend, CachedBackend, Collection, ErrorKind, LocalParams, MeteredBackend, MultiIndex, NoopMetrics, RequestCache,
    ResilienceConfig, RetryBackend, S3Backend, S3Params, Segment, SpooledBackend, ThrottledBackend, build_backend,
};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// The lowest one that can be configured.
const LIMIT: usize = 32 * 1024 * 1024;
const ENGINES: [LocalEngine; 2] = [LocalEngine::Files, LocalEngine::Redb];
const PAGE_KEYS: usize = 1000;
const NAME_BYTES: usize = 1000;
/// Somewhat more than fit.
const PAGES: usize = LIMIT / (PAGE_KEYS * NAME_BYTES) + 5;

const NOTES: Collection = Collection::new("notes");
const TAGS: MultiIndex = MultiIndex::new("idx", "tag", Segment::Raw);

/// Lists `pages` pages, the keys of the `n`th being `page(n)`, whatever it is asked for. Counts the requests.
fn serve(pages: usize, page: impl Fn(usize) -> Vec<String> + Send + 'static) -> (S3Backend, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut params = S3Params::new("b", "AKIDEXAMPLE", "secret".to_string().into());
    params.endpoint_url = Some(format!("http://{}", listener.local_addr().unwrap()));
    params.path_style = true;
    params.allow_insecure_http = true;
    params.max_list_bytes = LIMIT as u64;
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&requests);
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            // One that the client closes unused is no request.
            let _ = answer(socket.unwrap(), pages, &page, &counter);
        }
    });
    (S3Backend::new(&params).unwrap(), requests)
}

fn answer(
    mut socket: TcpStream,
    pages: usize,
    page: impl Fn(usize) -> Vec<String>,
    requests: &AtomicUsize,
) -> Option<()> {
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") {
        socket.read_exact(&mut byte).ok()?;
        head.push(byte[0]);
    }
    let n = requests.fetch_add(1, Ordering::SeqCst);
    let has_more = n + 1 < pages;
    let mut body = format!("<ListBucketResult><IsTruncated>{has_more}</IsTruncated>");
    for key in page(n) {
        body += &format!("<Contents><Key>{key}</Key><Size>700</Size></Contents>");
    }
    if has_more {
        body += "<NextContinuationToken>next</NextContinuationToken>";
    }
    body += "</ListBucketResult>";
    let head = format!(
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    socket.write_all(head.as_bytes()).ok()?;
    socket.write_all(body.as_bytes()).ok()
}

/// [`PAGES`] full pages of the longest names, each after `prefix` and before `rest`.
fn serve_names(prefix: &'static str, rest: &'static str) -> (S3Backend, Arc<AtomicUsize>) {
    serve(PAGES, move |n| {
        (n * PAGE_KEYS..(n + 1) * PAGE_KEYS)
            .map(|at| format!("{prefix}{at:0NAME_BYTES$}{rest}"))
            .collect()
    })
}

fn assert_refused<T>(result: anyhow::Result<T>) {
    // Without the value, which would be printed whole.
    let error = result.map(drop).unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(is_permanent(&error), "{error:#}");
    assert!(format!("{error:#}").contains("max_list_bytes"), "{error:#}");
}

#[tokio::test]
async fn the_members_of_a_value_are_all_or_an_error() {
    let (s3, requests) = serve_names("idx/tag/x/", ".json");
    assert_refused(TAGS.members_unverified(&s3, "x").await);
    // Not one page more than it takes to know.
    assert!(requests.load(Ordering::SeqCst) < PAGES);

    let (s3, _) = serve(3, |n| vec![format!("idx/tag/x/{n}.json")]);
    assert_eq!(TAGS.members_unverified(&s3, "x").await.unwrap(), ["0", "1", "2"]);
}

#[tokio::test]
async fn a_search_for_hidden_entries_keeps_no_more_names_than_a_listing() {
    for (prefix, rest) in [("notes/", ".json"), ("notes/.history/", "/1.json")] {
        let (s3, requests) = serve_names(prefix, rest);
        assert_refused(NOTES.find_hidden(&s3, &[], None).await);
        assert!(requests.load(Ordering::SeqCst) < PAGES);
    }
}

/// Each name has over a hundred keys above it that would hide it.
#[tokio::test]
async fn a_search_for_hidden_entries_counts_the_keys_it_reports() {
    let nested = "a.json/".repeat(130);
    let (s3, _) = serve(1, move |_| {
        (0..700).map(|at| format!("notes/{at:04}/{nested}z.json")).collect()
    });
    assert_refused(NOTES.find_hidden(&s3, &[], None).await);
}

/// Anybody who can store objects can make up as many of them.
#[cfg(feature = "rest")]
#[tokio::test]
async fn the_browser_keeps_no_more_collections_than_a_listing() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let (s3, requests) = serve_names("c", "/x.json");
    // `serve` doesn't report the port it bound, so one is picked beforehand.
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let cipher = s3db::Cipher::derive("a passphrase", &[3u8; 16]).unwrap();
    tokio::spawn(s3db::rest::serve(Arc::new(s3), cipher, addr));
    let mut stream = loop {
        match TcpStream::connect(addr).await {
            Ok(stream) => break stream,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    };
    let request = "GET /collections HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    assert!(
        answer.starts_with("HTTP/1.1 500"),
        "{}",
        &answer[..answer.len().min(200)]
    );
    assert!(requests.load(Ordering::SeqCst) < PAGES);
}

#[tokio::test]
async fn every_decorator_gives_the_limit_of_its_driver() {
    let dir = tempfile::tempdir().unwrap();
    let (s3, _) = serve(1, |_| Vec::new());
    let s3: Arc<dyn Backend> = Arc::new(s3);
    let decorators: [Arc<dyn Backend>; 6] = [
        Arc::new(CachedBackend::new(Arc::clone(&s3), CacheConfig::default())),
        Arc::new(RequestCache::new(Arc::clone(&s3))),
        Arc::new(MeteredBackend::new(Arc::clone(&s3), Arc::new(NoopMetrics))),
        Arc::new(RetryBackend::new(Arc::clone(&s3), 1, Duration::ZERO)),
        Arc::new(ThrottledBackend::new(Arc::clone(&s3), &ResilienceConfig::default())),
        Arc::new(SpooledBackend::new(Arc::clone(&s3), dir.path().join("spool"))),
    ];
    for decorator in decorators {
        assert_eq!(decorator.max_list_bytes(), LIMIT as u64, "{decorator:?}");
    }
    for engine in ENGINES {
        let mut local = LocalParams::new(dir.path().join("b").to_str().unwrap(), engine);
        local.max_list_bytes = LIMIT as u64;
        let local = build_backend(&s3db::BackendConfig::Local(local)).unwrap();
        assert_eq!(local.max_list_bytes(), LIMIT as u64);
    }
}
