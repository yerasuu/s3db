//! What the S3 driver does with an endpoint whose listings don't end, or don't advance.

use s3db::backend::is_permanent;
use s3db::{Backend, BackendConfig, ErrorKind, R2Params, S3Backend, S3Params, build_backend};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// The lowest one that can be configured.
const LIMIT: usize = 32 * 1024 * 1024;
const PAGE_KEYS: usize = 1000;
/// As long as they get.
const KEY_BYTES: usize = 1024;

/// A page: its keys, and the token of the next one if there is any.
type Page = (Vec<String>, Option<String>);

fn long_key(at: usize) -> String {
    format!("{at:0KEY_BYTES$}")
}

/// Answers the `n`th request of all with `page(n)`. The counter is of the requests.
fn serve(page: impl Fn(usize) -> Page + Send + 'static) -> (S3Params, Arc<AtomicUsize>) {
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
            let _ = answer(socket.unwrap(), &page, &counter);
        }
    });
    (params, requests)
}

fn answer(mut socket: TcpStream, page: impl Fn(usize) -> Page, requests: &AtomicUsize) -> Option<()> {
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") {
        socket.read_exact(&mut byte).ok()?;
        head.push(byte[0]);
    }
    let (keys, next) = page(requests.fetch_add(1, Ordering::SeqCst));
    let mut body = format!("<ListBucketResult><IsTruncated>{}</IsTruncated>", next.is_some());
    for key in keys {
        body += &format!("<Contents><Key>{key}</Key><Size>7</Size></Contents>");
    }
    if let Some(next) = next {
        body += &format!("<NextContinuationToken>{next}</NextContinuationToken>");
    }
    body += "</ListBucketResult>";
    let head = format!(
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    socket.write_all(head.as_bytes()).ok()?;
    socket.write_all(body.as_bytes()).ok()
}

/// Fails if `listing` doesn't end by itself.
async fn refused<T>(listing: impl Future<Output = anyhow::Result<T>>) -> String {
    let listing = tokio::time::timeout(Duration::from_secs(60), listing).await;
    // Without the value, which would be printed whole.
    let error = listing.expect("still listing").map(drop).unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(is_permanent(&error), "{error:#}");
    format!("{error:#}")
}

fn keys(names: &[&str]) -> Vec<String> {
    names.iter().map(ToString::to_string).collect()
}

#[tokio::test]
async fn pages_that_take_turns_are_an_error() {
    let (params, requests) = serve(|n| match n % 2 {
        0 => (keys(&["a", "b"]), Some("one".to_string())),
        _ => (keys(&["c", "d"]), Some("two".to_string())),
    });
    let error = refused(S3Backend::new(&params).unwrap().list_prefix("")).await;
    assert!(error.contains("ascending"), "{error}");
    assert_eq!(requests.load(Ordering::SeqCst), 3);
}

/// Who goes page by page would ask for the same one for ever, or miss the keys passed over.
#[tokio::test]
async fn a_page_that_does_not_begin_after_its_cursor_is_an_error() {
    for listed in [&["a", "b"][..], &["b"], &["c", "e", "d"], &["c", "c"]] {
        for next in [None, Some("next".to_string())] {
            let (params, _) = serve(move |_| (keys(listed), next.clone()));
            refused(S3Backend::new(&params).unwrap().list_page("", Some("b"), 10)).await;
        }
    }
}

#[tokio::test]
async fn pages_without_keys_do_not_go_on_for_ever() {
    let (params, requests) = serve(|n| (Vec::new(), Some(format!("token-{n}"))));
    let s3 = S3Backend::new(&params).unwrap();
    refused(s3.list_prefix("")).await;
    assert_eq!(requests.swap(0, Ordering::SeqCst), 1001);
    refused(s3.list_page("", None, 10)).await;
    assert_eq!(requests.load(Ordering::SeqCst), 1001);
}

/// `pages` full ones.
fn serve_pages(pages: usize) -> (S3Params, Arc<AtomicUsize>) {
    serve(move |n| {
        let page = (n * PAGE_KEYS..(n + 1) * PAGE_KEYS).map(long_key).collect();
        (page, (n + 1 < pages).then(|| format!("token-{n}")))
    })
}

#[tokio::test]
async fn a_listing_of_new_keys_without_end_is_an_error() {
    let (mut params, requests) = serve_pages(usize::MAX);
    params.max_list_bytes = LIMIT as u64;
    let error = refused(S3Backend::new(&params).unwrap().list_prefix("")).await;
    assert!(error.contains("max_list_bytes"), "{error}");
    let taken = requests.load(Ordering::SeqCst) * PAGE_KEYS * KEY_BYTES;
    assert!(taken < LIMIT + 2 * PAGE_KEYS * KEY_BYTES, "{taken}");
}

#[tokio::test]
async fn a_long_listing_is_whole_or_an_error() {
    let pages = LIMIT / (PAGE_KEYS * KEY_BYTES) + 1;
    let (params, _) = serve_pages(pages);
    let listed = S3Backend::new(&params).unwrap().list_prefix("").await.unwrap();
    assert_eq!(listed.len(), pages * PAGE_KEYS);
    assert_eq!(listed.last(), Some(&(long_key(pages * PAGE_KEYS - 1), 7)));

    let (mut params, _) = serve_pages(pages);
    params.max_list_bytes = LIMIT as u64;
    refused(S3Backend::new(&params).unwrap().list_prefix("")).await;
}

#[test]
fn a_config_has_the_limit_or_the_default_one() {
    let s3 = "driver = 's3'\nbucket = 'b'\naccess_key_id = 'k'\nsecret_access_key = 's'\n";
    let r2 = "driver = 'r2'\nbucket = 'b'\naccount_id = 'a'\naccess_key_id = 'k'\nsecret_access_key = 's'\n";
    for driver in [s3, r2] {
        let limit_of = |more: &str| {
            let config = toml::from_str(&(driver.to_string() + more)).unwrap();
            let limit = match &config {
                BackendConfig::S3(S3Params { max_list_bytes, .. })
                | BackendConfig::R2(R2Params { max_list_bytes, .. }) => *max_list_bytes,
                other => panic!("{other:?}"),
            };
            build_backend(&config).map(|_| limit)
        };
        assert_eq!(limit_of("").unwrap(), 1 << 30);
        assert_eq!(limit_of(&format!("max_list_bytes = {LIMIT}")).unwrap(), LIMIT as u64);
        let error = limit_of(&format!("max_list_bytes = {}", LIMIT - 1)).unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
    }
}
