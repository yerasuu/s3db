//! The S3 driver against a loopback fake of the service: how it reads the
//! answers AWS S3, R2 and broken endpoints give. Nothing here leaves the
//! machine.

use s3db::{Backend, BackendConfig, Cas, RetryBackend, S3Params, build_backend};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Clone, Copy, PartialEq)]
enum Endpoint {
    /// Answers as AWS documents it.
    Aws,
    /// Every request is a `404 NoSuchBucket`.
    NoSuchBucket,
    /// `If-Match` on `DELETE` is ignored: R2 doesn't list it as supported.
    DeletesAnyway,
    /// `If-Match` on `DELETE` is a `501 NotImplemented`.
    RefusesConditionalDelete,
    /// The first request is a `403`, the rest are answered as AWS does.
    DeniesFirstRequest,
    /// Listings are cut short with no `NextContinuationToken`.
    TruncatedWithoutToken,
    /// The same, with no keys either.
    EmptyTruncatedWithoutToken,
    /// Every page of a listing has the token of the page before it.
    RepeatedToken,
    /// A listing starts with a page that has a token and no keys.
    EmptyFirstPage,
}

/// Keys the fake puts in one page of a listing.
const PAGE: usize = 2;

struct Request {
    method: String,
    key: String,
    query: BTreeMap<String, String>,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

struct Response {
    status: u16,
    etag: Option<String>,
    body: Vec<u8>,
}

struct Fake {
    endpoint: Endpoint,
    /// Key to body and version, the version being its etag.
    objects: Mutex<BTreeMap<String, (Vec<u8>, usize)>>,
    writes: AtomicUsize,
    /// `METHOD key` of every request, in order.
    seen: Mutex<Vec<String>>,
}

impl Fake {
    async fn start(endpoint: Endpoint) -> (Arc<Fake>, Arc<dyn Backend>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let fake = Arc::new(Fake {
            endpoint,
            objects: Mutex::default(),
            writes: AtomicUsize::new(1),
            seen: Mutex::default(),
        });
        let accepting = Arc::clone(&fake);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(Arc::clone(&accepting).serve(socket));
            }
        });
        let backend = build_backend(&BackendConfig::S3(S3Params {
            bucket: "b".to_string(),
            region: None,
            endpoint_url: Some(format!("http://{addr}")),
            access_key_id: "AKIDEXAMPLE".to_string(),
            secret_access_key: "secret".to_string().into(),
            path_style: true,
            allow_insecure_http: true,
        }))
        .unwrap();
        (fake, backend)
    }

    /// Stores `body` as another writer would, and returns its etag.
    fn store(&self, key: &str, body: &[u8]) -> String {
        let version = self.writes.fetch_add(1, Ordering::Relaxed);
        self.objects
            .lock()
            .unwrap()
            .insert(key.to_string(), (body.to_vec(), version));
        etag(version)
    }

    fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }

    fn count(&self, request: &str) -> usize {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.starts_with(request))
            .count()
    }

    async fn serve(self: Arc<Self>, mut socket: TcpStream) {
        while let Some(request) = read_request(&mut socket).await {
            self.seen
                .lock()
                .unwrap()
                .push(format!("{} {}", request.method, request.key));
            let response = self.answer(&request);
            let mut out = format!("HTTP/1.1 {} X\r\n", response.status);
            if let Some(etag) = response.etag {
                out.push_str(&format!("ETag: {etag}\r\n"));
            }
            if response.status != 204 {
                out.push_str(&format!("Content-Length: {}\r\n", response.body.len()));
            }
            out.push_str("\r\n");
            if socket
                .write_all(&[out.as_bytes(), &response.body].concat())
                .await
                .is_err()
            {
                return;
            }
        }
    }

    fn answer(&self, request: &Request) -> Response {
        if self.endpoint == Endpoint::NoSuchBucket {
            return error(404, "NoSuchBucket");
        }
        if request.query.contains_key("list-type") {
            return self.list(&request.query);
        }
        let stored = self.objects.lock().unwrap().get(&request.key).cloned();
        let current = stored.as_ref().map(|(_, version)| etag(*version));
        let if_match = match (self.endpoint, request.method.as_str()) {
            (Endpoint::DeletesAnyway, "DELETE") => None,
            _ => request.headers.get("if-match"),
        };
        match request.method.as_str() {
            _ if self.endpoint == Endpoint::DeniesFirstRequest && self.count("") == 1 => error(403, "AccessDenied"),
            "DELETE" if self.endpoint == Endpoint::RefusesConditionalDelete && if_match.is_some() => {
                error(501, "NotImplemented")
            }
            "GET" => match stored {
                Some((body, version)) => Response {
                    status: 200,
                    etag: Some(etag(version)),
                    body,
                },
                None => error(404, "NoSuchKey"),
            },
            "PUT" | "DELETE" if if_match.is_some() && current.is_none() => error(404, "NoSuchKey"),
            "PUT" | "DELETE" if if_match.is_some() && current.as_ref() != if_match => error(412, "PreconditionFailed"),
            "PUT" if request.headers.contains_key("if-none-match") && current.is_some() => {
                error(412, "PreconditionFailed")
            }
            "PUT" => Response {
                status: 200,
                etag: Some(self.store(&request.key, &request.body)),
                body: Vec::new(),
            },
            "DELETE" => {
                self.objects.lock().unwrap().remove(&request.key);
                Response {
                    status: 204,
                    etag: None,
                    body: Vec::new(),
                }
            }
            other => panic!("unexpected {other}"),
        }
    }

    /// A continuation token is the key its page starts after, behind a `t`.
    fn list(&self, query: &BTreeMap<String, String>) -> Response {
        let token = query.get("continuation-token").map(|token| &token[1..]);
        let after = token
            .or(query.get("start-after").map(String::as_str))
            .unwrap_or_default();
        let limit = query.get("max-keys").map_or(PAGE, |max| PAGE.min(max.parse().unwrap()));
        let page = match self.endpoint {
            Endpoint::EmptyFirstPage if token.is_none() => 0,
            Endpoint::EmptyTruncatedWithoutToken => 0,
            _ => limit,
        };
        let keys = self.keys();
        let rest: Vec<&String> = keys.iter().filter(|key| key.as_str() > after).collect();
        let listed = &rest[..page.min(rest.len())];
        let truncated = listed.len() < rest.len();
        let contents: String = listed
            .iter()
            .map(|key| format!("<Contents><Key>{key}</Key><Size>1</Size></Contents>"))
            .collect();
        let next = match self.endpoint {
            Endpoint::TruncatedWithoutToken | Endpoint::EmptyTruncatedWithoutToken => None,
            Endpoint::RepeatedToken => Some(""),
            _ => truncated.then(|| listed.last().map_or(after, |key| key.as_str())),
        };
        let next = next.map_or(String::new(), |key| {
            format!("<NextContinuationToken>t{key}</NextContinuationToken>")
        });
        let body = format!(
            "<?xml version=\"1.0\"?><ListBucketResult><IsTruncated>{truncated}</IsTruncated>{contents}{next}</ListBucketResult>"
        );
        Response {
            status: 200,
            etag: None,
            body: body.into_bytes(),
        }
    }
}

fn etag(version: usize) -> String {
    format!("\"v{version}\"")
}

fn error(status: u16, code: &str) -> Response {
    Response {
        status,
        etag: None,
        body: format!("<?xml version=\"1.0\"?><Error><Code>{code}</Code><Message>fake</Message></Error>").into_bytes(),
    }
}

async fn read_request(socket: &mut TcpStream) -> Option<Request> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(socket.read_u8().await.ok()?);
    }
    let head = String::from_utf8(head).unwrap();
    let mut lines = head.lines();
    let mut request_line = lines.next().unwrap().split(' ');
    let method = request_line.next().unwrap().to_string();
    let target = request_line.next().unwrap();
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let query = query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    let key = path.strip_prefix("/b/").unwrap_or_default().to_string();
    let headers: BTreeMap<String, String> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_string()))
        .collect();
    let mut body = vec![0; headers.get("content-length").map_or(0, |len| len.parse().unwrap())];
    socket.read_exact(&mut body).await.ok()?;
    Some(Request {
        method,
        key,
        query,
        headers,
        body,
    })
}

fn retrying(backend: Arc<dyn Backend>) -> RetryBackend {
    RetryBackend::new(backend, 3, Duration::from_millis(1))
}

/// `NoSuchBucket` is a 404 too. Read as "no such key", a mistyped bucket name
/// is an empty database whose deletes all succeed.
#[tokio::test]
async fn a_missing_bucket_is_an_error_not_an_absent_key() {
    let (fake, s3) = Fake::start(Endpoint::NoSuchBucket).await;
    let s3 = retrying(s3);

    let err = s3.get("k").await.unwrap_err();
    assert!(format!("{err:#}").contains("NoSuchBucket"), "{err:#}");
    assert_eq!(fake.count("GET k"), 1, "no retry can make the bucket exist");
    assert!(s3.delete_cas("k", "\"v1\"").await.is_err());

    let outcome = s3.delete("k").await.unwrap();
    assert_eq!((outcome.attempted, outcome.confirmed), (1, 0));
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_download_from_a_missing_bucket_does_not_blame_the_key() {
    let (_fake, s3) = Fake::start(Endpoint::NoSuchBucket).await;
    let err = s3.get_stream_to("k", &mut Vec::new()).await.unwrap_err();
    assert!(format!("{err:#}").contains("NoSuchBucket"), "{err:#}");
}

#[tokio::test]
async fn an_absent_key_in_an_existing_bucket_is_not_an_error() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    assert_eq!(s3.get("k").await.unwrap(), (Vec::new(), None));
    assert_eq!(s3.delete_cas("k", "\"v1\"").await.unwrap(), Cas::Conflict);
    assert_eq!(s3.delete("k").await.unwrap().confirmed, 1);
    assert!(fake.keys().is_empty());
}

/// S3 answers `If-Match` on a key that is gone with 404, not 412. Every
/// read-modify-write that loses to a delete gets it.
#[tokio::test]
async fn overwriting_a_key_deleted_meanwhile_is_a_conflict() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let read = fake.store("k", b"v1");
    s3.delete("k").await.unwrap();
    assert_eq!(
        s3.put_cas("k", b"v2".to_vec(), Some(&read)).await.unwrap(),
        Cas::Conflict
    );
    assert!(fake.keys().is_empty());
}

#[tokio::test]
async fn overwriting_in_a_missing_bucket_is_an_error_not_a_conflict() {
    let (_fake, s3) = Fake::start(Endpoint::NoSuchBucket).await;
    for expected in [Some("\"v1\""), None] {
        let err = s3.put_cas("k", b"v2".to_vec(), expected).await.unwrap_err();
        assert!(format!("{err:#}").contains("NoSuchBucket"), "{err:#}");
    }
}

fn names(entries: &[(String, u64)]) -> Vec<&str> {
    entries.iter().map(|(key, _)| key.as_str()).collect()
}

async fn five_keys(endpoint: Endpoint) -> (Arc<Fake>, Arc<dyn Backend>) {
    let (fake, s3) = Fake::start(endpoint).await;
    for key in ["a", "b", "c", "d", "e"] {
        fake.store(key, b"v");
    }
    (fake, s3)
}

/// A listing is taken for everything there is: a backup built on a partial one
/// is incomplete, and a sweep takes the keys it lacks for gone.
#[tokio::test]
async fn a_listing_that_cannot_be_continued_is_an_error() {
    for endpoint in [
        Endpoint::TruncatedWithoutToken,
        Endpoint::EmptyTruncatedWithoutToken,
        Endpoint::RepeatedToken,
    ] {
        let (_fake, s3) = five_keys(endpoint).await;
        let listing = tokio::time::timeout(Duration::from_secs(10), s3.list_prefix("")).await;
        let listing = listing.expect("still listing");
        assert!(listing.is_err(), "{listing:?}");
    }

    let (_fake, s3) = five_keys(Endpoint::EmptyTruncatedWithoutToken).await;
    let page = s3.list_page("", None, 10).await;
    assert!(page.is_err(), "{page:?}");
}

/// The service may return fewer keys than asked for, down to none, and still
/// have more.
#[tokio::test]
async fn short_and_empty_pages_do_not_end_a_listing() {
    for endpoint in [Endpoint::Aws, Endpoint::EmptyFirstPage] {
        let (_fake, s3) = five_keys(endpoint).await;
        let all = s3.list_prefix("").await.unwrap();
        assert_eq!(names(&all), ["a", "b", "c", "d", "e"]);

        let mut paged = Vec::new();
        let mut after = None;
        loop {
            let page = s3.list_page("", after.as_deref(), 10).await.unwrap();
            paged.extend(page.entries);
            after = page.next_after;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(names(&paged), ["a", "b", "c", "d", "e"]);
    }
}

/// Without conditional deletes a `204` says nothing about the etag, and the
/// newer version of the object would go with it.
#[tokio::test]
async fn delete_cas_is_refused_where_the_endpoint_cannot_check_the_etag() {
    for endpoint in [Endpoint::DeletesAnyway, Endpoint::RefusesConditionalDelete] {
        let (fake, s3) = Fake::start(endpoint).await;
        let s3 = retrying(s3);
        let stale = fake.store("k", b"old");
        let current = fake.store("k", b"newer");
        for expected in [&stale, &current] {
            let err = s3.delete_cas("k", expected).await.unwrap_err();
            assert!(format!("{err:#}").contains("no conditional delete"), "{err:#}");
        }
        assert_eq!(fake.keys(), ["k"], "the object stays and the probe's is cleaned up");
        assert_eq!(fake.count("DELETE k"), 0);
        assert_eq!(fake.count("PUT"), 1, "probed once, and the error isn't retried");

        assert_eq!(s3.delete("k").await.unwrap().confirmed, 1);
        assert!(fake.keys().is_empty());
    }
}

#[tokio::test]
async fn delete_cas_checks_the_etag_and_probes_the_endpoint_once() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let stale = fake.store("k", b"old");
    let current = fake.store("k", b"newer");
    assert_eq!(fake.count(""), 0, "nothing is written before the first delete_cas");
    assert_eq!(s3.delete_cas("k", &stale).await.unwrap(), Cas::Conflict);
    assert_eq!(fake.keys(), ["k"]);
    assert_eq!(s3.delete_cas("k", &current).await.unwrap(), Cas::Ok);
    assert!(fake.keys().is_empty());
    assert_eq!(fake.count("PUT"), 1);
}

/// A probe that failed proved nothing either way: the delete isn't sent, and
/// the next one asks again.
#[tokio::test]
async fn a_failed_probe_deletes_nothing_and_is_repeated() {
    let (fake, s3) = Fake::start(Endpoint::DeniesFirstRequest).await;
    let current = fake.store("k", b"v");
    let err = s3.delete_cas("k", &current).await.unwrap_err();
    assert!(format!("{err:#}").contains("AccessDenied"), "{err:#}");
    assert_eq!(fake.keys(), ["k"]);
    assert_eq!(s3.delete_cas("k", &current).await.unwrap(), Cas::Ok);
    assert!(fake.keys().is_empty());
}
