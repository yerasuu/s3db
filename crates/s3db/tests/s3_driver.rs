//! The S3 driver against a loopback HTTP stub: what it does when a response
//! is lost, never comes, or comes slowly. Nothing here leaves the machine.

use s3db::{Backend, BackendConfig, Cas, DeleteOutcome, RetryBackend, S3Params, build_backend};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

const ETAG: &str = "\"stub-1\"";

/// One request as the stub saw it, headers lowercased.
#[derive(Debug, Clone)]
struct Seen {
    method: String,
    head: String,
    body: Vec<u8>,
}

#[derive(Clone, Copy, PartialEq)]
enum Behaviour {
    /// The first conditional write takes effect, then its connection drops
    /// before the reply; everything after that is answered.
    LoseFirstWriteReply,
    /// Requests are read and never answered.
    NeverReply,
    /// `GET` sends its headers and half the body, then waits for `release`.
    PauseInResponseBody,
    /// `PUT` reads its headers, then waits for `release` before the body.
    PauseInRequestBody,
    /// `GET` answers `200` with no `ETag` header.
    NoEtag,
    /// `GET` declares the whole body, sends half of it and hangs up.
    #[cfg(feature = "streaming")]
    CutResponseBody,
}

struct Stub {
    behaviour: Behaviour,
    seen: Mutex<Vec<Seen>>,
    object: Mutex<Option<Vec<u8>>>,
    /// One permit per request that reached the point it is described to
    /// stop at.
    arrived: Semaphore,
    release: Semaphore,
}

impl Stub {
    async fn start(behaviour: Behaviour, object: Option<&[u8]>) -> (Arc<Stub>, Arc<dyn Backend>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stub = Arc::new(Stub {
            behaviour,
            seen: Mutex::new(Vec::new()),
            object: Mutex::new(object.map(<[u8]>::to_vec)),
            arrived: Semaphore::new(0),
            release: Semaphore::new(0),
        });
        let accepting = Arc::clone(&stub);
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
        (stub, backend)
    }

    fn count(&self, method: &str) -> usize {
        self.seen.lock().unwrap().iter().filter(|r| r.method == method).count()
    }

    async fn stop_here(&self) {
        self.arrived.add_permits(1);
        self.release.acquire().await.unwrap().forget();
    }

    async fn serve(self: Arc<Self>, mut socket: TcpStream) {
        while let Some(request) = self.read_request(&mut socket).await {
            // The driver's check for conditional deletes, on an object of its
            // own: passed, and left out of what the tests count.
            if request.head.contains("/b/.conf/s3-delete-probe/") {
                let reply = match request.head.contains("\nif-match:") {
                    true => status(412, "Precondition Failed", "PreconditionFailed"),
                    false => "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_string(),
                };
                socket.write_all(reply.as_bytes()).await.unwrap();
                continue;
            }
            let earlier_writes = self.count("PUT") + self.count("DELETE");
            self.seen.lock().unwrap().push(request.clone());
            if self.behaviour == Behaviour::NeverReply {
                self.stop_here().await;
            }
            let stored = self.object.lock().unwrap().clone();
            let conditional = request.head.contains("\nif-none-match:") || request.head.contains("\nif-match:");
            let reply = match request.method.as_str() {
                "GET" => match stored {
                    Some(body) => {
                        let etag = match self.behaviour {
                            Behaviour::NoEtag => String::new(),
                            _ => format!("ETag: {ETAG}\r\n"),
                        };
                        let head = format!("HTTP/1.1 200 OK\r\n{etag}Content-Length: {}\r\n\r\n", body.len());
                        let (first, rest) = body.split_at(body.len() / 2);
                        socket.write_all(&[head.as_bytes(), first].concat()).await.unwrap();
                        if self.behaviour == Behaviour::PauseInResponseBody {
                            self.stop_here().await;
                        }
                        #[cfg(feature = "streaming")]
                        if self.behaviour == Behaviour::CutResponseBody {
                            return;
                        }
                        let _ = socket.write_all(rest).await;
                        continue;
                    }
                    None => status(404, "Not Found", "NoSuchKey"),
                },
                "PUT" if request.head.contains("\nif-none-match:") && stored.is_some() => {
                    status(412, "Precondition Failed", "PreconditionFailed")
                }
                "PUT" => {
                    *self.object.lock().unwrap() = Some(request.body);
                    format!("HTTP/1.1 200 OK\r\nETag: {ETAG}\r\nContent-Length: 0\r\n\r\n")
                }
                "DELETE" if stored.is_none() => status(404, "Not Found", "NoSuchKey"),
                "DELETE" => {
                    *self.object.lock().unwrap() = None;
                    "HTTP/1.1 204 No Content\r\n\r\n".to_string()
                }
                other => panic!("unexpected {other}"),
            };
            if self.behaviour == Behaviour::LoseFirstWriteReply && conditional && earlier_writes == 0 {
                return;
            }
            if socket.write_all(reply.as_bytes()).await.is_err() {
                return;
            }
        }
    }

    async fn read_request(&self, socket: &mut TcpStream) -> Option<Seen> {
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(socket.read_u8().await.ok()?);
        }
        let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
        let method = head.split(' ').next().unwrap().to_ascii_uppercase();
        let len = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .map_or(0, |len| len.trim().parse().unwrap());
        if self.behaviour == Behaviour::PauseInRequestBody && method == "PUT" {
            self.stop_here().await;
        }
        let mut body = vec![0; len];
        socket.read_exact(&mut body).await.ok()?;
        Some(Seen { method, head, body })
    }
}

fn status(code: u16, reason: &str, error: &str) -> String {
    let body = format!("<?xml version=\"1.0\"?><Error><Code>{error}</Code><Message>stub</Message></Error>");
    format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

fn retrying(backend: Arc<dyn Backend>) -> RetryBackend {
    RetryBackend::new(backend, 3, Duration::from_millis(1))
}

/// The driver must report the lost reply instead of retrying it itself: a
/// retry of its own meets the object it just wrote and answers `Conflict`.
#[tokio::test]
async fn a_write_whose_reply_was_lost_is_an_error_not_a_conflict() {
    let (stub, s3) = Stub::start(Behaviour::LoseFirstWriteReply, None).await;
    let result = s3.put_cas("k", b"mine".to_vec(), None).await;
    assert!(result.is_err(), "{result:?}");
    assert_eq!(stub.count("PUT"), 1);
}

#[tokio::test]
async fn a_landed_write_whose_reply_was_lost_is_ok_through_the_retry_layer() {
    let (stub, s3) = Stub::start(Behaviour::LoseFirstWriteReply, None).await;
    let result = retrying(s3).put_cas("k", b"mine".to_vec(), None).await;
    assert_eq!(result.unwrap(), Cas::Ok);
    assert_eq!(stub.object.lock().unwrap().as_deref(), Some(b"mine".as_slice()));
}

#[tokio::test]
async fn a_landed_delete_whose_reply_was_lost_is_ok_through_the_retry_layer() {
    let (stub, s3) = Stub::start(Behaviour::LoseFirstWriteReply, Some(b"old")).await;
    let result = retrying(s3).delete_cas("k", ETAG).await;
    assert_eq!(result.unwrap(), Cas::Ok);
    assert_eq!(*stub.object.lock().unwrap(), None);
}

/// Runs the named call. A delete reports its failure in the outcome.
async fn call(s3: &dyn Backend, name: &str) -> anyhow::Result<()> {
    let confirmed = |outcome: DeleteOutcome| match outcome.confirmed {
        1 => Ok(()),
        _ => Err(anyhow::anyhow!("unconfirmed")),
    };
    match name {
        "get" => s3.get("k").await.map(drop),
        "get_range" => s3.get_range("k", 0, 1).await.map(drop),
        "put_cas" => s3.put_cas("k", b"v2".to_vec(), Some(ETAG)).await.map(drop),
        "delete" => confirmed(s3.delete("k").await?),
        "delete_many" => confirmed(s3.delete_many(&["k".to_string()]).await?),
        "delete_cas" => s3.delete_cas("k", ETAG).await.map(drop),
        "list_prefix" => s3.list_prefix("").await.map(drop),
        "list_page" => s3.list_page("", None, 1).await.map(drop),
        #[cfg(feature = "streaming")]
        "put_stream" => {
            let source = tempfile::NamedTempFile::new()?;
            std::fs::write(source.path(), b"v2")?;
            s3.put_stream("k", source.path()).await
        }
        #[cfg(feature = "streaming")]
        "get_stream_to" => s3.get_stream_to("k", &mut Vec::new()).await,
        other => panic!("unexpected {other}"),
    }
}

/// Time is paused once the request has reached the stub, so the driver's own
/// timers are the only thing left to run and minutes pass at once.
#[tokio::test]
async fn a_server_that_never_answers_is_given_up_on() {
    let calls = [
        "get",
        "get_range",
        "put_cas",
        "delete",
        "delete_many",
        "delete_cas",
        "list_prefix",
        "list_page",
        #[cfg(feature = "streaming")]
        "put_stream",
        #[cfg(feature = "streaming")]
        "get_stream_to",
    ];
    for name in calls {
        let (stub, s3) = Stub::start(Behaviour::NeverReply, Some(b"v")).await;
        let call = tokio::spawn(async move { call(&*s3, name).await });
        stub.arrived.acquire().await.unwrap().forget();
        tokio::time::pause();
        let outcome = tokio::time::timeout(Duration::from_secs(3600), call).await;
        tokio::time::resume();
        let result = outcome
            .unwrap_or_else(|_| panic!("{name}: still waiting after an hour"))
            .unwrap();
        assert!(result.is_err(), "{name}: {result:?}");
    }
}

/// In real time, a few seconds: the SDK measures the throughput of a body
/// with the system's clock, which tokio can't skip.
#[tokio::test]
async fn a_download_that_stops_halfway_is_given_up_on() {
    let (_stub, s3) = Stub::start(Behaviour::PauseInResponseBody, Some(&[7; 1000])).await;
    let outcome = tokio::time::timeout(Duration::from_secs(120), s3.get("k")).await;
    let result = outcome.expect("still waiting for the rest of the body");
    assert!(result.is_err(), "{result:?}");
}

/// The timeouts bound the wait for an answer, not the transfer: a download
/// that takes longer than any of them still completes.
#[tokio::test]
async fn a_download_slower_than_the_timeouts_completes() {
    let object = vec![7u8; 4 << 20];
    let (stub, s3) = Stub::start(Behaviour::PauseInResponseBody, Some(&object)).await;
    let call = tokio::spawn(async move { s3.get("k").await });
    stub.arrived.acquire().await.unwrap().forget();
    // The headers are on the wire; let the client take them before the clock jumps.
    tokio::time::sleep(Duration::from_millis(200)).await;
    advance(Duration::from_secs(1800)).await;
    stub.release.add_permits(1);
    let (body, etag) = call.await.unwrap().unwrap();
    assert_eq!(body, object);
    assert_eq!(etag.as_deref(), Some(ETAG));
}

/// An upload is part of the request, so its allowance has to grow with it:
/// 16 MiB over a slow link takes minutes and is not a hung server.
#[tokio::test]
async fn a_slow_upload_of_a_large_body_completes() {
    let object = vec![7u8; 16 << 20];
    let (stub, s3) = Stub::start(Behaviour::PauseInRequestBody, None).await;
    let body = object.clone();
    let call = tokio::spawn(async move { s3.put_cas("k", body, None).await });
    stub.arrived.acquire().await.unwrap().forget();
    advance(Duration::from_secs(600)).await;
    stub.release.add_permits(1);
    assert_eq!(call.await.unwrap().unwrap(), Cas::Ok);
    assert_eq!(stub.count("PUT"), 1);
}

/// `(body, None)` is how `Backend::get` says "absent", so an object whose
/// response lost its `ETag` on the way (a proxy in front of the endpoint)
/// would be taken for one that doesn't exist.
#[tokio::test]
async fn an_object_without_an_etag_is_an_error_not_an_absent_key() {
    let (_stub, s3) = Stub::start(Behaviour::NoEtag, Some(b"v")).await;
    let err = s3.get("k").await.unwrap_err();
    assert!(err.to_string().contains("ETag"), "{err}");

    let (_stub, s3) = Stub::start(Behaviour::NoEtag, None).await;
    assert_eq!(s3.get("k").await.unwrap(), (Vec::new(), None));
}

/// Straight from the connection to the writer: the first half is there to be
/// read while the server still holds back the second.
#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_download_reaches_its_writer_as_it_arrives() {
    let object: Vec<u8> = (0..1u32 << 18).flat_map(u32::to_le_bytes).collect();
    let (stub, s3) = Stub::start(Behaviour::PauseInResponseBody, Some(&object)).await;
    let (mut writer, mut reader) = tokio::io::duplex(64 * 1024);
    let call = tokio::spawn(async move { s3.get_stream_to("k", &mut writer).await });

    let mut received = vec![0; object.len() / 2];
    reader.read_exact(&mut received).await.unwrap();
    assert!(!call.is_finished());
    stub.release.add_permits(1);
    reader.read_to_end(&mut received).await.unwrap();
    call.await.unwrap().unwrap();
    assert_eq!(received, object);
    assert_eq!(stub.count("GET"), 1);
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_download_cut_short_is_an_error() {
    let (_stub, s3) = Stub::start(Behaviour::CutResponseBody, Some(&[7; 1000])).await;
    let mut received = Vec::new();
    assert!(s3.get_stream_to("k", &mut received).await.is_err());

    let (_stub, s3) = Stub::start(Behaviour::CutResponseBody, None).await;
    let err = s3.get_stream_to("k", &mut Vec::new()).await.unwrap_err();
    assert!(err.to_string().contains("doesn't exist"), "{err}");
}

async fn advance(by: Duration) {
    tokio::time::pause();
    tokio::time::advance(by).await;
    tokio::time::resume();
}
