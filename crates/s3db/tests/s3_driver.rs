//! The S3 driver against a loopback HTTP stub: what it does when a response
//! is lost, never comes, or comes slowly. Nothing here leaves the machine.

use s3db::{Backend, BackendConfig, Cas, DeleteOutcome, ErrorKind, RetryBackend, S3Params, build_backend};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use tokio::sync::Semaphore;

const PROBES: &str = "/b/.conf/s3-delete-probe/";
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
    /// Requests are read and never answered, but for a `HEAD`.
    NeverReply,
    /// `GET` sends its headers and half the body, then waits for `release`.
    PauseInResponseBody,
    /// `PUT` reads its headers, then waits for `release` before the body.
    PauseInRequestBody,
    /// `PUT` takes a minute of tokio's clock to read each MiB of the body.
    #[cfg(feature = "streaming")]
    SlowRequestBody,
    /// `GET` answers `200` with no `ETag` header.
    NoEtag,
    /// `GET` declares the whole body, sends half of it and hangs up.
    #[cfg(feature = "streaming")]
    CutResponseBody,
}

struct Stub {
    behaviour: Behaviour,
    seen: Mutex<Vec<Seen>>,
    connections: AtomicUsize,
    object: Mutex<Option<Vec<u8>>>,
    /// Those that a probe of the driver has written, and how often.
    probes: Mutex<HashMap<String, usize>>,
    /// One permit per request that reached the point it is described to
    /// stop at.
    arrived: Semaphore,
    release: Semaphore,
}

impl Stub {
    async fn start(behaviour: Behaviour, object: Option<&[u8]>) -> (Arc<Stub>, Arc<dyn Backend>) {
        let socket = TcpSocket::new_v4().unwrap();
        // What the kernel takes in for a stub that isn't reading counts as
        // sent, so it is kept small next to the bodies.
        socket.set_recv_buffer_size(64 * 1024).unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(16).unwrap();
        let addr = listener.local_addr().unwrap();
        let stub = Arc::new(Stub {
            behaviour,
            seen: Mutex::new(Vec::new()),
            connections: AtomicUsize::new(0),
            object: Mutex::new(object.map(<[u8]>::to_vec)),
            probes: Mutex::default(),
            arrived: Semaphore::new(0),
            release: Semaphore::new(0),
        });
        let accepting = Arc::clone(&stub);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                accepting.connections.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(Arc::clone(&accepting).serve(socket));
            }
        });
        let backend = build_backend(&BackendConfig::S3({
            let mut built = S3Params::new("b", "AKIDEXAMPLE", "secret".to_string().into());
            built.region = None;
            built.endpoint_url = Some(format!("http://{addr}"));
            built.path_style = true;
            built.allow_insecure_http = true;
            built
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
            // The driver's checks for conditional writes and deletes, on objects
            // of their own: passed, and left out of what the tests count.
            if request.head.contains(PROBES) {
                let target = request.head.split([' ', '?']).nth(1).unwrap().to_string();
                let reply = {
                    let mut probes = self.probes.lock().unwrap();
                    let writes = probes.entry(target).or_default();
                    let is_stale = match request.head.split_once("\nif-match:") {
                        Some((_, named)) => !named.trim_start().starts_with(&format!("\"probe-{writes}\"")),
                        None => request.head.contains("\nif-none-match:") && *writes > 0,
                    };
                    if is_stale {
                        status(412, "Precondition Failed", "PreconditionFailed")
                    } else {
                        *writes += usize::from(request.method == "PUT" || request.method == "DELETE");
                        format!("HTTP/1.1 200 OK\r\nETag: \"probe-{writes}\"\r\nContent-Length: 0\r\n\r\n")
                    }
                };
                socket.write_all(reply.as_bytes()).await.unwrap();
                continue;
            }
            // Nor its look at whether the bucket is written in another way.
            if request.head.contains("/.conf/s3-arbitration.json") {
                let reply = status(404, "Not Found", "NoSuchKey");
                socket.write_all(reply.as_bytes()).await.unwrap();
                continue;
            }
            let earlier_writes = self.count("PUT") + self.count("DELETE");
            self.seen.lock().unwrap().push(request.clone());
            if self.behaviour == Behaviour::NeverReply && request.method != "HEAD" {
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
                // A streamed upload is stored in `aws-chunked` framing.
                "HEAD" if stored.is_none() => status_line_only(404),
                "HEAD" => {
                    let seen = self.seen.lock().unwrap();
                    let put = seen.iter().rfind(|r| r.method == "PUT");
                    let len = put.map_or(0, |put| {
                        header(&put.head, "x-amz-decoded-content-length").unwrap_or(put.body.len())
                    });
                    format!("HTTP/1.1 200 OK\r\nETag: {ETAG}\r\nContent-Length: {len}\r\n\r\n")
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
        let len = header(&head, "content-length").unwrap_or(0);
        if self.behaviour == Behaviour::PauseInRequestBody && method == "PUT" && !head.contains(PROBES) {
            self.stop_here().await;
        }
        let mut body = vec![0; len];
        #[cfg(feature = "streaming")]
        if self.behaviour == Behaviour::SlowRequestBody && method == "PUT" {
            for part in body.chunks_mut(1 << 20) {
                socket.read_exact(part).await.ok()?;
                advance(Duration::from_secs(60)).await;
            }
            return Some(Seen { method, head, body });
        }
        socket.read_exact(&mut body).await.ok()?;
        Some(Seen { method, head, body })
    }
}

fn header(head: &str, name: &str) -> Option<usize> {
    let value = head
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(n, _)| *n == name)?
        .1;
    Some(value.trim().parse().unwrap())
}

fn status(code: u16, reason: &str, error: &str) -> String {
    let body = format!("<?xml version=\"1.0\"?><Error><Code>{error}</Code><Message>stub</Message></Error>");
    format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

/// For a `HEAD`, whose answer has no body.
fn status_line_only(code: u16) -> String {
    format!("HTTP/1.1 {code} x\r\nContent-Length: 0\r\n\r\n")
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
async fn a_landed_delete_whose_reply_was_lost_is_unconfirmed_through_the_retry_layer() {
    let (stub, s3) = Stub::start(Behaviour::LoseFirstWriteReply, Some(b"old")).await;
    let error = retrying(s3).delete_cas("k", ETAG).await.unwrap_err();
    // Somebody else could have deleted it just as well.
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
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

#[cfg(feature = "streaming")]
fn file_of(len: usize) -> tempfile::NamedTempFile {
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), vec![7u8; len]).unwrap();
    source
}

/// 16 MiB are allowed 18 minutes to be sent, which the wait for an answer must
/// not inherit once they have been. What gives up is the attempt, not the call.
#[cfg(feature = "streaming")]
#[tokio::test]
async fn an_upload_sent_in_full_and_not_answered_is_retried_within_minutes() {
    let source = file_of(16 << 20);
    let (stub, s3) = Stub::start(Behaviour::NeverReply, None).await;
    let call = tokio::spawn(async move { s3.put_stream("k", source.path()).await });
    stub.arrived.acquire().await.unwrap().forget();
    // Lets the driver start its timer before the clock jumps.
    tokio::time::sleep(Duration::from_millis(200)).await;
    advance(Duration::from_secs(400)).await;
    let second = tokio::time::timeout(Duration::from_secs(30), stub.arrived.acquire()).await;
    second.expect("still waiting for the first answer").unwrap().forget();
    stub.release.add_permits(10);
    call.await.unwrap().unwrap();
    // The first one is carried out after all, and if that is before the second, the file goes once more over it.
    let sent = stub.count("PUT");
    assert!((2..=3).contains(&sent), "{sent}");
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn an_upload_never_answered_is_attempted_four_times() {
    let source = file_of(16 << 20);
    let (stub, s3) = Stub::start(Behaviour::NeverReply, None).await;
    let call = tokio::spawn(async move { s3.put_stream("k", source.path()).await });
    for _ in 0..4 {
        let arrived = tokio::time::timeout(Duration::from_secs(30), stub.arrived.acquire()).await;
        arrived.expect("still waiting for an answer").unwrap().forget();
        tokio::time::sleep(Duration::from_millis(200)).await;
        advance(Duration::from_secs(400)).await;
    }
    let err = call.await.unwrap().unwrap_err();
    assert_eq!(ErrorKind::of(&err), ErrorKind::Unconfirmed, "{:#}", err);
    assert!(err.to_string().contains("not answered"), "{err:#}");
    assert_eq!(stub.count("PUT"), 4);
}

/// 17 KiB/s for a quarter of an hour. The last MiBs are still in the socket's
/// buffer when the driver has nothing left to hand over.
#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_slow_streamed_upload_that_keeps_moving_completes() {
    let source = file_of(16 << 20);
    let (stub, s3) = Stub::start(Behaviour::SlowRequestBody, None).await;
    s3.put_stream("k", source.path()).await.unwrap();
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
    assert_eq!(ErrorKind::of(&err), ErrorKind::NotFound, "{:#}", err);
    assert!(err.to_string().contains("doesn't exist"), "{err}");
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_download_cut_short_leaves_the_destination_as_it_was() {
    let (_stub, s3) = Stub::start(Behaviour::CutResponseBody, Some(&[7; 1000])).await;
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("dest");
    std::fs::write(&dest, b"mine").unwrap();
    assert!(s3.get_stream("k", &dest).await.is_err());
    assert_eq!(std::fs::read(&dest).unwrap(), b"mine");
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_missing_destination_directory_is_not_a_missing_key() {
    let (_stub, s3) = Stub::start(Behaviour::NoEtag, Some(&[7; 1000])).await;
    let dir = tempfile::tempdir().unwrap();
    let error = s3.get_stream("k", &dir.path().join("missing/dest")).await.unwrap_err();
    assert_eq!(s3db::ErrorKind::of(&error), s3db::ErrorKind::Other, "{error:#}");
}

/// Dropped with half the body in: a retry to the same path must find nothing in its way.
#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_dropped_download_leaves_the_destination_as_it_was() {
    let (stub, s3) = Stub::start(Behaviour::PauseInResponseBody, Some(&[7; 1 << 20])).await;
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("dest");
    std::fs::write(&dest, b"mine").unwrap();
    let path = dest.clone();
    let call = tokio::spawn(async move { s3.get_stream("k", &path).await });
    stub.arrived.acquire().await.unwrap().forget();
    // Time for the driver to take in the half that was sent.
    tokio::time::sleep(Duration::from_millis(500)).await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    assert_eq!(std::fs::read(&dest).unwrap(), b"mine");
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

async fn advance(by: Duration) {
    tokio::time::pause();
    tokio::time::advance(by).await;
    tokio::time::resume();
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// A runtime that nobody drives any more keeps its connections open and sends nothing over them: whoever took
/// one of those would wait for as long as a request may take.
#[test]
fn a_runtime_that_nobody_drives_does_not_hold_up_the_requests_of_others() {
    let (server, idle, other) = (
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap(),
        runtime(),
        runtime(),
    );
    let (stub, s3) = server.block_on(Stub::start(Behaviour::NoEtag, None));
    for round in 0..3 {
        for turn in [&idle, &other] {
            let call = async { tokio::time::timeout(Duration::from_secs(10), s3.list_page("", None, 1)).await };
            turn.block_on(call)
                .unwrap_or_else(|_| panic!("no answer in round {round}"))
                .unwrap_err();
        }
    }
    assert!(stub.count("GET") >= 6);
}

/// However many there are, each goes on with the connections it has.
#[test]
fn many_runtimes_that_take_turns_keep_their_connections() {
    const RUNTIMES: usize = 40;
    let server = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (stub, s3) = server.block_on(Stub::start(Behaviour::NoEtag, None));
    let runtimes: Vec<_> = (0..RUNTIMES).map(|_| runtime()).collect();
    for _ in 0..3 {
        for runtime in &runtimes {
            runtime.block_on(async {
                s3.list_page("", None, 1).await.unwrap_err();
                // For the task of the connection to give it back.
                tokio::time::sleep(Duration::from_millis(5)).await;
            });
        }
    }
    assert_eq!(stub.connections.load(Ordering::SeqCst), RUNTIMES);
}

/// Nor does one that was finding out what the endpoint does when it stopped.
#[test]
fn a_probe_that_stopped_halfway_does_not_hold_up_the_writes_of_others() {
    let (server, idle, other) = (
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap(),
        runtime(),
        runtime(),
    );
    let (_stub, s3) = server.block_on(Stub::start(Behaviour::NoEtag, None));
    let mut write = s3.put_cas("k", b"idle".to_vec(), None);
    let mut delete = s3.delete_cas("k", ETAG);
    idle.block_on(async {
        assert!(futures::poll!(write.as_mut()).is_pending());
        assert!(futures::poll!(delete.as_mut()).is_pending());
    });
    other.block_on(async {
        // Less than one that goes on is waited for.
        let limit = Duration::from_secs(4);
        let written = tokio::time::timeout(limit, s3.put_cas("k", b"other".to_vec(), None)).await;
        assert_eq!(written.expect("the write never ended").unwrap(), Cas::Ok);
        let deleted = tokio::time::timeout(limit, s3.delete_cas("k", ETAG)).await;
        assert_eq!(deleted.expect("the delete never ended").unwrap(), Cas::Ok);
    });
}
