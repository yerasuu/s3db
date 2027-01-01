//! What the S3 driver does after a request that got no answer, against a local server that can still carry it out later.
//! Nothing here leaves the machine.

use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
use md5::{Digest, Md5};
use s3db::backup::{
    BackupOptions, Destination, OnExisting, RestoreOptions, Source, backup_collection, delete_backup,
    restore_collection,
};
use s3db::db::{Batch, Database, NewDatabase, Options};
use s3db::key_rotation::{forget_key, get_or_create_keyring, reencrypt, rotate};
use s3db::ttl::{clear_expiry, expiry_of, set_expiry};
use s3db::{
    Backend, Blob, Cas, Cipher, CipherAlgorithm, Collection, DeleteOutcome, ErrorKind, IndexHasher, MultiIndex,
    RetryBackend, S3Backend, S3Params, SecondaryIndex, Segment, delete_object_cas, delete_prefix, object_exists,
};
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[path = "unanswered/old_markers.rs"]
mod old_markers;
#[path = "unanswered/others.rs"]
mod others;

const MARKER: &[u8] = b"s3db deleted object\n";

/// What becomes of a request.
#[derive(Clone, Copy)]
enum Mishap {
    /// Nothing: the request is carried out, so that a later one like it can be picked.
    None,
    /// It is held up on its way, until [`Store::land`], and its connection breaks.
    Late,
    /// The same, and a proxy answers with this status.
    LateBehindProxy(u16),
    /// The store turns it down with this status.
    Fails(u16),
    /// The connection breaks before its body has come.
    #[cfg(feature = "streaming")]
    Cut,
}

#[derive(Clone, Copy, Default)]
struct Endpoint {
    /// Without `If-Match` on `DELETE`, as R2.
    ignores_delete_conditions: bool,
    /// Without conditions on `PUT` either.
    ignores_put_conditions: bool,
}

#[derive(Clone)]
struct Request {
    method: String,
    key: String,
    head: String,
    body: Vec<u8>,
}

#[derive(Default)]
struct Store {
    endpoint: Endpoint,
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
    /// How many seconds ago some of them were stored, at noon. The rest were right then.
    ages: Mutex<HashMap<String, u32>>,
    /// For the requests that start with each, `METHOD key`, in order.
    mishaps: Mutex<Vec<(String, Mishap)>>,
    late: Mutex<Vec<Request>>,
    /// `METHOD key` of each.
    seen: Mutex<Vec<String>>,
}

fn etag(body: &[u8]) -> String {
    let digest: String = Md5::digest(body).iter().map(|byte| format!("{byte:02x}")).collect();
    format!("\"{digest}\"")
}

fn header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    let mut lines = head.lines().filter_map(|line| line.split_once(':'));
    let (_, value) = lines.find(|(found, _)| found.eq_ignore_ascii_case(name))?;
    Some(value.trim())
}

/// Undoes the encoding of a URL.
fn decoded(text: &str) -> String {
    let mut bytes = Vec::new();
    let mut rest = text;
    while let Some((plain, encoded)) = rest.split_once('%') {
        bytes.extend_from_slice(plain.as_bytes());
        bytes.push(u8::from_str_radix(&encoded[..2], 16).unwrap());
        rest = &encoded[2..];
    }
    bytes.extend_from_slice(rest.as_bytes());
    String::from_utf8(bytes).unwrap()
}

/// Takes the framing off a streamed upload.
fn unchunked(mut framed: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    loop {
        let end = framed.windows(2).position(|two| two == b"\r\n").unwrap();
        let line = std::str::from_utf8(&framed[..end]).unwrap();
        let len = usize::from_str_radix(line.split(';').next().unwrap(), 16).unwrap();
        if len == 0 {
            return body;
        }
        body.extend_from_slice(&framed[end + 2..end + 2 + len]);
        framed = &framed[end + 4 + len..];
    }
}

fn between<'a>(text: &'a str, start: &str, end: &str) -> Vec<&'a str> {
    let parts = text.split(start).skip(1);
    parts.map(|part| part.split(end).next().unwrap()).collect()
}

impl Store {
    async fn start(endpoint: Endpoint) -> (Arc<Store>, S3Backend) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        (Store::serve(endpoint, listener), connect(address))
    }

    fn serve(endpoint: Endpoint, listener: TcpListener) -> Arc<Store> {
        let store = Arc::new(Store {
            endpoint,
            ..Store::default()
        });
        let serving = Arc::clone(&store);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(Arc::clone(&serving).answer(socket));
            }
        });
        store
    }

    fn next(&self, request: &str, mishap: Mishap) {
        self.mishaps.lock().unwrap().push((request.to_string(), mishap));
    }

    fn stored(&self, key: &str) -> Option<Vec<u8>> {
        self.objects.lock().unwrap().get(key).cloned()
    }

    fn take_seen(&self) -> Vec<String> {
        std::mem::take(&mut self.seen.lock().unwrap())
    }

    /// Carries out what was held up.
    fn land(&self) {
        let late = std::mem::take(&mut *self.late.lock().unwrap());
        assert!(!late.is_empty(), "nothing was held up");
        for request in late {
            self.carry_out(&request);
        }
    }

    fn mishap(&self, request: &Request) -> Option<Mishap> {
        let mut mishaps = self.mishaps.lock().unwrap();
        let line = format!("{} {}", request.method, request.key);
        let hit = mishaps.iter().position(|(on, _)| line.starts_with(on.as_str()))?;
        Some(mishaps.remove(hit).1)
    }

    /// The status, the headers and the body of the answer.
    fn carry_out(&self, request: &Request) -> (u16, String, Vec<u8>) {
        let mut objects = self.objects.lock().unwrap();
        let current = objects.get(&request.key).cloned();
        let ignores = match request.method.as_str() {
            "PUT" => self.endpoint.ignores_put_conditions,
            _ => self.endpoint.ignores_delete_conditions,
        };
        if request.method != "GET" && request.method != "HEAD" && !ignores {
            let is_met = match (
                header(&request.head, "if-match"),
                header(&request.head, "if-none-match"),
            ) {
                (Some(_), _) if current.is_none() => return no_such_key(),
                (Some(named), _) => current.as_deref().map(etag).as_deref() == Some(named),
                (None, Some(_)) => current.is_none(),
                (None, None) => true,
            };
            if !is_met {
                return error(412, "PreconditionFailed");
            }
        }
        match request.method.as_str() {
            "PUT" => {
                let is_framed = header(&request.head, "x-amz-decoded-content-length").is_some();
                let body = if is_framed {
                    unchunked(&request.body)
                } else {
                    request.body.clone()
                };
                let etag = etag(&body);
                self.ages.lock().unwrap().remove(&request.key);
                objects.insert(request.key.clone(), body);
                (200, format!("etag: {etag}\r\n"), Vec::new())
            }
            "DELETE" => {
                objects.remove(&request.key);
                (204, String::new(), Vec::new())
            }
            "POST" => {
                let named = String::from_utf8(request.body.clone()).unwrap();
                let mut deleted = String::new();
                for key in between(&named, "<Key>", "</Key>") {
                    objects.remove(key);
                    deleted.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
                }
                let answer = format!("<DeleteResult>{deleted}</DeleteResult>");
                (200, String::new(), answer.into_bytes())
            }
            "GET" if request.key.is_empty() => {
                let query = request.head.lines().next().unwrap();
                let prefix = between(query, "prefix=", "&").first().map_or("", |prefix| *prefix);
                let prefix = decoded(prefix.split(' ').next().unwrap());
                let after = between(query, "start-after=", "&").first().map_or("", |after| *after);
                let after = decoded(after.split(' ').next().unwrap());
                let mut listed = String::new();
                // As this machine's, or the age of nothing would be believed.
                let now = SystemTime::now();
                let written = |at: SystemTime, format| DateTime::from(at).fmt(format).unwrap();
                for (key, body) in objects.iter() {
                    if key.starts_with(&prefix) && *key > after {
                        let (etag, size) = (etag(body), body.len());
                        let age = self.ages.lock().unwrap().get(key).copied().unwrap_or_default();
                        let since = written(now - Duration::from_secs(age.into()), DateTimeFormat::DateTime);
                        listed.push_str(&format!(
                            "<Contents><Key>{key}</Key><Size>{size}</Size><ETag>{etag}</ETag>\
                             <LastModified>{since}</LastModified></Contents>"
                        ));
                    }
                }
                let answer = format!("<ListBucketResult><IsTruncated>false</IsTruncated>{listed}</ListBucketResult>");
                let date = format!("date: {}\r\n", written(now, DateTimeFormat::HttpDate));
                (200, date, answer.into_bytes())
            }
            "GET" | "HEAD" => match current {
                Some(body) => (200, format!("etag: {}\r\n", etag(&body)), body),
                None => no_such_key(),
            },
            other => panic!("unexpected {other}"),
        }
    }

    async fn answer(self: Arc<Self>, mut socket: TcpStream) {
        loop {
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                let Ok(byte) = socket.read_u8().await else { return };
                head.push(byte);
            }
            let head = String::from_utf8(head).unwrap();
            let mut words = head.split(' ');
            let method = words.next().unwrap().to_string();
            let path = words.next().unwrap().split('?').next().unwrap();
            let key = decoded(path.trim_start_matches("/b").trim_start_matches('/'));
            let mut request = Request {
                method,
                key,
                head,
                body: Vec::new(),
            };
            let mishap = self.mishap(&request);
            #[cfg(feature = "streaming")]
            if matches!(mishap, Some(Mishap::Cut)) {
                return;
            }
            let len = header(&request.head, "content-length").map_or(0, |len| len.parse().unwrap());
            request.body = vec![0; len];
            if socket.read_exact(&mut request.body).await.is_err() {
                return;
            }
            let seen = format!("{} {}", request.method, request.key);
            self.seen.lock().unwrap().push(seen);
            let is_head = request.method == "HEAD";
            let (status, headers, body) = match mishap {
                None | Some(Mishap::None) => self.carry_out(&request),
                Some(Mishap::Fails(status)) => error(status, "Stub"),
                Some(Mishap::LateBehindProxy(status)) => {
                    self.late.lock().unwrap().push(request);
                    error(status, "Stub")
                }
                Some(_) => {
                    self.late.lock().unwrap().push(request);
                    return;
                }
            };
            let len = body.len();
            let answer = format!("HTTP/1.1 {status} x\r\n{headers}content-length: {len}\r\n\r\n");
            let mut answer = answer.into_bytes();
            if !is_head {
                answer.extend(body);
            }
            if socket.write_all(&answer).await.is_err() {
                return;
            }
        }
    }
}

fn error(status: u16, code: &str) -> (u16, String, Vec<u8>) {
    let body = format!("<Error><Code>{code}</Code></Error>");
    (
        status,
        "content-type: application/xml\r\n".to_string(),
        body.into_bytes(),
    )
}

fn no_such_key() -> (u16, String, Vec<u8>) {
    error(404, "NoSuchKey")
}

fn connect(address: SocketAddr) -> S3Backend {
    let mut params = S3Params::new("b", "AKIA", "s3cret".to_string().into());
    params.endpoint_url = Some(format!("http://{address}"));
    params.path_style = true;
    params.allow_insecure_http = true;
    S3Backend::new(&params).unwrap()
}

/// Two attempts for each request, and not the SDK's.
fn twice(s3: S3Backend) -> RetryBackend {
    RetryBackend::new(Arc::new(s3), 1, Duration::from_millis(1))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

/// `error` is the refusal of a change to `key`, and tells what for and until when.
fn assert_refused(error: &anyhow::Error, key: &str) {
    assert_eq!(ErrorKind::of(error), ErrorKind::Conflict, "{error:#}");
    let text = format!("{error:#}");
    assert!(text.contains(&format!("{key}: nothing was")), "{text}");
    assert!(text.contains("never answered an earlier"), "{text}");
    let seconds: u64 = between(&text, "any more in ", " seconds")[0].parse().unwrap();
    assert!((1700..=1861).contains(&seconds), "{text}");
}

/// The attempt after it succeeds, so nobody is told of an error.
#[tokio::test]
async fn a_late_delete_does_not_take_what_was_written_after_it() {
    let (store, s3) = Store::start(Endpoint::default()).await;
    assert_eq!(s3.put_cas("k", b"old".to_vec(), None).await.unwrap(), Cas::Ok);
    store.next("DELETE k", Mishap::Late);
    assert_eq!(s3.delete("k").await.unwrap(), DeleteOutcome::new(1, 1));
    store.take_seen();

    let error = s3.put_cas("k", b"new".to_vec(), None).await.unwrap_err();
    assert_refused(&error, "k");
    assert_eq!(store.take_seen(), [""; 0], "it was sent");
    // Everything else goes on, deleting it again too.
    assert_eq!(s3.get("k").await.unwrap(), (Vec::new(), None));
    assert_eq!(s3.put_cas("other", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    assert!(s3.delete("k").await.unwrap().ensure_complete().is_ok());
    assert!(
        s3.delete_many(&["k".to_string()])
            .await
            .unwrap()
            .ensure_complete()
            .is_ok()
    );

    store.land();
    assert_eq!(store.stored("k"), None);
    assert!(store.stored("other").is_some());
}

#[tokio::test]
async fn a_delete_that_was_never_answered_can_be_repeated_and_not_written_over() {
    let (store, s3) = Store::start(Endpoint::default()).await;
    let s3 = twice(s3);
    assert_eq!(s3.put_cas("k", b"old".to_vec(), None).await.unwrap(), Cas::Ok);
    let (_, etag) = s3.get("k").await.unwrap();
    for _ in 0..2 {
        store.next("DELETE k", Mishap::Late);
    }
    assert_eq!(s3.delete("k").await.unwrap(), DeleteOutcome::new(1, 0));

    // A replacement would be lost as much as a creation.
    let error = s3.put_cas("k", b"new".to_vec(), etag.as_deref()).await.unwrap_err();
    assert_refused(&error, "k");
    assert_eq!(s3.delete("k").await.unwrap(), DeleteOutcome::new(1, 1));
}

#[tokio::test]
async fn a_late_batch_delete_keeps_its_keys_from_being_written() {
    let (store, s3) = Store::start(Endpoint::default()).await;
    let keys = ["a".to_string(), "b".to_string()];
    store.next("POST ", Mishap::Late);
    assert!(s3.delete_many(&keys).await.unwrap().ensure_complete().is_ok());
    for key in &keys {
        assert_refused(&s3.put_cas(key, b"new".to_vec(), None).await.unwrap_err(), key);
    }
    assert_eq!(s3.put_cas("c", b"new".to_vec(), None).await.unwrap(), Cas::Ok);
    assert!(s3.delete_many(&keys).await.unwrap().ensure_complete().is_ok());
}

/// Whoever gives up on it gets no answer either.
#[tokio::test]
async fn a_dropped_delete_keeps_its_key_from_being_written() {
    let (store, s3) = Store::start(Endpoint::default()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hung = connect(listener.local_addr().unwrap());
    let accepted = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        // The bucket is asked first how it is written, and only then is anything deleted.
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await.unwrap());
        }
        assert!(request.starts_with(b"GET "));
        let missing = b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
        socket.write_all(missing).await.unwrap();
        drop(socket);
        let (mut socket, _) = listener.accept().await.unwrap();
        assert_eq!(socket.read_u8().await.unwrap(), b'D');
        socket
    };
    tokio::select! {
        _ = hung.delete("k") => panic!("nobody answered"),
        socket = accepted => drop(socket),
    }
    assert_refused(&hung.put_cas("k", b"new".to_vec(), None).await.unwrap_err(), "k");
    // The other driver knows nothing of it, nor does the store.
    assert_eq!(s3.put_cas("k", b"new".to_vec(), None).await.unwrap(), Cas::Ok);
    assert!(store.stored("k").is_some());
}

/// It never got anywhere, so nothing can come of it.
#[tokio::test]
async fn a_delete_that_found_no_connection_keeps_nobody_from_its_key() {
    // Bound and not listening: connections are refused, and no other run can take the port and answer them.
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = socket.local_addr().unwrap();
    let s3 = connect(address);
    assert_eq!(s3.delete("k").await.unwrap(), DeleteOutcome::new(1, 0));

    let store = Store::serve(Endpoint::default(), socket.listen(64).unwrap());
    assert_eq!(s3.put_cas("k", b"new".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!(store.stored("k").unwrap(), b"new");
}

#[tokio::test]
async fn only_an_answer_of_the_store_itself_settles_a_delete() {
    for status in [400, 403, 500, 503] {
        let (store, s3) = Store::start(Endpoint::default()).await;
        store.next("DELETE k", Mishap::Fails(status));
        let _ = s3.delete("k").await.unwrap();
        assert_eq!(
            s3.put_cas("k", b"new".to_vec(), None).await.unwrap(),
            Cas::Ok,
            "{status}"
        );
    }
    for status in [502, 504, 524] {
        let (store, s3) = Store::start(Endpoint::default()).await;
        store.next("DELETE k", Mishap::LateBehindProxy(status));
        let _ = s3.delete("k").await.unwrap();
        assert_refused(&s3.put_cas("k", b"new".to_vec(), None).await.unwrap_err(), "k");
    }
}

/// With each kind of delete. None has to wait: what it leaves keeps the key taken.
#[tokio::test]
async fn a_late_creation_does_not_bring_back_what_was_deleted_after_it() {
    for deleted_by in ["delete", "delete_many", "delete_cas", "delete_object_cas"] {
        let (store, s3) = Store::start(Endpoint::default()).await;
        store.next("PUT k", Mishap::Late);
        assert!(s3.put_cas("k", b"v".to_vec(), None).await.is_err());
        // Conditional writes go on.
        assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
        let (_, etag) = s3.get("k").await.unwrap();
        assert_eq!(s3.put_cas("k", b"w".to_vec(), etag.as_deref()).await.unwrap(), Cas::Ok);
        let etag = s3.get("k").await.unwrap().1.unwrap();
        match deleted_by {
            "delete" => s3.delete("k").await.unwrap().ensure_complete().unwrap(),
            "delete_many" => {
                let keys = ["j".to_string(), "k".to_string()];
                assert_eq!(s3.delete_many(&keys).await.unwrap(), DeleteOutcome::new(2, 2));
            }
            "delete_cas" => assert_eq!(s3.delete_cas("k", &etag).await.unwrap(), Cas::Ok),
            _ => assert_eq!(delete_object_cas(&s3, "k", &etag).await.unwrap(), Cas::Ok),
        }

        store.land();
        assert_eq!(s3.get("k").await.unwrap(), (Vec::new(), None), "{deleted_by}");
        assert!(!object_exists(&s3, "k").await.unwrap(), "{deleted_by}");
        assert_eq!(store.stored("k").unwrap(), MARKER, "{deleted_by}");
        // And it can be used again.
        assert_eq!(s3.put_cas("k", b"new".to_vec(), None).await.unwrap(), Cas::Ok);
        assert_eq!(s3.get("k").await.unwrap().0, b"new");
    }
}

/// The write failed, and nothing is there to be deleted yet.
#[tokio::test]
async fn deleting_what_never_got_there_keeps_it_from_landing() {
    let (store, s3) = Store::start(Endpoint::default()).await;
    let docs = Collection::new("docs");
    store.next("PUT docs/a.json", Mishap::Late);
    assert!(docs.put(&s3, &cipher(), "a", &1u32, None).await.is_err());
    s3.delete("docs/a.json").await.unwrap().ensure_complete().unwrap();
    store.land();
    assert_eq!(docs.get::<u32>(&s3, &cipher(), "a").await.unwrap().0, None);
}

/// The same, removed by calls that send no delete if they find nothing.
#[tokio::test]
async fn removing_what_never_got_there_keeps_it_from_landing() {
    const DOCS: Collection = Collection::new("docs");
    const BLOBS: Blob = Blob::new("media");
    for key in ["docs/a.json", "media/a.json", "idx/email/a.json"] {
        let (store, s3) = Store::start(Endpoint::default()).await;
        let cipher = cipher();
        store.next(&format!("PUT {key}"), Mishap::Late);
        let created = match key {
            "docs/a.json" => DOCS.put(&s3, &cipher, "a", &1u32, None).await.map(drop),
            "media/a.json" => BLOBS.put(&s3, &cipher, "a", b"v", None).await.map(drop),
            _ => BY_EMAIL.claim_once(&s3, &cipher, "a", &1u32).await.map(drop),
        };
        assert!(created.is_err(), "{key}");
        // Whoever only reads leaves nothing there.
        assert_eq!(s3.get(key).await.unwrap().1, None);
        assert_eq!(store.stored(key), None);
        match key {
            "docs/a.json" => drop(DOCS.delete(&s3, &cipher, "a").await.unwrap()),
            "media/a.json" => drop(BLOBS.delete(&s3, &cipher, "a").await.unwrap()),
            _ => assert!(BY_EMAIL.release_if_held_by(&s3, &cipher, "a", &1u32).await.unwrap()),
        }
        store.land();
        assert_eq!(s3.get(key).await.unwrap().1, None, "{key}");
        assert_eq!(store.stored(key).unwrap(), MARKER, "{key}");
    }
}

/// The same, removed with all there is under a prefix: no listing shows what is still to land.
#[tokio::test]
async fn removing_a_prefix_keeps_what_never_got_there_from_landing() {
    const DOCS: Collection = Collection::new("docs");
    let all = [
        ("docs/a.json", "docs/b.json", "docs2/a.json"),
        (
            "idx/genre/action/a.json",
            "idx/genre/action/b.json",
            "idx/genre/action2/a.json",
        ),
        (
            ".conf/backups/day/docs/a.json",
            ".conf/backups/day/docs.manifest.json",
            ".conf/backups/day2/docs/a.json",
        ),
        (
            "docs/.history/a/1.json",
            "docs/.history/b/1.json",
            "docs/.created/a.json",
        ),
    ];
    for (key, other, elsewhere) in all {
        let (store, s3) = Store::start(Endpoint::default()).await;
        assert_eq!(s3.put_cas(other, b"v".to_vec(), None).await.unwrap(), Cas::Ok);
        for key in [key, elsewhere] {
            store.next(&format!("PUT {key}"), Mishap::Late);
            assert!(s3.put_cas(key, b"v".to_vec(), None).await.is_err());
        }
        // Whoever only lists leaves nothing there.
        assert_eq!(s3.list_prefix("").await.unwrap().len(), 1, "{key}");
        assert_eq!(store.stored(key), None);
        match key {
            "docs/a.json" => assert!(delete_prefix(&s3, "docs/").await.unwrap().is_complete()),
            "docs/.history/a/1.json" => assert_eq!(DOCS.forget_deleted_history(&s3).await.unwrap(), 1),
            ".conf/backups/day/docs/a.json" => delete_backup(&s3, "day").await.unwrap(),
            _ => assert!(BY_GENRE.clear(&s3, "action").await.unwrap().is_complete()),
        }
        store.land();
        assert_eq!(store.stored(key).unwrap(), MARKER, "{key}");
        assert_eq!(s3.get(other).await.unwrap().1, None, "{key}");
        assert_eq!(store.stored(elsewhere).unwrap(), b"v", "{key}");
    }
}

/// Of what is on its way to an index, only what is outside its hashed names matters to whoever clears those.
#[tokio::test]
async fn clearing_an_old_index_keeps_what_never_got_there_from_landing() {
    let (store, s3) = Store::start(Endpoint::default()).await;
    let cipher = cipher();
    let segment = Segment::Hashed(IndexHasher::get_or_create(&s3, &cipher).await.unwrap());
    let hashed = SecondaryIndex::new("idx", "email", segment);
    assert!(hashed.claim_once(&s3, &cipher, "ana", &1u32).await.unwrap());
    assert!(BY_EMAIL.claim_once(&s3, &cipher, "ana", &1u32).await.unwrap());
    store.next("PUT idx/email/eve.json", Mishap::Late);
    assert!(BY_EMAIL.claim_once(&s3, &cipher, "eve", &1u32).await.is_err());
    store.next("PUT idx/email/.h1/", Mishap::Late);
    assert!(hashed.claim_once(&s3, &cipher, "joe", &1u32).await.is_err());

    let report = hashed.clear_unhashed_untyped(&s3, &cipher, "ana").await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    store.land();
    assert_eq!(store.stored("idx/email/eve.json").unwrap(), MARKER);
    assert_eq!(BY_EMAIL.resolve::<u32>(&s3, &cipher, "eve").await.unwrap().0, None);
    assert_eq!(hashed.resolve::<u32>(&s3, &cipher, "joe").await.unwrap().0, Some(1));
}

/// Nothing is refused for it, also where a conditional delete would leave another marker.
#[tokio::test]
async fn removing_a_prefix_takes_the_marker_away_that_a_creation_is_to_land_over() {
    for ignores_delete_conditions in [false, true] {
        let endpoint = Endpoint {
            ignores_delete_conditions,
            ..Endpoint::default()
        };
        let (store, s3) = Store::start(endpoint).await;
        store.objects.lock().unwrap().insert("k/a".to_string(), MARKER.to_vec());
        store.next("PUT k/a", Mishap::Fails(412));
        store.next("PUT k/a", Mishap::Late);
        assert!(s3.put_cas("k/a", b"v".to_vec(), None).await.is_err());
        assert!(delete_prefix(&s3, "k/").await.unwrap().is_complete());
        store.land();
        assert_eq!(store.stored("k/a"), None);
    }
}

/// Nor is it refused where the deadline is to land over a marker, which a conditional delete can only leave again.
#[tokio::test]
async fn a_deadline_without_an_answer_is_cancelled_at_once() {
    static DOCS: Collection = Collection::new("docs");
    const KEY: &str = "docs/.expiry-at/a.json";
    for ignores_delete_conditions in [false, true] {
        for has_marker in [false, true] {
            for has_another in [false, true] {
                let endpoint = Endpoint {
                    ignores_delete_conditions,
                    ..Endpoint::default()
                };
                let (store, s3) = Store::start(endpoint).await;
                let cipher = cipher();
                let set = || set_expiry(&s3, &cipher, &DOCS, "a", SystemTime::now());
                if has_marker {
                    store.objects.lock().unwrap().insert(KEY.to_string(), MARKER.to_vec());
                    store.next(&format!("PUT {KEY}"), Mishap::Fails(412));
                }
                store.next(&format!("PUT {KEY}"), Mishap::Late);
                assert!(set().await.is_err());
                if has_another {
                    set().await.unwrap();
                }
                clear_expiry(&s3, &cipher, &DOCS, "a").await.unwrap();
                store.land();
                let deadline = expiry_of(&s3, &cipher, &DOCS, "a").await.unwrap();
                assert_eq!(deadline, None, "{ignores_delete_conditions} {has_marker} {has_another}");
            }
        }
    }
}

/// It gets there between the read that finds nothing and the marker.
#[tokio::test]
async fn an_entry_that_lands_while_it_is_being_removed_is_removed() {
    let (store, s3) = Store::start(Endpoint::default()).await;
    let docs = Collection::new("docs");
    let cipher = cipher();
    store.next("PUT docs/a.json", Mishap::Late);
    assert!(docs.put(&s3, &cipher, "a", &1u32, None).await.is_err());
    let sealed = store.late.lock().unwrap()[0].body.clone();
    // The answer to the marker, as if the entry were there by then.
    store.next("PUT docs/a.json", Mishap::Fails(412));
    let landing = Arc::clone(&store);
    let land = async move {
        while !landing.mishaps.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        landing
            .objects
            .lock()
            .unwrap()
            .insert("docs/a.json".to_string(), sealed);
    };
    let removal = async { tokio::join!(docs.delete(&s3, &cipher, "a"), land) };
    let (deleted, ()) = tokio::time::timeout(Duration::from_secs(30), removal).await.unwrap();
    deleted.unwrap();
    assert_eq!(docs.get::<u32>(&s3, &cipher, "a").await.unwrap().0, None);
}

/// That creation waits for a marker, so the one that is there has to go.
#[tokio::test]
async fn removing_what_is_to_land_over_a_marker_takes_the_marker_away() {
    for ignores_delete_conditions in [false, true] {
        let endpoint = Endpoint {
            ignores_delete_conditions,
            ..Endpoint::default()
        };
        let (store, s3) = Store::start(endpoint).await;
        let docs = Collection::new("docs");
        let key = "docs/a.json";
        store.objects.lock().unwrap().insert(key.to_string(), MARKER.to_vec());
        store.next("PUT docs/a.json", Mishap::Fails(412));
        store.next("PUT docs/a.json", Mishap::Late);
        assert!(docs.put(&s3, &cipher(), "a", &1u32, None).await.is_err());

        let deleted = docs.delete(&s3, &cipher(), "a").await;
        if ignores_delete_conditions {
            assert_refused(&deleted.unwrap_err(), key);
            continue;
        }
        deleted.unwrap();
        store.land();
        assert_eq!(store.stored(key), None);
    }
}

#[tokio::test]
async fn a_late_creation_over_a_marker_does_not_come_back_either() {
    let without_conditional_deletes = Endpoint {
        ignores_delete_conditions: true,
        ..Endpoint::default()
    };
    let (store, s3) = Store::start(without_conditional_deletes).await;
    let delete = async || {
        let etag = s3.get("k").await.unwrap().1.unwrap();
        delete_object_cas(&s3, "k", &etag).await
    };
    assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!(delete().await.unwrap(), Cas::Ok);
    assert_eq!(store.stored("k").unwrap(), MARKER);
    // The first request finds the marker, and the second one replaces it.
    store.next("PUT k", Mishap::Fails(412));
    store.next("PUT k", Mishap::Late);
    assert!(s3.put_cas("k", b"v".to_vec(), None).await.is_err());
    assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);

    // All that this one can do is to leave another marker.
    assert_refused(&delete().await.unwrap_err(), "k");
    s3.delete("k").await.unwrap().ensure_complete().unwrap();
    store.land();
    assert_eq!(store.stored("k"), None);
}

/// Only what is there by then and has the version it names goes with a conditional request.
#[tokio::test]
async fn late_replacements_and_conditional_deletes_block_nothing() {
    let (store, s3) = Store::start(Endpoint::default()).await;
    assert_eq!(s3.put_cas("k", b"1".to_vec(), None).await.unwrap(), Cas::Ok);
    let etag = s3.get("k").await.unwrap().1.unwrap();
    // Asked now whether it has conditional deletes.
    assert_eq!(s3.delete_cas("k", "\"other\"").await.unwrap(), Cas::Conflict);
    store.next("PUT k", Mishap::Late);
    store.next("DELETE k", Mishap::Late);
    assert!(s3.put_cas("k", b"2".to_vec(), Some(&etag)).await.is_err());
    assert!(s3.delete_cas("k", &etag).await.is_err());

    assert_eq!(s3.put_cas("k", b"3".to_vec(), Some(&etag)).await.unwrap(), Cas::Ok);
    store.land();
    assert_eq!(store.stored("k").unwrap(), b"3");
    s3.delete("k").await.unwrap().ensure_complete().unwrap();
    assert_eq!(store.stored("k"), None);
}

const BY_EMAIL: SecondaryIndex = SecondaryIndex::new("idx", "email", Segment::Raw);
const BY_GENRE: MultiIndex = MultiIndex::new("idx", "genre", Segment::Raw);

/// Deleted on condition, or replaced by a marker where there is no such delete.
#[tokio::test]
async fn a_late_release_keeps_nobody_from_the_value_and_takes_no_later_claim() {
    for ignores_delete_conditions in [false, true] {
        let endpoint = Endpoint {
            ignores_delete_conditions,
            ..Endpoint::default()
        };
        let removal = if ignores_delete_conditions { "PUT" } else { "DELETE" };
        let (store, s3) = Store::start(endpoint).await;
        let (s3, cipher) = (twice(s3), cipher());
        let (key, typed) = (BY_EMAIL.key("a").unwrap(), BY_EMAIL.key_typed(&7u64));
        assert!(BY_EMAIL.claim_once(&s3, &cipher, "a", &1u32).await.unwrap());
        assert!(BY_EMAIL.claim_once_typed(&s3, &cipher, &7u64, &1u32).await.unwrap());
        for key in [&key, &typed] {
            store.next(&format!("{removal} {key}"), Mishap::Late);
        }
        // Another attempt gets there.
        BY_EMAIL.release(&s3, "a").await.unwrap();
        BY_EMAIL.release_typed(&s3, &7u64).await.unwrap();

        assert!(BY_EMAIL.claim_once(&s3, &cipher, "a", &2u32).await.unwrap());
        assert!(BY_EMAIL.claim_once_typed(&s3, &cipher, &7u64, &2u32).await.unwrap());
        store.land();
        assert_eq!(BY_EMAIL.resolve(&s3, &cipher, "a").await.unwrap().0, Some(2u32));
        let held = BY_EMAIL.resolve_typed(&s3, &cipher, &7u64).await.unwrap();
        assert_eq!(held.0, Some(2u32));
    }
}

#[tokio::test]
async fn a_release_that_was_never_answered_can_be_repeated_and_claimed_after() {
    let (store, s3) = Store::start(Endpoint::default()).await;
    let cipher = cipher();
    let key = BY_EMAIL.key("a").unwrap();
    assert!(BY_EMAIL.claim_once(&s3, &cipher, "a", &1u32).await.unwrap());
    store.next(&format!("DELETE {key}"), Mishap::Late);
    assert!(BY_EMAIL.release(&s3, "a").await.is_err());
    BY_EMAIL.release(&s3, "a").await.unwrap();
    assert!(BY_EMAIL.claim_once(&s3, &cipher, "a", &2u32).await.unwrap());
    store.land();
    assert_eq!(BY_EMAIL.resolve(&s3, &cipher, "a").await.unwrap().0, Some(2u32));
}

#[tokio::test]
async fn a_late_removal_of_a_member_keeps_nobody_from_adding_it_again() {
    let (store, s3) = Store::start(Endpoint::default()).await;
    let (s3, cipher) = (twice(s3), cipher());
    let key = BY_GENRE.entry_key("action", "work").unwrap();
    BY_GENRE.add_member(&s3, &cipher, "action", "work").await.unwrap();
    store.next(&format!("DELETE {key}"), Mishap::Late);
    BY_GENRE.remove(&s3, "action", "work").await.unwrap();
    BY_GENRE.add_member(&s3, &cipher, "action", "work").await.unwrap();
    store.land();
    assert!(BY_GENRE.contains(&s3, &cipher, "action", "work").await.unwrap());
}

/// A marker for each member ever removed would stay, so it goes with a plain delete there.
#[tokio::test]
async fn without_conditional_deletes_a_removed_member_leaves_nothing() {
    let endpoint = Endpoint {
        ignores_delete_conditions: true,
        ..Endpoint::default()
    };
    let (store, s3) = Store::start(endpoint).await;
    let cipher = cipher();
    let key = BY_GENRE.entry_key("action", "work").unwrap();
    BY_GENRE.add_member(&s3, &cipher, "action", "work").await.unwrap();
    BY_GENRE.remove(&s3, "action", "work").await.unwrap();
    assert_eq!(store.stored(&key), None);

    // And a late one can't take what is added after it.
    BY_GENRE.add_member(&s3, &cipher, "action", "work").await.unwrap();
    store.next(&format!("DELETE {key}"), Mishap::Late);
    BY_GENRE.remove(&s3, "action", "work").await.unwrap();
    let error = BY_GENRE.add_member(&s3, &cipher, "action", "work").await.unwrap_err();
    assert_refused(&error, &key);
}

/// The claim got no answer either, and lands after the release that found nothing.
#[tokio::test]
async fn a_late_claim_does_not_come_back_after_its_release() {
    let (store, s3) = Store::start(Endpoint::default()).await;
    let cipher = cipher();
    store.next(&format!("PUT {}", BY_EMAIL.key("a").unwrap()), Mishap::Late);
    assert!(BY_EMAIL.claim_once(&s3, &cipher, "a", &1u32).await.is_err());
    BY_EMAIL.release(&s3, "a").await.unwrap();
    store.land();
    assert_eq!(BY_EMAIL.resolve::<u32>(&s3, &cipher, "a").await.unwrap().0, None);
    assert!(BY_EMAIL.claim_once(&s3, &cipher, "a", &2u32).await.unwrap());
}

/// One read and one delete, once it is known what the endpoint can do.
#[tokio::test]
async fn a_release_takes_one_read_more() {
    let (store, s3) = Store::start(Endpoint::default()).await;
    let cipher = cipher();
    let key = BY_EMAIL.key("a").unwrap();
    for _ in 0..2 {
        assert!(BY_EMAIL.claim_once(&s3, &cipher, "a", &1u32).await.unwrap());
        store.take_seen();
        BY_EMAIL.release(&s3, "a").await.unwrap();
    }
    assert_eq!(store.take_seen(), [format!("GET {key}"), format!("DELETE {key}")]);
}

const USERS: Collection = Collection::new("users");
const CURSOR: &str = "users/.restore.json";

/// A backup `daily` of one entry, in the same store.
async fn backed_up(s3: &dyn Backend, cipher: &Cipher) {
    assert_eq!(USERS.put(s3, cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
    let (source, destination) = (Source::new(s3, cipher), Destination::new(s3, cipher));
    backup_collection(source, destination, &USERS, "daily", BackupOptions::default())
        .await
        .unwrap();
}

async fn restore(s3: &dyn Backend, cipher: &Cipher) -> anyhow::Result<()> {
    let (source, destination) = (Source::new(s3, cipher), Destination::new(s3, cipher));
    let overwrite = RestoreOptions::default().on_existing(OnExisting::Overwrite);
    restore_collection(source, destination, &USERS, "daily", overwrite).await?;
    Ok(())
}

/// Another restore of the collection can begin at once, and keeps its cursor when the removal lands.
#[tokio::test]
async fn a_late_removal_of_a_restore_cursor_keeps_no_restore_from_beginning() {
    for ignores_delete_conditions in [false, true] {
        let endpoint = Endpoint {
            ignores_delete_conditions,
            ..Endpoint::default()
        };
        let (store, s3) = Store::start(endpoint).await;
        let (s3, cipher) = (twice(s3), cipher());
        backed_up(&s3, &cipher).await;
        store.take_seen();
        restore(&s3, &cipher).await.unwrap();
        // Where the cursor goes by a marker, that is the last write of it.
        let removal = if ignores_delete_conditions {
            let written = format!("PUT {CURSOR}");
            for _ in 1..store.take_seen().iter().filter(|seen| **seen == written).count() {
                store.next(&written, Mishap::None);
            }
            written
        } else {
            format!("DELETE {CURSOR}")
        };
        store.next(&removal, Mishap::Late);
        // Another attempt gets there.
        restore(&s3, &cipher).await.unwrap();
        assert_eq!(s3.get(CURSOR).await.unwrap().1, None);

        restore(&s3, &cipher).await.unwrap();
        store.land();
        assert_eq!(s3.get(CURSOR).await.unwrap().1, None);
        assert_eq!(USERS.get::<u32>(&s3, &cipher, "a").await.unwrap().0, Some(1));
    }
}

/// The creation of the cursor over the marker of the one before got no answer, so the driver can't leave a marker
/// there. A restore that did all its work is not reported as failed for that.
#[tokio::test]
async fn a_restore_ends_where_its_cursor_can_only_go_by_a_plain_delete() {
    let endpoint = Endpoint {
        ignores_delete_conditions: true,
        ..Endpoint::default()
    };
    let (store, s3) = Store::start(endpoint).await;
    let cipher = cipher();
    backed_up(&s3, &cipher).await;
    restore(&s3, &cipher).await.unwrap();
    // The first request finds the marker, and the second one replaces it.
    store.next(&format!("PUT {CURSOR}"), Mishap::Fails(412));
    store.next(&format!("PUT {CURSOR}"), Mishap::Late);
    assert!(restore(&s3, &cipher).await.is_err());

    restore(&s3, &cipher).await.unwrap();
    store.land();
    assert_eq!(store.stored(CURSOR), None);
}

/// The log of a database goes by whether its positions are taken, so it copes by itself.
#[tokio::test]
async fn a_database_goes_on_after_a_commit_without_an_answer() {
    const LIMIT: Duration = Duration::from_secs(60);
    let (store, s3) = Store::start(Endpoint::default()).await;
    let s3: Arc<dyn Backend> = Arc::new(s3);
    let cipher = Arc::new(cipher());
    let open = || {
        let (s3, cipher) = (Arc::clone(&s3), Arc::clone(&cipher));
        Database::open_or_create(s3, cipher, "app", NewDatabase::new(1), Options::default())
    };
    let database = open().await.unwrap();
    database.create_table("t", LIMIT).await.unwrap();
    for row in 0..4u8 {
        store.next("PUT app/", Mishap::Late);
        let mut batch = Batch::new();
        batch.put("t", [row], [row]);
        database.commit(batch, LIMIT).await.unwrap();
    }
    store.land();
    let snapshot = open().await.unwrap().latest().await.unwrap();
    for row in 0..4u8 {
        let found = snapshot.get("t", &[row]).await.unwrap();
        assert_eq!(found.unwrap().value, [row]);
    }
    // No marker can be left in the log, and its records could come back without one.
    let id = database.id();
    let error = Database::destroy_leaving_nothing(Arc::clone(&s3), Arc::clone(&cipher), "app", id)
        .await
        .unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
}

#[tokio::test]
async fn a_key_is_not_forgotten_while_a_write_may_need_it() {
    let (store, s3) = Store::start(Endpoint::default()).await;
    let mut ring = get_or_create_keyring(&s3, "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    let before = ring.cipher().unwrap();
    rotate(&s3, &mut ring, "p2").await.unwrap();
    assert!(reencrypt(&s3, &ring, u64::MAX).await.unwrap().is_complete());

    store.next("PUT docs/a.json", Mishap::Late);
    let docs = Collection::new("docs");
    assert!(docs.put(&s3, &before, "a", &1u32, None).await.is_err());
    let error = forget_key(&s3, &ring, &old).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
    assert!(format!("{error:#}").contains("never answered"), "{error:#}");
}

#[cfg(feature = "streaming")]
mod uploads {
    use super::*;

    const UNCONDITIONAL: Endpoint = Endpoint {
        ignores_delete_conditions: true,
        ignores_put_conditions: true,
    };

    async fn upload(s3: &dyn Backend, body: &[u8]) -> anyhow::Result<()> {
        let source = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(source.path(), body).unwrap();
        s3.put_stream("k", source.path()).await
    }

    /// Over nothing, and over another object.
    #[tokio::test]
    async fn a_late_upload_does_not_replace_a_later_one() {
        for before in [None, Some(b"before".as_slice())] {
            let (store, s3) = Store::start(Endpoint::default()).await;
            if let Some(before) = before {
                upload(&s3, before).await.unwrap();
            }
            store.next("PUT k", Mishap::Late);
            // Another attempt gets there.
            upload(&s3, b"first").await.unwrap();
            assert_eq!(store.stored("k").unwrap(), b"first");
            upload(&s3, b"second").await.unwrap();
            store.land();
            assert_eq!(store.stored("k").unwrap(), b"second");
            s3.delete("k").await.unwrap().ensure_complete().unwrap();
            assert_eq!(s3.get("k").await.unwrap(), (Vec::new(), None));
        }
    }

    #[tokio::test]
    async fn a_late_upload_does_not_bring_back_what_was_deleted_after_it() {
        let (store, s3) = Store::start(Endpoint::default()).await;
        store.next("PUT k", Mishap::Late);
        upload(&s3, b"first").await.unwrap();
        s3.delete("k").await.unwrap().ensure_complete().unwrap();
        store.land();
        assert_eq!(s3.get("k").await.unwrap(), (Vec::new(), None));
    }

    /// An upload replaces whatever is there, also what others store while it is on its way.
    #[tokio::test]
    async fn an_upload_that_others_get_ahead_of_still_replaces_what_is_there() {
        let (store, s3) = Store::start(Endpoint::default()).await;
        for _ in 0..3 {
            store.next("PUT k", Mishap::Fails(412));
        }
        upload(&s3, b"mine").await.unwrap();
        assert_eq!(store.stored("k").unwrap(), b"mine");
    }

    /// Where nothing can keep a late one from doing harm, nothing may come after it.
    #[tokio::test]
    async fn without_conditions_nothing_goes_after_an_upload_without_an_answer() {
        let (store, s3) = Store::start(UNCONDITIONAL).await;
        store.next("PUT k", Mishap::Late);
        upload(&s3, b"first").await.unwrap();
        store.take_seen();
        assert_refused(&upload(&s3, b"second").await.unwrap_err(), "k");
        assert_refused(&s3.delete("k").await.unwrap_err(), "k");
        let batch = ["j".to_string(), "k".to_string()];
        assert_refused(&s3.delete_many(&batch).await.unwrap_err(), "k");
        assert_eq!(store.take_seen(), [""; 0]);
    }

    /// The store never had the whole of it.
    #[tokio::test]
    async fn an_upload_that_was_cut_short_keeps_nobody_from_its_key() {
        let (store, s3) = Store::start(UNCONDITIONAL).await;
        store.next("PUT k", Mishap::Cut);
        upload(&s3, &vec![7; 32 << 20]).await.unwrap();
        upload(&s3, b"second").await.unwrap();
        assert_eq!(store.stored("k").unwrap(), b"second");
    }
}
