//! The S3 driver against a loopback fake of the service: how it reads the
//! answers AWS S3, R2 and broken endpoints give. Nothing here leaves the
//! machine.

// The tests at the root of `tests/` name the local engine as `s3db::LocalBackend`, and are mounted here as they are: in
// this binary `s3db` is this crate, which exports the library's with ballots in place of the engine. Whoever means the
// engine itself takes it from `library`.
extern crate s3db as library;
extern crate self as s3db;

use library::*;
use suites::LocalBackend;

/// The one of the files mounted by [`suites`], which define their own for where they are a binary of their own.
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        #[ignore = $why]
        $test
    };
}
pub(crate) use not_over_ballots;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use md5::Digest;
use s3db::key_rotation::{KeyRing, forget_key, get_or_create_keyring, reencrypt, rotate, scan_key_usage};
use s3db::ttl::{expire_due, set_expiry};
use s3db::txn::{self, TxnOp};
use s3db::{
    Backend, BackendConfig, Blob, Cas, Cipher, CipherAlgorithm, CircuitBreakerConfig, Collection, CompressionStrategy,
    ErrorKind, ExpiryConfig, GcConfig, InMemoryMetrics, LocalEngine, LocalParams, NoopMetrics, PurgeState,
    RecoveryReport, ResilienceConfig, ResilientBackend, RetryBackend, Segment, ShardedIndex, UpdateOp, build_backend,
    build_resilient_backend, get_json, put_json, recover_stale_updates, run_update,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::AbortHandle;

#[path = "s3_semantics/ballots.rs"]
mod ballots;
#[path = "s3_semantics/batch_deletes.rs"]
mod batch_deletes;
#[path = "s3_semantics/clock_verdict.rs"]
mod clock_verdict;
#[path = "s3_semantics/conditional_delete.rs"]
mod conditional_delete;
#[path = "s3_semantics/conditional_put.rs"]
mod conditional_put;
#[path = "s3_semantics/damaged_uploads.rs"]
mod damaged_uploads;
#[path = "s3_semantics/destroyed_databases.rs"]
mod destroyed_databases;
#[path = "s3_semantics/directory_keys.rs"]
mod directory_keys;
#[path = "s3_semantics/expected_etag.rs"]
mod expected_etag;
#[path = "s3_semantics/hidden_copies.rs"]
mod hidden_copies;
#[path = "s3_semantics/hidden_entries.rs"]
mod hidden_entries;
#[path = "s3_semantics/hidden_exists.rs"]
mod hidden_exists;
#[path = "s3_semantics/hidden_keys.rs"]
mod hidden_keys;
#[path = "s3_semantics/hidden_markers.rs"]
mod hidden_markers;
#[path = "s3_semantics/hidden_migrations.rs"]
mod hidden_migrations;
#[path = "s3_semantics/history_times.rs"]
mod history_times;
#[path = "s3_semantics/large_sstables.rs"]
mod large_sstables;
mod log_capture;
#[path = "s3_semantics/markers.rs"]
mod markers;
#[path = "s3_semantics/object_cas.rs"]
mod object_cas;
#[path = "s3_semantics/races.rs"]
mod races;
#[path = "s3_semantics/stated_clock.rs"]
mod stated_clock;
#[path = "s3_semantics/stored_times.rs"]
mod stored_times;
#[path = "s3_semantics/suites.rs"]
mod suites;
#[path = "s3_semantics/unruly_store.rs"]
mod unruly_store;
#[path = "s3_semantics/verify_reads.rs"]
mod verify_reads;
#[path = "s3_semantics/verify_tail.rs"]
mod verify_tail;
#[path = "s3_semantics/wrong_clock.rs"]
mod wrong_clock;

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
    /// `If-Match` on `DELETE` is checked when the request arrives and not again when the object
    /// is removed: right for one request after another, and a version stored in between goes.
    /// Such a delete is under way until a write of its key is answered, and the writes of the
    /// driver's races wait for it to have looked: see [`Fake::answer_overlapping`].
    DeletesOverlapping,
    /// As `DeletesAnyway`, and a `403` for the delete the driver tries that out with.
    DeniesDeletingProbes,
    /// A `403` for everything under the prefix of the driver's probes.
    DeniesProbes,
    /// `If-None-Match` on `PUT` is ignored.
    IgnoresIfNoneMatch,
    /// `If-Match` on `PUT` is ignored.
    IgnoresIfMatch,
    /// The condition in this header of a `PUT` is checked when the request arrives and not
    /// again when it is stored, as MEGA S4 was seen to do: right for one write after
    /// another, and every one of those that overlap is stored.
    TakesOverlapping(&'static str),
    /// A `PUT`, or a `DELETE` with `If-Match`, for a key that another one is under way for is
    /// answered with this. One of a race is under way until another has been: see
    /// [`Fake::answer_one_at_a_time`].
    TakesOneAtATime(u16, &'static str),
    /// A failed condition of a `PUT` is this answer instead of a `412`.
    ConflictIs(u16, &'static str),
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
    /// Every request fails with this status and code.
    Fails(u16, &'static str),
    /// The first request fails with this status and code, the rest are
    /// answered as AWS does. The driver's checks of how it can write don't count.
    FailsOnce(u16, &'static str),
    /// Requests for a key with more than 255 bytes between slashes, as on
    /// RustFS and MinIO, or with "rejected" in it, fail with this status and code.
    RejectsKeys(u16, &'static str),
    /// As MinIO `RELEASE.2025-09-07T16-13-09Z` was seen to do: it stores a key below
    /// another object's and reads it back, but leaves it out of every listing, unless the
    /// prefix goes through a directory below that object. `If-Match` on `DELETE` is ignored.
    HidesNested,
    /// A `PUT` for a key that others are stored below is turned down, as some MinIO versions do
    /// for a key that is a directory to them. The status differs between those versions.
    KeepsDirectories(u16),
    /// A `PUT` for a key below a stored object is turned down, as some MinIO versions do.
    KeepsParents,
    /// Listings are empty, whatever is stored.
    ListsNothing,
    /// Every key of a batch delete fails with this code.
    KeyErrors(&'static str),
    /// Listings show what there was before the last change.
    ListsLate,
    /// Listings still show what was deleted last.
    ListsDeleted,
    /// Listings begin at the first key, whatever they are asked.
    IgnoresStartAfter,
    /// Listings aren't in the order of the bytes of the keys.
    ListsUnordered,
}

/// What the keys start with that the driver tries anything out at.
const PROBE: &str = ".conf/s3-delete-probe/";

/// What they start with where it is conditional writes.
const PUT_PROBE: &str = ".conf/s3-delete-probe/put-";

/// What says that a bucket is written with `experimental_arbitration`.
const MARK: &str = ".conf/s3-arbitration.json";

/// How long a write is under way where that matters: enough for others sent at the same
/// time to arrive meanwhile, also on a busy machine.
const WRITE_TAKES: Duration = Duration::from_millis(100);

/// More than the sockets between the driver and the fake can hold.
const ROOM: usize = 16 << 20;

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
    content_range: Option<String>,
    body: Vec<u8>,
}

/// What goes wrong with a request, given as `METHOD key`, or as how that starts and a `*`.
/// `CHANGE key` is a `PUT` or a `DELETE`, whichever comes first.
enum Mishap {
    /// Another writer stores this first.
    Write(Vec<u8>),
    /// Another writer stores something at this other key first.
    WriteAt(String),
    /// Another writer stores this at this other key first.
    StoreAt(String, Vec<u8>),
    /// Another writer stores all of these first.
    StoreAll(Vec<(String, Vec<u8>)>),
    /// Somebody deletes the object at this other key first.
    VanishAt(String),
    /// Somebody deletes the object first.
    Vanish,
    /// It is carried out and answered with a `500`.
    LoseReply,
    /// It is answered with a `500` and not carried out.
    Fail,
    /// It is answered with this status and code and not carried out.
    Answer(u16, &'static str),
    /// Nothing, so that the next one is for the request after it.
    Nothing,
    /// Nothing, and from then on these wait too.
    Then(Vec<(String, Mishap)>),
    /// It is carried out only once the test lets it go, as a request that was long on its way:
    /// see [`Fake::hold`].
    Hold(unruly_store::Hold),
    /// It is carried out and the connection is closed with no answer.
    CutReply,
    /// The connection is closed, and it isn't carried out.
    CutRequest,
    /// The connection is closed, and it is carried out once the test lets it go.
    CutAndHold(unruly_store::Hold),
    /// A listing shows the store as it was then.
    ListAsOf(unruly_store::Snapshot),
    /// A batch delete is answered with a `200` that says of each key that it wasn't deleted.
    KeepKeys,
    /// A listing leaves these out.
    ListWithout(Vec<String>),
    /// Of what a `PUT` was to store only the first half is, and the answer is that all went well.
    StoreHalf,
    /// The same, and what is stored is as long, and isn't the same: see [`garbled`].
    Garble,
    /// It is answered with this ETag, or without any.
    #[cfg(feature = "streaming")]
    SayEtag(Option<&'static str>),
    /// The body of a `PUT` is [`garbled`] on its way here, which MEGA S4 finds out.
    Damage,
    /// Only the first half of the body arrives, before the connection is closed.
    #[cfg(feature = "streaming")]
    CutBody,
    /// The second half of the body comes once the test lets it, or not at all if it drops it.
    #[cfg(feature = "streaming")]
    PauseBody(unruly_store::Hold),
}

/// [`Fake::config`] where the fake is in another process.
fn config_at(addr: SocketAddr, time_servers: &[String], more: &str) -> BackendConfig {
    toml::from_str(&format!(
        "driver = 's3'\nbucket = 'b'\naccess_key_id = 'AKIDEXAMPLE'\nsecret_access_key = 'secret'\n\
         endpoint_url = 'http://{addr}'\npath_style = true\nallow_insecure_http = true\n\
         time_servers = {time_servers:?}\n{more}"
    ))
    .unwrap()
}

struct Fake {
    addr: SocketAddr,
    endpoint: Endpoint,
    /// Keeps the next request with a longer body than sockets have room for from being read past its head.
    before_body: Mutex<Option<unruly_store::Hold>>,
    /// The next one of each request, once.
    mishaps: Mutex<Vec<(String, Mishap)>>,
    /// Key to body and version, the version being its etag.
    objects: Mutex<unruly_store::Snapshot>,
    /// What there was before the last change.
    before: Mutex<unruly_store::Snapshot>,
    /// Whether etags are the MD5 of what is stored, as on S3, and not a version that tests can count on.
    gives_md5: AtomicBool,
    /// With that, whether they are as long and the MD5 of something else, as on S3 with a KMS.
    gives_other_digests: AtomicBool,
    /// What every answer says that objects are encrypted with.
    encryption: Mutex<Option<&'static str>>,
    /// Keys in one page of a listing.
    page: AtomicUsize,
    /// How many milliseconds each request takes to get here.
    latency: AtomicU64,
    /// How many more a `DeleteObjects` takes for each of its objects.
    removal_time: AtomicU64,
    /// Those that listings say were stored at midnight, when it is noon. They say nothing of the rest.
    old: Mutex<HashSet<String>>,
    /// When each was stored, by the clock of here, which listings only say if this is on.
    stored_at: Mutex<BTreeMap<String, SystemTime>>,
    says_stored_at: AtomicBool,
    /// How many seconds before that they say it was.
    seems_older: AtomicU64,
    writes: AtomicUsize,
    /// Keys with a `PUT` under way.
    writing: Mutex<HashSet<String>>,
    /// What the requests of races wait for each other by.
    races: tokio::sync::watch::Sender<races::Races>,
    /// Keys of which the next body is stored by [`Mishap::StoreHalf`].
    halved: Mutex<HashSet<String>>,
    /// The same for [`Mishap::Garble`].
    garbled: Mutex<HashSet<String>>,
    /// What time it is here.
    clock: Mutex<wrong_clock::Clock>,
    /// The `time_servers` of whoever connects.
    time_servers: Mutex<Vec<String>>,
    /// `METHOD key` of every request, in order.
    seen: Mutex<Vec<String>>,
    /// The key and the headers of every `PUT`.
    puts: Mutex<Vec<(String, BTreeMap<String, String>)>>,
}

/// A fake and its listener, which is closed when this is dropped. Some tests make hundreds of fakes on one runtime, and
/// the task that accepts would keep each listener until the end of the test, more than a process may have descriptors
/// for. So it has to be kept for as long as anything may connect: a backend of the fake doesn't keep it.
struct Served {
    fake: Arc<Fake>,
    listening: AbortHandle,
}

impl std::ops::Deref for Served {
    type Target = Arc<Fake>;

    fn deref(&self) -> &Arc<Fake> {
        &self.fake
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        self.listening.abort();
    }
}

/// `body` with another last byte, if that one is ASCII. Done twice it is the same as once.
fn garbled(body: &[u8]) -> Vec<u8> {
    let mut garbled = body.to_vec();
    if let Some(last) = garbled.last_mut() {
        *last |= 1 << 7;
    }
    garbled
}

fn has_wrong_md5(request: &Request) -> bool {
    let sent = request.headers.get("content-md5");
    sent.is_some_and(|md5| *md5 != BASE64_STANDARD.encode(md5::Md5::digest(&request.body)))
}

/// As the lenient servers take an `If-Match`: a list, and `*` with quotes or without.
fn is_met(if_match: &str, current: Option<&str>) -> bool {
    if_match
        .split(',')
        .map(str::trim)
        .any(|named| Some(named) == current || named.trim_start_matches("W/").trim_matches('"') == "*")
}

impl Fake {
    async fn start(endpoint: Endpoint) -> (Served, Arc<dyn Backend>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let fake = Arc::new(Fake {
            addr,
            endpoint,
            before_body: Mutex::default(),
            mishaps: Mutex::default(),
            objects: Mutex::default(),
            before: Mutex::default(),
            gives_md5: AtomicBool::new(false),
            gives_other_digests: AtomicBool::new(false),
            encryption: Mutex::default(),
            page: AtomicUsize::new(PAGE),
            latency: AtomicU64::new(0),
            removal_time: AtomicU64::new(0),
            old: Mutex::default(),
            stored_at: Mutex::default(),
            says_stored_at: AtomicBool::new(false),
            seems_older: AtomicU64::new(0),
            writes: AtomicUsize::new(1),
            writing: Mutex::default(),
            races: Default::default(),
            halved: Mutex::default(),
            garbled: Mutex::default(),
            clock: Mutex::default(),
            time_servers: Mutex::default(),
            seen: Mutex::default(),
            puts: Mutex::default(),
        });
        let accepting = Arc::clone(&fake);
        let listening = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(Arc::clone(&accepting).serve(socket));
            }
        });
        let backend = fake.connect();
        let listening = listening.abort_handle();
        (Served { fake, listening }, backend)
    }

    fn connect(&self) -> Arc<dyn Backend> {
        build_backend(&self.config("")).unwrap()
    }

    /// For a backend of this store, with `more` in its configuration.
    fn config(&self, more: &str) -> BackendConfig {
        config_at(self.addr, &self.time_servers.lock().unwrap(), more)
    }

    fn next(&self, request: &str, mishap: Mishap) {
        self.mishaps.lock().unwrap().push((request.to_string(), mishap));
    }

    fn take_mishap(&self, request: &str) -> Option<Mishap> {
        let mut mishaps = self.mishaps.lock().unwrap();
        let changed = request.strip_prefix("PUT ").or(request.strip_prefix("DELETE "));
        let hit = mishaps.iter().position(|(on, _)| match on.strip_suffix('*') {
            None if on.starts_with("CHANGE ") => on.strip_prefix("CHANGE ") == changed,
            Some(start) => request.starts_with(start),
            None => on == request,
        })?;
        Some(mishaps.remove(hit).1)
    }

    /// Stores `body` as another writer would, and returns its etag.
    fn store(&self, key: &str, body: &[u8]) -> String {
        // The driver's own must not move the etags that tests count on. As on S3, theirs is a
        // digest of the body, so one written over with the same keeps it.
        let version = match key.starts_with(PROBE) {
            _ if self.gives_md5.load(Ordering::Relaxed) => {
                let mut digest = md5::Md5::new_with_prefix(body);
                if self.gives_other_digests.load(Ordering::Relaxed) {
                    digest.update("encrypted");
                }
                u128::from_be_bytes(digest.finalize().into())
            }
            true => {
                let mut digest = DefaultHasher::new();
                body.hash(&mut digest);
                u128::from(digest.finish())
            }
            false => self.writes.fetch_add(1, Ordering::Relaxed) as u128,
        };
        self.store_as(key, body, version)
    }

    fn store_as(&self, key: &str, body: &[u8], version: u128) -> String {
        if self.halved.lock().unwrap().remove(key) {
            return self.store(key, &body[..body.len() / 2]);
        }
        if self.garbled.lock().unwrap().remove(key) {
            return self.store(key, &garbled(body));
        }
        self.old.lock().unwrap().remove(key);
        let now = self.clock.lock().unwrap().now();
        self.stored_at.lock().unwrap().insert(key.to_string(), now);
        self.objects
            .lock()
            .unwrap()
            .insert(key.to_string(), (body.to_vec(), version));
        etag(version)
    }

    /// [`Self::store`], half a day ago.
    fn store_long_ago(&self, key: &str, body: &[u8]) {
        self.store(key, body);
        self.old.lock().unwrap().insert(key.to_string());
    }

    fn last_modified(&self, key: &str) -> String {
        let older = Duration::from_secs(self.seems_older.load(Ordering::Relaxed));
        let at = aws_sdk_s3::primitives::DateTime::from(self.stored_at.lock().unwrap()[key] - older);
        at.fmt(aws_sdk_s3::primitives::DateTimeFormat::DateTime).unwrap()
    }

    fn has_below(&self, key: &str) -> bool {
        let below = format!("{key}/");
        self.objects
            .lock()
            .unwrap()
            .keys()
            .any(|stored| stored.starts_with(&below))
    }

    fn has_above(&self, key: &str) -> bool {
        let objects = self.objects.lock().unwrap();
        key.match_indices('/').any(|(end, _)| objects.contains_key(&key[..end]))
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

    /// Whether `request` is the first, but for the driver's checks of how it can write.
    fn is_first(&self, request: &Request) -> bool {
        let is_check = |request: &str| request.contains(PUT_PROBE) || request.contains(MARK);
        let seen = self.seen.lock().unwrap();
        !is_check(&request.key) && seen.iter().filter(|request| !is_check(request)).count() == 1
    }

    async fn serve(self: Arc<Self>, socket: TcpStream) {
        // A head is read a byte at a time, which unbuffered is a call to the kernel for each.
        let mut socket = BufReader::new(socket);
        while let Some(mut request) = read_request(&mut socket, &self.before_body).await {
            self.seen
                .lock()
                .unwrap()
                .push(format!("{} {}", request.method, request.key));
            let mut latency = self.latency.load(Ordering::Relaxed);
            if request.method == "POST" {
                let objects = String::from_utf8_lossy(&request.body).matches("<Key>").count();
                latency += objects as u64 * self.removal_time.load(Ordering::Relaxed);
            }
            if latency > 0 {
                tokio::time::sleep(Duration::from_millis(latency)).await;
            }
            let mishap = self.take_mishap(&format!("{} {}", request.method, request.key));
            if request.method == "PUT" {
                let put = (request.key.clone(), request.headers.clone());
                self.puts.lock().unwrap().push(put);
            }
            if matches!(mishap, Some(Mishap::Damage)) {
                request.body = garbled(&request.body);
            }
            if let Some(Mishap::Write(body)) = &mishap {
                self.store(&request.key, body);
            }
            if let Some(Mishap::WriteAt(key)) = &mishap {
                self.store(key, b"other");
            }
            if let Some(Mishap::StoreAt(key, body)) = &mishap {
                self.store(key, body);
            }
            if let Some(Mishap::StoreAll(objects)) = &mishap {
                for (key, body) in objects {
                    self.store(key, body);
                }
            }
            if matches!(mishap, Some(Mishap::Vanish)) {
                self.objects.lock().unwrap().remove(&request.key);
            }
            if let Some(Mishap::VanishAt(key)) = &mishap {
                self.objects.lock().unwrap().remove(key);
            }
            let mut applied = None;
            let mishap = match mishap {
                Some(Mishap::Then(following)) => {
                    self.mishaps.lock().unwrap().extend(following);
                    None
                }
                Some(Mishap::CutRequest) => return,
                Some(Mishap::CutAndHold(hold)) => {
                    drop(socket);
                    if let Some(report) = hold.wait().await {
                        let _ = report.send(self.answer_in_time(&request).await.status);
                    }
                    return;
                }
                Some(Mishap::Hold(hold)) => {
                    // Dropped by the test, the request is one that never arrives.
                    let Some(report) = hold.wait().await else { return };
                    applied = Some(report);
                    None
                }
                mishap => mishap,
            };
            // Nobody sees the whole of it in between.
            if matches!(mishap, Some(Mishap::StoreHalf)) {
                self.halved.lock().unwrap().insert(request.key.clone());
            }
            if matches!(mishap, Some(Mishap::Garble)) {
                self.garbled.lock().unwrap().insert(request.key.clone());
            }
            let mut response = match &mishap {
                Some(Mishap::Fail) => error(500, "InternalError"),
                _ if has_wrong_md5(&request) => error(400, "BadDigest"),
                // By the SHA-256 of the signature or the CRC32 after the body.
                Some(Mishap::Damage) => error(403, "SignatureDoesNotMatch"),
                Some(Mishap::Answer(status, code)) => error(*status, code),
                _ if self.clock.lock().unwrap().refuses(&request) => error(403, "RequestTimeTooSkewed"),
                Some(Mishap::ListAsOf(then)) if request.query.contains_key("list-type") => {
                    self.list(&request.query, then)
                }
                Some(Mishap::KeepKeys) => delete_answer(&request.body, |key| {
                    format!("<Error><Key>{key}</Key><Code>AccessDenied</Code></Error>")
                }),
                Some(Mishap::ListWithout(names)) => {
                    let mut shown = self.snapshot();
                    shown.retain(|key, _| !names.contains(key));
                    self.list(&request.query, &shown)
                }
                _ => self.answer_in_time(&request).await,
            };
            self.note_answered(&request);
            if matches!(mishap, Some(Mishap::LoseReply)) {
                response = error(500, "InternalError");
            }
            #[cfg(feature = "streaming")]
            if let Some(Mishap::SayEtag(etag)) = &mishap {
                response.etag = etag.map(str::to_string);
            }
            if let Some(applied) = applied {
                // The test may have stopped waiting for it.
                let _ = applied.send(response.status);
            }
            if matches!(mishap, Some(Mishap::CutReply)) {
                return;
            }
            let content_length = response.body.len();
            if request.method == "HEAD" {
                response.body.clear();
            }
            let mut out = format!("HTTP/1.1 {} X\r\n", response.status);
            if let Some(etag) = response.etag {
                out.push_str(&format!("ETag: {etag}\r\n"));
            }
            if let Some(encryption) = *self.encryption.lock().unwrap() {
                out.push_str(&format!("x-amz-server-side-encryption: {encryption}\r\n"));
            }
            out.push_str(&self.clock.lock().unwrap().headers());
            if let Some(range) = response.content_range {
                out.push_str(&format!("Content-Range: {range}\r\n"));
            }
            if request.key.is_empty() && !self.old.lock().unwrap().is_empty() {
                out.push_str("Date: Thu, 01 Jan 2026 12:00:00 GMT\r\n");
            }
            if response.status != 204 {
                out.push_str(&format!("Content-Length: {content_length}\r\n"));
            }
            out.push_str("\r\n");
            #[cfg(feature = "streaming")]
            if matches!(mishap, Some(Mishap::CutBody | Mishap::PauseBody(_))) {
                let (first, second) = response.body.split_at(content_length / 2);
                if socket.write_all(&[out.as_bytes(), first].concat()).await.is_err() {
                    return;
                }
                let Some(Mishap::PauseBody(hold)) = mishap else { return };
                let Some(report) = hold.wait().await else { return };
                let _ = report.send(response.status);
                if socket.write_all(second).await.is_err() {
                    return;
                }
                continue;
            }
            if socket
                .write_all(&[out.as_bytes(), &response.body].concat())
                .await
                .is_err()
            {
                return;
            }
        }
    }

    async fn answer_in_time(&self, request: &Request) -> Response {
        // Only these two list from it, and a copy of the whole store for each write of every test is dear.
        if matches!(self.endpoint, Endpoint::ListsLate | Endpoint::ListsDeleted)
            && matches!(request.method.as_str(), "PUT" | "POST" | "DELETE")
        {
            *self.before.lock().unwrap() = self.snapshot();
        }
        match self.endpoint {
            Endpoint::TakesOverlapping(header) if request.method == "PUT" && request.headers.contains_key(header) => {
                let found = self.objects.lock().unwrap().get(&request.key).cloned();
                tokio::time::sleep(WRITE_TAKES).await;
                self.answer(request, found)
            }
            Endpoint::DeletesOverlapping if request.headers.contains_key("if-match") => {
                self.answer_overlapping(request).await
            }
            Endpoint::TakesOneAtATime(status, code)
                if request.method == "PUT"
                    || (request.method == "DELETE" && request.headers.contains_key("if-match")) =>
            {
                self.answer_one_at_a_time(request, status, code).await
            }
            _ => {
                let found = self.objects.lock().unwrap().get(&request.key).cloned();
                self.answer(request, found)
            }
        }
    }

    /// `stored` is what the conditions of `request` are checked against.
    fn answer(&self, request: &Request, stored: Option<(Vec<u8>, u128)>) -> Response {
        if self.endpoint == Endpoint::NoSuchBucket {
            return error(404, "NoSuchBucket");
        }
        match self.endpoint {
            Endpoint::Fails(status, code) => return error(status, code),
            Endpoint::RejectsKeys(status, code)
                if request.key.contains("rejected") || request.key.split('/').any(|part| part.len() > 255) =>
            {
                return error(status, code);
            }
            Endpoint::KeepsDirectories(status) if request.method == "PUT" && self.has_below(&request.key) => {
                return error(status, "XMinioObjectExistsAsDirectory");
            }
            Endpoint::KeepsParents if request.method == "PUT" && self.has_above(&request.key) => {
                return error(400, "XMinioParentIsObject");
            }
            Endpoint::DeniesProbes if request.key.contains("s3-delete-probe") => return error(403, "AccessDenied"),
            Endpoint::DeniesDeletingProbes if request.method == "DELETE" && request.key.contains("s3-delete-probe") => {
                return error(403, "AccessDenied");
            }
            Endpoint::FailsOnce(status, code) if self.is_first(request) => {
                return error(status, code);
            }
            _ => {}
        }
        if request.key.len() > 1024 {
            return error(400, "KeyTooLongError");
        }
        // `DeleteObjects`, the only `POST` the driver sends.
        if request.method == "POST" {
            return self.delete_batch(&request.body);
        }
        if request.query.contains_key("list-type") {
            return match self.endpoint {
                Endpoint::ListsLate => self.list(&request.query, &self.before.lock().unwrap()),
                Endpoint::ListsDeleted => {
                    let mut shown = self.snapshot();
                    shown.extend(self.before.lock().unwrap().clone());
                    self.list(&request.query, &shown)
                }
                _ => self.list(&request.query, &self.objects.lock().unwrap()),
            };
        }
        let current = stored.as_ref().map(|(_, version)| etag(*version));
        let if_match = match (self.endpoint, request.method.as_str()) {
            (Endpoint::DeletesAnyway | Endpoint::DeniesDeletingProbes | Endpoint::HidesNested, "DELETE") => None,
            (Endpoint::IgnoresIfMatch, "PUT") => None,
            // Empty, it is as good as absent to a server that only looks at its value.
            _ => request.headers.get("if-match").filter(|named| !named.is_empty()),
        };
        let must_be_absent =
            request.headers.contains_key("if-none-match") && self.endpoint != Endpoint::IgnoresIfNoneMatch;
        let failed_condition = match (self.endpoint, request.method.as_str()) {
            (Endpoint::ConflictIs(status, code), "PUT") => error(status, code),
            _ => error(412, "PreconditionFailed"),
        };
        match request.method.as_str() {
            _ if self.endpoint == Endpoint::DeniesFirstRequest && self.is_first(request) => error(403, "AccessDenied"),
            "DELETE" if self.endpoint == Endpoint::RefusesConditionalDelete && if_match.is_some() => {
                error(501, "NotImplemented")
            }
            "GET" | "HEAD" => match stored {
                Some((body, version)) => match request.headers.get("range") {
                    Some(range) => ranged(&body, version, range),
                    None => Response {
                        status: 200,
                        etag: Some(etag(version)),
                        content_range: None,
                        body,
                    },
                },
                None => error(404, "NoSuchKey"),
            },
            "PUT" | "DELETE" if if_match.is_some() && current.is_none() => error(404, "NoSuchKey"),
            "PUT" | "DELETE" if if_match.is_some_and(|named| !is_met(named, current.as_deref())) => failed_condition,
            "PUT" if must_be_absent && current.is_some() => failed_condition,
            "PUT" if request.headers.contains_key("x-amz-copy-source") => self.copy(request),
            "PUT" => Response {
                status: 200,
                etag: Some(self.store(&request.key, &request.body)),
                content_range: None,
                body: Vec::new(),
            },
            "DELETE" => {
                self.objects.lock().unwrap().remove(&request.key);
                Response {
                    status: 204,
                    etag: None,
                    content_range: None,
                    body: Vec::new(),
                }
            }
            other => panic!("unexpected {other}"),
        }
    }

    fn delete_batch(&self, body: &[u8]) -> Response {
        delete_answer(body, |key| {
            if let Endpoint::KeyErrors(code) = self.endpoint {
                return format!("<Error><Key>{key}</Key><Code>{code}</Code></Error>");
            }
            self.objects.lock().unwrap().remove(&from_xml(key));
            format!("<Deleted><Key>{key}</Key></Deleted>")
        })
    }

    /// A continuation token is the key its page starts after, behind a `t`.
    fn list(&self, query: &BTreeMap<String, String>, objects: &unruly_store::Snapshot) -> Response {
        let token = query.get("continuation-token").map(|token| &token[1..]);
        let start = query.get("start-after").map(String::as_str);
        let after = token
            .or(start.filter(|_| self.endpoint != Endpoint::IgnoresStartAfter))
            .unwrap_or_default();
        let prefix = query.get("prefix").map(String::as_str).unwrap_or_default();
        let most = self.page.load(Ordering::Relaxed);
        let limit = query.get("max-keys").map_or(most, |max| most.min(max.parse().unwrap()));
        let page = match self.endpoint {
            Endpoint::EmptyFirstPage if token.is_none() => 0,
            Endpoint::EmptyTruncatedWithoutToken => 0,
            _ => limit,
        };
        let keys: Vec<String> = objects.keys().cloned().collect();
        let rest: Vec<&String> = keys
            .iter()
            .filter(|key| key.as_str() > after && key.starts_with(prefix))
            .filter(|key| match self.endpoint {
                Endpoint::HidesNested => !is_hidden(&keys, key, prefix),
                Endpoint::ListsNothing => false,
                _ => true,
            })
            .collect();
        let mut rest = rest;
        if self.endpoint == Endpoint::ListsUnordered {
            rest.sort_by_key(|key| key.replace('!', "~"));
        }
        let listed = &rest[..page.min(rest.len())];
        let truncated = listed.len() < rest.len();
        let contents: String = listed
            .iter()
            .map(|key| {
                let (body, version) = &objects[*key];
                let (size, etag) = (body.len(), etag(*version));
                let old = (self.old.lock().unwrap().contains(*key)).then(|| "2026-01-01T00:00:00.000Z".to_string());
                let stored = (self.says_stored_at.load(Ordering::Relaxed)).then(|| self.last_modified(key));
                let since = old
                    .or(stored)
                    .map_or(String::new(), |at| format!("<LastModified>{at}</LastModified>"));
                let key = to_xml(key);
                format!("<Contents><Key>{key}</Key><Size>{size}</Size><ETag>{etag}</ETag>{since}</Contents>")
            })
            .collect();
        let next = match self.endpoint {
            Endpoint::TruncatedWithoutToken | Endpoint::EmptyTruncatedWithoutToken => None,
            Endpoint::RepeatedToken => Some(""),
            _ => truncated.then(|| listed.last().map_or(after, |key| key.as_str())),
        };
        let next = next.map_or(String::new(), |key| {
            format!("<NextContinuationToken>t{}</NextContinuationToken>", to_xml(key))
        });
        let body = format!(
            "<?xml version=\"1.0\"?><ListBucketResult><IsTruncated>{truncated}</IsTruncated>{contents}{next}</ListBucketResult>"
        );
        Response {
            status: 200,
            etag: None,
            content_range: None,
            body: body.into_bytes(),
        }
    }
}

/// With what `of_key` says of each key of a `DeleteObjects`, which it is given as it is in the XML.
fn delete_answer(body: &[u8], of_key: impl Fn(&str) -> String) -> Response {
    let body = String::from_utf8_lossy(body);
    let keys = body
        .split("<Key>")
        .skip(1)
        .map(|part| part.split("</Key>").next().unwrap());
    let said: String = keys.map(of_key).collect();
    Response {
        status: 200,
        etag: None,
        content_range: None,
        body: format!("<?xml version=\"1.0\"?><DeleteResult>{said}</DeleteResult>").into_bytes(),
    }
}

/// MinIO walks the directory `prefix` ends in and doesn't go into the ones of objects,
/// itself included.
fn is_hidden(keys: &[String], key: &str, prefix: &str) -> bool {
    let walked = prefix.rfind('/').map_or("", |end| &prefix[..end]);
    key.match_indices('/')
        .map(|(end, _)| &key[..end])
        .any(|above| above.len() >= walked.len() && keys.iter().any(|key| key == above))
}

/// `bytes=first-last` as S3 answers it: cut at the end of the object, and a
/// `416` for one that starts at or past it.
fn ranged(body: &[u8], version: u128, range: &str) -> Response {
    let (first, last) = range.strip_prefix("bytes=").unwrap().split_once('-').unwrap();
    let (first, last): (usize, usize) = (first.parse().unwrap(), last.parse().unwrap());
    if first >= body.len() {
        return error(416, "InvalidRange");
    }
    let end = body.len().min(last + 1);
    Response {
        status: 206,
        etag: Some(etag(version)),
        content_range: Some(format!("bytes {first}-{}/{}", end - 1, body.len())),
        body: body[first..end].to_vec(),
    }
}

/// A version is a count, or a digest if it takes more than half of it.
fn etag(version: u128) -> String {
    match u64::try_from(version) {
        Ok(version) => format!("\"v{version}\""),
        Err(_) => format!("\"{version:032x}\""),
    }
}

fn to_xml(key: &str) -> String {
    key.replace('&', "&amp;").replace('<', "&lt;").replace('"', "&quot;")
}

fn from_xml(text: &str) -> String {
    let text = text.replace("&quot;", "\"").replace("&lt;", "<").replace("&gt;", ">");
    text.replace("&amp;", "&")
}

fn error(status: u16, code: &str) -> Response {
    Response {
        status,
        etag: None,
        content_range: None,
        body: format!("<?xml version=\"1.0\"?><Error><Code>{code}</Code><Message>fake</Message></Error>").into_bytes(),
    }
}

fn percent_decoded(text: &str) -> String {
    let mut parts = text.split('%');
    let mut bytes = parts.next().unwrap_or_default().as_bytes().to_vec();
    for part in parts {
        let (code, rest) = part.split_at(2);
        bytes.push(u8::from_str_radix(code, 16).unwrap());
        bytes.extend(rest.as_bytes());
    }
    String::from_utf8(bytes).unwrap()
}

/// What a streamed upload carries: parts, each after its length in hexadecimal, and a checksum after the last, which has
/// none.
fn unframed(mut framed: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    loop {
        let end = framed.windows(2).position(|end| end == b"\r\n").unwrap();
        let length = str::from_utf8(&framed[..end]).unwrap().split(';').next().unwrap();
        let (part, rest) = framed[end + 2..].split_at(usize::from_str_radix(length, 16).unwrap());
        if part.is_empty() {
            return body;
        }
        body.extend_from_slice(part);
        framed = rest.strip_prefix(b"\r\n").unwrap();
    }
}

async fn read_request(
    socket: &mut BufReader<TcpStream>,
    before_body: &Mutex<Option<unruly_store::Hold>>,
) -> Option<Request> {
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
        .map(|(name, value)| (name.to_string(), percent_decoded(value)))
        .collect();
    let key = percent_decoded(path.strip_prefix("/b/").unwrap_or_default());
    let headers: BTreeMap<String, String> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_string()))
        .collect();
    let mut body = vec![0; headers.get("content-length").map_or(0, |len| len.parse().unwrap())];
    if body.len() > ROOM {
        let hold = before_body.lock().unwrap().take();
        if let Some(hold) = hold {
            hold.wait().await?;
        }
    }
    socket.read_exact(&mut body).await.ok()?;
    if headers
        .get("content-encoding")
        .is_some_and(|encoding| encoding == "aws-chunked")
    {
        body = unframed(&body);
    }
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
    s3.delete("k").await.unwrap().ensure_complete().unwrap();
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

async fn five_keys(endpoint: Endpoint) -> (Served, Arc<dyn Backend>) {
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
            assert_eq!(ErrorKind::of(&err), ErrorKind::Refused, "{:#}", err);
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
    assert_eq!(fake.count(&format!("PUT {PROBE}")), 6);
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

/// `RequestTimeout` is a 400 about a slow connection and the rest about a body that
/// arrived damaged, and the conditional calls get no retry from the SDK.
#[tokio::test]
async fn a_conditional_write_that_arrived_late_or_damaged_is_retried() {
    let damaged = ["BadDigest", "XAmzContentSHA256Mismatch", "XAmzContentChecksumMismatch"];
    for code in ["RequestTimeout"].into_iter().chain(damaged) {
        let (fake, s3) = Fake::start(Endpoint::FailsOnce(400, code)).await;
        assert_eq!(retrying(s3).put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
        assert_eq!(fake.count("PUT k"), 2, "{code}");
    }
}

#[tokio::test]
async fn a_request_at_fault_is_not_retried() {
    for (status, code) in [
        (411, "MissingContentLength"),
        (416, "InvalidRange"),
        (422, "Unprocessable"),
    ] {
        let (fake, s3) = Fake::start(Endpoint::Fails(status, code)).await;
        assert!(retrying(s3).get_range("k", 10, 1).await.is_err());
        assert_eq!(fake.count("GET k"), 1, "{status}");
    }
}

/// A 409 is not always a lost race, and a caller retries those without end.
#[tokio::test]
async fn only_a_conditional_409_is_a_conflict() {
    for code in ["ConditionalRequestConflict", "PreconditionFailed"] {
        let (_fake, s3) = Fake::start(Endpoint::FailsOnce(409, code)).await;
        assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Conflict);
    }
    for code in ["OperationAborted", "InvalidBucketState"] {
        let (_fake, s3) = Fake::start(Endpoint::Fails(409, code)).await;
        let result = s3.put_cas("k", b"v".to_vec(), None).await;
        assert!(result.is_err(), "{code}: {result:?}");
    }
}

/// Whoever reads by a listed size tells an object that shrank or vanished since
/// from a failing store by the class of the error.
#[tokio::test]
// The engine that fails as S3 should is the deprecated one as much as the other.
#[allow(deprecated)]
async fn a_range_fails_as_it_does_on_a_local_backend() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    fake.store("k", b"short");
    fake.store("empty", b"");
    let dir = tempfile::tempdir().unwrap();
    let params = LocalParams::new(dir.path().to_string_lossy().into_owned(), LocalEngine::Files);
    let files = s3db::FilesBackend::new(&params);
    assert_eq!(files.put_cas("k", b"short".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!(files.put_cas("empty", Vec::new(), None).await.unwrap(), Cas::Ok);
    let backends: [&dyn Backend; 2] = [&files, &*s3];
    for backend in backends {
        assert_eq!(backend.get_range("k", 1, 4).await.unwrap(), b"hort");
        for (key, offset, len, kind) in [
            ("missing", 0, 4, ErrorKind::NotFound),
            ("k", 0, 6, ErrorKind::InvalidInput),
            ("k", 3, 3, ErrorKind::InvalidInput),
            ("k", 5, 1, ErrorKind::InvalidInput),
            ("k", 9, 1, ErrorKind::InvalidInput),
            ("empty", 0, 1, ErrorKind::InvalidInput),
        ] {
            let error = backend.get_range(key, offset, len).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), kind, "{key} {offset}+{len}: {error:#}");
        }
    }
}

/// XML 1.0, the form of a listing and of a batch delete, has no way to carry
/// these: one stored key would make its whole prefix unlistable.
#[tokio::test]
async fn a_key_a_listing_could_not_carry_is_never_created() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    for key in ["a\u{fffe}", "a\u{ffff}", "a\u{1}"] {
        let result = retrying(s3.clone()).put_cas(key, b"v".to_vec(), None).await;
        assert!(result.is_err(), "{key:?}: {result:?}");
    }
    assert_eq!(fake.count(""), 0);
    assert_eq!(s3.put_cas("a\u{fffd}", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
}

/// Refused before it was sent, so there is nothing for the spool to replay.
#[tokio::test]
async fn a_refused_key_leaves_nothing_in_the_spool() {
    let (_fake, s3) = Fake::start(Endpoint::Aws).await;
    let dir = tempfile::tempdir().unwrap();
    let config = {
        let mut built = ResilienceConfig::default();
        built.local_dir = dir.path().into();
        built
    };
    let stack = build_resilient_backend(s3, config, Arc::new(NoopMetrics));
    assert!(stack.backend.put_cas("a\u{ffff}", b"v".to_vec(), None).await.is_err());
    let report = stack.spool.unwrap().recover_pending().await.unwrap();
    assert_eq!((report.resolved, report.still_pending), (0, 0));
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

/// The sweep only takes records older than `max_age`, hence the wait.
async fn sweep(s3: &dyn Backend) -> usize {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let swept = txn::recover_stale(s3, &cipher(), Duration::from_millis(1)).await;
    swept.unwrap()
}

/// S3 rejects even the read of such a key, and the rollback starts with one.
#[tokio::test]
async fn a_transaction_with_a_key_too_long_for_s3_is_rolled_back() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let ops = vec![
        TxnOp::create("data/a".into(), &1i64).unwrap(),
        TxnOp::create(format!("data/{}", "k".repeat(1024)), &2i64).unwrap(),
    ];
    assert!(txn::run(&*s3, &cipher(), ops).await.is_err());

    assert_eq!(sweep(&*s3).await, 1);
    // The record is looked at once more before it goes.
    assert_eq!(sweep(&*s3).await, 0);
    assert_eq!(fake.keys(), Vec::<String>::new());
}

/// The same for a `run` that died: its keys are checked by every later sweep.
#[tokio::test]
async fn a_dead_transaction_with_a_key_too_long_for_s3_does_not_fail_the_sweeps() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let record = serde_json::json!({
        "txn_id": "00",
        "status": "Preparing",
        "started_at_ms": 1,
        "ops": [{ "key": "k".repeat(1025), "value": 1 }],
        "sealed_hashes": ["0"],
    });
    assert_eq!(
        put_json(&*s3, ".conf/txn/00.json", &record, None, &cipher())
            .await
            .unwrap(),
        Cas::Ok
    );

    assert_eq!(sweep(&*s3).await, 1);
    assert_eq!(sweep(&*s3).await, 0);
    assert_eq!(fake.keys(), [".conf/txn-aborted/00.json"]);
    assert_eq!(sweep(&*s3).await, 0);
}

async fn sweep_updates(s3: &dyn Backend) -> usize {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let swept = recover_stale_updates(s3, &cipher(), Duration::from_millis(1)).await;
    swept.unwrap().recovered
}

/// S3 takes this key, but would not take a lock holding all of it in base64.
#[tokio::test]
async fn an_update_of_a_very_long_key_commits_and_releases_its_locks() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let long = format!("data/{}", "k".repeat(800));
    let ops = vec![
        UpdateOp::create("data/a".into(), &1i64).unwrap(),
        UpdateOp::create(long.clone(), &2i64).unwrap(),
    ];
    assert!(run_update(&*s3, &cipher(), ops).await.unwrap().is_committed());
    assert_eq!(fake.keys(), ["data/a".to_owned(), long]);
}

/// S3 has no limit on a path segment, so 0.7 stored the locks of long keys in
/// base64. A commit of its own that was cut short is still owed.
#[tokio::test]
async fn a_committed_update_locked_under_the_older_long_name_is_finished() {
    let (_fake, s3) = Fake::start(Endpoint::Aws).await;
    let long = format!("data/{}", "k".repeat(200));
    let record = serde_json::json!({
        "txn_id": "00",
        "status": "Committed",
        "started_at_ms": 1,
        "ops": [{ "key": long, "value": 1, "expected_etag": null }],
    });
    assert_eq!(
        put_json(&*s3, ".conf/txn-update/00.json", &record, None, &cipher())
            .await
            .unwrap(),
        Cas::Ok
    );
    let lock = serde_json::json!({ "txn_id": "00", "acquired_at_ms": 1 });
    let name = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&long);
    assert_eq!(
        put_json(
            &*s3,
            &format!(".conf/txn-update/.locks/{name}.json"),
            &lock,
            None,
            &cipher(),
        )
        .await
        .unwrap(),
        Cas::Ok
    );
    // Taken, the key holds something else, so finishing it has to look at the lock.
    assert_eq!(put_json(&*s3, &long, &7i64, None, &cipher()).await.unwrap(), Cas::Ok);

    assert_eq!(sweep_updates(&*s3).await, 1);

    assert_eq!(get_json::<i64>(&*s3, &long, &cipher()).await.unwrap().0, 1);
}

/// What v0.7.0 left behind for such a key.
#[tokio::test]
async fn a_dead_update_whose_lock_key_is_too_long_for_s3_is_rolled_back() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let record = serde_json::json!({
        "txn_id": "00",
        "status": "Preparing",
        "started_at_ms": 1,
        "ops": [{ "key": "k".repeat(800), "value": 1, "expected_etag": null }],
    });
    assert_eq!(
        put_json(&*s3, ".conf/txn-update/00.json", &record, None, &cipher())
            .await
            .unwrap(),
        Cas::Ok
    );

    assert_eq!(sweep_updates(&*s3).await, 1);
    assert_eq!(fake.keys(), Vec::<String>::new());
}

/// The time's usual key is five bytes longer than the version's.
#[tokio::test]
async fn an_archived_version_whose_time_has_no_room_for_its_usual_key_is_pruned() {
    const NOTES: Collection = Collection::new("notes");
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let name = "n".repeat(1024 - "notes/.history//\"v1\".json".len());
    // Longer than what a new entry may have, so an earlier version created it.
    let etag = etag(1);
    let key = format!("notes/{name}.json");
    assert_eq!(put_json(&*s3, &key, &1i64, None, &cipher()).await.unwrap(), Cas::Ok);

    let put = NOTES.put(&*s3, &cipher(), &name, &2i64, Some(&etag)).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    let time = NOTES.version_timestamp(&*s3, &cipher(), &name, &etag).await;
    assert!(time.unwrap().is_some());

    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = GcConfig::default().with_history_max_age(Some(Duration::ZERO));
    let report = s3db::gc::sweep(&*s3, &cipher(), &NOTES, &config).await.unwrap();
    assert_eq!((report.history_versions_pruned, report.history_versions_dated), (1, 0));
    assert_eq!(fake.keys(), [key]);
}

/// How RustFS, MinIO and AWS say that they can't hold a key.
const KEY_REJECTIONS: [&str; 3] = ["InvalidArgument", "XMinioInvalidObjectName", "KeyTooLongError"];

/// Rejected by servers that keep each part of a key as a file. The first sorts
/// after `data/good`, the other key of its batch, and the second before it.
fn long_segments() -> [String; 2] {
    ["data/z", "data/A"].map(|start| format!("{start}{}", "n".repeat(300)))
}

#[tokio::test]
async fn a_transaction_with_a_key_the_server_rejects_is_undone() {
    for code in KEY_REJECTIONS {
        for key in long_segments() {
            let (fake, s3) = Fake::start(Endpoint::RejectsKeys(400, code)).await;
            let ops = vec![
                TxnOp::create("data/good".into(), &1i64).unwrap(),
                TxnOp::create(key, &2i64).unwrap(),
            ];
            assert!(txn::run(&*s3, &cipher(), ops).await.is_err(), "{code}");
            assert!(!fake.keys().contains(&"data/good".to_string()), "{code}");

            assert_eq!(sweep(&*s3).await, 1, "{code}");
            // Its own record, kept for the second look `recover_stale` documents.
            let left = fake.keys();
            assert!(left.len() == 1 && left[0].starts_with(".conf/txn/"), "{code} {left:?}");
            let (record, _) = get_json::<serde_json::Value>(&*s3, &left[0], &cipher()).await.unwrap();
            assert_eq!(
                (&record["status"], &record["ended"]),
                (&"Aborting".into(), &true.into())
            );

            assert_eq!(sweep(&*s3).await, 0, "{code}");
            assert_eq!(fake.keys(), Vec::<String>::new(), "{code}");
        }
    }
}

/// Leaves what a `run` that died before creating `key` would.
async fn leave_transaction(s3: &dyn Backend, key: &str) {
    let record = serde_json::json!({
        "txn_id": "00",
        "status": "Preparing",
        "started_at_ms": 1,
        "ops": [{ "key": key, "value": 1 }],
        "sealed_hashes": ["0"],
    });
    assert_eq!(
        put_json(s3, ".conf/txn/00.json", &record, None, &cipher())
            .await
            .unwrap(),
        Cas::Ok
    );
}

/// The shapes RustFS turns down, all of them with `InvalidArgument`.
#[tokio::test]
async fn a_dead_transaction_with_a_key_the_server_rejects_does_not_fail_the_sweeps() {
    let [long, _] = long_segments();
    for key in [&long, "data//rejected", "data/../rejected", "data/a\nrejected"] {
        let (fake, s3) = Fake::start(Endpoint::RejectsKeys(400, "InvalidArgument")).await;
        leave_transaction(&*s3, key).await;
        assert_eq!(sweep(&*s3).await, 1, "{key:?}");
        assert_eq!(sweep(&*s3).await, 0, "{key:?}");
        assert_eq!(fake.keys(), [".conf/txn-aborted/00.json"], "{key:?}");
    }
}

/// None of these says that the key can't be there, and without the record
/// nothing would ever undo it.
#[tokio::test]
async fn a_read_that_fails_for_another_reason_keeps_the_transaction() {
    let [long, _] = long_segments();
    for (status, code, key) in [
        (403, "AccessDenied", long.as_str()),
        (400, "AuthorizationHeaderMalformed", &long),
        (400, "RequestTimeout", &long),
        (503, "SlowDown", &long),
        (400, "InvalidArgument", "data/rejected"),
    ] {
        let (fake, s3) = Fake::start(Endpoint::RejectsKeys(status, code)).await;
        let s3 = retrying(s3);
        leave_transaction(&s3, key).await;
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            let swept = txn::recover_stale(&s3, &cipher(), Duration::from_millis(1)).await;
            assert!(swept.is_err(), "{status} {code}");
        }
        assert_eq!(fake.keys(), [".conf/txn/00.json"], "{status} {code}");
    }
}

#[tokio::test]
async fn an_update_with_a_key_the_server_rejects_leaves_nothing_behind() {
    for code in KEY_REJECTIONS {
        for key in long_segments() {
            let (fake, s3) = Fake::start(Endpoint::RejectsKeys(400, code)).await;
            let ops = vec![
                UpdateOp::create("data/good".into(), &1i64).unwrap(),
                UpdateOp::create(key, &2i64).unwrap(),
            ];
            assert!(run_update(&*s3, &cipher(), ops).await.is_err(), "{code}");
            assert_eq!(fake.keys(), Vec::<String>::new(), "{code}");
        }
    }
}

/// What earlier versions left behind for such a key.
#[tokio::test]
async fn a_dead_update_with_a_key_the_server_rejects_is_rolled_back() {
    for code in KEY_REJECTIONS {
        let (fake, s3) = Fake::start(Endpoint::RejectsKeys(400, code)).await;
        let [key, _] = long_segments();
        let record = serde_json::json!({
            "txn_id": "00",
            "status": "Preparing",
            "started_at_ms": 1,
            "ops": [{ "key": key, "value": 1, "expected_etag": null }],
        });
        assert_eq!(
            put_json(&*s3, ".conf/txn-update/00.json", &record, None, &cipher())
                .await
                .unwrap(),
            Cas::Ok
        );

        assert_eq!(sweep_updates(&*s3).await, 1, "{code}");
        assert_eq!(fake.keys(), Vec::<String>::new(), "{code}");
    }
}

/// Found out while applying, it would be too late: the transaction is committed
/// and other keys may be written already.
#[tokio::test]
async fn an_update_creating_a_key_a_listing_could_not_carry_writes_nothing() {
    for key in ["data/b\u{fffe}", "data/b\u{ffff}", "data/b\u{1}"] {
        let (fake, s3) = Fake::start(Endpoint::Aws).await;
        let dir = tempfile::tempdir().unwrap();
        let config = {
            let mut built = ResilienceConfig::default();
            built.local_dir = dir.path().into();
            built
        };
        let stack = build_resilient_backend(s3.clone(), config, Arc::new(NoopMetrics));
        for backend in [&s3, &stack.backend] {
            let ops = vec![
                UpdateOp::create("data/a".into(), &1i64).unwrap(),
                UpdateOp::create(key.into(), &2i64).unwrap(),
            ];
            assert!(run_update(&**backend, &cipher(), ops).await.is_err(), "{key:?}");
            assert_eq!(fake.keys(), Vec::<String>::new(), "{key:?}");
        }
    }
}

/// One stored before such keys were refused can still be replaced.
#[tokio::test]
async fn an_update_of_a_stored_key_a_listing_could_not_carry_is_applied() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let etag = fake.store("data/a\u{ffff}", b"old");
    let ops = vec![UpdateOp::update("data/a\u{ffff}".into(), &2i64, &etag).unwrap()];
    assert!(run_update(&*s3, &cipher(), ops).await.unwrap().is_committed());
    assert_eq!(fake.keys(), ["data/a\u{ffff}"]);
}

const UNLISTABLE: &str = "data/a\u{ffff}";
/// Where the first op of the update that [`leave_update`] leaves is set aside.
const ASIDE: &str = ".conf/txn-update-aborted/00-0.json";

/// What v0.7.0 left behind of an update creating [`UNLISTABLE`] and another key.
async fn leave_update(s3: &dyn Backend) {
    let keys = [UNLISTABLE, "data/b"];
    let record = serde_json::json!({
        "txn_id": "00",
        "status": "Committed",
        "started_at_ms": 1,
        "ops": keys.map(|key| serde_json::json!({ "key": key, "value": 1, "expected_etag": null })),
    });
    assert_eq!(
        put_json(s3, ".conf/txn-update/00.json", &record, None, &cipher())
            .await
            .unwrap(),
        Cas::Ok
    );
    for key in keys {
        let lock = serde_json::json!({ "txn_id": "00", "acquired_at_ms": 1 });
        let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key);
        assert_eq!(
            put_json(
                s3,
                &format!(".conf/txn-update/.locks/{encoded}.json"),
                &lock,
                None,
                &cipher(),
            )
            .await
            .unwrap(),
            Cas::Ok
        );
    }
}

/// Its other keys are still owed their values, and the record had the only copy
/// of this one's.
#[tokio::test]
async fn a_committed_value_whose_key_can_not_be_created_is_set_aside() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    leave_update(&*s3).await;

    assert_eq!(sweep_updates(&*s3).await, 1);
    assert_eq!(sweep_updates(&*s3).await, 0);
    assert_eq!(sweep(&*s3).await, 0);
    assert_eq!(fake.keys(), [ASIDE, "data/b"]);
    let (aside, _) = get_json::<serde_json::Value>(&*s3, ASIDE, &cipher()).await.unwrap();
    let op = serde_json::json!({ "key": UNLISTABLE, "value": 1, "expected_etag": null });
    assert_eq!(
        aside,
        serde_json::json!({ "format": 1, "txn_id": "00", "started_at_ms": 1, "op": op })
    );
}

/// What is in the way here is an object that holds something else.
#[tokio::test]
async fn a_committed_update_stays_until_its_value_is_set_aside() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    leave_update(&*s3).await;
    assert_eq!(put_json(&*s3, ASIDE, &2i64, None, &cipher()).await.unwrap(), Cas::Ok);

    tokio::time::sleep(Duration::from_millis(5)).await;
    let swept = recover_stale_updates(&*s3, &cipher(), Duration::from_millis(1)).await;
    assert!(swept.is_err());
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(UNLISTABLE);
    let lock = format!(".conf/txn-update/.locks/{encoded}.json");
    assert_eq!(fake.keys(), [ASIDE, &lock, ".conf/txn-update/00.json", "data/b"]);

    s3.delete(ASIDE).await.unwrap().ensure_complete().unwrap();
    assert_eq!(sweep_updates(&*s3).await, 1);
    assert_eq!(fake.keys(), [ASIDE, "data/b"]);
}

/// Keys of that kind stored before still go, and don't take the batch with
/// them.
#[tokio::test]
async fn a_batch_delete_sends_what_xml_cannot_carry_on_its_own() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let keys = ["a\u{ffff}".to_string(), "b".to_string()];
    let outcome = s3.delete_many(&keys).await.unwrap();
    assert_eq!((outcome.attempted, outcome.confirmed), (2, 2));
    assert_eq!(fake.count("DELETE a\u{ffff}"), 1);
    assert_eq!(fake.count("POST"), 1);
}

/// One `PutObject` can't carry more, so sending it would only fail at the end.
#[cfg(feature = "streaming")]
#[tokio::test]
async fn an_upload_over_five_gibibytes_is_refused_before_it_is_sent() {
    // Nothing listens there: an attempt to send it fails without the message.
    let s3 = build_backend(&BackendConfig::S3({
        let mut built = s3db::S3Params::new("b", "AKIDEXAMPLE", "secret".to_string().into());
        built.region = None;
        built.endpoint_url = Some("http://127.0.0.1:1".to_string());
        built.path_style = true;
        built.allow_insecure_http = true;
        built
    }))
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("big");
    // Sparse: it takes no room on disk, and nothing reads it.
    std::fs::File::create(&source).unwrap().set_len((5 << 30) + 1).unwrap();
    let err = s3.put_stream("k", &source).await.unwrap_err();
    assert!(format!("{err:#}").contains("5 GiB"), "{err:#}");
}

/// A delete says it failed in its outcome, not with an `Err`.
/// `409 OperationAborted` is a failure the SDK doesn't retry by itself.
#[tokio::test]
async fn an_unconfirmed_delete_is_retried_when_that_may_help() {
    for (status, code, attempts) in [(409, "OperationAborted", 4), (403, "AccessDenied", 1)] {
        let (fake, s3) = Fake::start(Endpoint::Aws).await;
        for _ in 0..4 {
            fake.next("DELETE k", Mishap::Answer(status, code));
        }
        let outcome = retrying(s3).delete("k").await.unwrap();
        assert_eq!((outcome.attempted, outcome.confirmed), (1, 0));
        assert_eq!(fake.count("DELETE k"), attempts, "{code}");
    }
}

#[tokio::test]
async fn a_key_a_batch_delete_could_not_remove_is_retried_when_that_may_help() {
    for (code, attempts) in [("InternalError", 4), ("AccessDenied", 1)] {
        let (fake, s3) = Fake::start(Endpoint::KeyErrors(code)).await;
        let outcome = retrying(s3).delete_many(&["k".to_string()]).await.unwrap();
        assert_eq!((outcome.attempted, outcome.confirmed), (1, 0));
        assert_eq!(fake.count("POST"), attempts, "{code}");
    }
}

/// Deletes three keys through the whole stack, then writes: returns the delete
/// errors counted and what the write failed with.
async fn write_after_failed_deletes(endpoint: Endpoint) -> (u64, String) {
    let (_fake, s3) = Fake::start(endpoint).await;
    let dir = tempfile::tempdir().unwrap();
    let config = {
        let mut outer = ResilienceConfig::default();
        outer.local_dir = dir.path().into();
        outer.max_retries = 0;
        outer.circuit_breaker = {
            let mut built = CircuitBreakerConfig::default();
            built.failure_threshold = 2;
            built.open_duration = Duration::from_secs(60);
            built
        };
        outer
    };
    let metrics = Arc::new(InMemoryMetrics::default());
    let stack = build_resilient_backend(s3, config, metrics.clone()).backend;
    for _ in 0..3 {
        // Once the breaker is open this is an `Err`, counted like the rest.
        let _ = stack.delete("k").await;
    }
    let errors = metrics.counter_value("s3db_backend_delete_errors_total").unwrap_or(0);
    let err = stack.put_cas("other", b"v".to_vec(), None).await.unwrap_err();
    (errors, format!("{err:#}"))
}

#[tokio::test]
async fn failed_deletes_are_counted_and_open_the_breaker() {
    let (errors, write) = write_after_failed_deletes(Endpoint::Fails(409, "OperationAborted")).await;
    assert_eq!(errors, 3);
    assert!(write.contains("circuit breaker open"), "{write}");
}

/// As with any request the service turns down, one caller's denied deletes
/// must not cut the writes off for everybody.
#[tokio::test]
async fn denied_deletes_are_counted_without_opening_the_breaker() {
    let (errors, write) = write_after_failed_deletes(Endpoint::Fails(403, "AccessDenied")).await;
    assert_eq!(errors, 3);
    assert!(!write.contains("circuit breaker open"), "{write}");
}

/// A stack over `s3` with its spool under `dir`, which reports a failed write at
/// once.
fn spooling(s3: Arc<dyn Backend>, dir: &Path) -> ResilientBackend {
    let config = {
        let mut built = ResilienceConfig::default();
        built.local_dir = dir.into();
        built.max_retries = 0;
        built
    };
    build_resilient_backend(s3, config, Arc::new(NoopMetrics))
}

/// Leaves a queued write in the spool under `dir`, as a process that died
/// a while ago would have, and returns its file.
async fn leave_a_pending_write(s3: Arc<dyn Backend>, dir: &Path, key: &str) -> PathBuf {
    leave_a_pending_body(s3, dir, key, b"v".to_vec()).await
}

async fn leave_a_pending_body(s3: Arc<dyn Backend>, dir: &Path, key: &str, body: Vec<u8>) -> PathBuf {
    let stack = spooling(s3, dir);
    stack.spool.as_ref().unwrap().enqueue(key, body, None).await.unwrap();
    drop(stack);
    let files = std::fs::read_dir(dir.join("spool")).unwrap();
    let mut files = files.map(|entry| entry.unwrap().path());
    let file = files.find(|path| path.is_file()).unwrap();
    let old = SystemTime::now() - Duration::from_secs(120);
    let handle = std::fs::File::options().write(true).open(&file).unwrap();
    handle.set_modified(old).unwrap();
    file
}

/// Renames a spool file as earlier versions would have named it, for any store
/// to adopt.
fn disown(file: &Path) -> PathBuf {
    let name = file.file_name().unwrap().to_str().unwrap();
    let unnamed = file.with_file_name(name.rsplit('-').next().unwrap());
    std::fs::rename(file, &unnamed).unwrap();
    unnamed
}

async fn recover(s3: Arc<dyn Backend>, dir: &Path) -> (usize, usize) {
    let report = spooling(s3, dir).spool.unwrap().recover_pending().await.unwrap();
    (report.resolved, report.still_pending)
}

/// `local_dir` has a default, so two buckets easily share a spool directory:
/// one replaying the other's writes puts them in the wrong bucket.
#[tokio::test]
async fn a_backend_replays_only_the_spooled_writes_meant_for_its_store() {
    let (first, first_s3) = Fake::start(Endpoint::Aws).await;
    let (second, second_s3) = Fake::start(Endpoint::Aws).await;
    let dir = tempfile::tempdir().unwrap();
    leave_a_pending_write(first_s3.clone(), dir.path(), "k").await;

    assert_eq!(recover(second_s3, dir.path()).await, (0, 0));
    assert!(second.keys().is_empty());
    assert_eq!(recover(first_s3, dir.path()).await, (1, 0));
    assert_eq!(first.keys(), ["k"]);
}

/// Files of earlier versions say nothing about their store.
#[tokio::test]
async fn a_spool_file_that_names_no_store_is_still_replayed() {
    let (_first, first_s3) = Fake::start(Endpoint::Aws).await;
    let (second, second_s3) = Fake::start(Endpoint::Aws).await;
    let dir = tempfile::tempdir().unwrap();
    let file = leave_a_pending_write(first_s3, dir.path(), "k").await;
    disown(&file);

    assert_eq!(recover(second_s3, dir.path()).await, (1, 0));
    assert_eq!(second.keys(), ["k"]);
}

/// The caller has the error, and no replay could ever end otherwise.
#[tokio::test]
async fn a_write_to_a_key_the_server_rejects_is_not_queued() {
    let [long, _] = long_segments();
    let shapes = [&long, "data//rejected", "data/../rejected", "data/a\nrejected"].map(|key| ("InvalidArgument", key));
    let codes = [("XMinioInvalidObjectName", "data/rejected"), ("KeyTooLongError", &long)];
    for (code, key) in shapes.into_iter().chain(codes) {
        for expected_etag in [None, Some("\"v1\"")] {
            let (fake, s3) = Fake::start(Endpoint::RejectsKeys(400, code)).await;
            let dir = tempfile::tempdir().unwrap();
            let stack = spooling(s3, dir.path());
            let put = stack.backend.put_cas(key, b"v".to_vec(), expected_etag).await;
            assert!(
                format!("{:#}", put.unwrap_err()).contains("couldn't write"),
                "{code} {key:?}"
            );

            let sent = fake.count("");
            let report = stack.spool.unwrap().recover_pending().await.unwrap();
            assert_eq!(report, RecoveryReport::default(), "{code} {key:?}");
            assert_eq!(fake.count(""), sent, "{code} {key:?}");
        }
    }
}

/// None of these says that the key can't be there: the write is still owed.
#[tokio::test]
async fn a_queued_write_that_fails_for_another_reason_stays_queued() {
    let [long, _] = long_segments();
    for (status, code, key) in [
        (403, "AccessDenied", long.as_str()),
        (400, "AuthorizationHeaderMalformed", &long),
        (400, "RequestTimeout", &long),
        (503, "SlowDown", &long),
        (400, "InvalidArgument", "data/rejected"),
    ] {
        let (_fake, s3) = Fake::start(Endpoint::RejectsKeys(status, code)).await;
        let dir = tempfile::tempdir().unwrap();
        let stack = spooling(s3, dir.path());
        let spool = stack.spool.unwrap();
        spool.enqueue(key, b"v".to_vec(), None).await.unwrap();
        for _ in 0..2 {
            let report = spool.recover_pending().await.unwrap();
            assert_eq!((report.still_pending, report.set_aside), (1, 0), "{status} {code}");
        }
    }
}

/// Nobody else may have the value, so it is kept, but not tried again.
#[tokio::test]
async fn a_queued_write_to_a_key_the_server_rejects_is_set_aside() {
    let [long, _] = long_segments();
    let (_down, down) = Fake::start(Endpoint::Fails(500, "InternalError")).await;
    let (fake, s3) = Fake::start(Endpoint::RejectsKeys(400, "InvalidArgument")).await;
    let dir = tempfile::tempdir().unwrap();
    let queued = disown(&leave_a_pending_write(down, dir.path(), &long).await);

    let spool = spooling(s3, dir.path()).spool.unwrap();
    let report = spool.recover_pending().await.unwrap();
    assert_eq!((report.resolved, report.still_pending, report.set_aside), (0, 0, 1));
    assert!(!queued.exists());

    let mut kept = std::fs::read_dir(dir.path().join("spool/rejected")).unwrap();
    let file = kept.next().unwrap().unwrap();
    let name = file.file_name().into_string().unwrap();
    let store = name.rsplit_once('-').unwrap().0;
    let kept = std::fs::read(file.path()).unwrap();
    let kept: serde_json::Value = serde_json::from_slice(&kept).unwrap();
    let body = base64::engine::general_purpose::STANDARD.encode(b"v");
    // A directory without a counter starts numbering from the clock, so only that it was numbered is fixed.
    let order = kept["order"]
        .as_u64()
        .filter(|order| *order > 0)
        .expect("the write keeps its number");
    assert_eq!(
        kept,
        serde_json::json!({ "store": store, "key": long, "expected_etag": null, "body": body, "order": order })
    );

    let sent = fake.count("");
    assert_eq!(spool.recover_pending().await.unwrap(), RecoveryReport::default());
    assert_eq!(fake.count(""), sent);
}

/// Nobody else may have the value, and it may wait for a person long after the key
/// it was sealed under is due to go.
#[tokio::test]
async fn a_write_set_aside_follows_a_key_rotation() {
    let (_down, down) = Fake::start(Endpoint::Fails(500, "InternalError")).await;
    let (_fake, s3) = Fake::start(Endpoint::RejectsKeys(400, "InvalidArgument")).await;
    let dir = tempfile::tempdir().unwrap();
    let mut ring = get_or_create_keyring(s3.as_ref(), "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    let [key, _] = long_segments();
    let sealed = ring.active_only().seal(&key, b"v", CompressionStrategy::None).unwrap();
    disown(&leave_a_pending_body(down, dir.path(), &key, sealed).await);

    let stack = spooling(s3, dir.path());
    let backend = stack.backend.as_ref();
    let report = stack.spool.as_ref().unwrap().recover_pending().await.unwrap();
    assert_eq!(report.set_aside, 1);

    rotate(backend, &mut ring, "p2").await.unwrap();
    // Everything in the bucket is under the new key already.
    let refused = forget_key(backend, &ring, &old).await.unwrap_err();
    assert!(format!("{refused:#}").contains("rejected"), "{refused:#}");

    let report = reencrypt(backend, &ring, u64::MAX).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.set_aside_rewritten, 1);
    let report = reencrypt(backend, &ring, u64::MAX).await.unwrap();
    assert_eq!(report.set_aside_rewritten, 0);
    forget_key(backend, &ring, &old).await.unwrap();

    // As a new process that was never told the old passphrase.
    let ring = get_or_create_keyring(backend, "p2", &HashMap::new()).await.unwrap();
    let kept = std::fs::read_dir(dir.path().join("spool/rejected")).unwrap();
    let kept = kept.map(|entry| entry.unwrap().path()).collect::<Vec<_>>();
    assert_eq!(kept.len(), 1, "{kept:?}");
    let kept: serde_json::Value = serde_json::from_slice(&std::fs::read(&kept[0]).unwrap()).unwrap();
    assert_eq!(kept["key"], key);
    assert_eq!(kept["expected_etag"], serde_json::Value::Null);
    let body = base64::engine::general_purpose::STANDARD
        .decode(kept["body"].as_str().unwrap())
        .unwrap();
    assert_eq!(ring.cipher().unwrap().open(&key, &body).unwrap(), b"v");
}

/// The spool then has the only copy.
#[tokio::test]
async fn a_rejected_write_that_can_not_be_set_aside_stays_queued() {
    let [long, _] = long_segments();
    let (_down, down) = Fake::start(Endpoint::Fails(500, "InternalError")).await;
    let (_fake, s3) = Fake::start(Endpoint::RejectsKeys(400, "InvalidArgument")).await;
    let dir = tempfile::tempdir().unwrap();
    let queued = disown(&leave_a_pending_write(down, dir.path(), &long).await);
    std::fs::write(dir.path().join("spool/rejected"), b"in the way").unwrap();

    let spool = spooling(s3, dir.path()).spool.unwrap();
    for _ in 0..2 {
        let report = spool.recover_pending().await.unwrap();
        assert_eq!((report.still_pending, report.set_aside), (1, 0));
    }
    assert!(queued.exists());
}

const OLD_ENTRY: &str = "users/ana.json";
const RESEAL: [&str; 6] = [
    "apply",
    "--max-age-secs",
    "0",
    "--steps",
    "recover-transactions,recover-updates,reseal",
    "--spool",
];

/// The fake with the config of a bucket of v0.7.1, and an entry of that one, sealed in an
/// older format.
async fn older_bucket() -> (Served, Arc<dyn Backend>, Vec<u8>) {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/compat/v0.7.1/redb-aes");
    let copy = tempfile::tempdir().unwrap();
    for file in std::fs::read_dir(fixture).unwrap().map(|entry| entry.unwrap().path()) {
        if file.is_file() {
            std::fs::copy(&file, copy.path().join(file.file_name().unwrap())).unwrap();
        }
    }
    let params = LocalParams::new(copy.path().to_str().unwrap(), LocalEngine::Redb);
    let local = build_backend(&BackendConfig::Local(params)).unwrap();
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let config = s3db::bootstrap::ENCRYPTION_META_KEY;
    fake.store(config, &local.get(config).await.unwrap().0);
    let (entry, _) = local.get(OLD_ENTRY).await.unwrap();
    (fake, s3, entry)
}

/// Runs `s3db-inspect compat` on the bucket of `fake`: its output, and whether it succeeded.
async fn compat(fake: &Fake, args: &[&str], spool: &Path) -> (String, bool) {
    let config = spool.with_file_name("s3.json");
    let settings = serde_json::json!({
        "driver": "s3", "bucket": "b", "access_key_id": "AKIDEXAMPLE", "secret_access_key": "secret",
        "endpoint_url": format!("http://{}", fake.addr), "path_style": true, "allow_insecure_http": true,
    });
    std::fs::write(&config, settings.to_string()).unwrap();
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_s3db-inspect"));
    command.env("S3DB_PASSPHRASE", "compat fixture passphrase");
    command.env_remove("S3DB_RETIRED_PASSPHRASES");
    command.arg("--config").arg(&config).arg("compat").args(args).arg(spool);
    // Elsewhere, as the fake answers from this thread.
    let output = tokio::task::spawn_blocking(move || command.output().unwrap());
    let output = output.await.unwrap();
    let text = [output.stdout, output.stderr].concat();
    (String::from_utf8(text).unwrap(), output.status.success())
}

/// On `s3` and `r2` the files of a spool say which store they are for, so the command has to
/// be taken for the application's own, and to leave the others' alone.
#[tokio::test]
async fn the_shell_finds_the_spool_of_an_s3_bucket() {
    let (fake, s3, entry) = older_bucket().await;
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let queued = leave_a_pending_body(s3.clone(), dir.path(), OLD_ENTRY, entry.clone()).await;
    let name = queued.file_name().unwrap().to_str().unwrap();
    let (store, id) = name.rsplit_once('-').unwrap();
    let other = "s3-0123456789abcdef";
    assert_ne!(store, other);
    let of_other = spool.join(format!("{other}-{id}"));
    std::fs::copy(&queued, &of_other).unwrap();
    let rejected = spool.join("rejected");
    std::fs::create_dir(&rejected).unwrap();
    let body = base64::engine::general_purpose::STANDARD.encode(&entry);
    let [own, others] = [store, other].map(|store| {
        let write = serde_json::json!({ "store": store, "key": OLD_ENTRY, "expected_etag": null, "body": body });
        let write = write.to_string();
        let file = rejected.join(format!("{store}-0a.json"));
        std::fs::write(&file, &write).unwrap();
        (file, write)
    });

    let (checked, ok) = compat(&fake, &["check", "--spool"], &spool).await;
    assert!(ok && checked.contains("OlderSealedFormats, 2 "), "{checked}");
    for (file, is_own) in [(&queued, true), (&own.0, true), (&of_other, false), (&others.0, false)] {
        assert_eq!(checked.contains(&file.display().to_string()), is_own, "{checked}");
    }

    let (applied, ok) = compat(&fake, &RESEAL, &spool).await;
    assert!(
        !ok && applied.contains(&format!("left by reseal: {}", queued.display())),
        "{applied}"
    );
    assert_ne!(std::fs::read_to_string(&own.0).unwrap(), own.1);
    assert_eq!(std::fs::read_to_string(&others.0).unwrap(), others.1);

    assert_eq!(recover(s3, dir.path()).await, (1, 0));
    let (applied, ok) = compat(&fake, &RESEAL, &spool).await;
    assert!(
        ok && applied.contains("reseal                 done, 1 changed"),
        "{applied}"
    );
    let (checked, ok) = compat(&fake, &["check", "--spool"], &spool).await;
    assert!(ok && checked.contains("nothing to do"), "{checked}");
    assert!(of_other.exists());
}

/// Queued, it would be in a file of whoever ran the command, which the application may not
/// even be allowed to read.
#[tokio::test]
async fn the_shell_leaves_nothing_of_its_own_in_the_spool() {
    let (fake, _, entry) = older_bucket().await;
    fake.store(OLD_ENTRY, &entry);
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    std::fs::create_dir(&spool).unwrap();
    fake.next(&format!("PUT {OLD_ENTRY}"), Mishap::Fail);

    let (applied, ok) = compat(&fake, &RESEAL, &spool).await;
    assert!(!ok && applied.contains("reseal                 FAILED"), "{applied}");
    let left = std::fs::read_dir(&spool).unwrap().map(|entry| entry.unwrap().path());
    let left: Vec<_> = left.filter(|path| path.is_file()).collect();
    assert!(left.is_empty(), "{left:?}");
    let (applied, ok) = compat(&fake, &RESEAL, &spool).await;
    assert!(ok, "{applied}");
}

static USERS: Collection = Collection::new("users");
const ENTRY: &str = "users/a.json";

fn test_cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

/// `endpoint` with `users/a` holding 1.
async fn one_user(endpoint: Endpoint) -> (Served, RetryBackend, Cipher) {
    let (fake, s3) = Fake::start(endpoint).await;
    let (s3, cipher) = (retrying(s3), test_cipher());
    assert_eq!(USERS.put(&s3, &cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
    (fake, s3, cipher)
}

async fn user(s3: &dyn Backend, cipher: &Cipher) -> Option<u32> {
    USERS.get::<u32>(s3, cipher, "a").await.unwrap().0
}

#[tokio::test]
async fn an_entry_is_deleted_without_conditional_deletes() {
    for endpoint in [Endpoint::DeletesAnyway, Endpoint::RefusesConditionalDelete] {
        let (fake, s3, cipher) = one_user(endpoint).await;
        let state = USERS.delete(&s3, &cipher, "a").await.unwrap();
        assert_eq!(state, PurgeState::Purged);
        assert_eq!(user(&s3, &cipher).await, None);
        assert_eq!(USERS.list_names(&s3).await.unwrap(), Vec::<String>::new());
        USERS.restore::<u32>(&s3, &cipher, "a").await.unwrap();
        assert_eq!(user(&s3, &cipher).await, Some(1));
        assert_eq!(
            USERS.delete_without_archive(&s3, &cipher, "a").await.unwrap(),
            PurgeState::Purged
        );
        assert_eq!(user(&s3, &cipher).await, None);
        assert_eq!(
            fake.count(&format!("DELETE {ENTRY}")),
            0,
            "a plain one can lose a write"
        );
    }
}

/// Whenever it lands, a newer value is found, archived and deleted in turn, not lost
/// with the older one.
#[tokio::test]
async fn a_value_stored_right_before_its_entry_is_deleted_is_not_lost() {
    for (endpoint, request) in [(Endpoint::Aws, "DELETE"), (Endpoint::DeletesAnyway, "PUT")] {
        let (fake, s3, cipher) = one_user(endpoint).await;
        let newer = cipher.seal(ENTRY, b"\x02", CompressionStrategy::None).unwrap();
        fake.next(&format!("{request} {ENTRY}"), Mishap::Write(newer));
        assert_eq!(USERS.delete(&s3, &cipher, "a").await.unwrap(), PurgeState::Purged);
        assert_eq!(user(&s3, &cipher).await, None);
        let versions = USERS.list_versions(&s3, "a").await.unwrap();
        assert_eq!(versions.len(), 2, "both values were archived: {versions:?}");
        USERS.restore::<u32>(&s3, &cipher, "a").await.unwrap();
        assert_eq!(user(&s3, &cipher).await, Some(2));
    }
}

/// Deleted unseen, it would leave its parts behind with nothing that names them.
#[tokio::test]
async fn a_blob_stored_right_before_the_older_one_is_deleted_leaves_no_parts() {
    const FILES: Blob = Blob::new("files");
    const MANIFEST: &str = "files/f.json";
    let (fake, s3) = Fake::start(Endpoint::DeletesAnyway).await;
    let cipher = Arc::new(test_cipher());
    assert_eq!(FILES.put(&*s3, &cipher, "f", b"old", None).await.unwrap(), Cas::Ok);
    let (_, etag) = FILES.get(&s3, &cipher, "f").await.unwrap();
    let old = fake.objects.lock().unwrap()[MANIFEST].clone();
    let put = FILES.put(&*s3, &cipher, "f", b"new", etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    let new = fake.objects.lock().unwrap().insert(MANIFEST.to_string(), old).unwrap();

    fake.next(&format!("PUT {MANIFEST}"), Mishap::Write(new.0));
    assert!(FILES.delete(&*s3, &cipher, "f").await.unwrap().is_complete());
    assert_eq!(fake.count(&format!("DELETE {MANIFEST}")), 0);
    assert_eq!(s3.list_prefix("files/").await.unwrap(), []);
}

/// Sent again after a lost reply, it finds its own marker.
#[tokio::test]
async fn a_delete_without_a_reply_is_settled_by_looking() {
    let (fake, s3, cipher) = one_user(Endpoint::DeletesAnyway).await;
    fake.next(&format!("PUT {ENTRY}"), Mishap::LoseReply);
    assert_eq!(USERS.delete(&s3, &cipher, "a").await.unwrap(), PurgeState::Purged);
    assert_eq!(user(&s3, &cipher).await, None);
}

/// Through the whole stack, as an application has it.
#[tokio::test]
async fn blobs_and_expired_entries_are_deleted_without_conditional_deletes() {
    const FILES: Blob = Blob::new("files");
    for soft in [true, false] {
        let (_fake, s3) = Fake::start(Endpoint::DeletesAnyway).await;
        let dir = tempfile::tempdir().unwrap();
        let (shared, cipher) = (spooling(s3, dir.path()).backend, Arc::new(test_cipher()));
        let stack = shared.as_ref();
        assert_eq!(USERS.put(stack, &cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
        assert_eq!(FILES.put(stack, &cipher, "f", b"body", None).await.unwrap(), Cas::Ok);
        let past = SystemTime::UNIX_EPOCH + Duration::from_secs(1);
        set_expiry(stack, &cipher, &USERS, "a", past).await.unwrap();

        let config = ExpiryConfig::default().with_soft(soft);
        let report = expire_due(stack, &cipher, &USERS, SystemTime::now(), &config)
            .await
            .unwrap();
        assert_eq!((report.expired, report.failures.total()), (1, 0));
        assert_eq!(user(stack, &cipher).await, None);
        assert!(FILES.delete(stack, &cipher, "f").await.unwrap().is_complete());
        assert!(FILES.get(&shared, &cipher, "f").await.unwrap().0.is_none());
        assert_eq!(FILES.put(stack, &cipher, "f", b"again", None).await.unwrap(), Cas::Ok);
        assert_eq!(FILES.get(&shared, &cipher, "f").await.unwrap().0.unwrap(), b"again");
    }
}

/// An entry written again just as it expires isn't the one that was due.
#[tokio::test]
async fn an_entry_written_right_before_it_expires_is_not_deleted_unseen() {
    let (fake, s3, cipher) = one_user(Endpoint::DeletesAnyway).await;
    let past = SystemTime::UNIX_EPOCH + Duration::from_secs(1);
    set_expiry(&s3, &cipher, &USERS, "a", past).await.unwrap();
    let newer = cipher.seal(ENTRY, b"\x02", CompressionStrategy::None).unwrap();
    fake.next(&format!("PUT {ENTRY}"), Mishap::Write(newer));
    let config = ExpiryConfig::default().with_soft(true);
    let _ = expire_due(&s3, &cipher, &USERS, SystemTime::now(), &config)
        .await
        .unwrap();
    // Kept, or archived before it went: either way it can be had.
    if user(&s3, &cipher).await.is_none() {
        USERS.restore::<u32>(&s3, &cipher, "a").await.unwrap();
    }
    assert_eq!(user(&s3, &cipher).await, Some(2));
    assert_eq!(fake.count(&format!("DELETE {ENTRY}")), 0);
}

/// Of a caller's own, whose key may be one that is never used again: it isn't told that
/// something stays there.
#[tokio::test]
async fn a_direct_conditional_delete_is_still_refused() {
    let (fake, s3) = Fake::start(Endpoint::DeletesAnyway).await;
    let current = fake.store("k", b"v");
    assert!(s3.delete_cas("k", &current).await.is_err());
    assert_eq!(fake.count("DELETE k") + fake.count("PUT k"), 0);
}

/// It asks by deleting a key that isn't there, which S3 answers with a 404.
#[tokio::test]
async fn an_index_is_rebalanced_on_every_endpoint() {
    for endpoint in [
        Endpoint::Aws,
        Endpoint::DeletesAnyway,
        Endpoint::RefusesConditionalDelete,
    ] {
        let (_fake, s3) = Fake::start(endpoint).await;
        let (s3, cipher) = (retrying(s3), test_cipher());
        let index = ShardedIndex::new("idx", "name", Segment::Raw);
        // Enough of them for some to change shard.
        let names = ["a", "b", "c", "d", "e", "f", "g", "h"];
        for name in names {
            assert!(index.claim_once(&s3, &cipher, name, &1u32).await.unwrap());
        }
        index.begin_rebalance(&s3, &cipher).await.unwrap();
        index.complete_rebalance(&s3, &cipher).await.unwrap();
        for name in names {
            let (held, _) = index.resolve::<u32>(&s3, &cipher, name).await.unwrap();
            assert_eq!(held, Some(1), "{name}");
        }
        let left = s3.list_prefix("idx/").await.unwrap();
        assert_eq!(left.len(), names.len() + 1, "{left:?}");
        // One that finds the old layout empty is over: another can begin.
        index.begin_rebalance(&s3, &cipher).await.unwrap();
    }
}

/// Refused by an older release, which left it owed.
#[tokio::test]
async fn a_delete_an_older_release_could_not_make_is_finished() {
    let (fake, s3, cipher) = one_user(Endpoint::DeletesAnyway).await;
    let etag = s3.get(ENTRY).await.unwrap().1.unwrap();
    let owed = serde_json::json!({"deleted_at_ms": 1, "purge_state": "Pending", "restore_etag": etag});
    let put = put_json(&s3, "users/.deleted/a.json", &owed, None, &cipher).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    assert!(USERS.retry_pending_purge(&s3, &cipher, "a").await.unwrap());
    assert_eq!(user(&s3, &cipher).await, None);
    assert_eq!(fake.count(&format!("DELETE {ENTRY}")), 0);
}
