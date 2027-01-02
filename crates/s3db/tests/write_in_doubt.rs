//! A write whose first attempt gets no answer, and that finds another value at its key when it is sent again.

use anyhow::{Result, anyhow, bail};
use futures::future::BoxFuture;
use md5::{Digest, Md5};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, DeleteOutcome, ErrorKind, ResilienceConfig, RetryBackend,
    Singleton, Update, UpdateOp, UpdateState, WriteCoalescer, build_resilient_backend, recover_stale_updates,
    run_update,
};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

static COUNTERS: Collection = Collection::new("counters");
/// The same one, for who keeps no copies.
static PLAIN: Collection = Collection::new("counters").without_history();
const TOTAL: Singleton = Singleton::new("total.json");

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

/// What others do between the attempt without an answer and the next one.
type Meanwhile = Box<dyn FnOnce(Arc<Bucket>) -> BoxFuture<'static, ()> + Send>;

struct Mishap {
    key: String,
    lands: bool,
    meanwhile: Meanwhile,
}

/// Objects in memory, with the MD5 of the body as their etag, or a number as with SSE-KMS, which isn't it either.
#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    has_other_etags: bool,
    writes: AtomicUsize,
    /// Every read of an archived version fails.
    hides_history: AtomicBool,
    reads: AtomicUsize,
}

impl Bucket {
    fn etag(&self, body: &[u8]) -> String {
        let write = self.writes.fetch_add(1, Ordering::SeqCst);
        if self.has_other_etags {
            return format!("\"{write:032x}\"");
        }
        let digest: String = Md5::digest(body).iter().map(|byte| format!("{byte:02x}")).collect();
        format!("\"{digest}\"")
    }
}

impl std::fmt::Debug for Bucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Bucket")
    }
}

#[async_trait::async_trait]
impl Backend for Bucket {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if key.contains("/.history/") && self.hides_history.load(Ordering::SeqCst) {
            return Err(s3db::backend::permanent(anyhow!("403 forbidden")));
        }
        let found = self.objects.lock().unwrap().get(key).cloned();
        Ok(found.map_or_else(Default::default, |(body, etag)| (body, Some(etag))))
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let mut objects = self.objects.lock().unwrap();
        if objects.get(key).map(|(_, etag)| etag.as_str()) != expected_etag {
            return Ok(Cas::Conflict);
        }
        let etag = self.etag(&body);
        objects.insert(key.to_string(), (body, etag));
        Ok(Cas::Ok)
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.objects.lock().unwrap().remove(key);
        Ok(DeleteOutcome::new(1, 1))
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.objects.lock().unwrap().retain(|key, _| !keys.contains(key));
        Ok(DeleteOutcome::new(keys.len(), keys.len()))
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        let mut objects = self.objects.lock().unwrap();
        if objects.get(key).is_none_or(|(_, etag)| etag != expected_etag) {
            return Ok(Cas::Conflict);
        }
        objects.remove(key);
        Ok(Cas::Ok)
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let objects = self.objects.lock().unwrap();
        let listed = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(listed
            .map(|(key, (body, _))| (key.clone(), body.len() as u64))
            .collect())
    }
    async fn get_range(&self, _: &str, _: u64, _: u64) -> Result<Vec<u8>> {
        bail!("nothing here reads by range")
    }
}

/// The way to the bucket of the one whose request gets no answer.
struct Line {
    bucket: Arc<Bucket>,
    mishap: Mutex<Option<Mishap>>,
    /// How many creations of `counters/new.json` were sent.
    creations: AtomicUsize,
}

impl std::fmt::Debug for Line {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Line")
    }
}

#[async_trait::async_trait]
impl Backend for Line {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.bucket.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if key == "counters/new.json" && expected_etag.is_none() {
            self.creations.fetch_add(1, Ordering::SeqCst);
        }
        let mishap = {
            let mut next = self.mishap.lock().unwrap();
            next.take_if(|mishap| mishap.key == key)
        };
        let Some(mishap) = mishap else {
            return self.bucket.put_cas(key, body, expected_etag).await;
        };
        if mishap.lands {
            assert_eq!(self.bucket.put_cas(key, body, expected_etag).await?, Cas::Ok);
        }
        (mishap.meanwhile)(Arc::clone(&self.bucket)).await;
        Err(anyhow!("connection reset"))
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.bucket.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.bucket.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.bucket.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.bucket.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.bucket.get_range(key, offset, len).await
    }
}

struct Setup {
    bucket: Arc<Bucket>,
    line: Arc<Line>,
    backend: Arc<dyn Backend>,
    cipher: Cipher,
}

/// With the counter `c` at 10, and [`TOTAL`] too.
async fn setup() -> Setup {
    setup_with(Bucket::default()).await
}

async fn setup_with(bucket: Bucket) -> Setup {
    let (bucket, cipher) = (Arc::new(bucket), cipher());
    assert_eq!(
        COUNTERS.put(&*bucket, &cipher, "c", &10u32, None).await.unwrap(),
        Cas::Ok
    );
    assert_eq!(TOTAL.put(&*bucket, &cipher, &10u32, None).await.unwrap(), Cas::Ok);
    let line = Arc::new(Line {
        bucket: Arc::clone(&bucket),
        mishap: Mutex::default(),
        creations: AtomicUsize::default(),
    });
    let backend = Arc::new(RetryBackend::new(line.clone(), 3, Duration::from_millis(1)));
    Setup {
        bucket,
        line,
        backend,
        cipher,
    }
}

impl Setup {
    fn behind_the_whole_stack(self, local_dir: &Path) -> Self {
        let mut config = ResilienceConfig::default();
        config.local_dir = local_dir.to_path_buf();
        config.base_backoff = Duration::from_millis(1);
        let stack = build_resilient_backend(self.line.clone(), config, Arc::new(s3db::NoopMetrics));
        Setup {
            backend: stack.backend,
            ..self
        }
    }

    /// The next write of `key` gets no answer.
    fn lose<F>(&self, key: &str, lands: bool, meanwhile: impl FnOnce(Arc<Bucket>) -> F + Send + 'static)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        *self.line.mishap.lock().unwrap() = Some(Mishap {
            key: key.to_string(),
            lands,
            meanwhile: Box::new(|bucket| Box::pin(meanwhile(bucket))),
        });
    }

    async fn stored(&self) -> Option<u32> {
        COUNTERS.get(&*self.bucket, &self.cipher, "c").await.unwrap().0
    }

    async fn total(&self) -> u32 {
        TOTAL.get(&*self.bucket, &self.cipher).await.unwrap().0
    }

    /// One more, and how many times that was worked out.
    async fn add_one(&self) -> (Result<u32>, usize) {
        let mut runs = 0;
        let added = COUNTERS.update(&*self.backend, &self.cipher, "c", |n: &mut u32| {
            runs += 1;
            *n += 1;
            Ok(Update::Write)
        });
        (added.await, runs)
    }
}

/// Somebody else's change, over whatever is there.
async fn add_hundred(bucket: Arc<Bucket>) {
    let add = |n: &mut u32| {
        *n += 100;
        Ok(Update::Write)
    };
    COUNTERS.update(&*bucket, &cipher(), "c", add).await.unwrap();
}

#[track_caller]
fn assert_unconfirmed<T: std::fmt::Debug>(result: Result<T>) {
    let error = result.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(
        !s3db::backend::is_permanent(&error),
        "it would read as nothing done: {error:#}"
    );
}

#[tokio::test]
async fn a_change_that_landed_and_was_replaced_is_not_made_twice() {
    let s = setup().await;
    s.lose("counters/c.json", true, add_hundred);

    let (added, runs) = s.add_one().await;

    assert_eq!(added.unwrap(), 11);
    assert_eq!((s.stored().await, runs), (Some(111), 1));
}

#[tokio::test]
async fn nor_is_one_of_an_entry_that_has_to_exist() {
    let s = setup().await;
    s.lose("counters/c.json", true, add_hundred);

    let mut runs = 0;
    let added = COUNTERS.update_existing(&*s.backend, &s.cipher, "c", |n: &mut u32| {
        runs += 1;
        *n += 1;
        Ok(Update::Write)
    });

    assert_eq!(added.await.unwrap(), Some(11));
    assert_eq!((s.stored().await, runs), (Some(111), 1));
}

/// The user isn't bothered with what can be told.
#[tokio::test]
async fn a_change_that_did_not_land_is_made_over_the_new_value() {
    let s = setup().await;
    s.lose("counters/c.json", false, add_hundred);

    let (added, runs) = s.add_one().await;

    assert_eq!(added.unwrap(), 111);
    assert_eq!((s.stored().await, runs), (Some(111), 2));
}

#[tokio::test]
async fn a_put_tells_what_became_of_it() {
    for (lands, told) in [(true, Cas::Ok), (false, Cas::Conflict)] {
        let s = setup().await;
        let (_, etag) = COUNTERS.get::<u32>(&*s.backend, &s.cipher, "c").await.unwrap();
        s.lose("counters/c.json", lands, add_hundred);

        let put = COUNTERS.put(&*s.backend, &s.cipher, "c", &50, etag.as_deref()).await;

        assert_eq!(put.unwrap(), told);
    }
}

#[tokio::test]
async fn a_creation_that_landed_and_was_replaced_is_done() {
    let s = setup().await;
    s.lose("counters/new.json", true, |bucket| async move {
        let double = |n: &mut u32| {
            *n *= 2;
            Ok(Update::Write)
        };
        COUNTERS.update(&*bucket, &cipher(), "new", double).await.unwrap();
    });

    let put = COUNTERS.put(&*s.backend, &s.cipher, "new", &4u32, None).await;

    assert_eq!(put.unwrap(), Cas::Ok);
    let (stored, _) = COUNTERS.get::<u32>(&*s.bucket, &s.cipher, "new").await.unwrap();
    assert_eq!(stored, Some(8));
    let created = COUNTERS.created_at(&*s.bucket, &s.cipher, "new").await.unwrap();
    assert!(created.is_some(), "it did create it");
}

/// Sent again, it would find the key free and undo the delete, which was confirmed.
#[tokio::test]
async fn a_creation_that_landed_and_was_deleted_is_not_sent_again() {
    for collection in [&COUNTERS, &PLAIN] {
        let s = setup().await;
        s.lose("counters/new.json", true, |bucket| async move {
            COUNTERS.delete(&*bucket, &cipher(), "new").await.unwrap();
        });

        let put = collection.put(&*s.backend, &s.cipher, "new", &4u32, None).await;

        assert_eq!(put.unwrap(), Cas::Ok);
        let (stored, _) = COUNTERS.get::<u32>(&*s.bucket, &s.cipher, "new").await.unwrap();
        assert_eq!(stored, None, "it was created twice, over the delete of somebody else");
    }
}

#[tokio::test]
async fn nor_is_one_through_the_whole_stack() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup().await.behind_the_whole_stack(dir.path());
    s.lose("counters/new.json", true, |bucket| async move {
        COUNTERS.delete(&*bucket, &cipher(), "new").await.unwrap();
    });

    let put = COUNTERS.put(&*s.backend, &s.cipher, "new", &4u32, None).await;

    assert_eq!(put.unwrap(), Cas::Ok);
    let (stored, _) = COUNTERS.get::<u32>(&*s.bucket, &s.cipher, "new").await.unwrap();
    assert_eq!(stored, None);
}

/// The write then goes on in another task.
#[tokio::test]
async fn nor_is_one_whose_caller_gave_up() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup().await.behind_the_whole_stack(dir.path());
    let (reached, landed) = tokio::sync::oneshot::channel();
    let (go_on, may_go_on) = tokio::sync::oneshot::channel::<()>();
    s.lose("counters/new.json", true, |bucket| async move {
        reached.send(()).unwrap();
        may_go_on.await.unwrap();
        COUNTERS.delete(&*bucket, &cipher(), "new").await.unwrap();
    });

    tokio::select! {
        put = COUNTERS.put(&*s.backend, &s.cipher, "new", &4u32, None) => panic!("{put:?}"),
        landed = landed => landed.unwrap(),
    }
    go_on.send(()).unwrap();

    // It waits for the write that was given up, and finds nothing.
    COUNTERS.delete(&*s.backend, &s.cipher, "new").await.unwrap();
    let sent = s.line.creations.load(Ordering::SeqCst);
    assert_eq!(sent, 1, "it was sent again");
}

#[tokio::test]
async fn a_creation_that_did_not_land_is_sent_again() {
    for other_etags in [false, true] {
        let s = setup_with(Bucket {
            has_other_etags: other_etags,
            ..Bucket::default()
        })
        .await;
        s.lose("counters/new.json", false, |_| async {});

        let put = COUNTERS.put(&*s.backend, &s.cipher, "new", &4u32, None).await;

        assert_eq!(put.unwrap(), Cas::Ok);
        let (stored, _) = COUNTERS.get::<u32>(&*s.bucket, &s.cipher, "new").await.unwrap();
        assert_eq!(stored, Some(4));
    }
}

#[tokio::test]
async fn a_creation_is_not_sent_again_if_the_history_cannot_be_read() {
    let s = setup().await;
    s.lose("counters/new.json", true, |bucket| async move {
        COUNTERS.delete(&*bucket, &cipher(), "new").await.unwrap();
        bucket.hides_history.store(true, Ordering::SeqCst);
    });

    let put = COUNTERS.put(&*s.backend, &s.cipher, "new", &4u32, None).await;

    assert_unconfirmed(put);
    let (stored, _) = COUNTERS.get::<u32>(&*s.bucket, &s.cipher, "new").await.unwrap();
    assert_eq!(stored, None);
}

/// Made again, it would bring back an entry that was deleted with the change in it.
#[tokio::test]
async fn a_change_that_landed_before_a_delete_does_not_bring_the_entry_back() {
    let s = setup().await;
    s.lose("counters/c.json", true, |bucket| async move {
        COUNTERS.delete(&*bucket, &cipher(), "c").await.unwrap();
    });

    let (added, runs) = s.add_one().await;

    assert_eq!(added.unwrap(), 11);
    assert_eq!((s.stored().await, runs), (None, 1));
}

#[tokio::test]
async fn with_no_copy_left_of_what_was_deleted_it_is_unconfirmed() {
    for lands in [true, false] {
        let s = setup().await;
        s.lose("counters/c.json", lands, |bucket| async move {
            COUNTERS.delete_without_archive(&*bucket, &cipher(), "c").await.unwrap();
        });

        let (added, runs) = s.add_one().await;

        assert_unconfirmed(added);
        assert_eq!((s.stored().await, runs), (None, 1));
    }
}

/// As `reencrypt` does, which keeps no copy of what it writes over.
#[tokio::test]
async fn a_change_that_landed_and_was_sealed_again_is_not_made_twice() {
    let s = setup().await;
    s.lose("counters/c.json", true, |bucket| async move {
        let key = "counters/c.json";
        let (sealed, etag) = bucket.get(key).await.unwrap();
        let etag = etag.unwrap();
        let resealed = cipher().reseal_version(key, &sealed, &etag).unwrap();
        assert_eq!(bucket.put_cas(key, resealed, Some(&etag)).await.unwrap(), Cas::Ok);
    });

    let (added, runs) = s.add_one().await;

    assert_eq!(added.unwrap(), 11);
    assert_eq!((s.stored().await, runs), (Some(11), 1));
}

#[tokio::test]
async fn where_etags_are_not_the_md5_it_is_unconfirmed() {
    for lands in [true, false] {
        let s = setup_with(Bucket {
            has_other_etags: true,
            ..Bucket::default()
        })
        .await;
        s.lose("counters/c.json", lands, add_hundred);

        let (added, runs) = s.add_one().await;

        assert_unconfirmed(added);
        assert_eq!((s.stored().await, runs), (Some(if lands { 111 } else { 110 }), 1));
    }
}

#[tokio::test]
async fn without_history_it_is_unconfirmed() {
    let s = setup().await;
    s.lose("counters/c.json", true, |bucket| async move {
        let add = |n: &mut u32| {
            *n += 100;
            Ok(Update::Write)
        };
        PLAIN.update(&*bucket, &cipher(), "c", add).await.unwrap();
    });

    let mut runs = 0;
    let added = PLAIN.update(&*s.backend, &s.cipher, "c", |n: &mut u32| {
        runs += 1;
        *n += 1;
        Ok(Update::Write)
    });

    assert_unconfirmed(added.await);
    assert_eq!((s.stored().await, runs), (Some(111), 1));
}

#[tokio::test]
async fn with_a_history_that_cannot_be_read_it_is_unconfirmed() {
    let s = setup().await;
    s.lose("counters/c.json", true, |bucket| async move {
        add_hundred(Arc::clone(&bucket)).await;
        bucket.hides_history.store(true, Ordering::SeqCst);
    });

    let (added, runs) = s.add_one().await;

    assert_unconfirmed(added);
    assert_eq!((s.stored().await, runs), (Some(111), 1));
}

#[tokio::test]
async fn a_singleton_in_doubt_is_unconfirmed() {
    async fn set_to_hundred(bucket: Arc<Bucket>) {
        let set = |n: &mut u32| {
            *n = 100;
            Ok(Update::Write)
        };
        TOTAL.update(&*bucket, &cipher(), set).await.unwrap();
    }
    for lands in [true, false] {
        let s = setup().await;
        s.lose("total.json", lands, set_to_hundred);
        let mut runs = 0;
        let added = TOTAL.update(&*s.backend, &s.cipher, |n: &mut u32| {
            runs += 1;
            *n += 1;
            Ok(Update::Write)
        });
        assert_unconfirmed(added.await);
        assert_eq!((s.total().await, runs), (100, 1));

        let (_, etag) = TOTAL.get::<u32>(&*s.backend, &s.cipher).await.unwrap();
        s.lose("total.json", lands, |bucket| async move {
            let (_, etag) = TOTAL.get::<u32>(&*bucket, &cipher()).await.unwrap();
            let put = TOTAL.put(&*bucket, &cipher(), &7u32, etag.as_deref()).await;
            assert_eq!(put.unwrap(), Cas::Ok);
        });
        assert_unconfirmed(TOTAL.put(&*s.backend, &s.cipher, &1u32, etag.as_deref()).await);
        assert_eq!(s.total().await, 7);
    }
}

/// A transaction that replaces `key` by 100 with the op that `replacing` makes of the version it expects,
/// and finds there what lands while it is writing.
async fn overwritten_by_a_transaction(s: &Setup, key: &'static str, replacing: fn(&str) -> UpdateOp) {
    let expected = s.bucket.get(key).await.unwrap().1.unwrap();
    s.lose(key, true, move |bucket| async move {
        // What landed is on top of the version that the transaction checks: it is as if it had
        // come after that check.
        let landed = bucket.objects.lock().unwrap().get(key).cloned().unwrap();
        let late = Arc::new(Late {
            bucket: Arc::clone(&bucket),
            key,
            expected: expected.clone(),
            hidden: AtomicBool::new(true),
        });
        let report = run_update(&*late, &cipher(), vec![replacing(&expected)]).await.unwrap();
        assert_eq!(report.overwrote_unlocked, [key]);
        assert_eq!(report.kept_copies.len(), 1);
        assert_ne!(bucket.objects.lock().unwrap().get(key), Some(&landed));
    });
}

/// `key` has the version `expected` until somebody writes it.
#[derive(Debug)]
struct Late {
    bucket: Arc<Bucket>,
    key: &'static str,
    expected: String,
    hidden: AtomicBool,
}

#[async_trait::async_trait]
impl Backend for Late {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        if key == self.key && self.hidden.load(Ordering::SeqCst) {
            return Ok((Vec::new(), Some(self.expected.clone())));
        }
        self.bucket.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if key == self.key {
            self.hidden.store(false, Ordering::SeqCst);
        }
        self.bucket.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.bucket.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.bucket.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.bucket.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.bucket.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.bucket.get_range(key, offset, len).await
    }
}

/// It isn't in the history, which would look as if it had never been stored.
#[tokio::test]
async fn a_change_that_a_transaction_overwrote_is_not_made_twice() {
    for has_other_etags in [false, true] {
        for collection in [&COUNTERS, &PLAIN] {
            let s = setup_with(Bucket {
                has_other_etags,
                ..Bucket::default()
            })
            .await;
            // One that leaves nothing in the history.
            let replacing = |etag: &str| PLAIN.put_op("c", &100u32, Some(etag)).unwrap();
            overwritten_by_a_transaction(&s, "counters/c.json", replacing).await;

            let mut runs = 0;
            let added = collection.update(&*s.backend, &s.cipher, "c", |n: &mut u32| {
                runs += 1;
                *n += 1;
                Ok(Update::Write)
            });

            assert_eq!(added.await.unwrap(), 11);
            assert_eq!((s.stored().await, runs), (Some(100), 1));
        }
    }
}

#[tokio::test]
async fn nor_is_one_of_a_singleton() {
    let s = setup().await;
    let replacing = |etag: &str| UpdateOp::update("total.json".into(), &100u32, etag).unwrap();
    overwritten_by_a_transaction(&s, "total.json", replacing).await;

    let mut runs = 0;
    let added = TOTAL.update(&*s.backend, &s.cipher, |n: &mut u32| {
        runs += 1;
        *n += 1;
        Ok(Update::Write)
    });

    assert_eq!(added.await.unwrap(), 11);
    assert_eq!((s.total().await, runs), (100, 1));
}

/// A transaction that adds 100 to the counter, with the version that it reads as the one it expects.
async fn add_hundred_in_a_transaction(backend: &dyn Backend, collection: &Collection) -> UpdateState {
    let (read, etag) = collection.get::<u32>(backend, &cipher(), "c").await.unwrap();
    let op = collection.put_op("c", &(read.unwrap() + 100), etag.as_deref()).unwrap();
    let report = run_update(backend, &cipher(), vec![op]).await.unwrap();
    assert!(report.overwrote_unlocked.is_empty());
    report.state
}

#[tokio::test]
async fn a_change_that_a_transaction_had_read_is_not_made_twice() {
    let s = setup().await;
    s.lose("counters/c.json", true, |bucket| async move {
        let state = add_hundred_in_a_transaction(&*bucket, &COUNTERS).await;
        assert_eq!(state, UpdateState::Applied);
    });

    let (added, runs) = s.add_one().await;

    assert_eq!(added.unwrap(), 11);
    assert_eq!((s.stored().await, runs), (Some(111), 1));
}

#[tokio::test]
async fn nor_if_the_transaction_died_and_was_finished_by_the_recovery() {
    let s = setup().await;
    s.lose("counters/c.json", true, |bucket| async move {
        let dying = Line {
            bucket: Arc::clone(&bucket),
            creations: AtomicUsize::default(),
            mishap: Mutex::new(Some(Mishap {
                key: "counters/c.json".into(),
                lands: false,
                meanwhile: Box::new(|_| Box::pin(async {})),
            })),
        };
        let state = add_hundred_in_a_transaction(&dying, &COUNTERS).await;
        assert_eq!(state, UpdateState::Unfinished);
        tokio::time::sleep(Duration::from_millis(5)).await;
        let recovered = recover_stale_updates(&*bucket, &cipher(), Duration::ZERO).await;
        assert_eq!(recovered.unwrap().recovered, 1);
    });

    let (added, runs) = s.add_one().await;

    assert_eq!(added.unwrap(), 11);
    assert_eq!((s.stored().await, runs), (Some(111), 1));
}

#[tokio::test]
async fn without_history_what_a_transaction_had_read_is_unconfirmed() {
    let s = setup().await;
    s.lose("counters/c.json", true, |bucket| async move {
        add_hundred_in_a_transaction(&*bucket, &PLAIN).await;
    });

    let mut runs = 0;
    let added = PLAIN.update(&*s.backend, &s.cipher, "c", |n: &mut u32| {
        runs += 1;
        *n += 1;
        Ok(Update::Write)
    });

    assert_unconfirmed(added.await);
    assert_eq!((s.stored().await, runs), (Some(111), 1));
}

/// It says of a conflict that nothing was stored.
#[tokio::test]
async fn a_coalesced_write_in_doubt_is_unconfirmed() {
    let s = setup().await;
    s.lose("raw", true, |bucket| async move {
        let etag = bucket.get("raw").await.unwrap().1;
        let put = bucket.put_cas("raw", b"theirs".to_vec(), etag.as_deref()).await;
        assert_eq!(put.unwrap(), Cas::Ok);
    });
    let coalescer = WriteCoalescer::new(Arc::clone(&s.backend), Duration::from_millis(1));

    assert_unconfirmed(coalescer.write_confirmed("raw".to_string(), b"ours".to_vec()).await);
}

/// The doubt has to get through every layer from where it comes up.
#[tokio::test]
async fn it_holds_through_the_whole_stack() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup().await.behind_the_whole_stack(dir.path());
    s.lose("counters/c.json", true, add_hundred);

    let (added, runs) = s.add_one().await;

    assert_eq!(added.unwrap(), 11);
    assert_eq!((s.stored().await, runs), (Some(111), 1));
}

/// Neither a conflict that was answered at once nor a write that is found in its place takes a request more.
#[tokio::test]
async fn nothing_is_looked_for_without_a_doubt() {
    let s = setup().await;
    let (_, etag) = COUNTERS.get::<u32>(&*s.backend, &s.cipher, "c").await.unwrap();
    let stale = Some("\"00000000000000000000000000000000\"");

    let before = s.bucket.reads.load(Ordering::SeqCst);
    let put = PLAIN.put(&*s.backend, &s.cipher, "c", &1u32, stale).await;
    assert_eq!(put.unwrap(), Cas::Conflict);
    assert_eq!(s.bucket.reads.load(Ordering::SeqCst), before);

    s.lose("counters/c.json", true, |_| async {});
    let put = PLAIN.put(&*s.backend, &s.cipher, "c", &1u32, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    assert_eq!(
        s.bucket.reads.load(Ordering::SeqCst),
        before + 1,
        "the one that finds it"
    );
}
