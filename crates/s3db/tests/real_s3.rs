//! The S3 driver against a real S3-compatible server, for what the loopback fake
//! of `s3_semantics.rs` can only assume: how a server answers conditions, ranges
//! and listings. And the new engine over it, which has its log on the first ones.
//!
//! Every test is ignored, so an ordinary run touches no network. They take their
//! server from `S3DB_REAL_S3_*` variables only: no default endpoint, and nothing
//! from the `AWS_*` or R2 configuration of whoever runs them, which may point at
//! data that matters. See "Testing against your server" in
//! `docs/wiki/configuration-and-backends.md`.
//!
//! On a server the driver refuses to write to, those that need a conditional write
//! fail and say so: nothing of what they are about was checked there.

mod real_s3_server;

use anyhow::Result;
use futures::future::join_all;
use real_s3_server::params;
use s3db::bootstrap::get_or_create_cipher;
use s3db::db::{Batch, Database, NewDatabase, Options, Unknown};
use s3db::gc::sweep;
use s3db::txn::{self, TxnOp};
use s3db::{
    Backend, Cas, Cipher, Collection, DeleteOutcome, ErrorKind, GcConfig, ListPage, PurgeState, S3Backend, Segment,
    ShardedIndex, delete_object_cas, get_json,
};
use std::collections::BTreeSet;
use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncWrite;

/// Where the driver puts what it tries a server out with. Outside any prefix of
/// ours: the driver chooses these keys itself.
const PROBES: &str = ".conf/s3-delete-probe/";

/// One test at a time: the probe of one would otherwise show in what another
/// lists to see that its own left nothing.
static SERVER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn connect() -> S3Backend {
    S3Backend::new(&params()).unwrap()
}

/// The driver with every key below a random prefix, the library's own records
/// (encryption config, history, transactions) included, so that a run neither
/// meets nor removes what the bucket already holds.
#[derive(Debug)]
struct Scratch {
    driver: S3Backend,
    prefix: String,
    /// What has to be removed afterwards. Not taken from a listing, which leaves
    /// out the markers of a server without conditional deletes.
    written: Mutex<BTreeSet<String>>,
}

impl Scratch {
    fn new() -> Arc<Self> {
        let mut id = [0u8; 16];
        getrandom::fill(&mut id).unwrap();
        Arc::new(Scratch {
            driver: connect(),
            prefix: format!("s3db-test-{:032x}/", u128::from_be_bytes(id)),
            written: Mutex::default(),
        })
    }

    fn full(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }

    /// Before the request: one that fails may still have landed.
    fn record(&self, key: &str) -> String {
        let full = self.full(key);
        self.written.lock().unwrap().insert(full.clone());
        full
    }

    fn strip(&self, entries: Vec<(String, u64)>) -> Vec<(String, u64)> {
        entries
            .into_iter()
            .map(|(key, size)| (key.strip_prefix(&self.prefix).unwrap().to_string(), size))
            .collect()
    }

    async fn keys(&self, prefix: &str) -> BTreeSet<String> {
        let entries = self.list_prefix(prefix).await.unwrap();
        entries.into_iter().map(|(key, _)| key).collect()
    }

    async fn remove_all(&self) {
        let written: Vec<String> = self.written.lock().unwrap().iter().cloned().collect();
        let outcome = self.driver.delete_many(&written).await.unwrap();
        outcome.ensure_complete().unwrap();
        assert_eq!(self.driver.list_prefix(&self.prefix).await.unwrap(), Vec::new());
    }
}

#[async_trait::async_trait]
impl Backend for Scratch {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.driver.get(&self.full(key)).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.driver.get_range(&self.full(key), offset, len).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.driver.put_cas(&self.record(key), body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.driver.delete(&self.full(key)).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let keys: Vec<String> = keys.iter().map(|key| self.full(key)).collect();
        self.driver.delete_many(&keys).await
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.driver.delete_cas(&self.full(key), expected_etag).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        Ok(self.strip(self.driver.list_prefix(&self.full(prefix)).await?))
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        let after = after.map(|after| self.full(after));
        let page = self
            .driver
            .list_page(&self.full(prefix), after.as_deref(), limit)
            .await?;
        let next_after = page
            .next_after
            .map(|key| key.strip_prefix(&self.prefix).unwrap().to_string());
        Ok(ListPage::new(self.strip(page.entries), next_after))
    }

    async fn hides_nested_keys(&self) -> Result<bool> {
        self.driver.hides_nested_keys().await
    }

    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.driver.put_stream(&self.record(key), source).await
    }

    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.driver.get_stream(&self.full(key), dest).await
    }

    async fn get_stream_to(&self, key: &str, dest: &mut (dyn AsyncWrite + Send + Unpin)) -> Result<()> {
        self.driver.get_stream_to(&self.full(key), dest).await
    }
}

/// Runs `test` on a fresh prefix and empties it, also after a failed assertion.
async fn on_server<F, Fut>(test: F)
where
    F: FnOnce(Arc<Scratch>) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let _alone = SERVER.lock().await;
    let scratch = Scratch::new();
    let outcome = tokio::spawn(test(Arc::clone(&scratch))).await;
    scratch.remove_all().await;
    if let Err(failed) = outcome {
        std::panic::resume_unwind(failed.into_panic());
    }
}

async fn etag_of(backend: &dyn Backend, key: &str) -> String {
    backend.get(key).await.unwrap().1.unwrap()
}

async fn create(backend: &dyn Backend, key: &str, body: &[u8]) -> String {
    assert_eq!(backend.put_cas(key, body.to_vec(), None).await.unwrap(), Cas::Ok);
    etag_of(backend, key).await
}

/// An object to read, without a conditional write where there is another way, so that
/// reading is checked as well on a server that the driver refuses to write to.
async fn seed(backend: &dyn Backend, key: &str, body: &[u8]) {
    #[cfg(feature = "streaming")]
    {
        let source = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(source.path(), body).unwrap();
        backend.put_stream(key, source.path()).await.unwrap();
    }
    #[cfg(not(feature = "streaming"))]
    create(backend, key, body).await;
}

fn kind<T: std::fmt::Debug>(result: Result<T>) -> ErrorKind {
    ErrorKind::of(&result.unwrap_err())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn the_checks_of_conditions_leave_nothing_behind() {
    on_server(|backend| async move {
        let listing = connect();
        let before = listing.list_prefix(PROBES).await.unwrap();

        // A new backend, so this create asks the server first.
        let etag = create(&*backend, "a", b"one").await;
        // And this delete asks about conditional deletes.
        assert_eq!(delete_object_cas(&*backend, "a", &etag).await.unwrap(), Cas::Ok);

        let after = listing.list_prefix(PROBES).await.unwrap();
        let left: Vec<_> = after.iter().filter(|entry| !before.contains(entry)).collect();
        assert!(left.is_empty(), "left behind: {left:?}");
    })
    .await;
}

/// A server can check the conditions of one write after another and still take several at
/// once, all but one of which are lost. The driver has to find out before its first write,
/// each time, or else the server has to prove here that it lets one win.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn simultaneous_writes_have_one_winner_or_are_all_refused() {
    const BACKENDS: usize = 5;
    const WRITERS: usize = 16;
    let mut refusals = 0;
    for _ in 0..BACKENDS {
        let refused = Arc::new(AtomicBool::new(false));
        let outcome = Arc::clone(&refused);
        on_server(|backend| async move {
            let listing = connect();
            let before = listing.list_prefix(PROBES).await.unwrap();
            let first = backend.put_cas("first", b"v".to_vec(), None).await;
            let after = listing.list_prefix(PROBES).await.unwrap();
            assert!(
                after.iter().all(|entry| before.contains(entry)),
                "a probe was left behind"
            );
            if let Err(error) = first {
                assert_eq!(ErrorKind::of(&error), ErrorKind::Refused);
                let text = format!("{error:#}");
                assert!(
                    text.contains("doesn't honour conditional writes"),
                    "refused for something else"
                );
                println!("refused: {text}");
                assert_eq!(backend.keys("").await, BTreeSet::new(), "written all the same");
                outcome.store(true, Ordering::Relaxed);
                return;
            }
            let etag = etag_of(&*backend, "first").await;
            for (key, expected) in [("new", None), ("first", Some(etag))] {
                let writes = (0..WRITERS).map(|writer| {
                    let body = format!("writer {writer}").into_bytes();
                    backend.put_cas(key, body, expected.as_deref())
                });
                let answers = futures::future::join_all(writes).await;
                let winners = answers.iter().filter(|answer| matches!(answer, Ok(Cas::Ok))).count();
                assert!(winners <= 1, "{winners} writers won {key}");
            }
        })
        .await;
        refusals += usize::from(refused.load(Ordering::Relaxed));
    }
    println!("{refusals} of {BACKENDS} new backends refused to write");
    assert!(
        refusals == 0 || refusals == BACKENDS,
        "the driver doesn't always find out"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_put_lands_only_on_the_version_it_names() {
    on_server(|backend| async move {
        assert_eq!(backend.get("a").await.unwrap(), (Vec::new(), None));
        let first = create(&*backend, "a", b"one").await;
        assert_eq!(
            backend.put_cas("a", b"other".to_vec(), None).await.unwrap(),
            Cas::Conflict
        );
        assert_eq!(backend.get("a").await.unwrap().0, b"one");

        let replaced = backend.put_cas("a", b"two".to_vec(), Some(&first)).await.unwrap();
        assert_eq!(replaced, Cas::Ok);
        let stale = backend.put_cas("a", b"three".to_vec(), Some(&first)).await.unwrap();
        assert_eq!(stale, Cas::Conflict);
        assert_eq!(backend.get("a").await.unwrap().0, b"two");

        let absent = backend.put_cas("gone", b"one".to_vec(), Some(&first)).await.unwrap();
        assert_eq!(absent, Cas::Conflict);
        assert_eq!(backend.get("gone").await.unwrap().1, None);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_conditional_delete_takes_only_the_version_it_names() {
    on_server(|backend| async move {
        let first = create(&*backend, "a", b"one").await;
        let replaced = backend.put_cas("a", b"two".to_vec(), Some(&first)).await.unwrap();
        assert_eq!(replaced, Cas::Ok);
        let second = etag_of(&*backend, "a").await;

        assert_eq!(delete_object_cas(&*backend, "a", &first).await.unwrap(), Cas::Conflict);
        assert_eq!(backend.get("a").await.unwrap().0, b"two");

        assert_eq!(delete_object_cas(&*backend, "a", &second).await.unwrap(), Cas::Ok);
        assert_eq!(backend.get("a").await.unwrap(), (Vec::new(), None));
        assert_eq!(backend.keys("").await, BTreeSet::new());
        assert_eq!(delete_object_cas(&*backend, "a", &second).await.unwrap(), Cas::Conflict);
        create(&*backend, "a", b"three").await;
    })
    .await;
}

/// [`delete_object_cas`] may leave a marker where there is no conditional delete, and looks the same
/// either way. The driver's own call doesn't, so here the server either deletes by the condition or is
/// refused, and every new backend has to come to the same of the two.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn the_drivers_own_delete_goes_by_the_condition_or_is_refused() {
    const BACKENDS: usize = 5;
    let mut refusals = 0;
    for _ in 0..BACKENDS {
        let refused = Arc::new(AtomicBool::new(false));
        let outcome = Arc::clone(&refused);
        on_server(|backend| async move {
            let first = create(&*backend, "a", b"one").await;
            let replaced = backend.put_cas("a", b"two".to_vec(), Some(&first)).await.unwrap();
            assert_eq!(replaced, Cas::Ok);
            let second = etag_of(&*backend, "a").await;
            match backend.delete_cas("a", &first).await {
                Ok(stale) => {
                    assert_eq!(stale, Cas::Conflict);
                    assert_eq!(backend.get("a").await.unwrap().0, b"two");
                    assert_eq!(backend.delete_cas("a", &second).await.unwrap(), Cas::Ok);
                    assert_eq!(backend.get("a").await.unwrap(), (Vec::new(), None));
                    assert_eq!(backend.delete_cas("a", &second).await.unwrap(), Cas::Conflict);
                }
                Err(error) => {
                    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused);
                    let text = format!("{error:#}");
                    assert!(
                        text.contains("no conditional delete"),
                        "refused for something else: {text}"
                    );
                    println!("refused: {text}");
                    assert_eq!(backend.get("a").await.unwrap().0, b"two", "deleted all the same");
                    outcome.store(true, Ordering::Relaxed);
                }
            }
        })
        .await;
        refusals += usize::from(refused.load(Ordering::Relaxed));
    }
    println!("{refusals} of {BACKENDS} new backends refused to delete");
    assert!(
        refusals == 0 || refusals == BACKENDS,
        "the driver doesn't always find out"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn an_etag_that_names_more_than_one_version_changes_nothing() {
    on_server(|backend| async move {
        let etag = create(&*backend, "a", b"one").await;
        let list = format!("{etag}, \"other\"");
        for wrong in ["*", "\"*\"", "", list.as_str()] {
            let put = backend.put_cas("a", b"two".to_vec(), Some(wrong)).await;
            assert_eq!(kind(put), ErrorKind::InvalidInput, "{wrong:?}");
            let delete = delete_object_cas(&*backend, "a", wrong).await;
            assert_eq!(kind(delete), ErrorKind::InvalidInput, "{wrong:?}");
        }
        assert_eq!(backend.get("a").await.unwrap(), (b"one".to_vec(), Some(etag)));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_range_fails_by_what_is_wrong_with_it() {
    on_server(|backend| async move {
        seed(&*backend, "a", b"0123456789").await;
        assert_eq!(backend.get_range("a", 2, 3).await.unwrap(), b"234");
        assert_eq!(backend.get_range("a", 0, 10).await.unwrap(), b"0123456789");
        assert_eq!(backend.get_range("a", 10, 0).await.unwrap(), b"");
        for (offset, len) in [(8, 3), (10, 1), (100, 1), (11, 0), (u64::MAX, 2)] {
            let range = backend.get_range("a", offset, len).await;
            assert_eq!(kind(range), ErrorKind::InvalidInput, "{offset}+{len}");
        }
        for len in [0, 1] {
            let range = backend.get_range("gone", 0, len).await;
            assert_eq!(kind(range), ErrorKind::NotFound, "{len}");
        }
    })
    .await;
}

#[cfg(feature = "streaming")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_streamed_object_comes_back_whole() {
    on_server(|backend| async move {
        let dir = tempfile::tempdir().unwrap();
        let (source, copy) = (dir.path().join("source"), dir.path().join("copy"));
        // Over what one part of a multipart upload or one chunk of a body holds.
        let body: Vec<u8> = (0..9 << 20).map(|i: u32| (i % 251) as u8).collect();
        std::fs::write(&source, &body).unwrap();

        backend.put_stream("big", &source).await.unwrap();
        backend.get_stream("big", &copy).await.unwrap();
        assert!(std::fs::read(&copy).unwrap() == body, "the file differs");
        let mut piped = Vec::new();
        backend.get_stream_to("big", &mut piped).await.unwrap();
        assert!(piped == body, "the stream differs");

        let missing = dir.path().join("missing");
        let download = backend.get_stream("gone", &missing).await;
        assert_eq!(kind(download), ErrorKind::NotFound);
        assert!(!missing.exists());
    })
    .await;
}

async fn cipher(backend: &dyn Backend) -> Cipher {
    get_or_create_cipher(backend, "a passphrase for test data only")
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_transaction_creates_every_key_or_none() {
    on_server(|backend| async move {
        let cipher = cipher(&*backend).await;
        let op = |key: &str, value: u32| TxnOp::create(key.to_string(), &value).unwrap();
        let first = vec![op("t/a.json", 1), op("t/b.json", 2)];
        assert_eq!(txn::run(&*backend, &cipher, first).await.unwrap(), Cas::Ok);
        // Ops run in key order, so `t/0.json` is written before the clash shows.
        let second = vec![op("t/0.json", 3), op("t/b.json", 4)];
        assert_eq!(txn::run(&*backend, &cipher, second).await.unwrap(), Cas::Conflict);

        let (b, _) = get_json::<u32>(&*backend, "t/b.json", &cipher).await.unwrap();
        assert_eq!(b, 2);
        let created = BTreeSet::from(["t/a.json".to_string(), "t/b.json".to_string()]);
        assert_eq!(backend.keys("t/").await, created);
        assert_eq!(backend.keys(".conf/txn/").await, BTreeSet::new());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_sweep_removes_what_a_delete_left() {
    const USERS: Collection = Collection::new("users");
    on_server(|backend| async move {
        let cipher = cipher(&*backend).await;
        let put = USERS.put(&*backend, &cipher, "ann", &1u32, None).await.unwrap();
        assert_eq!(put, Cas::Ok);
        let deleted = USERS.delete(&*backend, &cipher, "ann").await.unwrap();
        assert_eq!(deleted, PurgeState::Purged);
        // Older than an age of zero.
        tokio::time::sleep(Duration::from_millis(20)).await;

        let config = GcConfig::default()
            .with_tombstone_purge_age(Duration::ZERO)
            .with_history_max_age(Some(Duration::ZERO));
        let report = sweep(&*backend, &cipher, &USERS, &config).await.unwrap();
        assert!(report.is_complete(), "{report:?}");
        assert_eq!(report.tombstones_forgotten, 1, "{report:?}");
        // The version a tombstone names goes only once the tombstone has.
        let again = sweep(&*backend, &cipher, &USERS, &config).await.unwrap();
        assert!(again.is_complete(), "{again:?}");
        let pruned = report.history_versions_pruned + again.history_versions_pruned;
        assert_eq!(pruned, 1, "{report:?} {again:?}");
        assert_eq!(backend.keys("users/.history/").await, BTreeSet::new());
        assert_eq!(USERS.list_names(&*backend).await.unwrap(), Vec::<String>::new());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn nested_keys_are_listed_and_paged() {
    const NOTES: Collection = Collection::new("notes");
    on_server(|backend| async move {
        // Before the raw objects: a bucket that already holds some is not initialized.
        let cipher = cipher(&*backend).await;
        // Characters that a listing sends URL-encoded.
        let keys = ["n/a b+c%20d", "n/a.json", "n/deep/er/est.json", "n/ñ&<>"];
        for key in keys {
            create(&*backend, key, b"x").await;
        }
        let expected: BTreeSet<String> = keys.iter().map(|key| key.to_string()).collect();
        assert_eq!(backend.keys("n/").await, expected);
        let mut paged = BTreeSet::new();
        let mut after = None;
        loop {
            let page = backend.list_page("n/", after.as_deref(), 1).await.unwrap();
            paged.extend(page.entries.into_iter().map(|(key, _)| key));
            after = page.next_after;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(paged, expected);
        let put = NOTES.put(&*backend, &cipher, "dir/sub/name", &1u32, None).await;
        assert_eq!(put.unwrap(), Cas::Ok);
        assert_eq!(NOTES.list_names(&*backend).await.unwrap(), ["dir/sub/name"]);

        // A key below that of another entry: listed, or refused where it wouldn't be.
        let parent = NOTES.put(&*backend, &cipher, "par", &1u32, None).await;
        assert_eq!(parent.unwrap(), Cas::Ok);
        let child = NOTES.put(&*backend, &cipher, "par.json/kid", &2u32, None).await;
        if backend.hides_nested_keys().await.unwrap() {
            assert_eq!(kind(child), ErrorKind::Refused);
        } else {
            assert_eq!(child.unwrap(), Cas::Ok);
            let names = NOTES.list_names(&*backend).await.unwrap();
            assert!(names.contains(&"par.json/kid".to_string()), "{names:?}");
            assert!(names.contains(&"par".to_string()), "{names:?}");
        }
    })
    .await;
}

/// Where the server hides nested keys, that takes the check to be listed after every claim.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_rebalance_ends_only_with_every_claim_moved() {
    on_server(|backend| async move {
        let cipher = cipher(&*backend).await;
        let index = ShardedIndex::new("users.index", "email", Segment::Raw);
        let values: Vec<String> = (0..12).map(|n| format!("v{n:02}")).chain(["ñ".to_string()]).collect();
        for value in &values {
            assert!(index.claim_once(&*backend, &cipher, value, &1u32).await.unwrap());
        }
        index.begin_rebalance(&*backend, &cipher).await.unwrap();
        create(&*backend, "users.index/email/0", b"x").await;
        let completed = index.complete_rebalance(&*backend, &cipher).await;
        if backend.hides_nested_keys().await.unwrap() {
            assert_eq!(kind(completed), ErrorKind::Refused);
            let deleted = backend.delete("users.index/email/0").await.unwrap();
            deleted.ensure_complete().unwrap();
            index.complete_rebalance(&*backend, &cipher).await.unwrap();
        } else {
            completed.unwrap();
        }
        // Another one can only begin once that one is over.
        index.begin_rebalance(&*backend, &cipher).await.unwrap();
        for value in &values {
            let found = index.resolve::<u32>(&*backend, &cipher, value).await.unwrap().0;
            assert_eq!(found, Some(1), "{value}");
        }
    })
    .await;
}

const TIMEOUT: Duration = Duration::from_secs(60);

async fn open_database(backend: &Arc<Scratch>, cipher: &Arc<Cipher>) -> Database {
    let (backend, new) = (Arc::clone(backend), NewDatabase::new(1000).with_retention(100));
    Database::open_or_create(backend, Arc::clone(cipher), "app/main", new, Options::default())
        .await
        .unwrap()
}

/// The position of `batch`, also if the server took it and the answer was lost.
async fn commit(database: &Database, batch: Batch) -> Result<u64> {
    let error = match database.commit(batch, TIMEOUT).await {
        Ok(version) => return Ok(version.lsn()),
        Err(error) => error,
    };
    match error.downcast_ref::<Unknown>() {
        Some(unknown) if database.settle(unknown, TIMEOUT).await? => Ok(unknown.lsn()),
        _ => Err(error),
    }
}

/// Adds one to the counter that all of them share, and leaves a row that says which one it was. Where
/// that is.
async fn count(database: &Database, name: &str, is_large: bool) -> u64 {
    loop {
        let found = database.latest().await.unwrap().get("t", "counter").await.unwrap();
        let mut batch = Batch::new();
        let before = match found {
            Some(row) => {
                batch.require_version("t", "counter", row.version);
                String::from_utf8(row.value).unwrap().parse::<u64>().unwrap()
            }
            None => {
                batch.require_absent("t", "counter");
                0
            }
        };
        batch
            .put("t", "counter", (before + 1).to_string())
            .put("t", name, (before + 1).to_string());
        if is_large {
            batch.put("t", "padding", vec![b'x'; 64 * 1024]);
        }
        match commit(database, batch).await {
            Ok(lsn) => return lsn,
            Err(error) => assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}"),
        }
    }
}

/// What a log needs of a server: that of several requests at once for one position only one is taken,
/// which it told of, and that a position that was trimmed stays taken.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_database_loses_no_commit_of_several_writers() {
    const WRITERS: usize = 4;
    const COUNTS: usize = 8;
    on_server(|backend| async move {
        let cipher = Arc::new(cipher(&*backend).await);
        let founder = open_database(&backend, &cipher).await;
        founder.create_table("t", TIMEOUT).await.unwrap();
        let before = founder.snapshot();

        // All of them know the same end of the log, so they go for the same position.
        let rivals = join_all((0..8).map(|_| open_database(&backend, &cipher))).await;
        let commits = rivals.iter().enumerate().map(|(number, rival)| {
            let mut batch = Batch::new();
            batch.put("t", format!("rival {number}"), "v");
            commit(rival, batch)
        });
        let taken = join_all(commits).await.into_iter().map(Result::unwrap);
        assert_eq!(taken.collect::<BTreeSet<u64>>(), (2..10).collect());

        let is_over = AtomicBool::new(false);
        let writers = join_all((0..WRITERS).map(|writer| {
            let (backend, cipher) = (&backend, &cipher);
            async move {
                let database = open_database(backend, cipher).await;
                let mut told = Vec::new();
                for number in 0..COUNTS {
                    let name = format!("{writer}-{number}");
                    let lsn = count(&database, &name, number.is_multiple_of(3)).await;
                    told.push((name, lsn));
                }
                told
            }
        }));
        let maintain = async {
            let mut trimmed = 0;
            loop {
                // Once more after the last commit.
                let is_last = is_over.load(Ordering::Relaxed);
                founder.flush(TIMEOUT).await.unwrap();
                founder.checkpoint().await.unwrap();
                trimmed += founder.trim().await.unwrap();
                if is_last {
                    // It goes by the checkpoint before the newest one.
                    founder.create_table("last", TIMEOUT).await.unwrap();
                    founder.checkpoint().await.unwrap();
                    return trimmed + founder.trim().await.unwrap();
                }
            }
        };
        let writers = async {
            let told = writers.await;
            is_over.store(true, Ordering::Relaxed);
            told
        };
        let (told, trimmed) = tokio::join!(writers, maintain);
        assert!(trimmed >= 9 + (WRITERS * COUNTS) as u64, "{trimmed}");

        let late = backend.put_cas("app/main/log/0000000000000000/0002", b"late".to_vec(), None);
        assert_eq!(late.await.unwrap(), Cas::Conflict);
        for database in [&open_database(&backend, &cipher).await, &rivals[0], &founder] {
            let snapshot = database.latest().await.unwrap();
            let counter = snapshot.get("t", "counter").await.unwrap().unwrap();
            assert_eq!(counter.value, (WRITERS * COUNTS).to_string().into_bytes());
            let mut values = BTreeSet::new();
            for told in &told {
                assert!(told.is_sorted_by(|(_, a), (_, b)| a < b), "{told:?}");
                for (name, lsn) in told {
                    let row = snapshot.get("t", name).await.unwrap().unwrap();
                    assert_eq!(row.version.lsn(), *lsn, "{name}");
                    values.insert(row.value);
                }
            }
            // Each one counted from what the one before it had left.
            assert_eq!(values.len(), WRITERS * COUNTS);
        }
        assert_eq!(before.get("t", "counter").await.unwrap(), None);
    })
    .await;
}
