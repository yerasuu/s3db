//! What is undone or released on an endpoint without conditional deletes: nobody else's
//! write goes with it, and what stays in its place is nothing to every reader.

use super::*;
use s3db::backup::{
    BackupOptions, Destination, OnExisting, RestoreOptions, Source, abandon_restore, backup_collection,
    restore_collection,
};
use s3db::compat::{ApplyOptions, Step, apply};
use s3db::ttl::expiry_of;
use s3db::{LocalBackend, SecondaryIndex, delete_prefix, list_all_keys, object_exists};

const UNCONDITIONAL: [Endpoint; 2] = [Endpoint::DeletesAnyway, Endpoint::RefusesConditionalDelete];
const MARKER: &[u8] = b"s3db deleted object\n";

/// Another writer stores `body` at `key` right before the request that would remove what is
/// there, whichever that is.
fn write_before_removal(fake: &Fake, key: &str, body: &[u8]) {
    for method in ["PUT", "DELETE"] {
        fake.next(&format!("{method} {key}"), Mishap::Write(body.to_vec()));
    }
}

fn stored(fake: &Fake, key: &str) -> Option<Vec<u8>> {
    fake.objects.lock().unwrap().get(key).map(|(body, _)| body.clone())
}

/// Runs a batch of `data/a` and `data/b` that dies when it gets to `data/b`.
async fn die_halfway(fake: &Fake, s3: &dyn Backend) {
    let ops = vec![
        TxnOp::create("data/a".into(), &1i64).unwrap(),
        TxnOp::create("data/b".into(), &2i64).unwrap(),
    ];
    fake.next("PUT data/b", Mishap::Fail);
    assert!(txn::run(s3, &cipher(), ops).await.is_err());
    assert!(
        stored(fake, "data/a").is_some(),
        "a transient failure leaves it to the sweep"
    );
}

/// The write of a retry that took the key over, already reported as committed.
#[tokio::test]
async fn undoing_a_transaction_keeps_what_was_written_right_before_the_delete() {
    for endpoint in UNCONDITIONAL {
        let (fake, s3) = Fake::start(endpoint).await;
        die_halfway(&fake, &*s3).await;
        write_before_removal(&fake, "data/a", b"committed by a retry");

        assert_eq!(sweep(&*s3).await, 1);
        assert_eq!(stored(&fake, "data/a").as_deref(), Some(&b"committed by a retry"[..]));
    }
}

/// One of these is confirmed by its holder just as it is being released.
#[tokio::test]
async fn releasing_a_claim_keeps_one_made_right_before_the_delete() {
    let plain = SecondaryIndex::new("idx", "email", Segment::Raw);
    let sharded = ShardedIndex::new("idx", "name", Segment::Raw);
    for endpoint in UNCONDITIONAL {
        let (fake, s3) = Fake::start(endpoint).await;
        assert!(plain.claim_once(&*s3, &cipher(), "x", &1u32).await.unwrap());
        assert!(sharded.claim_once(&*s3, &cipher(), "x", &1u32).await.unwrap());
        let keys: Vec<String> = fake.keys().into_iter().filter(|key| key.contains('x')).collect();
        assert_eq!(keys.len(), 2, "{keys:?}");
        for key in &keys {
            let newer = cipher().seal(key, &[2], CompressionStrategy::None).unwrap();
            write_before_removal(&fake, key, &newer);
        }

        assert!(!plain.release_if_held_by(&*s3, &cipher(), "x", &1u32).await.unwrap());
        sharded.release(&*s3, &cipher(), "x").await.unwrap();

        assert_eq!(plain.resolve(&*s3, &cipher(), "x").await.unwrap().0, Some(2u32));
        assert_eq!(sharded.resolve(&*s3, &cipher(), "x").await.unwrap().0, Some(2u32));
    }
}

#[tokio::test]
async fn an_undone_key_is_absent_for_every_reader_and_can_be_created_again() {
    for endpoint in UNCONDITIONAL {
        let (fake, s3) = Fake::start(endpoint).await;
        die_halfway(&fake, &*s3).await;
        assert_eq!(sweep(&*s3).await, 1);
        assert_eq!(stored(&fake, "data/a").as_deref(), Some(MARKER));
        fake.store("data/c", b"live");

        assert_eq!(s3.get("data/a").await.unwrap(), (Vec::new(), None));
        for (offset, len) in [(0, 0), (0, 20), (5, 3)] {
            let err = s3.get_range("data/a", offset, len).await.unwrap_err();
            assert_eq!(ErrorKind::of(&err), ErrorKind::NotFound, "{err:#}");
        }
        #[cfg(feature = "streaming")]
        {
            let dir = tempfile::tempdir().unwrap();
            let dest = dir.path().join("dest");
            let err = s3.get_stream("data/a", &dest).await.unwrap_err();
            assert_eq!(ErrorKind::of(&err), ErrorKind::NotFound, "{err:#}");
            assert!(!dest.exists());
        }
        assert!(!object_exists(&*s3, "data/a").await.unwrap());
        assert_eq!(s3.list_prefix("data/").await.unwrap(), [("data/c".to_string(), 4)]);
        let page = s3.list_page("data/", None, 1).await.unwrap();
        assert_eq!(
            page.entries,
            [("data/c".to_string(), 4)],
            "a page of markers isn't the end"
        );

        let ops = vec![
            TxnOp::create("data/a".into(), &3i64).unwrap(),
            TxnOp::create("data/b".into(), &4i64).unwrap(),
        ];
        assert_eq!(txn::run(&*s3, &cipher(), ops).await.unwrap(), Cas::Ok);
        assert_eq!(get_json::<i64>(&*s3, "data/a", &cipher()).await.unwrap().0, 3);
        assert_eq!(
            s3.put_cas("data/a", b"late".to_vec(), None).await.unwrap(),
            Cas::Conflict
        );
        assert!(delete_prefix(&*s3, "data/").await.unwrap().is_complete());
    }
}

/// Two creates over the same marker: only one can have it.
#[tokio::test]
async fn a_create_does_not_overwrite_one_that_replaced_the_marker_first() {
    let (fake, s3) = Fake::start(Endpoint::DeletesAnyway).await;
    fake.store("k", MARKER);
    fake.next("HEAD k", Mishap::Write(MARKER.to_vec()));
    assert_eq!(s3.put_cas("k", b"first".to_vec(), None).await.unwrap(), Cas::Ok);

    fake.store("k", MARKER);
    // The etag here isn't the MD5 of the body, so the marker is read as well.
    fake.next("GET k", Mishap::Write(b"other".to_vec()));
    assert_eq!(s3.put_cas("k", b"second".to_vec(), None).await.unwrap(), Cas::Conflict);
    assert_eq!(stored(&fake, "k").as_deref(), Some(&b"other"[..]));
}

/// An object as long as a marker is one like any other.
#[tokio::test]
async fn an_object_the_size_of_a_marker_is_not_taken_for_one() {
    let (fake, s3) = Fake::start(Endpoint::DeletesAnyway).await;
    let body = vec![b'x'; MARKER.len()];
    fake.store("k", &body);
    assert_eq!(s3.get("k").await.unwrap().0, body);
    assert_eq!(s3.get_range("k", 0, body.len() as u64).await.unwrap(), body);
    assert_eq!(
        s3.list_prefix("").await.unwrap(),
        [("k".to_string(), body.len() as u64)]
    );
    assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Conflict);
}

/// The locks are taken over their own markers, batch after batch.
#[tokio::test]
async fn updates_go_on_where_locks_leave_markers() {
    for endpoint in UNCONDITIONAL {
        let (_fake, s3) = Fake::start(endpoint).await;
        for value in 0..3i64 {
            let (_, etag) = s3.get("data/a").await.unwrap();
            let op = match etag {
                Some(etag) => UpdateOp::update("data/a".into(), &value, &etag).unwrap(),
                None => UpdateOp::create("data/a".into(), &value).unwrap(),
            };
            assert!(run_update(&*s3, &cipher(), vec![op]).await.unwrap().is_committed());
            assert_eq!(get_json::<i64>(&*s3, "data/a", &cipher()).await.unwrap().0, value);
        }
        assert!(s3.list_prefix(".conf/txn-update/").await.unwrap().is_empty());
    }
}

/// Where the endpoint can delete on condition nothing is left behind.
#[tokio::test]
async fn no_marker_is_left_where_the_etag_is_checked() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    die_halfway(&fake, &*s3).await;
    assert_eq!(sweep(&*s3).await, 1);
    assert_eq!(stored(&fake, "data/a"), None);
}

/// A marker needs nothing of the probe, which the credentials may not be allowed to finish.
#[tokio::test]
async fn a_refused_probe_does_not_bring_back_the_plain_delete() {
    let (fake, s3) = Fake::start(Endpoint::DeniesDeletingProbes).await;
    die_halfway(&fake, &*s3).await;
    write_before_removal(&fake, "data/a", b"newer");
    assert_eq!(sweep(&*s3).await, 1);
    assert_eq!(stored(&fake, "data/a").as_deref(), Some(&b"newer"[..]));
    assert_eq!(fake.count("DELETE data/"), 0);
}

/// The records of `a.json/b` are at hashed keys in a `files` bucket, and a copy of it has them there too.
#[tokio::test]
#[allow(deprecated)]
async fn the_times_of_a_bucket_copied_from_files_are_moved() {
    const REPOS: Collection = Collection::new_with_suffix("repos", "/.conf/config.json");
    let due = SystemTime::UNIX_EPOCH + Duration::from_secs(4_000_000_000);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_string_lossy().into_owned();
    let files = LocalBackend::new(&LocalParams::new(path, LocalEngine::Files));
    for name in ["a", "a.json/b"] {
        let put = REPOS.put(&files, &cipher(), name, &1u32, None).await;
        assert_eq!(put.unwrap(), Cas::Ok);
        set_expiry(&files, &cipher(), &REPOS, name, due).await.unwrap();
    }
    let created = REPOS.created_at(&files, &cipher(), "a.json/b").await.unwrap();
    assert!(created.is_some());
    for endpoint in UNCONDITIONAL {
        let (_fake, s3) = Fake::start(endpoint).await;
        for (key, _) in files.list_prefix("").await.unwrap() {
            let body = files.get(&key).await.unwrap().0;
            assert_eq!(s3.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
        }
        let hashed = async || {
            let mut keys = list_all_keys(&*s3, "repos/").await.unwrap();
            // The due markers always are.
            keys.retain(|key| key.contains("/.by-hash/") && !key.contains("/.expiry/"));
            keys
        };
        assert!(!hashed().await.is_empty());

        let options = ApplyOptions::default().with_steps([Step::MoveTimes]);
        let report = apply(&*s3, &cipher(), &options).await.unwrap();

        assert!(report.is_complete(), "{report:?}");
        assert_eq!(hashed().await, [""; 0]);
        let moved = expiry_of(&*s3, &cipher(), &REPOS, "a.json/b").await.unwrap();
        assert_eq!(moved, Some(due));
        let kept = REPOS.created_at(&*s3, &cipher(), "a.json/b").await.unwrap();
        assert_eq!(kept, created);
    }
}

#[tokio::test]
async fn an_unfinished_restore_is_abandoned_and_a_finished_one_leaves_no_cursor() {
    const USERS: Collection = Collection::new("users");
    const CURSOR: &str = "users/.restore.json";
    for endpoint in UNCONDITIONAL {
        let (fake, s3) = Fake::start(endpoint).await;
        let cipher = Arc::new(cipher());
        let put = USERS.put(&*s3, &cipher, "a", &1u32, None).await;
        assert_eq!(put.unwrap(), Cas::Ok);
        let (from, to) = (Source::new(&*s3, &cipher), Destination::new(&*s3, &cipher));
        let _ = backup_collection(from, to, &USERS, "daily", BackupOptions::default())
            .await
            .unwrap();
        let (_, etag) = USERS.get::<u32>(&*s3, &cipher, "a").await.unwrap();
        let put = USERS.put(&*s3, &cipher, "a", &2u32, etag.as_deref()).await;
        assert_eq!(put.unwrap(), Cas::Ok);
        let restore = async || {
            let options = RestoreOptions::default().on_existing(OnExisting::Overwrite);
            let (from, to) = (Source::new(&*s3, &cipher), Destination::new(&*s3, &cipher));
            restore_collection(from, to, &USERS, "daily", options).await
        };
        fake.next("PUT users/a.json", Mishap::Fail);
        assert!(restore().await.is_err());

        let abandoned = abandon_restore(&*s3, &cipher, &USERS).await.unwrap();

        assert_eq!(abandoned.backup_id, "daily");
        assert_eq!(s3.get(CURSOR).await.unwrap().1, None);

        restore().await.unwrap();

        assert_eq!(s3.get(CURSOR).await.unwrap().1, None);
        assert_eq!(USERS.get::<u32>(&*s3, &cipher, "a").await.unwrap().0, Some(1));
    }
}

/// Of the application, and makes its requests from another task: the driver can't tell a delete of this crate then.
#[derive(Debug)]
struct Elsewhere(Arc<dyn Backend>);

#[async_trait::async_trait]
impl Backend for Elsewhere {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn hides_nested_keys(&self) -> anyhow::Result<bool> {
        self.0.hides_nested_keys().await
    }
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        self.0.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> anyhow::Result<s3db::DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<s3db::DeleteOutcome> {
        self.0.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> anyhow::Result<Cas> {
        let (inner, key, etag) = (Arc::clone(&self.0), key.to_string(), expected_etag.to_string());
        tokio::spawn(async move { inner.delete_cas(&key, &etag).await }).await?
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }
}

fn checks(fake: &Fake) -> usize {
    fake.seen
        .lock()
        .unwrap()
        .iter()
        .filter(|seen| seen.contains("/.delete-check.json"))
        .count()
}

async fn both_transactions(backend: &dyn Backend, round: u32) -> [anyhow::Result<bool>; 2] {
    let create = vec![TxnOp::create(format!("data/created-{round}"), &round).unwrap()];
    let update = vec![UpdateOp::create(format!("data/updated-{round}"), &round).unwrap()];
    [
        txn::run(backend, &cipher(), create).await.map(|cas| cas == Cas::Ok),
        run_update(backend, &cipher(), update)
            .await
            .map(|report| report.is_committed()),
    ]
}

#[tokio::test]
async fn transactions_do_not_start_where_a_decorator_hides_who_deletes() {
    for endpoint in UNCONDITIONAL {
        let (fake, s3) = Fake::start(endpoint).await;
        let backend = Elsewhere(s3);
        // Again, since it isn't remembered.
        for round in 0..2 {
            for refused in both_transactions(&backend, round).await {
                let refused = refused.unwrap_err();
                assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
            }
            let left = fake.keys();
            assert!(left.iter().all(|key| key.starts_with(PROBE)), "{left:?}");
        }
    }
}

#[tokio::test]
async fn a_decorator_is_asked_once_where_the_etag_is_checked() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let backend: Arc<dyn Backend> = Arc::new(Elsewhere(s3));
    for round in 0..3 {
        // As an application that has one of these for each request it serves.
        let backend = s3db::RequestCache::new(Arc::clone(&backend));
        for committed in both_transactions(&backend, round).await {
            assert!(committed.unwrap());
        }
    }
    assert_eq!(checks(&fake), 1);
}

#[tokio::test]
async fn the_drivers_and_decorators_of_the_crate_are_not_asked() {
    for endpoint in [Endpoint::Aws, Endpoint::DeletesAnyway] {
        let (fake, s3) = Fake::start(endpoint).await;
        let spool = tempfile::tempdir().unwrap();
        let config = s3db::ResilienceConfig::default();
        let mut backend: Arc<dyn Backend> = Arc::new(s3db::MeteredBackend::new(s3, Arc::new(s3db::NoopMetrics)));
        backend = Arc::new(s3db::RetryBackend::new(backend, 1, Duration::from_millis(1)));
        backend = Arc::new(s3db::ThrottledBackend::new(backend, &config));
        backend = Arc::new(s3db::SpooledBackend::new(backend, spool.path()));
        backend = Arc::new(s3db::CachedBackend::new(backend, s3db::CacheConfig::default()));
        for committed in both_transactions(&*backend, 0).await {
            assert!(committed.unwrap());
        }
        assert_eq!(checks(&fake), 0);
    }
}
