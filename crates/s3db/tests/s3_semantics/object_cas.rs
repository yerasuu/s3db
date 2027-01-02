//! `delete_object_cas`: a caller's own delete by etag, on endpoints that have no conditional
//! delete as well, and what every reader finds at the key afterwards.

use super::*;
use s3db::{DeleteOutcome, RequestCache, delete_object_cas, object_exists};

/// None of these checks the etag of a `DELETE`.
const UNCONDITIONAL: [Endpoint; 4] = [
    Endpoint::DeletesAnyway,
    Endpoint::RefusesConditionalDelete,
    Endpoint::HidesNested,
    Endpoint::DeniesDeletingProbes,
];
const MARKER: &[u8] = b"s3db deleted object\n";

fn stored(fake: &Fake, key: &str) -> Option<Vec<u8>> {
    fake.objects.lock().unwrap().get(key).map(|(body, _)| body.clone())
}

async fn assert_absent(s3: &dyn Backend, key: &str) {
    assert_eq!(s3.get(key).await.unwrap(), (Vec::new(), None));
    assert_eq!(s3.get_uncached(key).await.unwrap(), (Vec::new(), None));
    for (offset, len) in [(0, 0), (0, 5), (0, 20), (50, 5)] {
        let range = s3.get_range(key, offset, len).await;
        assert!(range.is_err(), "{range:?}");
    }
    #[cfg(feature = "streaming")]
    {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("dest");
        let err = s3.get_stream(key, &dest).await.unwrap_err();
        assert_eq!(ErrorKind::of(&err), ErrorKind::NotFound, "{err:#}");
        assert!(!dest.exists());
        let mut piped = Vec::new();
        let err = s3.get_stream_to(key, &mut piped).await.unwrap_err();
        assert_eq!(ErrorKind::of(&err), ErrorKind::NotFound, "{err:#}");
        assert!(piped.is_empty());
    }
    assert!(!object_exists(s3, key).await.unwrap());
    assert!(s3.list_prefix(key).await.unwrap().is_empty());
    let page = s3.list_page(key, None, 10).await.unwrap();
    assert_eq!((page.entries, page.next_after), (Vec::new(), None));
}

#[tokio::test]
async fn only_the_version_read_is_deleted_and_the_key_is_absent_afterwards() {
    for endpoint in [&UNCONDITIONAL[..], &[Endpoint::Aws]].concat() {
        let (fake, s3) = Fake::start(endpoint).await;
        let s3 = &*s3;
        assert_eq!(delete_object_cas(s3, "k", "\"v1\"").await.unwrap(), Cas::Conflict);
        assert_eq!(stored(&fake, "k"), None, "nothing is left at a key that was absent");

        let stale = fake.store("k", b"old");
        fake.store("k", b"newer");
        assert_eq!(delete_object_cas(s3, "k", &stale).await.unwrap(), Cas::Conflict);
        assert_eq!(s3.get("k").await.unwrap().0, b"newer");

        let current = s3.get("k").await.unwrap().1.unwrap();
        assert_eq!(delete_object_cas(s3, "k", &current).await.unwrap(), Cas::Ok);
        assert_absent(s3, "k").await;
        assert_eq!(delete_object_cas(s3, "k", &current).await.unwrap(), Cas::Conflict);
        assert_absent(s3, "k").await;
        if endpoint == Endpoint::Aws {
            assert_eq!(stored(&fake, "k"), None);
        } else {
            assert_eq!(stored(&fake, "k").as_deref(), Some(MARKER));
            let err = s3.get_range("k", 0, 5).await.unwrap_err();
            assert_eq!(ErrorKind::of(&err), ErrorKind::NotFound, "{err:#}");
            assert_eq!(fake.count("DELETE k"), 0, "it could take a newer version");
        }

        assert_eq!(s3.put_cas("k", b"again".to_vec(), None).await.unwrap(), Cas::Ok);
        assert_eq!(s3.put_cas("k", b"late".to_vec(), None).await.unwrap(), Cas::Conflict);
        assert_eq!(delete_object_cas(s3, "k", &current).await.unwrap(), Cas::Conflict);
        assert_eq!(s3.get("k").await.unwrap().0, b"again");
    }
}

#[tokio::test]
async fn what_happens_right_before_the_delete_is_kept() {
    for endpoint in UNCONDITIONAL {
        let (fake, s3) = Fake::start(endpoint).await;
        let read = fake.store("k", b"read");
        fake.next("PUT k", Mishap::Write(b"newer".to_vec()));
        assert_eq!(delete_object_cas(&*s3, "k", &read).await.unwrap(), Cas::Conflict);
        assert_eq!(stored(&fake, "k").as_deref(), Some(&b"newer"[..]));

        let read = fake.store("gone", b"read");
        fake.next("PUT gone", Mishap::Vanish);
        assert_eq!(delete_object_cas(&*s3, "gone", &read).await.unwrap(), Cas::Conflict);
        assert_eq!(stored(&fake, "gone"), None);
    }
}

#[tokio::test]
async fn one_of_two_deletes_of_a_version_has_it() {
    for endpoint in UNCONDITIONAL {
        let (fake, s3) = Fake::start(endpoint).await;
        let read = fake.store("k", b"v");
        let (one, other) = tokio::join!(delete_object_cas(&*s3, "k", &read), delete_object_cas(&*s3, "k", &read));
        let won = [one.unwrap(), other.unwrap()]
            .iter()
            .filter(|cas| **cas == Cas::Ok)
            .count();
        assert_eq!(won, 1);
        assert_absent(&*s3, "k").await;
    }
}

#[tokio::test]
async fn a_lost_reply_is_an_error_also_after_a_retry_that_finds_the_key_gone() {
    for endpoint in UNCONDITIONAL {
        let (fake, s3) = Fake::start(endpoint).await;
        let read = fake.store("k", b"v");
        fake.next("PUT k", Mishap::LoseReply);
        assert!(delete_object_cas(&*s3, "k", &read).await.is_err());
        assert_absent(&*s3, "k").await;

        let s3 = retrying(s3);
        let read = fake.store("k", b"v");
        fake.next("PUT k", Mishap::LoseReply);
        let error = delete_object_cas(&s3, "k", &read).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
        assert_absent(&s3, "k").await;

        // Created again by somebody else before the second attempt.
        let read = fake.store("k", b"v");
        fake.next("PUT k", Mishap::LoseReply);
        fake.next("PUT k", Mishap::Write(b"newer".to_vec()));
        let error = delete_object_cas(&s3, "k", &read).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
        assert_eq!(s3.get("k").await.unwrap().0, b"newer");
    }
}

/// Throttle, retries, cache, spool and metrics, with the cache of a request on top.
#[tokio::test]
async fn every_decorator_lets_it_through_and_forgets_the_key() {
    for endpoint in UNCONDITIONAL {
        let (fake, s3) = Fake::start(endpoint).await;
        let dir = tempfile::tempdir().unwrap();
        let config = ResilienceConfig::default()
            .with_local_dir(dir.path().to_path_buf())
            .with_max_retries(1)
            .with_base_backoff(Duration::from_millis(1));
        let metrics = Arc::new(InMemoryMetrics::default());
        let stack = build_resilient_backend(s3, config, Arc::clone(&metrics) as _);
        let spool = stack.spool.unwrap();
        let top = RequestCache::new(stack.backend);

        fake.store("k", b"old");
        let stale = top.get("k").await.unwrap().1.unwrap();
        fake.store("k", b"newer");
        assert_eq!(top.get("k").await.unwrap().0, b"old", "the caches hold it");
        assert_eq!(delete_object_cas(&top, "k", &stale).await.unwrap(), Cas::Conflict);
        let (body, current) = top.get("k").await.unwrap();
        assert_eq!(body, b"newer");
        fake.next("PUT k", Mishap::LoseReply);
        let error = delete_object_cas(&top, "k", &current.unwrap()).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
        assert_absent(&top, "k").await;

        // A creation still queued for the key is older than the delete.
        spool.enqueue("queued", b"mine".to_vec(), None).await.unwrap();
        fake.store("queued", b"theirs");
        top.evict("queued");
        let read = top.get("queued").await.unwrap().1.unwrap();
        assert_eq!(delete_object_cas(&top, "queued", &read).await.unwrap(), Cas::Ok);
        assert_eq!(spool.recover_pending().await.unwrap(), RecoveryReport::default());
        assert_absent(&top, "queued").await;
    }
}

/// The one body that can't be told from a marker.
#[tokio::test]
async fn a_value_equal_to_a_marker_counts_as_absent() {
    for endpoint in UNCONDITIONAL {
        let (fake, s3) = Fake::start(endpoint).await;
        assert_eq!(s3.put_cas("k", MARKER.to_vec(), None).await.unwrap(), Cas::Ok);
        assert_absent(&*s3, "k").await;
        assert_eq!(delete_object_cas(&*s3, "k", "\"v1000\"").await.unwrap(), Cas::Conflict);
        assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
        assert_eq!(stored(&fake, "k").as_deref(), Some(&b"v"[..]));
    }
}

/// The marker is still an object to the endpoint, and hides what the deleted one hid.
#[tokio::test]
async fn a_marker_hides_nested_keys_until_it_is_deleted() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let read = fake.store("a", b"v");
    fake.store("a/b", b"nested");
    assert_eq!(delete_object_cas(&*s3, "a", &read).await.unwrap(), Cas::Ok);
    assert!(s3.list_prefix("").await.unwrap().is_empty());
    assert_eq!(s3.get("a/b").await.unwrap().0, b"nested");

    s3.delete("a").await.unwrap().ensure_complete().unwrap();
    assert_eq!(names(&s3.list_prefix("").await.unwrap()), ["a/b"]);
}

/// A decorator as somebody else would write it.
#[derive(Debug)]
struct Foreign {
    inner: Arc<dyn Backend>,
    in_another_task: bool,
}

#[async_trait::async_trait]
impl Backend for Foreign {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        self.inner.put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete(key).await
    }

    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> anyhow::Result<Cas> {
        if !self.in_another_task {
            return self.inner.delete_cas(key, expected_etag).await;
        }
        let (inner, key, etag) = (Arc::clone(&self.inner), key.to_string(), expected_etag.to_string());
        tokio::spawn(async move { inner.delete_cas(&key, &etag).await }).await?
    }

    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

#[tokio::test]
async fn a_foreign_decorator_forwards_it_or_nothing_is_deleted() {
    for endpoint in UNCONDITIONAL {
        let (fake, s3) = Fake::start(endpoint).await;
        let read = fake.store("k", b"v");
        let spawning = Foreign {
            inner: Arc::clone(&s3),
            in_another_task: true,
        };
        let err = delete_object_cas(&spawning, "k", &read).await.unwrap_err();
        assert_eq!(ErrorKind::of(&err), ErrorKind::Refused, "{err:#}");
        assert_eq!(stored(&fake, "k").as_deref(), Some(&b"v"[..]));

        let forwarding = Foreign {
            inner: s3,
            in_another_task: false,
        };
        assert_eq!(delete_object_cas(&forwarding, "k", &read).await.unwrap(), Cas::Ok);
        assert_eq!(forwarding.get("k").await.unwrap(), (Vec::new(), None));
        assert!(!object_exists(&forwarding, "k").await.unwrap());
    }
}

/// Asking for it once doesn't let later calls of `Backend::delete_cas` leave markers.
#[tokio::test]
async fn a_direct_delete_cas_is_still_refused() {
    let (fake, s3) = Fake::start(Endpoint::DeletesAnyway).await;
    let read = fake.store("a", b"v");
    assert_eq!(delete_object_cas(&*s3, "a", &read).await.unwrap(), Cas::Ok);
    let read = fake.store("b", b"v");
    let err = s3.delete_cas("b", &read).await.unwrap_err();
    assert_eq!(ErrorKind::of(&err), ErrorKind::Refused, "{err:#}");
    assert_eq!(stored(&fake, "b").as_deref(), Some(&b"v"[..]));
}
