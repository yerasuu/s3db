use super::LocalBackend;
use super::common;
use anyhow::Result;
use s3db::ErrorKind;
use s3db::backend::{Backend, Cas};
use s3db::cipher::Cipher;
use s3db::payload::*;

fn test_backend_and_cipher(root: &std::path::Path) -> (LocalBackend, Cipher) {
    let backend = common::files_backend(root);
    let cipher = Cipher::derive("test passphrase", &[9u8; s3db::cipher::SALT_LEN]).unwrap();
    (backend, cipher)
}

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
struct Widget {
    count: u32,
    name: String,
}

#[tokio::test]
async fn put_then_get_roundtrips_through_messagepack() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    assert_eq!(
        put_json(
            &backend,
            "k",
            &Widget {
                count: 3,
                name: "a".into(),
            },
            None,
            &cipher,
        )
        .await
        .unwrap(),
        Cas::Ok
    );
    let (value, etag): (Widget, _) = get_json(&backend, "k", &cipher).await.unwrap();
    assert_eq!(
        value,
        Widget {
            count: 3,
            name: "a".into()
        }
    );
    assert!(etag.is_some());
}

#[tokio::test]
async fn put_json_rejects_an_object_over_the_size_limit() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let big = Widget {
        count: 1,
        name: "x".repeat(MAX_OBJECT_BYTES),
    };
    let error = put_json(&backend, "k", &big, None, &cipher).await.err().unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
}

/// What an entry may nest at most, counted as MessagePack arrays and maps.
const DEEPEST: usize = 255;

fn nested(depth: usize) -> serde_json::Value {
    (0..depth).fold(serde_json::Value::Null, |inner, _| {
        serde_json::Value::Array(vec![inner])
    })
}

#[tokio::test]
async fn a_value_nested_too_deeply_is_refused_when_written() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());

    let deepest = nested(DEEPEST);
    assert_eq!(put_json(&backend, "k", &deepest, None, &cipher).await.unwrap(), Cas::Ok);
    let (stored, _): (serde_json::Value, _) = get_json(&backend, "k", &cipher).await.unwrap();
    assert_eq!(stored, deepest);

    let refused = put_json(&backend, "deeper", &nested(DEEPEST + 1), None, &cipher).await;
    let error = refused.unwrap_err().to_string();
    assert!(error.contains("nests"), "{error}");
    assert_eq!(backend.get("deeper").await.unwrap().1, None);
}

async fn store_plain(backend: &LocalBackend, cipher: &Cipher, key: &str, plain: &[u8]) {
    let sealed = cipher
        .seal(key, plain, s3db::cipher::CompressionStrategy::None)
        .unwrap();
    assert_eq!(backend.put_cas(key, sealed, None).await.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn a_stored_value_nested_too_deeply_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let mut plain = vec![0x91; DEEPEST + 1];
    plain.push(0xc0);
    store_plain(&backend, &cipher, "k", &plain).await;

    let read = get_json::<serde_json::Value>(&backend, "k", &cipher).await;
    let error = read.unwrap_err().to_string();
    assert!(error.contains("nests"), "{error}");
}

#[derive(Debug, Default, serde::Deserialize)]
enum Chain {
    #[default]
    End,
    Link(Box<Chain>),
}

/// The decoder's own limit doesn't count the levels of an enum.
#[tokio::test]
async fn a_stored_recursive_enum_nested_too_deeply_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let chain = |links| [b"\x81\xa4Link".repeat(links), b"\xa3End".to_vec()].concat();
    store_plain(&backend, &cipher, "short", &chain(2)).await;
    store_plain(&backend, &cipher, "long", &chain(DEEPEST + 1)).await;

    let (short, _) = get_json::<Chain>(&backend, "short", &cipher).await.unwrap();
    assert!(matches!(short, Chain::Link(inner) if matches!(*inner, Chain::Link(_))));
    let error = get_json::<Chain>(&backend, "long", &cipher).await.unwrap_err();
    assert!(error.to_string().contains("nests"), "{error}");
}

/// A backend whose deletes never land — the "backend is refusing these
/// deletes" case `delete_prefix` must detect instead of burning its whole
/// pass budget re-listing the same keys.
#[derive(Debug)]
struct NeverDeletesBackend {
    inner: LocalBackend,
    passes: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for NeverDeletesBackend {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, _key: &str) -> Result<s3db::backend::DeleteOutcome> {
        Ok(s3db::backend::DeleteOutcome::new(1, 0))
    }
    async fn delete_cas(&self, _key: &str, _etag: &str) -> Result<s3db::backend::Cas> {
        anyhow::bail!("simulated delete failure")
    }
    async fn delete_many(&self, keys: &[String]) -> Result<s3db::backend::DeleteOutcome> {
        self.passes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(s3db::backend::DeleteOutcome::new(keys.len(), 0))
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &std::path::Path) -> Result<()> {
        self.inner.put_stream(key, source).await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &std::path::Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

#[tokio::test]
async fn delete_prefix_clears_only_its_own_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _cipher) = test_backend_and_cipher(dir.path());
    for key in ["work/a/1", "work/a/2", "work/a/nested/3", "work/b/1"] {
        assert_eq!(backend.put_cas(key, b"body".to_vec(), None).await.unwrap(), Cas::Ok);
    }

    let report = delete_prefix(&backend, "work/a/").await.unwrap();

    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.confirmed, 3);
    assert_eq!(list_all_keys(&backend, "work/a/").await.unwrap(), Vec::<String>::new());
    assert_eq!(
        list_all_keys(&backend, "work/b/").await.unwrap().len(),
        1,
        "a sibling prefix must be untouched"
    );
}

#[tokio::test]
async fn delete_prefix_refuses_an_empty_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _cipher) = test_backend_and_cipher(dir.path());
    assert_eq!(backend.put_cas("k", b"body".to_vec(), None).await.unwrap(), Cas::Ok);

    let error = delete_prefix(&backend, "").await.err().unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
    assert_eq!(
        list_all_keys(&backend, "").await.unwrap().len(),
        1,
        "nothing may be deleted"
    );
}

/// Any of these would take `.conf/encryption.json` along, or part of what is
/// next to it.
#[tokio::test]
async fn delete_prefix_refuses_whatever_reaches_the_encryption_config() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _cipher) = test_backend_and_cipher(dir.path());
    let keys = [".conf/encryption.json", ".conf/txn/1.json", ".confetti/1"];
    for key in keys {
        assert_eq!(backend.put_cas(key, b"body".to_vec(), None).await.unwrap(), Cas::Ok);
    }

    for prefix in [
        ".",
        ".c",
        ".conf",
        ".conf/",
        ".conf/enc",
        ".conf/encryption.json",
        ".conf/txn/",
    ] {
        let error = delete_prefix(&backend, prefix)
            .await
            .err()
            .unwrap_or_else(|| panic!("{prefix:?}"));
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
    }
    assert_eq!(list_all_keys(&backend, "").await.unwrap().len(), keys.len());

    // Similar, but it can't reach it.
    assert!(delete_prefix(&backend, ".confetti/").await.unwrap().is_complete());
}

/// Unlike what a caller types in, an index's own prefix is always below its
/// root, so one kept under `.conf/` can still be cleared.
#[tokio::test]
async fn an_index_under_conf_can_be_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let index = s3db::MultiIndex::new(".conf/users.index", "role", s3db::Segment::Raw);
    index.add_member(&backend, &cipher, "admin", "ana").await.unwrap();

    assert!(index.clear(&backend, "admin").await.unwrap().is_complete());
    assert_eq!(list_all_keys(&backend, ".conf/").await.unwrap(), Vec::<String>::new());
}

#[tokio::test]
async fn delete_prefix_reports_what_it_could_not_delete_without_spinning() {
    let dir = tempfile::tempdir().unwrap();
    let (inner, _cipher) = test_backend_and_cipher(dir.path());
    for key in ["work/a/1", "work/a/2"] {
        assert_eq!(inner.put_cas(key, b"body".to_vec(), None).await.unwrap(), Cas::Ok);
    }
    let backend = NeverDeletesBackend {
        inner,
        passes: std::sync::atomic::AtomicUsize::new(0),
    };

    let report = delete_prefix(&backend, "work/a/").await.unwrap();

    assert!(!report.is_complete(), "{report:?}");
    assert_eq!(report.remaining, 2);
    assert_eq!(report.confirmed, 0);
    assert_eq!(
        backend.passes.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "a pass that confirms nothing must stop the sweep, not retry it"
    );
}

#[tokio::test]
async fn count_prefix_counts_keys_and_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _cipher) = test_backend_and_cipher(dir.path());
    assert_eq!(backend.put_cas("c/1", vec![0u8; 10], None).await.unwrap(), Cas::Ok);
    assert_eq!(backend.put_cas("c/2", vec![0u8; 25], None).await.unwrap(), Cas::Ok);
    assert_eq!(backend.put_cas("other/1", vec![0u8; 99], None).await.unwrap(), Cas::Ok);

    assert_eq!(count_prefix(&backend, "c/").await.unwrap(), {
        let mut built = PrefixUsage::default();
        built.objects = 2;
        built.bytes = 35;
        built
    });
    assert_eq!(
        count_prefix(&backend, "nothing/").await.unwrap(),
        PrefixUsage::default()
    );
}

/// A sweep must page rather than hold every key at once — asserted by capping
/// what any single listing is allowed to return.
#[derive(Debug)]
struct PageWatchBackend {
    inner: LocalBackend,
    widest_page: std::sync::atomic::AtomicUsize,
    full_listings: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for PageWatchBackend {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<s3db::backend::DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> Result<s3db::backend::Cas> {
        self.inner.delete_cas(key, etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<s3db::backend::DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.full_listings.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.list_prefix(prefix).await
    }
    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<s3db::backend::ListPage> {
        let page = self.inner.list_page(prefix, after, limit).await?;
        self.widest_page
            .fetch_max(page.entries.len(), std::sync::atomic::Ordering::SeqCst);
        Ok(page)
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &std::path::Path) -> Result<()> {
        self.inner.put_stream(key, source).await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &std::path::Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

#[tokio::test]
async fn delete_prefix_and_count_prefix_go_through_pages_not_one_big_listing() {
    let dir = tempfile::tempdir().unwrap();
    let (inner, _cipher) = test_backend_and_cipher(dir.path());
    let backend = PageWatchBackend {
        inner,
        widest_page: std::sync::atomic::AtomicUsize::new(0),
        full_listings: std::sync::atomic::AtomicUsize::new(0),
    };
    for n in 0..25u32 {
        assert_eq!(
            backend
                .put_cas(&format!("work/{n:04}"), b"body".to_vec(), None)
                .await
                .unwrap(),
            Cas::Ok
        );
    }

    assert_eq!(count_prefix(&backend, "work/").await.unwrap().objects, 25);
    let report = delete_prefix(&backend, "work/").await.unwrap();

    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.confirmed, 25);
    assert_eq!(
        backend.full_listings.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "neither may fall back to an unbounded list_prefix"
    );
    let widest = backend.widest_page.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        widest <= 1000,
        "a page must stay within the sweep page size, saw {widest}"
    );
}

not_over_ballots! {
    "a key with \"..\" is refused by the local engine, and is one like any other on S3",
#[tokio::test]
async fn delete_object_tells_a_delete_that_landed_from_one_that_did_not() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _cipher) = test_backend_and_cipher(dir.path());
    assert_eq!(backend.put_cas("k", b"body".to_vec(), None).await.unwrap(), Cas::Ok);
    let outcome = |confirmed| s3db::backend::DeleteOutcome::new(1, confirmed);

    assert_eq!(delete_object(&backend, "k").await.unwrap(), outcome(1));
    assert_eq!(backend.get("k").await.unwrap().1, None);
    // Already gone is what was asked for.
    assert_eq!(delete_object(&backend, "k").await.unwrap(), outcome(1));
    assert!(delete_object(&backend, "../k").await.is_err());

    let refusing = NeverDeletesBackend {
        inner: backend,
        passes: Default::default(),
    };
    assert_eq!(delete_object(&refusing, "k").await.unwrap(), outcome(0));
}
}

#[test]
fn a_delete_that_left_something_is_an_error() {
    for (attempted, confirmed) in [(0, 0), (1, 1), (3, 3)] {
        s3db::DeleteOutcome::new(attempted, confirmed)
            .ensure_complete()
            .unwrap();
    }
    let error = s3db::DeleteOutcome::new(5, 3).ensure_complete().unwrap_err();
    assert_eq!(s3db::ErrorKind::of(&error), s3db::ErrorKind::Unconfirmed);
    assert!(error.to_string().contains("2 of 5"), "{error:#}");
}
