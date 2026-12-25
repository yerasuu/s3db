//! A rehash that begins while `clear_unhashed` runs: what it makes is what the
//! application reads next, and looks just like what an earlier secret left.

use anyhow::Result;
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, DeleteOutcome, ErrorKind, INDEX_HASH_KEY, IndexHasher, LocalBackend,
    LocalEngine, LocalParams, MultiIndex, SecondaryIndex, Segment, ShardedIndex, UnhashedClearReport, list_all_keys,
};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

const VALUES: [(&str, u32); 3] = [("ana", 1), ("eve", 2), ("joe", 3)];

/// How far the rehash gets at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rehash {
    Begun,
    BegunInPart,
    Completed,
}

/// A bucket where another process rehashes right before one of the calls.
#[derive(Debug)]
struct Racing {
    inner: LocalBackend,
    rehash: Rehash,
    calls_before: AtomicU32,
    rehashed: AtomicBool,
}

impl Racing {
    fn new(root: &Path, rehash: Rehash) -> Self {
        Racing {
            inner: local(root),
            rehash,
            calls_before: AtomicU32::new(u32::MAX),
            rehashed: AtomicBool::new(false),
        }
    }

    async fn turn(&self) {
        if self.calls_before.fetch_sub(1, Ordering::SeqCst) != 0 {
            return;
        }
        self.rehashed.store(true, Ordering::SeqCst);
        let next = IndexHasher::begin_rehash(&self.inner, &cipher()).await.unwrap();
        let made = if self.rehash == Rehash::BegunInPart {
            1
        } else {
            VALUES.len()
        };
        claim_all(&self.inner, &Segment::Hashed(next.clone()), &VALUES[..made]).await;
        if self.rehash == Rehash::Completed {
            IndexHasher::complete_rehash(&self.inner, &cipher(), &next)
                .await
                .unwrap();
        }
    }
}

#[async_trait::async_trait]
impl Backend for Racing {
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.turn().await;
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.turn().await;
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.turn().await;
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.turn().await;
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.turn().await;
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.turn().await;
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// The same on a store that can't delete on a condition, as R2: it has the
/// provided `delete_cas`, which refuses.
#[derive(Debug)]
struct Unconditional(Racing);

#[async_trait::async_trait]
impl Backend for Unconditional {
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.0.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.0.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

fn local(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[4; 32], CipherAlgorithm::default())
}

fn emails(segment: &Segment) -> SecondaryIndex {
    SecondaryIndex::new("users.index", "email", segment.clone())
}

fn roles(segment: &Segment) -> MultiIndex {
    MultiIndex::new("users.index", "role", segment.clone())
}

fn nicks(segment: &Segment) -> ShardedIndex {
    ShardedIndex::new("users.index", "nick", segment.clone())
}

async fn claim_all(b: &dyn Backend, segment: &Segment, values: &[(&str, u32)]) {
    let c = cipher();
    for (value, id) in values {
        assert!(emails(segment).claim_once(b, &c, value, id).await.unwrap());
        assert!(nicks(segment).claim_once(b, &c, value, id).await.unwrap());
        roles(segment).add_member(b, &c, value, "member").await.unwrap();
    }
}

/// Which of the three indexes is cleared.
#[derive(Debug, Clone, Copy)]
enum Index {
    Emails,
    Roles,
    Nicks,
}

impl Index {
    fn prefix(self) -> &'static str {
        match self {
            Index::Emails => "users.index/email/",
            Index::Roles => "users.index/role/",
            Index::Nicks => "users.index/nick/",
        }
    }

    async fn clear(self, b: &dyn Backend, hasher: &IndexHasher) -> Result<UnhashedClearReport> {
        let (c, segment) = (cipher(), Segment::Hashed(hasher.clone()));
        match self {
            Index::Emails => emails(&segment).clear_unhashed(b, &c, Segment::Raw, "ana").await,
            Index::Roles => roles(&segment).clear_unhashed(b, &c, Segment::Raw, "ana").await,
            Index::Nicks => nicks(&segment).clear_unhashed(b, &c, Segment::Raw, "ana").await,
        }
    }

    async fn keys_of(self, b: &dyn Backend, generation: &str) -> usize {
        let prefix = format!("{}{generation}/", self.prefix());
        list_all_keys(b, &prefix).await.unwrap().len()
    }
}

/// With the rehash before each of the calls a clear makes, one after another.
async fn no_moment_is_too_late(index: Index, rehash: Rehash, conditional: bool) {
    let c = cipher();
    let mut finished = 0;
    for calls in 0.. {
        let at = format!("{index:?}, {rehash:?}, conditional: {conditional}, call {calls}");
        let dir = tempfile::tempdir().unwrap();
        let racing = Racing::new(dir.path(), rehash);
        let current = IndexHasher::get_or_create(&racing, &c).await.unwrap();
        claim_all(&racing, &Segment::Raw, &VALUES).await;
        claim_all(&racing, &Segment::Hashed(current.clone()), &VALUES).await;
        // Of an earlier secret, for the clear to have some to delete.
        let abandoned = IndexHasher::begin_rehash(&racing, &c).await.unwrap();
        claim_all(&racing, &Segment::Hashed(abandoned.clone()), &VALUES).await;
        IndexHasher::abandon_rehash(&racing, &c, &abandoned).await.unwrap();

        racing.calls_before.store(calls, Ordering::SeqCst);
        let store: Box<dyn Backend> = if conditional {
            Box::new(racing)
        } else {
            Box::new(Unconditional(racing))
        };
        let result = index.clear(store.as_ref(), &current).await;
        let racing = match store.as_any().downcast_ref::<Unconditional>() {
            Some(unconditional) => &unconditional.0,
            None => store.as_any().downcast_ref::<Racing>().unwrap(),
        };
        if !racing.rehashed.load(Ordering::SeqCst) {
            assert!(result.unwrap().is_complete(), "{at}");
            assert!(finished > 0, "{at}: the rehash never came after the first check");
            return;
        }
        racing.calls_before.store(u32::MAX, Ordering::SeqCst);

        let made = if rehash == Rehash::BegunInPart { 1 } else { VALUES.len() };
        assert_eq!(index.keys_of(racing, ".h1").await, VALUES.len(), "{at}");
        assert_eq!(index.keys_of(racing, ".h1-3").await, made, "{at}: {result:?}");
        if let Ok(report) = &result {
            finished += 1;
            assert!(
                report.missing.is_empty() && report.skipped.is_empty(),
                "{at}: {report:?}"
            );
            assert!([0, made as u64].contains(&report.unconfirmed), "{at}: {report:?}");
            assert_eq!(report.deleted, 6, "{at}");
        }

        // The next one leaves only the entries in use, whichever those are.
        let (hasher, in_use) = if rehash == Rehash::Completed {
            assert!(index.clear(racing, &current).await.is_err(), "{at}");
            (IndexHasher::open(racing, &c).await.unwrap(), ".h1-3")
        } else {
            let refused = index.clear(racing, &current).await.unwrap_err();
            assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{at}");
            let begun = IndexHasher::begin_rehash(racing, &c).await.unwrap();
            IndexHasher::abandon_rehash(racing, &c, &begun).await.unwrap();
            (current, ".h1")
        };
        let report = index.clear(racing, &hasher).await.unwrap();
        assert!(report.is_complete(), "{at}: {report:?}");
        assert_eq!(index.keys_of(racing, in_use).await, VALUES.len(), "{at}");
        let left = list_all_keys(racing, index.prefix()).await.unwrap().len();
        assert_eq!(left, VALUES.len(), "{at}");
    }
}

async fn no_rehash_is_cleared(index: Index) {
    for rehash in [Rehash::Begun, Rehash::BegunInPart, Rehash::Completed] {
        for conditional in [true, false] {
            no_moment_is_too_late(index, rehash, conditional).await;
        }
    }
}

#[tokio::test]
async fn a_rehash_begun_while_a_unique_index_is_cleared_keeps_its_entries() {
    no_rehash_is_cleared(Index::Emails).await;
}

#[tokio::test]
async fn a_rehash_begun_while_a_multi_index_is_cleared_keeps_its_entries() {
    no_rehash_is_cleared(Index::Roles).await;
}

#[tokio::test]
async fn a_rehash_begun_while_a_sharded_index_is_cleared_keeps_its_entries() {
    no_rehash_is_cleared(Index::Nicks).await;
}

/// With an older copy of the secret put back, the entries in use before that
/// are of a generation it doesn't know, and nothing says they aren't needed.
#[tokio::test]
async fn entries_of_a_secret_the_bucket_never_issued_are_reported_and_kept() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let first = IndexHasher::get_or_create(&b, &c).await.unwrap();
    claim_all(&b, &Segment::Hashed(first.clone()), &VALUES).await;
    let older = b.get(INDEX_HASH_KEY).await.unwrap().0;
    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    claim_all(&b, &Segment::Hashed(next.clone()), &VALUES).await;
    IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
    let etag = b.get(INDEX_HASH_KEY).await.unwrap().1;
    assert_eq!(
        b.put_cas(INDEX_HASH_KEY, older, etag.as_deref()).await.unwrap(),
        Cas::Ok
    );

    for index in [Index::Emails, Index::Roles, Index::Nicks] {
        let mut unknown = list_all_keys(&b, &format!("{}.h1-2/", index.prefix())).await.unwrap();
        unknown.sort();
        let report = index.clear(&b, &first).await.unwrap();
        assert_eq!((report.deleted, report.unconfirmed), (0, 0), "{index:?}: {report:?}");
        assert_eq!(report.skipped, unknown, "{index:?}");
        assert_eq!(index.keys_of(&b, ".h1-2").await, VALUES.len(), "{index:?}");
    }
}
