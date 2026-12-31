//! An index is only filled under a secret that the bucket reads with or is being
//! moved to: under any other, no lookup would ever find what was written.

use anyhow::Result;
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, DeleteOutcome, ErrorKind, INDEX_HASH_KEY, IndexHasher,
    LocalBackend, LocalEngine, LocalParams, MultiIndex, SecondaryIndex, Segment, ShardedIndex, list_all_keys,
};
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};

const USERS: Collection = Collection::new("users");

/// Ends the rehash under way right before the write of the hashed entry number
/// `writes_before`, counting from 0.
#[derive(Debug)]
struct Ending {
    inner: LocalBackend,
    complete: bool,
    writes_before: AtomicU32,
}

#[async_trait::async_trait]
impl Backend for Ending {
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if key.contains("/.h1") && self.writes_before.fetch_sub(1, Ordering::SeqCst) == 0 {
            // Begun already when it is abandoned: this is how to get to its secret.
            let next = IndexHasher::begin_rehash(&self.inner, &cipher()).await?;
            if self.complete {
                IndexHasher::complete_rehash(&self.inner, &cipher(), &next).await?;
            } else {
                IndexHasher::abandon_rehash(&self.inner, &cipher(), &next).await?;
            }
        }
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

fn bucket(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[21; 32], CipherAlgorithm::default())
}

fn emails(segment: Segment) -> SecondaryIndex {
    SecondaryIndex::new("users.index", "email", segment)
}

fn roles(segment: Segment) -> MultiIndex {
    MultiIndex::new("users.index", "role", segment)
}

/// Users `ana` and `joe`, with their entries in the indexes as they were before
/// they were hashed.
async fn fill(b: &dyn Backend) {
    let c = cipher();
    for (name, id) in [("ana", 1u32), ("joe", 2)] {
        assert_eq!(USERS.put(b, &c, name, &id, None).await.unwrap(), Cas::Ok);
        assert!(emails(Segment::Raw).claim_once(b, &c, name, &id).await.unwrap());
        roles(Segment::Raw).add(b, &c, "admin", name, &id).await.unwrap();
    }
}

/// Every operation that fills an index from something else, by what it ends in.
async fn fill_hashed(b: &dyn Backend, hasher: &IndexHasher) -> [(&'static str, Result<bool>); 5] {
    let c = cipher();
    let hashed = || Segment::Hashed(hasher.clone());
    let (emails, roles) = (emails(hashed()), roles(hashed()));
    let nicks = ShardedIndex::new("users.index", "nick", hashed());
    let one = |name: &str, id: &u32| Some((name.to_string(), *id));
    let member = |name: &str, id: &u32| Some(("admin".to_string(), name.to_string(), *id));
    let copied = emails.copy_to_hashed(b, &c, Segment::Raw, "ana").await;
    let copied_members = roles.copy_to_hashed(b, &c, Segment::Raw, "admin").await;
    [
        ("copy", copied.map(|report| report.is_complete())),
        ("copy of members", copied_members.map(|report| report.is_complete())),
        (
            "reindex",
            emails.reindex(b, &c, &USERS, one).await.map(|r| r.indexed == 2),
        ),
        (
            "reindex of members",
            roles.reindex(b, &c, &USERS, member).await.map(|r| r.indexed == 2),
        ),
        (
            "sharded reindex",
            nicks.reindex(b, &c, &USERS, one).await.map(|r| r.indexed == 2),
        ),
    ]
}

#[tokio::test]
async fn an_index_is_not_filled_under_a_secret_out_of_use() {
    let (dir, elsewhere) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (b, other) = (bucket(dir.path()), bucket(elsewhere.path()));
    let c = cipher();
    fill(&b).await;
    let first = IndexHasher::get_or_create(&b, &c).await.unwrap();
    let foreign = IndexHasher::get_or_create(&other, &c).await.unwrap();
    let abandoned = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    IndexHasher::abandon_rehash(&b, &c, &abandoned).await.unwrap();
    let second = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    // Both are in use: one for the readers and one to move to.
    for hasher in [&first, &second] {
        for (what, result) in fill_hashed(&b, hasher).await {
            assert!(result.unwrap(), "{what}");
        }
    }
    IndexHasher::complete_rehash(&b, &c, &second).await.unwrap();

    let before = list_all_keys(&b, "").await.unwrap();
    for (which, hasher) in [("replaced", &first), ("abandoned", &abandoned), ("foreign", &foreign)] {
        for (what, result) in fill_hashed(&b, hasher).await {
            let error = result.expect_err(&format!("{which}: {what}"));
            assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{which}: {what}: {error:#}");
        }
    }
    assert_eq!(list_all_keys(&b, "").await.unwrap(), before);
    for (what, result) in fill_hashed(&b, &second).await {
        assert!(result.unwrap(), "{what}");
    }
}

/// Of the entries written, no lookup finds any afterwards: a report that says all
/// is in place would be wrong.
#[tokio::test]
async fn a_secret_that_goes_out_of_use_meanwhile_is_told() {
    // Each write of the first operation that makes some, then of the next.
    for (complete, writes_before) in [(true, 0), (true, 1), (false, 0), (false, 1)] {
        for operation in 0..5 {
            let at = format!("complete: {complete}, write {writes_before}, operation {operation}");
            let dir = tempfile::tempdir().unwrap();
            let c = cipher();
            let b = Ending {
                inner: bucket(dir.path()),
                complete,
                writes_before: AtomicU32::new(u32::MAX),
            };
            fill(&b).await;
            let mut hasher = IndexHasher::get_or_create(&b, &c).await.unwrap();
            if !complete {
                hasher = IndexHasher::begin_rehash(&b, &c).await.unwrap();
            }
            let hashed = || Segment::Hashed(hasher.clone());
            b.writes_before.store(writes_before, Ordering::SeqCst);
            let one = |name: &str, id: &u32| Some((name.to_string(), *id));
            let member = |name: &str, id: &u32| Some(("admin".to_string(), name.to_string(), *id));
            let sharded = ShardedIndex::new("users.index", "nick", hashed());
            let error = match operation {
                0 => emails(hashed()).copy_to_hashed(&b, &c, Segment::Raw, "ana").await.err(),
                1 => roles(hashed())
                    .copy_to_hashed(&b, &c, Segment::Raw, "admin")
                    .await
                    .err(),
                2 => emails(hashed()).reindex(&b, &c, &USERS, one).await.err(),
                3 => roles(hashed()).reindex(&b, &c, &USERS, member).await.err(),
                _ => sharded.reindex(&b, &c, &USERS, one).await.err(),
            };
            let error = error.expect(&at);
            assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{at}: {error:#}");
        }
    }
}

/// Two operators, each with a rehash of their own: neither ends the other's, whose
/// indexes may not have been moved yet.
#[tokio::test]
async fn a_rehash_is_only_completed_by_who_holds_its_secret() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let first = IndexHasher::get_or_create(&b, &c).await.unwrap();
    // Nothing is under way, and this is the secret in use already.
    let same = IndexHasher::complete_rehash(&b, &c, &first).await.unwrap();
    assert_eq!(same.generation(), 1);

    let abandoned = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    IndexHasher::abandon_rehash(&b, &c, &abandoned).await.unwrap();
    let refused = async |hasher: &IndexHasher| {
        let error = IndexHasher::complete_rehash(&b, &c, hasher).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
    };
    refused(&abandoned).await;
    let second = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    refused(&abandoned).await;
    assert!(IndexHasher::rehash_pending(&b, &c).await.unwrap());
    first.ensure_current(&b, &c).await.unwrap();

    let done = IndexHasher::complete_rehash(&b, &c, &second).await.unwrap();
    assert_eq!(done.generation(), second.generation());
    // Asked again after another rehash began: that one goes on.
    let third = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    let again = IndexHasher::complete_rehash(&b, &c, &second).await.unwrap();
    assert_eq!(again.generation(), second.generation());
    assert!(IndexHasher::rehash_pending(&b, &c).await.unwrap());
    IndexHasher::complete_rehash(&b, &c, &third).await.unwrap();
    refused(&second).await;
    refused(&first).await;
    third.ensure_current(&b, &c).await.unwrap();
}

/// Nor abandoned: what the other one moved would be lost, and it would be told of
/// it only at the end.
#[tokio::test]
async fn a_rehash_is_only_abandoned_by_who_holds_its_secret() {
    let (dir, elsewhere) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (b, other) = (bucket(dir.path()), bucket(elsewhere.path()));
    let c = cipher();
    let first = IndexHasher::get_or_create(&b, &c).await.unwrap();
    IndexHasher::get_or_create(&other, &c).await.unwrap();
    // Of the generation that the first rehash here gets.
    let foreign = IndexHasher::begin_rehash(&other, &c).await.unwrap();
    let refused = async |hasher: &IndexHasher| {
        let before = b.get(INDEX_HASH_KEY).await.unwrap();
        let error = IndexHasher::abandon_rehash(&b, &c, hasher).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
        assert_eq!(b.get(INDEX_HASH_KEY).await.unwrap(), before);
    };
    refused(&first).await;
    // Never given out here.
    refused(&foreign).await;

    let mine = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    refused(&first).await;
    refused(&foreign).await;
    IndexHasher::abandon_rehash(&b, &c, &mine).await.unwrap();
    assert!(!IndexHasher::rehash_pending(&b, &c).await.unwrap());
    // As when the answer was lost.
    IndexHasher::abandon_rehash(&b, &c, &mine).await.unwrap();

    let theirs = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    refused(&mine).await;
    assert!(IndexHasher::rehash_pending(&b, &c).await.unwrap());
    IndexHasher::complete_rehash(&b, &c, &theirs).await.unwrap();
    // Too late: it is the bucket's secret.
    refused(&theirs).await;
    theirs.ensure_current(&b, &c).await.unwrap();
}
