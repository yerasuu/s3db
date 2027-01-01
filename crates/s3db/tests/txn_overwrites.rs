//! What becomes of a value that a plain write stored, and was told that it had, while a `run_update`
//! was writing the same key.

use s3db::LocalBackend;

#[path = "storage_faults/faulty.rs"]
#[allow(dead_code)]
mod faulty;

use faulty::{Fault, Faulty, Op};
use s3db::key_rotation::{forget_key, get_or_create_keyring, reencrypt, rotate};
use s3db::{
    Backend, Cas, Cipher, Segment, UpdateOp, UpdateState, get_json, index_hash, list_all_keys, put_json,
    recover_stale_updates, run_update,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

const A: &str = "data/a.json";
const B: &str = "data/b.json";
const COPIES: &str = ".conf/txn-update-replaced/";
const LOCKS: &str = ".conf/txn-update/.locks/";

/// As the application that wants its value back would declare it.
#[derive(Default, Deserialize)]
struct Copy<T> {
    key: String,
    txn_id: String,
    replaced_at_ms: u64,
    value: T,
    #[serde(default)]
    raw: Option<Vec<u8>>,
    #[serde(default)]
    sealed: Option<Vec<u8>>,
}

struct Bucket {
    _dir: tempfile::TempDir,
    backend: Arc<Faulty>,
    cipher: Arc<Cipher>,
}

impl Bucket {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        Bucket {
            _dir: dir,
            backend,
            cipher,
        }
    }

    async fn put<T: Serialize>(&self, key: &str, value: &T) -> String {
        put(self.backend.as_ref(), &self.cipher, key, value).await
    }

    /// Has `value` put at `key` by somebody else, right before the request it is for.
    fn put_by_another<T: Serialize + Send + Sync + 'static>(&self, key: &'static str, value: T) -> Fault {
        let (backend, cipher) = (self.backend.sibling(), self.cipher.clone());
        Fault::After(Box::pin(async move {
            put(backend.as_ref(), &cipher, key, &value).await;
        }))
    }

    async fn get(&self, key: &str) -> u32 {
        get_json(self.backend.as_ref(), key, &self.cipher).await.unwrap().0
    }

    async fn copy<T: Default + serde::de::DeserializeOwned>(&self, key: &str) -> Copy<T> {
        get_json(self.backend.as_ref(), key, &self.cipher).await.unwrap().0
    }

    async fn list(&self, prefix: &str) -> Vec<String> {
        list_all_keys(self.backend.as_ref(), prefix).await.unwrap()
    }

    async fn recover(&self) -> anyhow::Result<s3db::UpdateRecoveryReport> {
        tokio::time::sleep(Duration::from_millis(5)).await;
        recover_stale_updates(self.backend.as_ref(), &self.cipher, Duration::ZERO).await
    }
}

async fn put<T: Serialize>(backend: &dyn Backend, cipher: &Cipher, key: &str, value: &T) -> String {
    let (_, etag) = backend.get(key).await.unwrap();
    let stored = put_json(backend, key, value, etag.as_deref(), cipher).await.unwrap();
    assert_eq!(stored, Cas::Ok);
    backend.get(key).await.unwrap().1.unwrap()
}

#[tokio::test]
async fn a_confirmed_write_that_a_transaction_replaces_is_kept() {
    let b = Bucket::new();
    let etag = b.put(A, &1u32).await;
    b.backend.next(Op::Put, A, b.put_by_another(A, 99u32));

    let op = UpdateOp::update(A.into(), &2u32, &etag).unwrap();
    let report = run_update(b.backend.as_ref(), &b.cipher, vec![op]).await.unwrap();

    assert_eq!(report.state, UpdateState::Applied);
    assert_eq!(report.overwrote_unlocked, [A]);
    assert_eq!(b.get(A).await, 2, "the transaction wins");
    assert_eq!(report.kept_copies, b.list(COPIES).await);
    let copy = b.copy::<u32>(&report.kept_copies[0]).await;
    assert_eq!((copy.key.as_str(), copy.value), (A, 99));
    assert!(copy.replaced_at_ms > 0);
    assert_eq!(copy.txn_id.len(), 32);
    assert!(copy.raw.is_none() && copy.sealed.is_none());
    assert_eq!(b.list(".conf/").await, report.kept_copies, "nothing else is left");

    let deleted = s3db::delete_object(b.backend.as_ref(), &report.kept_copies[0]).await;
    deleted.unwrap().ensure_complete().unwrap();
    assert_eq!(b.list("").await, [A]);
}

#[tokio::test]
async fn a_transaction_without_conflicts_keeps_nothing() {
    let b = Bucket::new();
    let etag = b.put(A, &1u32).await;
    let ops = vec![
        UpdateOp::update(A.into(), &2u32, &etag).unwrap(),
        UpdateOp::create(B.into(), &2u32).unwrap(),
    ];

    let report = run_update(b.backend.as_ref(), &b.cipher, ops).await.unwrap();

    assert!(report.overwrote_unlocked.is_empty() && report.kept_copies.is_empty());
    assert_eq!(b.list("").await, [A, B]);
}

#[tokio::test]
async fn nothing_is_overwritten_until_its_copy_is_confirmed() {
    let b = Bucket::new();
    let etag = b.put(A, &1u32).await;
    b.backend.next(Op::Put, A, b.put_by_another(A, 99u32));
    b.backend.next(Op::Put, &format!("{COPIES}*"), Fault::Fail);

    let op = UpdateOp::update(A.into(), &2u32, &etag).unwrap();
    let report = run_update(b.backend.as_ref(), &b.cipher, vec![op]).await.unwrap();
    assert_eq!(report.state, UpdateState::Unfinished);
    assert!(report.overwrote_unlocked.is_empty(), "{report:?}");
    assert_eq!(b.get(A).await, 99);
    assert_eq!(b.list(LOCKS).await.len(), 1);

    b.backend.next(Op::Put, &format!("{COPIES}*"), Fault::Fail);
    assert!(b.recover().await.is_err());
    assert_eq!(b.get(A).await, 99);
    assert!(b.list(".conf/txn-update-aborted/").await.is_empty());

    let recovered = b.recover().await.unwrap();
    assert_eq!(recovered.recovered, 1);
    assert_eq!(recovered.overwrote_unlocked, [A]);
    assert_eq!(b.get(A).await, 2);
    assert_eq!(b.copy::<u32>(&recovered.kept_copies.kept()[0]).await.value, 99);
}

/// The copy is confirmed and the write fails: each sweep that repeats it finds that copy.
#[tokio::test]
async fn the_same_value_is_copied_once() {
    let b = Bucket::new();
    let etag = b.put(A, &1u32).await;
    b.backend.next(Op::Put, A, Fault::Fail);
    let op = UpdateOp::update(A.into(), &2u32, &etag).unwrap();
    let report = run_update(b.backend.as_ref(), &b.cipher, vec![op]).await.unwrap();
    assert_eq!(report.state, UpdateState::Unfinished);
    b.put(A, &99u32).await;

    b.backend.next(Op::Put, A, Fault::Fail);
    assert!(b.recover().await.is_err());
    assert_eq!(b.list(COPIES).await.len(), 1);

    let recovered = b.recover().await.unwrap();
    assert_eq!(recovered.kept_copies, b.list(COPIES).await);
    assert_eq!(recovered.kept_copies.total(), 1);
}

/// The value read for the copy isn't the one that the write would replace any more.
#[tokio::test]
async fn a_write_that_lands_after_the_copy_is_kept_too() {
    let b = Bucket::new();
    let etag = b.put(A, &1u32).await;
    b.backend.next(Op::Put, A, b.put_by_another(A, 98u32));
    b.backend
        .next(Op::Put, &format!("{COPIES}*"), b.put_by_another(A, 99u32));

    let op = UpdateOp::update(A.into(), &2u32, &etag).unwrap();
    let report = run_update(b.backend.as_ref(), &b.cipher, vec![op]).await.unwrap();

    assert_eq!(report.overwrote_unlocked, [A]);
    assert_eq!(b.get(A).await, 2);
    let mut kept = Vec::new();
    for copy in &report.kept_copies {
        kept.push(b.copy::<u32>(copy).await.value);
    }
    assert_eq!(kept, [98, 99]);
}

/// The overwriting write lands and is answered with a conflict: the value then found there is the
/// transaction's own, but it did replace another.
#[tokio::test]
async fn an_overwrite_answered_with_a_conflict_is_reported() {
    let b = Bucket::new();
    let etag = b.put(A, &1u32).await;
    b.backend.next(Op::Put, A, b.put_by_another(A, 99u32));
    b.backend.next(Op::Put, A, Fault::LandThenConflict);

    let op = UpdateOp::update(A.into(), &2u32, &etag).unwrap();
    let report = run_update(b.backend.as_ref(), &b.cipher, vec![op]).await.unwrap();

    assert!(!b.backend.has_faults());
    assert_eq!(report.state, UpdateState::Applied);
    assert_eq!(report.overwrote_unlocked, [A]);
    assert_eq!(b.copy::<u32>(&report.kept_copies[0]).await.value, 99);
}

#[tokio::test]
async fn a_key_deleted_meanwhile_is_reported_without_a_copy() {
    let b = Bucket::new();
    let etag = b.put(A, &1u32).await;
    let sibling = b.backend.sibling();
    let delete = async move { sibling.delete(A).await.unwrap().ensure_complete().unwrap() };
    b.backend.next(Op::Put, A, Fault::After(Box::pin(delete)));

    let op = UpdateOp::update(A.into(), &2u32, &etag).unwrap();
    let report = run_update(b.backend.as_ref(), &b.cipher, vec![op]).await.unwrap();

    assert_eq!(report.overwrote_unlocked, [A]);
    assert!(report.kept_copies.is_empty());
    assert!(b.list(COPIES).await.is_empty());
}

/// Dies writing the second key. What a plain write then stores at the first one is newer than the
/// transaction, whose write there was confirmed.
#[tokio::test]
async fn a_key_already_written_is_unlocked_before_the_rest_are() {
    let b = Bucket::new();
    b.backend.next(Op::Put, B, Fault::Fail);
    let ops = [A, B].map(|key| UpdateOp::create(key.into(), &2u32).unwrap());
    let report = run_update(b.backend.as_ref(), &b.cipher, ops.into()).await.unwrap();
    assert_eq!(report.state, UpdateState::Unfinished);
    assert_eq!(b.list(LOCKS).await.len(), 1);
    b.put(A, &99u32).await;

    let recovered = b.recover().await.unwrap();

    assert_eq!(recovered.recovered, 1);
    assert!(recovered.overwrote_unlocked.is_empty(), "{recovered:?}");
    assert_eq!((b.get(A).await, b.get(B).await), (99, 2));
    assert_eq!(b.list("").await, [A, B]);
}

/// JSON has neither, and the copy of the largest value is over the limit of a value.
#[tokio::test]
async fn a_copy_holds_any_value() {
    #[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
    struct Odd {
        by_number: HashMap<u8, std::net::IpAddr>,
        large: String,
    }
    let odd = Odd {
        by_number: HashMap::from([(1, [10, 0, 0, 1].into())]),
        large: "x".repeat(s3db::MAX_OBJECT_BYTES - 100),
    };
    let b = Bucket::new();
    let etag = b.put(A, &1u32).await;
    b.backend.next(Op::Put, A, b.put_by_another(A, odd.clone()));

    let op = UpdateOp::update(A.into(), &2u32, &etag).unwrap();
    let report = run_update(b.backend.as_ref(), &b.cipher, vec![op]).await.unwrap();

    let copy = b.copy::<Odd>(&report.kept_copies[0]).await;
    assert_eq!(copy.key, A);
    assert!(copy.value == odd);
}

/// Neither holds up the transaction, nor is lost.
#[tokio::test]
async fn an_object_that_is_no_value_is_kept_as_it_was() {
    let b = Bucket::new();
    // Two values in a row: put in the copy as they are, the second would break it.
    let not_one_value = [1u8, 2];
    let sealed = b
        .cipher
        .seal(A, &not_one_value, s3db::CompressionStrategy::None)
        .unwrap();
    for (stored, opens) in [(b"garbage".to_vec(), false), (sealed, true)] {
        let etag = b.put(A, &1u32).await;
        let (sibling, body) = (b.backend.sibling(), stored.clone());
        let replace = async move {
            let (_, etag) = sibling.get(A).await.unwrap();
            assert_eq!(sibling.put_cas(A, body, etag.as_deref()).await.unwrap(), Cas::Ok);
        };
        b.backend.next(Op::Put, A, Fault::After(Box::pin(replace)));

        let op = UpdateOp::update(A.into(), &2u32, &etag).unwrap();
        let report = run_update(b.backend.as_ref(), &b.cipher, vec![op]).await.unwrap();

        assert_eq!(report.state, UpdateState::Applied);
        let copy = b.copy::<Option<u32>>(&report.kept_copies[0]).await;
        assert_eq!(copy.value, None);
        assert_eq!(copy.raw, opens.then(|| not_one_value.to_vec()));
        assert_eq!(copy.sealed, (!opens).then_some(stored));
    }
}

/// The name of the entry is a hash, so its indexed value is nowhere else.
#[tokio::test]
async fn the_copy_of_a_hashed_index_entry_has_its_indexed_value() {
    let b = Bucket::new();
    let backend: &dyn Backend = b.backend.as_ref();
    let hasher = index_hash::IndexHasher::get_or_create(backend, &b.cipher)
        .await
        .unwrap();
    let index = s3db::SecondaryIndex::new("users.index", "email", Segment::Hashed(hasher));
    let op = index.put_op("ana@x", &1u32, None).unwrap();
    let key = op.key.clone();
    let etag = {
        assert!(run_update(backend, &b.cipher, vec![op]).await.unwrap().is_committed());
        backend.get(&key).await.unwrap().1.unwrap()
    };
    let (sibling, cipher, other) = (b.backend.sibling(), b.cipher.clone(), key.clone());
    let replace = async move {
        let (stored, etag) = sibling.get(&other).await.unwrap();
        // The value stored is the last byte.
        let mut plain = cipher.open(&other, &stored).unwrap();
        *plain.last_mut().unwrap() = 99;
        let sealed = cipher.seal(&other, &plain, s3db::CompressionStrategy::None).unwrap();
        assert_eq!(sibling.put_cas(&other, sealed, etag.as_deref()).await.unwrap(), Cas::Ok);
    };
    b.backend.next(Op::Put, &key, Fault::After(Box::pin(replace)));

    let op = index.put_op("ana@x", &2u32, Some(&etag)).unwrap();
    let report = run_update(backend, &b.cipher, vec![op]).await.unwrap();

    let copy = b.copy::<u32>(&report.kept_copies[0]).await;
    assert_eq!((copy.key, copy.value), (key, 99));
    let raw = copy.raw.unwrap();
    let entry = index_hash::HashedEntry::parse(&raw).unwrap();
    assert_eq!(entry.indexed, Some(b"ana@x".as_slice()));
}

#[tokio::test]
async fn a_copy_outlives_a_key_rotation() {
    let b = Bucket::new();
    let backend: &dyn Backend = b.backend.as_ref();
    let mut ring = get_or_create_keyring(backend, "p1", &HashMap::new()).await.unwrap();
    let cipher = ring.cipher().unwrap();
    let etag = put(backend, &cipher, A, &1u32).await;
    let (sibling, theirs) = (b.backend.sibling(), cipher.clone());
    let replace = async move {
        put(sibling.as_ref(), &theirs, A, &99u32).await;
    };
    b.backend.next(Op::Put, A, Fault::After(Box::pin(replace)));
    let op = UpdateOp::update(A.into(), &2u32, &etag).unwrap();
    let report = run_update(backend, &cipher, vec![op]).await.unwrap();

    let old = ring.active_key_id().to_string();
    rotate(backend, &mut ring, "p2").await.unwrap();
    assert!(forget_key(backend, &ring, &old).await.is_err());
    let resealed = reencrypt(backend, &ring, u64::MAX).await.unwrap();
    assert!(resealed.is_complete(), "{resealed:?}");
    forget_key(backend, &ring, &old).await.unwrap();

    let (copy, _) = get_json::<Copy<u32>>(backend, &report.kept_copies[0], ring.active_only())
        .await
        .unwrap();
    assert_eq!((copy.key.as_str(), copy.value), (A, 99));
}

#[tokio::test]
async fn compat_check_reports_the_copies() {
    use s3db::compat::{CheckOptions, Issue, Severity, check};
    let b = Bucket::new();
    let etag = b.put(A, &1u32).await;
    b.backend.next(Op::Put, A, b.put_by_another(A, 99u32));
    let op = UpdateOp::update(A.into(), &2u32, &etag).unwrap();
    let report = run_update(b.backend.as_ref(), &b.cipher, vec![op]).await.unwrap();

    let checked = check(b.backend.as_ref(), Some(&b.cipher), &CheckOptions::default())
        .await
        .unwrap();

    let finding = checked
        .findings
        .iter()
        .find(|found| found.issue == Issue::ReplacedValues);
    let finding = finding.unwrap();
    assert_eq!((finding.severity, finding.count), (Severity::Action, 1));
    assert_eq!(finding.examples, report.kept_copies);
}
