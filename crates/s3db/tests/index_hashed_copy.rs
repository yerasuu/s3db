//! An index that already has entries becomes a hashed one in two steps, each of
//! which can be interrupted and run again.

mod hashed_entries;

use anyhow::{Result, bail};
use hashed_entries::drop_values;
use s3db::{
    Backend, Capped, Cas, Cipher, CipherAlgorithm, Collection, DeleteOutcome, ErrorKind, IndexHasher, IndexKey,
    LocalBackend, LocalEngine, LocalParams, MultiIndex, SecondaryIndex, Segment, ShardedIndex, list_all_keys,
};
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};

/// A local bucket whose reads and conditional writes can run out, and that can
/// fail to delete some of its keys.
#[derive(Debug)]
struct Bucket {
    inner: LocalBackend,
    writes_left: AtomicU32,
    reads_left: AtomicU32,
    undeletable: Mutex<Vec<String>>,
    late_write: Mutex<Option<LateWrite>>,
}

/// What another process writes right before the first delete of a key.
#[derive(Debug)]
struct LateWrite {
    before_deleting: String,
    key: String,
    body: Vec<u8>,
}

impl Bucket {
    fn can_delete(&self, key: &str) -> bool {
        !self.undeletable.lock().unwrap().iter().any(|kept| kept == key)
    }

    async fn write_late(&self, deleting: &str) -> Result<()> {
        let due = self
            .late_write
            .lock()
            .unwrap()
            .take_if(|write| write.before_deleting == deleting);
        if let Some(LateWrite { key, body, .. }) = due {
            let (_, etag) = self.inner.get(&key).await?;
            assert_eq!(self.inner.put_cas(&key, body, etag.as_deref()).await?, Cas::Ok);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Backend for Bucket {
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        let left = self.reads_left.load(Ordering::SeqCst);
        if left == 0 {
            bail!("no more reads");
        }
        self.reads_left.store(left - 1, Ordering::SeqCst);
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let left = self.writes_left.load(Ordering::SeqCst);
        if left == 0 {
            bail!("no more writes");
        }
        self.writes_left.store(left - 1, Ordering::SeqCst);
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.delete_many(&[key.to_string()]).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        for key in keys {
            self.write_late(key).await?;
        }
        let deletable: Vec<String> = keys.iter().filter(|key| self.can_delete(key)).cloned().collect();
        let confirmed = self.inner.delete_many(&deletable).await?.confirmed;
        Ok(DeleteOutcome::new(keys.len(), confirmed))
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        if !self.can_delete(key) {
            bail!("the store didn't answer");
        }
        self.write_late(key).await?;
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.inner.put_stream(key, source).await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// The same on a store that can't delete on a condition, as R2: it has the
/// provided `delete_cas`, which refuses.
#[derive(Debug)]
struct Unconditional(Bucket);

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

fn bucket(root: &Path) -> Bucket {
    Bucket {
        inner: LocalBackend::new(&LocalParams::new(
            root.to_string_lossy().into_owned(),
            LocalEngine::Redb,
        )),
        writes_left: AtomicU32::new(u32::MAX),
        reads_left: AtomicU32::new(u32::MAX),
        undeletable: Mutex::default(),
        late_write: Mutex::default(),
    }
}

fn cipher() -> Cipher {
    Cipher::from_key(&[2; 32], CipherAlgorithm::default())
}

async fn hasher(backend: &dyn Backend) -> IndexHasher {
    IndexHasher::get_or_create(backend, &cipher()).await.unwrap()
}

fn emails(segment: Segment) -> SecondaryIndex {
    SecondaryIndex::new("users.index", "email", segment)
}

fn roles(segment: Segment) -> MultiIndex {
    MultiIndex::new("users.index", "role", segment)
}

fn nicks(segment: Segment) -> ShardedIndex {
    ShardedIndex::new("users.index", "nick", segment)
}

fn address(n: usize) -> String {
    format!("user{n}@example.org")
}

#[tokio::test]
async fn a_unique_index_is_copied_then_cleared_whatever_its_entries_hold() {
    for plain in [Segment::Raw, Segment::Base64] {
        let dir = tempfile::tempdir().unwrap();
        let b = bucket(dir.path());
        let c = cipher();
        let old = emails(plain.clone());
        for n in 0..5 {
            assert!(old.claim_once(&b, &c, &address(n), &format!("u{n}")).await.unwrap());
        }
        assert!(
            old.claim_inline(&b, &c, "inline", &"u9".to_string(), &9u32)
                .await
                .unwrap()
        );
        let new = emails(Segment::Hashed(hasher(&b).await));

        let report = new
            .copy_to_hashed(&b, &c, plain.clone(), address(0).as_str())
            .await
            .unwrap();
        assert!(report.is_complete(), "{report:?}");
        assert_eq!((report.checked, report.copied), (6, 6));

        // Both layouts answer until the old one is cleared.
        for n in 0..5 {
            let expected = Some(format!("u{n}"));
            assert_eq!(old.resolve::<String>(&b, &c, &address(n)).await.unwrap().0, expected);
            assert_eq!(new.resolve::<String>(&b, &c, &address(n)).await.unwrap().0, expected);
        }
        assert_eq!(
            new.resolve_inline::<String, u32>(&b, &c, "inline").await.unwrap(),
            Some(9)
        );
        assert!(!new.claim_once(&b, &c, &address(0), &"thief".to_string()).await.unwrap());

        let again = new
            .copy_to_hashed(&b, &c, plain.clone(), address(0).as_str())
            .await
            .unwrap();
        assert!(again.is_complete(), "{again:?}");
        assert_eq!((again.checked, again.copied), (6, 0));

        let cleared = new
            .clear_unhashed(&b, &c, plain.clone(), address(0).as_str())
            .await
            .unwrap();
        assert!(cleared.is_complete(), "{cleared:?}");
        assert_eq!((cleared.checked, cleared.deleted), (6, 6));
        let keys = list_all_keys(&b, "users.index/").await.unwrap();
        assert_eq!(keys.len(), 6, "{keys:?}");
        for key in &keys {
            assert!(key.starts_with("users.index/email/.h1/"), "{key}");
        }
        assert_eq!(old.resolve::<String>(&b, &c, &address(0)).await.unwrap().0, None);
        assert_eq!(
            new.resolve::<String>(&b, &c, &address(4)).await.unwrap().0.as_deref(),
            Some("u4")
        );
        let again = new.clear_unhashed(&b, &c, plain, address(0).as_str()).await.unwrap();
        assert!(again.is_complete() && again.checked == 0, "{again:?}");
    }
}

#[tokio::test]
async fn typed_keys_are_copied_from_their_base64_names() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let old = SecondaryIndex::new("users.index", "uid", Segment::Raw);
    for uid in [7u64, u64::MAX] {
        assert!(old.claim_once_typed(&b, &c, &uid, &uid.to_string()).await.unwrap());
    }
    let new = SecondaryIndex::new("users.index", "uid", Segment::Hashed(hasher(&b).await));

    let report = new.copy_to_hashed(&b, &c, Segment::Base64, &7u64).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.copied, 2);
    assert_eq!(
        new.resolve_typed::<String>(&b, &c, &u64::MAX).await.unwrap().0,
        Some(u64::MAX.to_string())
    );
}

/// A known value copied from a listing is a name already, so it is found as a raw
/// one. This would report a complete copy that finds none of the values.
#[tokio::test]
async fn base64_names_are_not_copied_as_if_they_were_the_values() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let h = hasher(&b).await;
    let hashed = |kind| SecondaryIndex::new("users.index", kind, Segment::Hashed(h.clone()));

    let old = emails(Segment::Base64);
    for n in 0..20 {
        assert!(old.claim_once(&b, &c, &address(n), &n).await.unwrap());
    }
    // Written without the key, so it proves nothing about the others.
    let stray = "users.index/email/not base64!.json";
    assert_eq!(b.put_cas(stray, b"x".to_vec(), None).await.unwrap(), Cas::Ok);
    // Typed keys are base64 also under `Raw`.
    let ids = SecondaryIndex::new("users.index", "uid", Segment::Raw);
    let fingerprints = SecondaryIndex::new("users.index", "key", Segment::Raw);
    for n in 0..20u8 {
        let id = u64::MAX / (u64::from(n) + 1);
        assert!(ids.claim_once_typed(&b, &c, &id, &n).await.unwrap());
        assert!(
            fingerprints
                .claim_once_typed(&b, &c, &[200 + n; 32][..], &n)
                .await
                .unwrap()
        );
    }
    let members = roles(Segment::Base64);
    members.add_member(&b, &c, "admin", "ana").await.unwrap();

    let before = list_all_keys(&b, "").await.unwrap();
    let new_roles = roles(Segment::Hashed(h.clone()));
    let listed = |key: String| key.split('/').nth(2).unwrap().trim_end_matches(".json").to_string();
    let email = listed(old.key(&address(0)).unwrap());
    let id = listed(ids.key_typed(&u64::MAX));
    let fingerprint = listed(fingerprints.key_typed(&[200; 32][..]));
    let role = listed(members.entry_key("admin", "ana").unwrap());
    for refused in [
        hashed("email").copy_to_hashed(&b, &c, Segment::Raw, &email).await,
        hashed("uid").copy_to_hashed(&b, &c, Segment::Raw, &id).await,
        hashed("key").copy_to_hashed(&b, &c, Segment::Raw, &fingerprint).await,
        new_roles.copy_to_hashed(&b, &c, Segment::Raw, &role).await,
    ] {
        let error = refused.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
        assert!(format!("{error:#}").contains("every entry of"), "{error:#}");
    }
    assert_eq!(list_all_keys(&b, "").await.unwrap(), before);

    let report = hashed("uid")
        .copy_to_hashed(&b, &c, Segment::Base64, &u64::MAX)
        .await
        .unwrap();
    assert!(report.is_complete() && report.copied == 20, "{report:?}");
}

/// All of these decode as base64, which says nothing at their length.
#[tokio::test]
async fn identifiers_that_happen_to_decode_are_copied_as_raw() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let h = hasher(&b).await;
    for (kind, value) in [
        ("uuid", "7c9e6679-7425-40de-944b-e07fc1f90ae7"),
        ("hex", "7c9e6679742540de944be07fc1f90ae7"),
        ("role", "user"),
        ("firebase", "Xk29bQmZtRfVpLsW8dNcYh3uJg7a"),
    ] {
        let old = SecondaryIndex::new("users.index", kind, Segment::Raw);
        assert!(old.claim_once(&b, &c, value, &1u32).await.unwrap());
        let new = SecondaryIndex::new("users.index", kind, Segment::Hashed(h.clone()));
        let report = new.copy_to_hashed(&b, &c, Segment::Raw, value).await.unwrap();
        assert!(report.is_complete() && report.copied == 1, "{kind}: {report:?}");
        assert_eq!(new.resolve::<u32>(&b, &c, value).await.unwrap().0, Some(1));
    }
}

/// Tries every wrong description of an index that has only `value`, then the right one.
async fn only_the_right_segment_copies<K: IndexKey + ?Sized>(b: &Bucket, kind: &'static str, value: &K, from: Segment) {
    let c = cipher();
    let hasher = hasher(b).await;
    let new = SecondaryIndex::new("users.index", kind, Segment::Hashed(hasher.clone()));
    let before = list_all_keys(b, "").await.unwrap();
    let (wrong, right) = match from {
        Segment::Raw => (Segment::Base64, "Segment::Raw"),
        _ => (Segment::Raw, "Segment::Base64"),
    };
    let error = new.copy_to_hashed(b, &c, wrong, value).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput);
    assert!(
        format!("{error:#}").contains(&format!("Pass {right}")),
        "{kind}: {error:#}"
    );

    let mistyped = SecondaryIndex::new("users.index", "typo", Segment::Hashed(hasher.clone()));
    let multi = MultiIndex::new("users.index", kind, Segment::Hashed(hasher));
    for refused in [
        mistyped.copy_to_hashed(b, &c, from.clone(), value).await,
        multi.copy_to_hashed(b, &c, from.clone(), value).await,
        new.copy_to_hashed(b, &c, from.clone(), "never claimed").await,
        new.copy_to_hashed(b, &c, from.clone(), "").await,
        new.copy_to_hashed(b, &c, from.clone(), "../email/ana").await,
    ] {
        let error = format!("{:#}", refused.unwrap_err());
        assert!(error.contains("has no entry"), "{kind}: {error}");
        assert!(!error.contains("never claimed"), "{kind}: {error}");
    }
    assert_eq!(list_all_keys(b, "").await.unwrap(), before, "{kind}");

    let report = new.copy_to_hashed(b, &c, from, value).await.unwrap();
    assert!(report.is_complete() && report.copied == 1, "{kind}: {report:?}");
    let found = new.resolve_typed::<u32>(b, &c, value).await.unwrap().0;
    assert_eq!(found, Some(1), "{kind}");
}

/// These names decode, so nothing stored tells that they aren't base64.
#[tokio::test]
async fn raw_names_that_decode_are_not_copied_as_base64() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    for (kind, value) in [
        ("uuid", "7c9e6679-7425-40de-944b-e07fc1f90ae7"),
        ("hex", "7c9e6679742540de944be07fc1f90ae7"),
        ("role", "user"),
    ] {
        let old = SecondaryIndex::new("users.index", kind, Segment::Raw);
        assert!(old.claim_once(&b, &cipher(), value, &1u32).await.unwrap());
        only_the_right_segment_copies(&b, kind, value, Segment::Raw).await;
    }
}

/// Of these lengths, the names of typed keys look like any others.
#[tokio::test]
async fn typed_keys_of_any_length_are_not_copied_as_raw() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    for (kind, len) in [("three", 3), ("four", 4), ("seven", 7), ("nine", 9), ("long", 33)] {
        let value = vec![200u8; len];
        let old = SecondaryIndex::new("users.index", kind, Segment::Raw);
        assert!(old.claim_once_typed(&b, &cipher(), &value[..], &1u32).await.unwrap());
        only_the_right_segment_copies(&b, kind, &value[..], Segment::Base64).await;
    }
}

/// Anybody who can write to the bucket can give an object any name.
#[tokio::test]
async fn an_entry_written_without_the_key_does_not_vouch_for_the_copy() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let h = hasher(&b).await;
    let ids = SecondaryIndex::new("users.index", "email", Segment::Raw);
    assert!(ids.claim_once_typed(&b, &c, &[200u8; 6][..], &1u32).await.unwrap());
    let forged_member = roles(Segment::Raw).entry_key("admin", "eve").unwrap();
    for forged in [ids.key("ana").unwrap(), forged_member] {
        assert_eq!(b.put_cas(&forged, b"x".to_vec(), None).await.unwrap(), Cas::Ok);
    }
    let (new, new_roles) = (emails(Segment::Hashed(h.clone())), roles(Segment::Hashed(h)));
    let error = new.copy_to_hashed(&b, &c, Segment::Raw, "ana").await.err().unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
    let error = new_roles
        .copy_to_hashed(&b, &c, Segment::Raw, "admin")
        .await
        .err()
        .unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);

    // One that does open is found behind it.
    roles(Segment::Raw).add_member(&b, &c, "admin", "joe").await.unwrap();
    let error = new_roles
        .copy_to_hashed(&b, &c, Segment::Base64, "admin")
        .await
        .unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
    assert!(format!("{error:#}").contains("Pass Segment::Raw"), "{error:#}");
    let report = new_roles.copy_to_hashed(&b, &c, Segment::Raw, "admin").await.unwrap();
    assert_eq!((report.copied, report.skipped.total()), (1, 1), "{report:?}");
}

#[tokio::test]
async fn an_interrupted_copy_is_finished_by_the_next_run() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let old = emails(Segment::Base64);
    for n in 0..8 {
        assert!(old.claim_once(&b, &c, &address(n), &n).await.unwrap());
    }
    let new = emails(Segment::Hashed(hasher(&b).await));

    b.writes_left.store(3, Ordering::SeqCst);
    assert!(new.copy_to_hashed(&b, &c, Segment::Base64, &address(0)).await.is_err());
    b.writes_left.store(u32::MAX, Ordering::SeqCst);
    for n in 0..8 {
        assert_eq!(old.resolve::<usize>(&b, &c, &address(n)).await.unwrap().0, Some(n));
    }

    let report = new.copy_to_hashed(&b, &c, Segment::Base64, &address(0)).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!((report.checked, report.copied), (8, 5));
    for n in 0..8 {
        assert_eq!(new.resolve::<usize>(&b, &c, &address(n)).await.unwrap().0, Some(n));
    }
}

#[tokio::test]
async fn what_the_copy_cannot_vouch_for_is_reported_and_not_copied() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let old = emails(Segment::Base64);
    assert!(old.claim_once(&b, &c, "ana@example.org", &1u32).await.unwrap());
    assert!(old.claim_once(&b, &c, "eve@example.org", &2u32).await.unwrap());
    let new = emails(Segment::Hashed(hasher(&b).await));
    // Claimed in the hashed index by somebody else before the copy.
    assert!(new.claim_once(&b, &c, "eve@example.org", &666u32).await.unwrap());
    // Written without the key: a pointer for a value nobody claimed.
    let forged = old.key("root@example.org").unwrap();
    let (stolen, _) = b.get(&old.key("ana@example.org").unwrap()).await.unwrap();
    assert_eq!(b.put_cas(&forged, stolen, None).await.unwrap(), Cas::Ok);
    // Not names this index gives.
    let stray = "users.index/email/not base64!.json".to_string();
    let nested = "users.index/email/0/nested.json".to_string();
    for key in [&stray, &nested] {
        assert_eq!(b.put_cas(key, b"x".to_vec(), None).await.unwrap(), Cas::Ok);
    }

    let report = new
        .copy_to_hashed(&b, &c, Segment::Base64, "ana@example.org")
        .await
        .unwrap();
    assert!(!report.is_complete());
    assert_eq!((report.checked, report.copied), (5, 1));
    assert_eq!(report.conflicts, [old.key("eve@example.org").unwrap()]);
    let mut skipped = report.skipped.kept().to_vec();
    skipped.sort();
    let mut expected = vec![forged, stray, nested];
    expected.sort();
    assert_eq!(skipped, expected);
    assert_eq!(
        new.resolve::<u32>(&b, &c, "eve@example.org").await.unwrap().0,
        Some(666)
    );
    assert_eq!(new.resolve::<u32>(&b, &c, "root@example.org").await.unwrap().0, None);
    assert_eq!(new.resolve::<u32>(&b, &c, "ana@example.org").await.unwrap().0, Some(1));
}

#[tokio::test]
async fn a_multi_index_is_copied_with_its_members_and_payloads() {
    for plain in [Segment::Raw, Segment::Base64] {
        let dir = tempfile::tempdir().unwrap();
        let b = bucket(dir.path());
        let c = cipher();
        let old = roles(plain.clone());
        old.add_member(&b, &c, "admin", "ana").await.unwrap();
        old.add(&b, &c, "admin", "team/eve", &5u32).await.unwrap();
        old.add_member(&b, &c, "guest", "joe").await.unwrap();
        let new = roles(Segment::Hashed(hasher(&b).await));

        let report = new.copy_to_hashed(&b, &c, plain.clone(), "admin").await.unwrap();
        assert!(report.is_complete(), "{report:?}");
        assert_eq!((report.checked, report.copied), (3, 3));
        assert_eq!(new.members(&b, &c, "admin").await.unwrap(), ["ana", "team/eve"]);
        assert_eq!(new.payload::<u32>(&b, &c, "admin", "team/eve").await.unwrap(), Some(5));
        assert_eq!(old.members(&b, &c, "guest").await.unwrap(), ["joe"]);

        let cleared = new.clear_unhashed(&b, &c, plain, "admin").await.unwrap();
        assert!(cleared.is_complete() && cleared.deleted == 3, "{cleared:?}");
        assert!(old.members_unverified(&b, "admin").await.unwrap().is_empty());
        assert_eq!(new.members(&b, &c, "guest").await.unwrap(), ["joe"]);
        for key in list_all_keys(&b, "users.index/").await.unwrap() {
            assert!(key.starts_with("users.index/role/.h1/"), "{key}");
        }
    }
}

#[tokio::test]
async fn copying_and_clearing_refuse_an_index_they_would_damage() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let h = hasher(&b).await;
    let plain = emails(Segment::Raw);
    assert!(plain.claim_once(&b, &c, "ana", &1u32).await.unwrap());
    let new = emails(Segment::Hashed(h.clone()));
    assert!(new.claim_once(&b, &c, "ana", &1u32).await.unwrap());

    assert!(plain.copy_to_hashed(&b, &c, Segment::Raw, "ana").await.is_err());
    assert!(
        new.copy_to_hashed(&b, &c, Segment::Hashed(h.clone()), "ana")
            .await
            .is_err(),
        "a hash doesn't say its value"
    );
    for refused in [
        plain.clear_unhashed(&b, &c, Segment::Raw, "ana").await,
        roles(Segment::Base64)
            .clear_unhashed(&b, &c, Segment::Base64, "ana")
            .await,
        ShardedIndex::new("users.index", "email", Segment::Raw)
            .clear_unhashed(&b, &c, Segment::Raw, "ana")
            .await,
        new.clear_unhashed(&b, &c, Segment::Hashed(h.clone()), "ana").await,
    ] {
        assert_eq!(ErrorKind::of(&refused.unwrap_err()), ErrorKind::InvalidInput);
    }

    // While a rehash is under way, and with the secret it replaced.
    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    assert!(new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.is_err());
    assert!(
        emails(Segment::Hashed(next.clone()))
            .clear_unhashed(&b, &c, Segment::Raw, "ana")
            .await
            .is_err()
    );
    assert!(
        emails(Segment::Hashed(next.clone()))
            .claim_once(&b, &c, "ana", &1u32)
            .await
            .unwrap()
    );
    IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
    assert!(
        new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.is_err(),
        "its entries are the old ones now"
    );
    assert_eq!(list_all_keys(&b, "users.index/").await.unwrap().len(), 3);

    // With the current one: the plain entry and the old generation go.
    let current = emails(Segment::Hashed(IndexHasher::open(&b, &c).await.unwrap()));
    let cleared = current.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
    assert!(cleared.is_complete() && cleared.deleted == 2, "{cleared:?}");
    let keys = list_all_keys(&b, "users.index/").await.unwrap();
    assert_eq!(keys.len(), 1, "{keys:?}");
    assert!(keys[0].starts_with("users.index/email/.h1-2/"), "{keys:?}");
    assert_eq!(current.resolve::<u32>(&b, &c, "ana").await.unwrap().0, Some(1));
}

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
struct User {
    email: String,
}

/// A sharded index has no copy: it is made again from the entries, and then the
/// plain layout goes, shards and epoch included.
#[tokio::test]
async fn a_sharded_index_is_made_again_hashed_and_its_plain_layout_cleared() {
    const USERS: Collection = Collection::new("users");
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let old = ShardedIndex::new("users.index", "email", Segment::Base64);
    for n in 0..12 {
        let user = User { email: address(n) };
        assert_eq!(USERS.put(&b, &c, &format!("u{n}"), &user, None).await.unwrap(), Cas::Ok);
        assert!(old.claim_once(&b, &c, &address(n), &format!("u{n}")).await.unwrap());
    }
    old.begin_rebalance(&b, &c).await.unwrap();
    old.complete_rebalance(&b, &c).await.unwrap();

    let new = ShardedIndex::new("users.index", "email", Segment::Hashed(hasher(&b).await));
    let pointers = |name: &str, user: &User| Some((user.email.clone(), name.to_string()));
    let report = new.reindex(&b, &c, &USERS, pointers).await.unwrap();
    assert_eq!((report.entities, report.indexed), (12, 12), "{report:?}");
    let cleared = new.clear_unhashed(&b, &c, Segment::Base64, &address(3)).await.unwrap();
    // The epoch record too.
    assert!(cleared.is_complete() && cleared.deleted == 13, "{cleared:?}");

    let keys = list_all_keys(&b, "users.index/").await.unwrap();
    for key in &keys {
        assert!(key.starts_with("users.index/email/.h1/"), "{key}");
    }
    let entries = keys.iter().filter(|key| !key.ends_with("/.shard-epoch.json")).count();
    assert_eq!(entries, 12, "{keys:?}");
    for n in 0..12 {
        let found = new.resolve::<String>(&b, &c, &address(n)).await.unwrap().0;
        assert_eq!(found, Some(format!("u{n}")));
    }
}

/// Nothing had been copied, so the old entries were the only ones.
#[tokio::test]
async fn an_index_that_was_never_copied_is_not_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let hashed = Segment::Hashed(hasher(&b).await);
    assert!(emails(Segment::Raw).claim_once(&b, &c, "ana", &1u32).await.unwrap());
    roles(Segment::Raw).add_member(&b, &c, "admin", "ana").await.unwrap();
    assert!(nicks(Segment::Raw).claim_once(&b, &c, "ana", &1u32).await.unwrap());
    let before = list_all_keys(&b, "").await.unwrap();

    for from in [Segment::Raw, Segment::Base64] {
        for refused in [
            emails(hashed.clone()).clear_unhashed(&b, &c, from.clone(), "ana").await,
            emails(hashed.clone()).clear_unhashed(&b, &c, from.clone(), "").await,
            roles(hashed.clone())
                .clear_unhashed(&b, &c, from.clone(), "admin")
                .await,
            nicks(hashed.clone()).clear_unhashed(&b, &c, from.clone(), "ana").await,
        ] {
            let error = refused.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput);
            assert!(!format!("{error:#}").contains("ana"), "{error:#}");
        }
    }
    assert_eq!(list_all_keys(&b, "").await.unwrap(), before);
}

/// Each encoded name was hashed as if it were the value, so the copy is complete
/// and no lookup finds it.
#[tokio::test]
async fn an_index_copied_with_the_wrong_segment_is_not_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let old = emails(Segment::Base64);
    let new = emails(Segment::Hashed(hasher(&b).await));
    for n in 0..3u32 {
        let value = address(n as usize);
        assert!(old.claim_once(&b, &c, &value, &n).await.unwrap());
        let key = old.key(&value).unwrap();
        let name = key.rsplit('/').next().unwrap().trim_end_matches(".json");
        assert!(new.claim_once(&b, &c, name, &n).await.unwrap());
    }
    let known = address(0);
    let error = new.clear_unhashed(&b, &c, Segment::Raw, &known).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput);

    // Its lookup missed, so somebody could claim it again.
    assert!(new.claim_once(&b, &c, &known, &9u32).await.unwrap());
    let error = new.clear_unhashed(&b, &c, Segment::Raw, &known).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput);
    assert!(format!("{error:#}").contains("Pass Segment::Base64"), "{error:#}");

    let kept = new.clear_unhashed(&b, &c, Segment::Base64, &known).await.unwrap();
    assert_eq!((kept.deleted, kept.missing.total(), kept.conflicts.total()), (0, 2, 1));
    for n in 0..3u32 {
        let found = old.resolve::<u32>(&b, &c, &address(n as usize)).await.unwrap().0;
        assert_eq!(found, Some(n));
    }
}

#[tokio::test]
async fn only_the_entries_with_a_hashed_twin_are_cleared() {
    for plain in [Segment::Raw, Segment::Base64] {
        let dir = tempfile::tempdir().unwrap();
        let b = bucket(dir.path());
        let c = cipher();
        let old = emails(plain.clone());
        let new = emails(Segment::Hashed(hasher(&b).await));
        for value in ["ana", "joe", "eve", "bob"] {
            assert!(old.claim_once(&b, &c, value, &1u32).await.unwrap());
        }
        assert!(
            new.copy_to_hashed(&b, &c, plain.clone(), "ana")
                .await
                .unwrap()
                .is_complete()
        );
        new.release(&b, "joe").await.unwrap();
        new.release(&b, "eve").await.unwrap();
        assert!(new.claim_once(&b, &c, "eve", &2u32).await.unwrap());
        // Written without the key, one of them under the name of an entry.
        let forged = old.key("mallory").unwrap();
        let stray = "users.index/email/0/nested.json".to_string();
        let hidden = "users.index/email/.other/x.json".to_string();
        for key in [&forged, &stray, &hidden] {
            assert_eq!(b.put_cas(key, b"x".to_vec(), None).await.unwrap(), Cas::Ok);
        }

        let report = new.clear_unhashed(&b, &c, plain.clone(), "ana").await.unwrap();
        assert!(!report.is_complete());
        assert_eq!((report.checked, report.deleted, report.unconfirmed), (7, 2, 0));
        assert_eq!(report.missing, [old.key("joe").unwrap()]);
        assert_eq!(report.conflicts, [old.key("eve").unwrap()]);
        let mut skipped = report.skipped.kept().to_vec();
        skipped.sort();
        let mut expected = vec![forged, stray, hidden];
        expected.sort();
        assert_eq!(skipped, expected);
        assert_eq!(old.resolve::<u32>(&b, &c, "joe").await.unwrap().0, Some(1));
        assert_eq!(old.resolve::<u32>(&b, &c, "eve").await.unwrap().0, Some(1));

        // Running it again insists on nothing.
        let again = new.clear_unhashed(&b, &c, plain.clone(), "ana").await.unwrap();
        assert_eq!((again.checked, again.deleted), (5, 0));
        assert_eq!((&again.missing, &again.conflicts), (&report.missing, &report.conflicts));

        let lists = [report.missing, report.conflicts, report.skipped]
            .map(Capped::into_kept)
            .concat();
        assert_eq!(b.delete_many(&lists).await.unwrap().confirmed, lists.len());
        let last = new.clear_unhashed(&b, &c, plain, "ana").await.unwrap();
        assert!(last.is_complete() && last.checked == 0, "{last:?}");
    }
}

#[tokio::test]
async fn memberships_without_their_hashed_twin_are_kept() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let old = roles(Segment::Raw);
    let new = roles(Segment::Hashed(hasher(&b).await));
    for (role, member) in [("admin", "ana"), ("admin", "team/eve"), ("guest", "joe")] {
        old.add_member(&b, &c, role, member).await.unwrap();
    }
    new.add_member(&b, &c, "admin", "ana").await.unwrap();

    let report = new.clear_unhashed(&b, &c, Segment::Raw, "admin").await.unwrap();
    assert_eq!(report.deleted, 1);
    let kept = [("admin", "team/eve"), ("guest", "joe")].map(|(role, member)| old.entry_key(role, member).unwrap());
    assert_eq!(report.missing, kept);
    assert_eq!(old.members(&b, &c, "guest").await.unwrap(), ["joe"]);
}

/// Entries of the old secret without their value are told to be missing by what
/// they hold.
#[tokio::test]
async fn a_rehash_that_left_entries_behind_is_not_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let first = Segment::Hashed(hasher(&b).await);
    let (old, old_roles, old_nicks) = (emails(first.clone()), roles(first.clone()), nicks(first));
    // Two of them hold the same.
    for (value, id) in [("ana", 1u32), ("ana2", 1), ("joe", 2), ("eve", 3)] {
        assert!(old.claim_once(&b, &c, value, &id).await.unwrap());
        assert!(old_nicks.claim_once(&b, &c, value, &id).await.unwrap());
        old_roles.add_member(&b, &c, value, "ana").await.unwrap();
    }
    old_nicks.begin_rebalance(&b, &c).await.unwrap();
    old_nicks.complete_rebalance(&b, &c).await.unwrap();
    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    assert_eq!(drop_values(&b, &c, "users.index/").await, 12);
    let second = Segment::Hashed(IndexHasher::complete_rehash(&b, &c, &next).await.unwrap());
    let (new, new_roles, new_nicks) = (emails(second.clone()), roles(second.clone()), nicks(second));
    let before = list_all_keys(&b, "").await.unwrap();
    for refused in [
        new.clear_unhashed(&b, &c, Segment::Raw, "ana").await,
        new_roles.clear_unhashed(&b, &c, Segment::Raw, "ana").await,
        new_nicks.clear_unhashed(&b, &c, Segment::Raw, "ana").await,
    ] {
        assert_eq!(ErrorKind::of(&refused.unwrap_err()), ErrorKind::InvalidInput);
    }
    assert_eq!(list_all_keys(&b, "").await.unwrap(), before);

    for (value, id) in [("ana", 1u32), ("joe", 2)] {
        assert!(new.claim_once(&b, &c, value, &id).await.unwrap());
        assert!(new_nicks.claim_once(&b, &c, value, &id).await.unwrap());
        new_roles.add_member(&b, &c, value, "ana").await.unwrap();
    }
    // Which of the two that hold the same is missing can't be told, now or in
    // the next run.
    for deleted in [1, 0] {
        let report = new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
        assert_eq!((report.deleted, report.missing.total()), (deleted, 3), "{report:?}");
        let report = new_nicks.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
        assert_eq!((report.deleted, report.missing.total()), (deleted, 3), "{report:?}");
        assert_eq!(report.skipped, ["users.index/nick/.h1/.shard-epoch.json"]);
        let report = new_roles.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
        assert_eq!((report.deleted, report.missing.total()), (0, 4), "{report:?}");
    }
    for value in ["ana", "ana2", "eve"] {
        assert!(old.resolve::<u32>(&b, &c, value).await.unwrap().0.is_some());
        assert!(old_nicks.resolve::<u32>(&b, &c, value).await.unwrap().0.is_some());
    }

    for (value, id) in [("ana2", 1u32), ("eve", 3)] {
        assert!(new.claim_once(&b, &c, value, &id).await.unwrap());
        assert!(new_nicks.claim_once(&b, &c, value, &id).await.unwrap());
        new_roles.add_member(&b, &c, value, "ana").await.unwrap();
    }
    for report in [
        new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap(),
        new_roles.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap(),
        new_nicks.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap(),
    ] {
        assert!(report.is_complete(), "{report:?}");
    }
    for key in list_all_keys(&b, "users.index/").await.unwrap() {
        assert!(key.contains("/.h1-2/"), "{key}");
    }
}

/// What it held isn't known, so it may be the one that the new index has.
#[tokio::test]
async fn a_damaged_entry_of_an_earlier_secret_may_hold_the_same_as_the_others() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let old = emails(Segment::Hashed(hasher(&b).await));
    for value in ["ana", "joe"] {
        assert!(old.claim_once(&b, &c, value, &1u32).await.unwrap());
    }
    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    assert_eq!(drop_values(&b, &c, "users.index/").await, 2);
    let new = emails(Segment::Hashed(
        IndexHasher::complete_rehash(&b, &c, &next).await.unwrap(),
    ));
    assert!(new.claim_once(&b, &c, "ana", &1u32).await.unwrap());
    let damaged = old.key("ana").unwrap();
    let (_, etag) = b.get(&damaged).await.unwrap();
    let put = b.put_cas(&damaged, b"damaged".to_vec(), etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);

    let report = new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
    assert_eq!(
        old.resolve::<u32>(&b, &c, "joe").await.unwrap().0,
        Some(1),
        "{report:?}"
    );
    assert_eq!(report.missing, [old.key("joe").unwrap()]);
    assert_eq!(report.skipped, [damaged]);

    // With one more that holds the same, none can be missing.
    assert!(new.claim_once(&b, &c, "joe", &1u32).await.unwrap());
    let report = new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
    assert_eq!((report.deleted, report.missing.total()), (1, 0), "{report:?}");
}

/// Without its epoch record, the claims a sharded index has left can't be found.
#[tokio::test]
async fn a_sharded_index_made_again_in_part_keeps_the_rest_and_its_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let old = nicks(Segment::Base64);
    for n in 0..8u32 {
        assert!(old.claim_once(&b, &c, &address(n as usize), &n).await.unwrap());
    }
    old.begin_rebalance(&b, &c).await.unwrap();
    old.complete_rebalance(&b, &c).await.unwrap();
    let new = nicks(Segment::Hashed(hasher(&b).await));
    for n in 0..5u32 {
        assert!(new.claim_once(&b, &c, &address(n as usize), &n).await.unwrap());
    }
    new.begin_rebalance(&b, &c).await.unwrap();
    let error = new
        .clear_unhashed(&b, &c, Segment::Base64, &address(0))
        .await
        .unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict);
    new.complete_rebalance(&b, &c).await.unwrap();

    let wrong = new.clear_unhashed(&b, &c, Segment::Raw, &address(0)).await.unwrap();
    assert_eq!((wrong.deleted, wrong.missing.total()), (0, 8), "{wrong:?}");

    let report = new.clear_unhashed(&b, &c, Segment::Base64, &address(0)).await.unwrap();
    assert_eq!((report.deleted, report.missing.total()), (5, 3), "{report:?}");
    assert_eq!(report.skipped, ["users.index/nick/.shard-epoch.json"]);
    for n in 5..8u32 {
        let found = nicks(Segment::Base64)
            .resolve::<u32>(&b, &c, &address(n as usize))
            .await
            .unwrap()
            .0;
        assert_eq!(found, Some(n));
        assert!(new.claim_once(&b, &c, &address(n as usize), &n).await.unwrap());
    }
    let report = new.clear_unhashed(&b, &c, Segment::Base64, &address(0)).await.unwrap();
    assert!(report.is_complete() && report.deleted == 4, "{report:?}");
}

#[tokio::test]
async fn a_delete_that_was_not_confirmed_is_counted_and_done_by_the_next_run() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let h = hasher(&b).await;
    let (old, old_nicks) = (emails(Segment::Raw), nicks(Segment::Raw));
    let (new, new_nicks) = (emails(Segment::Hashed(h.clone())), nicks(Segment::Hashed(h)));
    for value in ["ana", "joe", "eve"] {
        assert!(old.claim_once(&b, &c, value, &1u32).await.unwrap());
        assert!(new.claim_once(&b, &c, value, &1u32).await.unwrap());
        assert!(old_nicks.claim_once(&b, &c, value, &1u32).await.unwrap());
        assert!(new_nicks.claim_once(&b, &c, value, &1u32).await.unwrap());
    }
    old_nicks.begin_rebalance(&b, &c).await.unwrap();
    old_nicks.complete_rebalance(&b, &c).await.unwrap();
    let nick = list_all_keys(&b, "users.index/nick/")
        .await
        .unwrap()
        .into_iter()
        .find(|key| key.ends_with("/joe.json"))
        .unwrap();
    *b.undeletable.lock().unwrap() = vec![old.key("joe").unwrap(), nick];

    let report = new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
    assert!(!report.is_complete());
    assert_eq!((report.checked, report.deleted, report.unconfirmed), (3, 2, 1));
    assert_eq!(old.resolve::<u32>(&b, &c, "joe").await.unwrap().0, Some(1));
    let report = new_nicks.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
    assert_eq!((report.deleted, report.unconfirmed), (2, 1), "{report:?}");
    // The claim that is left can only be found with it.
    assert_eq!(report.skipped, ["users.index/nick/.shard-epoch.json"]);
    assert_eq!(old_nicks.resolve::<u32>(&b, &c, "joe").await.unwrap().0, Some(1));

    b.undeletable.lock().unwrap().clear();
    let report = new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
    assert!(report.is_complete() && report.deleted == 1, "{report:?}");
    let report = new_nicks.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
    assert!(report.is_complete() && report.deleted == 2, "{report:?}");
}

/// The same for the entries of an earlier secret, which go by their count.
#[tokio::test]
async fn an_unconfirmed_delete_of_an_earlier_secret_is_done_by_the_next_run() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let old = nicks(Segment::Hashed(hasher(&b).await));
    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    let new = nicks(Segment::Hashed(next.clone()));
    for (value, id) in [("ana", 1u32), ("ana2", 1), ("joe", 2)] {
        assert!(old.claim_once(&b, &c, value, &id).await.unwrap());
        assert!(new.claim_once(&b, &c, value, &id).await.unwrap());
    }
    old.begin_rebalance(&b, &c).await.unwrap();
    old.complete_rebalance(&b, &c).await.unwrap();
    IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
    let epoch = "users.index/nick/.h1/.shard-epoch.json";
    let mut entries = list_all_keys(&b, "users.index/nick/.h1/").await.unwrap();
    entries.retain(|key| key != epoch);
    *b.undeletable.lock().unwrap() = vec![entries[0].clone()];

    let report = new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
    assert_eq!((report.deleted, report.unconfirmed), (2, 1), "{report:?}");
    assert_eq!(report.skipped, [epoch]);
    b.undeletable.lock().unwrap().clear();
    let report = new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
    assert!(report.is_complete() && report.deleted == 2, "{report:?}");
}

/// Wherever the reads stop, no value is lost and the next run finishes.
#[tokio::test]
async fn a_clear_stopped_by_a_read_error_loses_nothing_and_is_finished_by_the_next_run() {
    let mut stopped_after_deleting = false;
    for reads in 0.. {
        let dir = tempfile::tempdir().unwrap();
        let b = bucket(dir.path());
        let c = cipher();
        let first = nicks(Segment::Hashed(hasher(&b).await));
        let old = nicks(Segment::Raw);
        let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
        let new = nicks(Segment::Hashed(next.clone()));
        let values = ["ana", "joe", "eve"];
        for value in values {
            for index in [&first, &old, &new] {
                assert!(index.claim_once(&b, &c, value, &1u32).await.unwrap());
            }
        }
        // Not in the new one, so both of these stay.
        assert!(old.claim_once(&b, &c, "bob", &2u32).await.unwrap());
        assert!(first.claim_once(&b, &c, "bob", &2u32).await.unwrap());
        IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
        let before = list_all_keys(&b, "users.index/").await.unwrap().len();

        b.reads_left.store(reads, Ordering::SeqCst);
        let stopped = new.clear_unhashed(&b, &c, Segment::Raw, "ana").await;
        b.reads_left.store(u32::MAX, Ordering::SeqCst);
        let left = list_all_keys(&b, "users.index/").await.unwrap().len();
        stopped_after_deleting |= stopped.is_err() && left < before;
        for value in values {
            assert_eq!(new.resolve::<u32>(&b, &c, value).await.unwrap().0, Some(1), "{reads}");
        }
        assert_eq!(old.resolve::<u32>(&b, &c, "bob").await.unwrap().0, Some(2), "{reads}");
        assert_eq!(first.resolve::<u32>(&b, &c, "bob").await.unwrap().0, Some(2), "{reads}");
        if stopped.is_ok() {
            break;
        }
        let report = new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
        assert_eq!(report.missing.total(), 2, "{reads}: {report:?}");
        assert_eq!(list_all_keys(&b, "users.index/").await.unwrap().len(), 5, "{reads}");
    }
    assert!(stopped_after_deleting);
}

/// A writer that still uses the old layout, between the comparison of an entry
/// and its delete.
#[tokio::test]
async fn an_old_entry_written_again_while_it_is_cleared_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let (b, other) = (bucket(dir.path()), bucket(elsewhere.path()));
    let c = cipher();
    let old = emails(Segment::Raw);
    let new = emails(Segment::Hashed(hasher(&b).await));
    for value in ["ana", "eve", "joe"] {
        assert!(old.claim_once(&b, &c, value, &1u32).await.unwrap());
        assert!(new.claim_once(&b, &c, value, &1u32).await.unwrap());
    }
    let key = old.key("ana").unwrap();
    assert!(old.claim_once(&other, &c, "ana", &7u32).await.unwrap());
    *b.late_write.lock().unwrap() = Some(LateWrite {
        before_deleting: key.clone(),
        key: key.clone(),
        body: other.get(&key).await.unwrap().0,
    });
    let report = new.clear_unhashed(&b, &c, Segment::Raw, "joe").await.unwrap();
    assert_eq!((report.deleted, report.unconfirmed), (2, 0), "{report:?}");
    assert_eq!(report.conflicts, [key]);
    assert_eq!(old.resolve::<u32>(&b, &c, "ana").await.unwrap().0, Some(7));
}

/// As `reencrypt` leaves it: other bytes that hold the same.
#[tokio::test]
async fn an_old_entry_sealed_again_while_it_is_cleared_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let (b, other) = (bucket(dir.path()), bucket(elsewhere.path()));
    let c = cipher();
    let old = emails(Segment::Raw);
    let new = emails(Segment::Hashed(hasher(&b).await));
    for index in [&old, &new] {
        assert!(index.claim_once(&b, &c, "ana", &1u32).await.unwrap());
    }
    let key = old.key("ana").unwrap();
    assert!(old.claim_once(&other, &c, "ana", &1u32).await.unwrap());
    *b.late_write.lock().unwrap() = Some(LateWrite {
        before_deleting: key.clone(),
        key: key.clone(),
        body: other.get(&key).await.unwrap().0,
    });
    let report = new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
    assert!(report.is_complete() && report.deleted == 1, "{report:?}");
    assert!(b.late_write.lock().unwrap().is_none());
}

/// There only what is written in the instant between the last look at an entry and
/// its delete is lost, not what is written while others are cleared.
#[tokio::test]
async fn each_old_entry_is_compared_right_before_its_delete_where_that_has_no_condition() {
    let dir = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let c = cipher();
    let b = Unconditional(bucket(dir.path()));
    let other = bucket(elsewhere.path());
    let old = emails(Segment::Raw);
    let new = emails(Segment::Hashed(hasher(&b).await));
    for value in ["ana", "eve", "joe"] {
        assert!(old.claim_once(&b, &c, value, &1u32).await.unwrap());
        assert!(new.claim_once(&b, &c, value, &1u32).await.unwrap());
    }
    assert!(old.claim_once(&other, &c, "joe", &7u32).await.unwrap());
    let key = old.key("joe").unwrap();
    // While an earlier one of the same page is deleted.
    *b.0.late_write.lock().unwrap() = Some(LateWrite {
        before_deleting: old.key("ana").unwrap(),
        key: key.clone(),
        body: other.get(&key).await.unwrap().0,
    });
    *b.0.undeletable.lock().unwrap() = vec![old.key("eve").unwrap()];
    let report = new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
    assert_eq!((report.deleted, report.unconfirmed), (1, 1), "{report:?}");
    assert_eq!(report.conflicts, [key]);
    assert_eq!(old.resolve::<u32>(&b, &c, "joe").await.unwrap().0, Some(7));
}

/// The next run compares it again: by its value, or without one, not knowing
/// whether the new index has it.
#[tokio::test]
async fn an_entry_of_an_earlier_secret_written_again_while_it_is_cleared_is_kept() {
    for has_value in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        let (b, other) = (bucket(dir.path()), bucket(elsewhere.path()));
        let c = cipher();
        let old = emails(Segment::Hashed(hasher(&b).await));
        let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
        let new = emails(Segment::Hashed(next.clone()));
        for (value, id) in [("ana", 1u32), ("joe", 2)] {
            assert!(old.claim_once(&b, &c, value, &id).await.unwrap());
            assert!(new.claim_once(&b, &c, value, &id).await.unwrap());
        }
        IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
        assert!(old.claim_once(&other, &c, "ana", &7u32).await.unwrap());
        if !has_value {
            assert_eq!(drop_values(&b, &c, "users.index/email/.h1/").await, 2);
            assert_eq!(drop_values(&other, &c, "users.index/").await, 1);
        }
        let key = old.key("ana").unwrap();
        *b.late_write.lock().unwrap() = Some(LateWrite {
            before_deleting: key.clone(),
            key: key.clone(),
            body: other.get(&key).await.unwrap().0,
        });

        let report = new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
        assert_eq!((report.deleted, report.unconfirmed), (1, 1), "{report:?}");
        assert_eq!(old.resolve::<u32>(&b, &c, "ana").await.unwrap().0, Some(7));
        let report = new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
        let (listed, other) = if has_value {
            (report.conflicts, report.missing)
        } else {
            (report.missing, report.conflicts)
        };
        assert_eq!(listed, [key]);
        assert!(other.is_empty());
    }
}

/// Without its epoch record, a claim made in the old layout can't be found.
#[tokio::test]
async fn a_claim_made_behind_the_listing_keeps_the_epoch_of_a_sharded_index() {
    let c = cipher();
    for rehashed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        let (b, other) = (bucket(dir.path()), bucket(elsewhere.path()));
        let first = Segment::Hashed(hasher(&b).await);
        let (old, directory) = if rehashed {
            (nicks(first.clone()), "users.index/nick/.h1/")
        } else {
            (nicks(Segment::Raw), "users.index/nick/")
        };
        for value in ["ana", "joe"] {
            assert!(old.claim_once(&b, &c, value, &1u32).await.unwrap());
        }
        assert!(old.claim_once(&other, &c, "eve", &1u32).await.unwrap());
        for b in [&b, &other] {
            old.begin_rebalance(b, &c).await.unwrap();
            old.complete_rebalance(b, &c).await.unwrap();
        }
        let epoch = format!("{directory}.shard-epoch.json");
        let claims = |keys: Vec<String>| -> Vec<String> {
            let keys = keys.into_iter().filter(|key| *key != epoch);
            keys.filter(|key| key.starts_with(directory)).collect()
        };
        let mut listed = claims(list_all_keys(&b, directory).await.unwrap());
        listed.sort();
        let new = if rehashed {
            let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
            nicks(Segment::Hashed(
                IndexHasher::complete_rehash(&b, &c, &next).await.unwrap(),
            ))
        } else {
            nicks(first)
        };
        for value in ["ana", "joe"] {
            assert!(new.claim_once(&b, &c, value, &1u32).await.unwrap());
        }
        let late = claims(list_all_keys(&other, directory).await.unwrap()).remove(0);
        *b.late_write.lock().unwrap() = Some(LateWrite {
            before_deleting: listed.pop().unwrap(),
            key: late.clone(),
            body: other.get(&late).await.unwrap().0,
        });

        let report = new.clear_unhashed(&b, &c, Segment::Raw, "ana").await.unwrap();
        assert_eq!(
            (report.deleted, report.skipped.into_kept()),
            (2, vec![epoch]),
            "{rehashed}"
        );
        assert_eq!(
            old.resolve::<u32>(&b, &c, "eve").await.unwrap().0,
            Some(1),
            "{rehashed}"
        );
    }
}

const MAIL: &str = "ana@example.org";
/// Also the base64 of three bytes.
const ROLE: &str = "user";
const ID: u64 = 7;
const BYTES: &[u8] = &[200; 9];

/// Texts and typed keys side by side. Returns their keys, in that order.
async fn claim_mixed(b: &Bucket, old: &SecondaryIndex) -> [String; 4] {
    for text in [MAIL, ROLE] {
        assert!(old.claim_once(b, &cipher(), text, &1u32).await.unwrap());
    }
    assert!(old.claim_once_typed(b, &cipher(), &ID, &1u32).await.unwrap());
    assert!(old.claim_once_typed(b, &cipher(), BYTES, &1u32).await.unwrap());
    [
        old.key(MAIL).unwrap(),
        old.key(ROLE).unwrap(),
        old.key_typed(&ID),
        old.key_typed(BYTES),
    ]
}

/// The copy hashed the names of the typed keys as if they were texts: it is
/// complete, holds the same, and no lookup finds them.
#[tokio::test]
async fn typed_keys_copied_as_text_are_not_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let old = emails(Segment::Raw);
    let new = emails(Segment::Hashed(hasher(&b).await));
    let [_mail, role, id, bytes] = claim_mixed(&b, &old).await;
    let copied = new.copy_to_hashed(&b, &c, Segment::Raw, MAIL).await.unwrap();
    assert!(copied.is_complete(), "{copied:?}");
    assert_eq!(new.resolve_typed::<u32>(&b, &c, &ID).await.unwrap().0, None);

    let report = new.clear_unhashed(&b, &c, Segment::Raw, MAIL).await.unwrap();
    assert_eq!(old.resolve_typed::<u32>(&b, &c, &ID).await.unwrap().0, Some(1));
    assert_eq!(old.resolve_typed::<u32>(&b, &c, BYTES).await.unwrap().0, Some(1));
    // Nor the text that could be one of them.
    let mut skipped = report.skipped.into_kept();
    skipped.sort();
    let mut expected = [role, id, bytes];
    expected.sort();
    assert_eq!((report.deleted, skipped), (1, expected.to_vec()));
}

/// The other way round, given away by the text that isn't base64.
#[tokio::test]
async fn text_copied_as_typed_keys_is_not_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let old = emails(Segment::Raw);
    let new = emails(Segment::Hashed(hasher(&b).await));
    let mut expected = claim_mixed(&b, &old).await;
    let copied = new.copy_to_hashed(&b, &c, Segment::Base64, &ID).await.unwrap();
    assert_eq!(copied.skipped, [expected[0].clone()]);
    assert_eq!(new.resolve::<u32>(&b, &c, ROLE).await.unwrap().0, None);

    let report = new.clear_unhashed(&b, &c, Segment::Base64, &ID).await.unwrap();
    assert_eq!(old.resolve::<u32>(&b, &c, ROLE).await.unwrap().0, Some(1));
    let mut skipped = report.skipped.into_kept();
    skipped.sort();
    expected.sort();
    assert_eq!((report.deleted, skipped), (0, expected.to_vec()));
}

#[tokio::test]
async fn an_index_that_mixes_text_and_typed_keys_is_cleared_after_both_copies() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let old = emails(Segment::Raw);
    let new = emails(Segment::Hashed(hasher(&b).await));
    let _ = claim_mixed(&b, &old).await;
    assert!(
        new.copy_to_hashed(&b, &c, Segment::Raw, MAIL)
            .await
            .unwrap()
            .is_complete()
    );
    // The texts that don't decode as base64 are reported as skipped.
    let report = new.copy_to_hashed(&b, &c, Segment::Base64, &ID).await.unwrap();
    assert!(!report.is_complete(), "{report:?}");

    let report = new.clear_unhashed(&b, &c, Segment::Raw, MAIL).await.unwrap();
    assert!(report.is_complete() && report.deleted == 4, "{report:?}");
    for text in [MAIL, ROLE] {
        assert_eq!(new.resolve::<u32>(&b, &c, text).await.unwrap().0, Some(1), "{text}");
    }
    assert_eq!(new.resolve_typed::<u32>(&b, &c, &ID).await.unwrap().0, Some(1));
    assert_eq!(new.resolve_typed::<u32>(&b, &c, BYTES).await.unwrap().0, Some(1));
}

/// These names are also valid base64, so only the caller knows that none is of a
/// typed key.
#[tokio::test]
async fn identifiers_that_decode_are_cleared_when_there_were_no_typed_keys() {
    let ids = [
        "7c9e6679-7425-40de-944b-e07fc1f90ae7",
        "7c9e6679742540de944be07fc1f90ae7",
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        "user",
    ];
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let old = emails(Segment::Raw);
    for (n, id) in ids.iter().enumerate() {
        assert!(old.claim_once(&b, &c, id, &n).await.unwrap());
    }
    let new = emails(Segment::Hashed(hasher(&b).await));
    assert!(
        new.copy_to_hashed(&b, &c, Segment::Raw, ids[0])
            .await
            .unwrap()
            .is_complete()
    );
    // Changed, and claimed, in the old index only.
    for (id, n) in [("abcd", 7usize), ("wxyz", 8)] {
        assert!(old.claim_once(&b, &c, id, &n).await.unwrap());
    }
    assert!(new.claim_once(&b, &c, "abcd", &0usize).await.unwrap());

    let report = new.clear_unhashed(&b, &c, Segment::Raw, ids[0]).await.unwrap();
    assert_eq!(
        (report.deleted, report.skipped.total()),
        (0, ids.len() as u64),
        "{report:?}"
    );

    let error = new.clear_unhashed_untyped(&b, &c, "never claimed").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput);
    let error = old.clear_unhashed_untyped(&b, &c, ids[0]).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput);

    let report = new.clear_unhashed_untyped(&b, &c, ids[0]).await.unwrap();
    assert_eq!(
        (report.deleted, report.unconfirmed),
        (ids.len() as u64, 0),
        "{report:?}"
    );
    assert_eq!(report.conflicts, [old.key("abcd").unwrap()]);
    assert_eq!(report.missing, [old.key("wxyz").unwrap()]);
    assert!(report.skipped.is_empty(), "{report:?}");
    for (n, id) in ids.iter().enumerate() {
        assert_eq!(new.resolve::<usize>(&b, &c, id).await.unwrap().0, Some(n));
    }
}

/// Said wrongly, it still deletes nothing that the hashed index doesn't have under
/// the same name: a typed key that was copied as one has no entry as a text.
#[tokio::test]
async fn typed_keys_copied_as_such_are_kept_when_they_are_said_not_to_exist() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let c = cipher();
    let old = emails(Segment::Raw);
    assert!(old.claim_once(&b, &c, "ana@example.org", &1u32).await.unwrap());
    assert!(old.claim_once_typed(&b, &c, &7u64, &2u32).await.unwrap());
    let new = emails(Segment::Hashed(hasher(&b).await));
    assert!(new.claim_once(&b, &c, "ana@example.org", &1u32).await.unwrap());
    assert!(new.claim_once_typed(&b, &c, &7u64, &2u32).await.unwrap());

    let report = new.clear_unhashed_untyped(&b, &c, "ana@example.org").await.unwrap();
    assert_eq!((report.deleted, report.missing.total()), (1, 1), "{report:?}");
    assert_eq!(old.resolve_typed::<u32>(&b, &c, &7u64).await.unwrap().0, Some(2));
}
