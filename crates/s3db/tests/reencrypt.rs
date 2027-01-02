//! After a rotation everything stays readable, `reencrypt` moves all of it to
//! the new key, and only then does `forget_key` let go of the old one.

use anyhow::{Result, bail};
use s3db::backup::{BackupOptions, Destination, RestoreOptions, Source, backup_collection, restore_collection};
use s3db::key_rotation::{
    KeyRing, SkipReason, forget_key, forget_key_unchecked, get_or_create_keyring, reencrypt, rotate, scan_key_usage,
};
use s3db::ttl::{expire_due, expiry_of, set_expiry, set_ttl};
use s3db::{
    Acknowledge, Backend, Blob, Cas, Cipher, CipherAlgorithm, Collection, CompressionStrategy, DeleteOutcome,
    ExpiryConfig, LocalBackend, LocalEngine, LocalParams, MultiIndex, PurgeState, RequestCache, SecondaryIndex,
    Segment, SpooledBackend, Table, TableConfig, Tombstone, WriterAccess, put_json,
};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// `crate::not_over_ballots!(why, test)`: a test that `s3_semantics`, which mounts this file over ballots, ignores. By
/// the path it is the one of that binary there, and this one where this file is the binary.
#[allow(unused_macros)]
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}
#[allow(unused_imports)]
pub(crate) use not_over_ballots;

const USERS: Collection = Collection::new("users").with_hash_prefix(16);
const NOTES: Collection = Collection::new("notes");
const AVATARS: Blob = Blob::new("avatars").with_part_bytes(1000);
const BY_ROLE: MultiIndex = MultiIndex::new("users.index", "role", Segment::Raw);
const BY_EMAIL: SecondaryIndex = SecondaryIndex::new("users.index", "email", Segment::Base64);
const NO_LIMIT: u64 = u64::MAX;

/// A local bucket that can fail its writes or have somebody else write first.
#[derive(Debug)]
struct Bucket {
    inner: LocalBackend,
    /// Conditional writes to let through before one fails.
    writes_left: AtomicU32,
    /// Stored at its key right before the next write there.
    overtake: Mutex<Option<(String, Vec<u8>)>>,
}

#[async_trait::async_trait]
impl Backend for Bucket {
    /// So that what it tries isn't counted among the writes.
    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let left = self.writes_left.load(Ordering::SeqCst);
        if left == 0 {
            bail!("no more writes");
        }
        self.writes_left.store(left - 1, Ordering::SeqCst);
        let newer = self.overtake.lock().unwrap().take_if(|(at, _)| at == key);
        if let Some((_, newer)) = newer {
            let (_, etag) = self.inner.get(key).await?;
            assert_eq!(self.inner.put_cas(key, newer, etag.as_deref()).await?, Cas::Ok);
        }
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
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

async fn bucket(dir: &Path) -> (Arc<Bucket>, KeyRing) {
    let inner = LocalBackend::new(&LocalParams::new(
        dir.join("bucket").to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ));
    let bucket = Arc::new(Bucket {
        inner,
        writes_left: AtomicU32::new(u32::MAX),
        overtake: Mutex::new(None),
    });
    let ring = get_or_create_keyring(bucket.as_ref(), "p1", &HashMap::new())
        .await
        .unwrap();
    (bucket, ring)
}

async fn put(backend: &dyn Backend, cipher: &Cipher, collection: &Collection, name: &str, value: u32) {
    let (_, etag) = collection.get::<u32>(backend, cipher, name).await.unwrap();
    let cas = collection
        .put(backend, cipher, name, &value, etag.as_deref())
        .await
        .unwrap();
    assert_eq!(cas, Cas::Ok);
}

async fn get(backend: &dyn Backend, cipher: &Cipher, name: &str) -> Option<u32> {
    NOTES.get(backend, cipher, name).await.unwrap().0
}

async fn table(backend: &Arc<dyn Backend>, cipher: &Cipher, dir: &Path) -> Table {
    let config = TableConfig::new(Arc::clone(backend), cipher.clone(), "rows", dir.join("rows.wal"));
    Table::open(
        config.with_rows_per_block(2),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap()
}

/// One of everything this crate stores.
async fn fill(backend: &Arc<dyn Backend>, cipher: &Cipher, dir: &Path) {
    let b = backend.as_ref();
    for (name, value) in [("ana", 1), ("bo", 2), ("cy", 3)] {
        put(b, cipher, &USERS, name, value).await;
    }
    put(b, cipher, &USERS, "ana", 10).await;
    USERS.delete(b, cipher, "cy").await.unwrap();
    set_expiry(b, cipher, &USERS, "bo", UNIX_EPOCH + Duration::from_secs(5))
        .await
        .unwrap();
    BY_ROLE.add_member(b, cipher, "admin", "ana").await.unwrap();
    BY_EMAIL.claim_once(b, cipher, "ana@example.org", &"ana").await.unwrap();
    assert_eq!(AVATARS.put(b, cipher, "ana", &[7; 2500], None).await.unwrap(), Cas::Ok);
    backup_collection(
        Source::new(b, cipher),
        Destination::new(b, cipher),
        &USERS,
        "monday",
        BackupOptions::default(),
    )
    .await
    .unwrap();

    let table = table(backend, cipher, dir).await;
    for n in 0..5u8 {
        table.put(vec![n], vec![n; 10]).await.unwrap();
    }
    table.flush().await.unwrap().unwrap();
    table.put(vec![9], b"only in the log".to_vec()).await.unwrap();

    let (plain, sealed) = (dir.join("plain"), dir.join("sealed"));
    std::fs::write(&plain, vec![3; 4 * 1024 * 1024 + 1]).unwrap();
    cipher.seal_stream("packs/1", &plain, &sealed).await.unwrap();
    assert_eq!(
        b.put_cas("packs/1", std::fs::read(&sealed).unwrap(), None)
            .await
            .unwrap(),
        Cas::Ok
    );
}

async fn assert_all_readable(backend: &Arc<dyn Backend>, cipher: &Cipher, dir: &Path) {
    let b = backend.as_ref();
    let shared = Arc::new(cipher.clone());
    let mut users: Vec<u32> = USERS.list_all(backend, &shared).await.unwrap();
    users.sort_unstable();
    assert_eq!(users, [2, 10]);
    let versions = USERS.list_versions(b, "ana").await.unwrap();
    assert_eq!(
        USERS.get_version::<u32>(b, cipher, "ana", &versions[0]).await.unwrap(),
        Some(1)
    );
    assert_eq!(
        expiry_of(b, cipher, &USERS, "bo").await.unwrap(),
        Some(UNIX_EPOCH + Duration::from_secs(5))
    );
    assert!(
        BY_ROLE
            .payload::<()>(b, cipher, "admin", "ana")
            .await
            .unwrap()
            .is_some()
    );
    let owner = BY_EMAIL
        .resolve::<String>(b, cipher, "ana@example.org")
        .await
        .unwrap()
        .0;
    assert_eq!(owner.as_deref(), Some("ana"));
    let avatar = AVATARS.get(backend, &shared, "ana").await.unwrap().0;
    assert_eq!(avatar, Some(vec![7; 2500]));

    let table = table(backend, cipher, dir).await;
    for n in 0..5u8 {
        assert_eq!(table.get(&[n]).await.unwrap(), Some(vec![n; 10]));
    }
    assert_eq!(table.get(&[9]).await.unwrap(), Some(b"only in the log".to_vec()));

    let (sealed, _) = b.get("packs/1").await.unwrap();
    let mut plain = Vec::new();
    cipher
        .open_stream_to("packs/1", &mut sealed.as_slice(), &mut plain)
        .await
        .unwrap();
    assert_eq!(plain.len(), 4 * 1024 * 1024 + 1);

    let copy = tempfile::tempdir().unwrap();
    let (copy, _) = bucket(copy.path()).await;
    restore_collection(
        Source::new(b, cipher),
        Destination::new(copy.as_ref(), cipher),
        &USERS,
        "monday",
        RestoreOptions::default(),
    )
    .await
    .unwrap();
    let restored = USERS.get::<u32>(copy.as_ref(), cipher, "ana").await.unwrap().0;
    assert_eq!(restored, Some(10));
}

#[tokio::test]
async fn a_rotation_goes_all_the_way_to_forgetting_the_old_key() {
    let dir = tempfile::tempdir().unwrap();
    let (bucket, mut ring) = bucket(dir.path()).await;
    let backend: Arc<dyn Backend> = bucket.clone();
    fill(&backend, &ring.cipher().unwrap(), dir.path()).await;
    let old = ring.active_key_id().to_string();
    rotate(backend.as_ref(), &mut ring, "p2").await.unwrap();

    let cipher = ring.cipher().unwrap();
    assert_all_readable(&backend, &cipher, dir.path()).await;
    // Deleting still keeps a copy, and what was deleted before comes back.
    USERS.delete(backend.as_ref(), &cipher, "bo").await.unwrap();
    USERS.restore::<u32>(backend.as_ref(), &cipher, "bo").await.unwrap();
    USERS.restore::<u32>(backend.as_ref(), &cipher, "cy").await.unwrap();
    USERS.delete(backend.as_ref(), &cipher, "cy").await.unwrap();

    let err = forget_key(backend.as_ref(), &ring, &old).await.unwrap_err();
    assert!(format!("{err:#}").contains("still encrypted under it"), "{err:#}");

    // The log isn't in the bucket, so it takes a flush to move its rows.
    let table = table(&backend, &cipher, dir.path()).await;
    table.flush().await.unwrap().unwrap();
    drop(table);

    let report = reencrypt(backend.as_ref(), &ring, NO_LIMIT).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert!(report.rewritten > 0);
    let again = reencrypt(backend.as_ref(), &ring, NO_LIMIT).await.unwrap();
    // The first one left its record of what it rewrote.
    let records = backend.list_prefix(".conf/reencrypted/").await.unwrap().len() as u64;
    assert_eq!(records, 1);
    assert_eq!((again.checked, again.rewritten), (report.checked + records, 0));
    let usage = scan_key_usage(backend.as_ref(), &ring, &old, "").await.unwrap();
    assert!(usage.is_unused(), "{usage:?}");
    assert_eq!(usage.checked, again.checked);
    forget_key(backend.as_ref(), &ring, &old).await.unwrap();

    // As a new process that was never told the old passphrase.
    let ring = get_or_create_keyring(backend.as_ref(), "p2", &HashMap::new())
        .await
        .unwrap();
    let cipher = ring.cipher().unwrap();
    assert_all_readable(&backend, &cipher, dir.path()).await;
    let table = self::table(&backend, &cipher, dir.path()).await;
    assert_eq!(table.compact().await.unwrap().rows_after, 6);
    USERS.restore::<u32>(backend.as_ref(), &cipher, "cy").await.unwrap();
}

/// `NOTES` holds `names` under the first key, and the second is active.
async fn rotated(dir: &Path, names: &[&str]) -> (Arc<Bucket>, KeyRing, String) {
    let (bucket, mut ring) = bucket(dir).await;
    for name in names {
        put(bucket.as_ref(), ring.active_only(), &NOTES, name, 1).await;
    }
    let old = ring.active_key_id().to_string();
    rotate(bucket.as_ref(), &mut ring, "p2").await.unwrap();
    (bucket, ring, old)
}

#[tokio::test]
async fn a_write_made_meanwhile_is_never_replaced() {
    // The process that made it may have the new key or not have it yet.
    for has_new_key in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (bucket, mut ring) = bucket(dir.path()).await;
        let before = ring.cipher().unwrap();
        put(bucket.as_ref(), &before, &NOTES, "a", 1).await;
        rotate(bucket.as_ref(), &mut ring, "p2").await.unwrap();

        let writer = if has_new_key { ring.cipher().unwrap() } else { before };
        let plain = rmp_serde::to_vec_named(&2u32).unwrap();
        let newer = writer.seal("notes/a.json", &plain, CompressionStrategy::None).unwrap();
        *bucket.overtake.lock().unwrap() = Some(("notes/a.json".into(), newer));
        let report = reencrypt(bucket.as_ref(), &ring, NO_LIMIT).await.unwrap();
        assert!(report.is_complete(), "{report:?}");
        assert!(bucket.overtake.lock().unwrap().is_none());
        assert_eq!(get(bucket.as_ref(), ring.active_only(), "a").await, Some(2));
    }
}

#[tokio::test]
async fn an_interrupted_run_is_finished_by_the_next() {
    let dir = tempfile::tempdir().unwrap();
    let (bucket, ring, old) = rotated(dir.path(), &["a", "b", "c"]).await;

    bucket.writes_left.store(2, Ordering::SeqCst);
    assert!(reencrypt(bucket.as_ref(), &ring, NO_LIMIT).await.is_err());
    bucket.writes_left.store(u32::MAX, Ordering::SeqCst);
    let usage = scan_key_usage(bucket.as_ref(), &ring, &old, "").await.unwrap();
    let left = usage.checked - 2;
    assert_eq!(usage.still_encrypted_under_this_key, left);

    let report = reencrypt(bucket.as_ref(), &ring, NO_LIMIT).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.rewritten, left);
}

/// `open` refuses it, but it was sealed under the old key and is lost with it.
#[tokio::test]
async fn an_object_over_the_decompression_limit_counts_and_moves_too() {
    // 1.5 MiB of zeros, sealed by v0.6.3 under the AAD `k` and a key of ones.
    const SEALED: &str = "06331e29dd1793eb58add3df36c3aec0f689a43fe5e0119d019642eb7d22b3759fa27e03f02898170658f3496af19bcf44fa41bb98b5d66bcf638b1012b49009f8063f6720946bb5a40d4b6d442525b3df2fe5bc3e5d0dd11bd69741b76f75dcdd9a9711301ed34b8e8049";
    let sealed: Vec<u8> = (0..SEALED.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&SEALED[at..at + 2], 16).unwrap())
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let (bucket, mut ring) = bucket(dir.path()).await;
    let sealer = Cipher::from_key(&[1; 32], CipherAlgorithm::default());
    let sealed = ring
        .active_only()
        .with_retired_keys([&sealer])
        .unwrap()
        .reseal("k", &sealed)
        .unwrap();
    assert_eq!(bucket.put_cas("k", sealed, None).await.unwrap(), Cas::Ok);
    let old = ring.active_key_id().to_string();
    rotate(bucket.as_ref(), &mut ring, "p2").await.unwrap();

    let usage = scan_key_usage(bucket.as_ref(), &ring, &old, "").await.unwrap();
    assert_eq!(usage.still_encrypted_under_this_key, 1);
    assert!(forget_key(bucket.as_ref(), &ring, &old).await.is_err());

    assert!(reencrypt(bucket.as_ref(), &ring, NO_LIMIT).await.unwrap().is_complete());
    forget_key(bucket.as_ref(), &ring, &old).await.unwrap();
    let (sealed, _) = bucket.get("k").await.unwrap();
    let plain = ring
        .active_only()
        .open_oversized("k", &sealed, 2 * 1024 * 1024)
        .unwrap();
    assert!(plain == vec![0; 3 * 512 * 1024]);
}

/// The table's manifest is rewritten by any flush, which used to leave the
/// scan with nothing to report while the SSTables still needed the key.
#[tokio::test]
async fn sstables_are_part_of_the_scan() {
    let dir = tempfile::tempdir().unwrap();
    let (bucket, mut ring) = bucket(dir.path()).await;
    let backend: Arc<dyn Backend> = bucket.clone();
    let rows = table(&backend, ring.active_only(), dir.path()).await;
    rows.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
    rows.flush().await.unwrap().unwrap();
    drop(rows);
    let old = ring.active_key_id().to_string();
    rotate(backend.as_ref(), &mut ring, "p2").await.unwrap();

    let usage = scan_key_usage(backend.as_ref(), &ring, &old, "rows/sst/")
        .await
        .unwrap();
    assert_eq!((usage.checked, usage.still_encrypted_under_this_key), (1, 1));
}

#[tokio::test]
async fn an_object_no_key_opens_blocks_forgetting_until_told_otherwise() {
    let dir = tempfile::tempdir().unwrap();
    let (bucket, ring, old) = rotated(dir.path(), &[]).await;
    assert_eq!(
        bucket.put_cas("stray", b"not ours".to_vec(), None).await.unwrap(),
        Cas::Ok
    );

    let usage = scan_key_usage(bucket.as_ref(), &ring, &old, "").await.unwrap();
    assert!(!usage.is_unused());
    assert_eq!(usage.unreadable, ["stray"]);
    let report = reencrypt(bucket.as_ref(), &ring, NO_LIMIT).await.unwrap();
    assert_eq!(report.unreadable, ["stray"]);
    assert_eq!(bucket.get("stray").await.unwrap().0, b"not ours");

    assert!(forget_key(bucket.as_ref(), &ring, &old).await.is_err());
    forget_key_unchecked(bucket.as_ref(), &ring, &old).await.unwrap();
    get_or_create_keyring(bucket.as_ref(), "p2", &HashMap::new())
        .await
        .unwrap();
}

/// It can't tell what needs the key any more, only that something doesn't open.
#[tokio::test]
async fn forgetting_is_as_careful_once_the_ring_dropped_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let (bucket, mut ring, old) = rotated(dir.path(), &["a"]).await;
    let before = ring.cipher().unwrap();
    ring.forget_retired(&old);
    assert!(
        NOTES
            .get::<u32>(bucket.as_ref(), &ring.cipher().unwrap(), "a")
            .await
            .is_err()
    );
    assert!(forget_key(bucket.as_ref(), &ring, &old).await.is_err());

    assert_eq!(get(bucket.as_ref(), &before, "a").await, Some(1));
    put(bucket.as_ref(), &before, &NOTES, "a", 2).await;
    // The archived version and the creation time are the ones left.
    let left = ring.cipher().unwrap();
    assert_eq!(get(bucket.as_ref(), &left, "a").await, Some(2));
    bucket
        .delete("notes/.created/a.json")
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    forget_key(bucket.as_ref(), &ring, &old).await.unwrap();
}

/// Each of these is found again by its etag or its exact bytes.
#[tokio::test]
async fn what_something_unfinished_relies_on_is_left_alone() {
    #[derive(serde::Serialize)]
    struct Op {
        key: &'static str,
        value: u32,
    }
    #[derive(serde::Serialize)]
    struct Record {
        txn_id: &'static str,
        ops: Vec<Op>,
    }
    let dir = tempfile::tempdir().unwrap();
    let (bucket, mut ring) = bucket(dir.path()).await;
    let backend: Arc<dyn Backend> = bucket.clone();
    let b = backend.as_ref();
    let old_cipher = ring.cipher().unwrap();
    for name in ["deleted", "in-txn", "plain"] {
        assert_eq!(NOTES.put(b, &old_cipher, name, &1u32, None).await.unwrap(), Cas::Ok);
    }
    let etag = b.get("notes/deleted.json").await.unwrap().1;
    let owed = {
        let mut built = Tombstone::default();
        built.restore_etag = etag;
        built.purge_state = PurgeState::Pending;
        built
    };
    assert_eq!(
        put_json(b, "notes/.deleted/deleted.json", &owed, None, &old_cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    let record = Record {
        txn_id: "1",
        ops: vec![Op {
            key: "notes/in-txn.json",
            value: 1,
        }],
    };
    assert_eq!(
        put_json(b, ".conf/txn/1.json", &record, None, &old_cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    // Outlives a loaded machine: the key rotation below can take minutes there.
    let mut lease = s3db::lsm::WriterLease::acquire(b, &old_cipher, "rows", "me", Duration::from_secs(3600))
        .await
        .unwrap();
    let old = ring.active_key_id().to_string();
    rotate(b, &mut ring, "p2").await.unwrap();

    let report = reencrypt(b, &ring, NO_LIMIT).await.unwrap();
    let mut skipped = report.skipped.clone().into_kept();
    skipped.sort_by(|(a, _), (b, _)| a.cmp(b));
    assert_eq!(
        skipped,
        [
            (".conf/txn/1.json".to_string(), SkipReason::InTransaction),
            ("notes/deleted.json".to_string(), SkipReason::PendingDelete),
            ("notes/in-txn.json".to_string(), SkipReason::InTransaction),
            ("rows/WRITER-LEASE.json".to_string(), SkipReason::HeldLease),
        ]
    );
    assert!(!report.is_complete());
    assert!(forget_key(b, &ring, &old).await.is_err());

    // Each finishes its own way, and then nothing is in the way.
    let cipher = ring.cipher().unwrap();
    lease.renew(b, &cipher).await.unwrap();
    assert!(NOTES.retry_pending_purge(b, &cipher, "deleted").await.unwrap());
    assert_eq!(b.get("notes/deleted.json").await.unwrap().1, None);
    b.delete(".conf/txn/1.json").await.unwrap().ensure_complete().unwrap();
    let report = reencrypt(b, &ring, NO_LIMIT).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    forget_key(b, &ring, &old).await.unwrap();
}

#[tokio::test]
async fn an_object_over_the_given_size_is_reported_and_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let (bucket, mut ring) = bucket(dir.path()).await;
    let big = |cipher: &Cipher, key: &str| cipher.seal(key, &[1; 5000], CompressionStrategy::None).unwrap();
    let sealed = big(ring.active_only(), "big");
    assert_eq!(bucket.put_cas("big", sealed.clone(), None).await.unwrap(), Cas::Ok);
    rotate(bucket.as_ref(), &mut ring, "p2").await.unwrap();

    let report = reencrypt(bucket.as_ref(), &ring, 4000).await.unwrap();
    assert_eq!(report.skipped, [("big".to_string(), SkipReason::TooLarge)]);
    assert_eq!(bucket.get("big").await.unwrap().0, sealed);
}

crate::not_over_ballots! {
    "S3 can store the key that the files engine cannot, so nothing is set aside",
/// What a sweep sets aside of a transaction is the only copy of a value, and
/// may stay for long: it has to outlive the key it was sealed under.
#[tokio::test]
#[allow(deprecated)] // the engine that has keys it can never store
async fn a_value_set_aside_moves_to_the_new_key() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Files,
    ));
    let b: &dyn Backend = &bucket;
    let mut ring = get_or_create_keyring(b, "p1", &HashMap::new()).await.unwrap();
    let old_cipher = ring.cipher().unwrap();
    let key = "notes//a";
    let record = serde_json::json!({
        "txn_id": "00",
        "status": "Committed",
        "started_at_ms": 1,
        "ops": [{ "key": key, "value": 5, "expected_etag": null }],
    });
    let lock = serde_json::json!({ "txn_id": "00", "acquired_at_ms": 1 });
    let lock_key = format!(
        ".conf/txn-update/.locks/{}.json",
        base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, key)
    );
    assert_eq!(
        put_json(b, ".conf/txn-update/00.json", &record, None, &old_cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    assert_eq!(put_json(b, &lock_key, &lock, None, &old_cipher).await.unwrap(), Cas::Ok);
    let swept = s3db::recover_stale_updates(b, &old_cipher, Duration::ZERO).await;
    assert_eq!(swept.unwrap().recovered, 1);

    let old = ring.active_key_id().to_string();
    rotate(b, &mut ring, "p2").await.unwrap();
    assert!(forget_key(b, &ring, &old).await.is_err());
    let report = reencrypt(b, &ring, NO_LIMIT).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.rewritten, 1);
    forget_key(b, &ring, &old).await.unwrap();

    let aside = ".conf/txn-update-aborted/00-0.json";
    let (value, _) = s3db::get_json::<serde_json::Value>(b, aside, ring.active_only())
        .await
        .unwrap();
    assert_eq!(value["op"]["value"], 5);
}
}

/// Sealed again, an entry that an expiry sweep had claimed looked like a new
/// one with no deadline, and never expired.
#[tokio::test]
async fn an_entry_claimed_by_an_expiry_sweep_is_left_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let (bucket, mut ring) = bucket(dir.path()).await;
    let b: &dyn Backend = bucket.as_ref();
    let old = ring.cipher().unwrap();
    put(b, &old, &NOTES, "due", 1).await;
    set_expiry(b, &old, &NOTES, "due", UNIX_EPOCH + Duration::from_secs(5))
        .await
        .unwrap();
    // The sweep dies right after claiming the entry.
    bucket.writes_left.store(1, Ordering::SeqCst);
    let died = expire_due(b, &old, &NOTES, SystemTime::now(), &ExpiryConfig::default()).await;
    assert!(died.map_or(true, |report| !report.failures.is_empty()));
    bucket.writes_left.store(u32::MAX, Ordering::SeqCst);
    assert_eq!(get(b, &old, "due").await, Some(1));

    rotate(b, &mut ring, "p2").await.unwrap();
    let cipher = ring.cipher().unwrap();
    let report = reencrypt(b, &ring, NO_LIMIT).await.unwrap();
    let claimed = report
        .skipped
        .iter()
        .filter(|(_, reason)| *reason == SkipReason::ExpiryClaimed)
        .count();
    assert!(claimed > 0, "{report:?}");

    let expired = expire_due(b, &cipher, &NOTES, SystemTime::now(), &ExpiryConfig::default())
        .await
        .unwrap();
    assert!(expired.failures.is_empty(), "{expired:?}");
    assert_eq!(get(b, &cipher, "due").await, None);
    let again = reencrypt(b, &ring, NO_LIMIT).await.unwrap();
    assert!(again.is_complete(), "{again:?}");
}

/// It is stored as the mark of a sweep was, so it stayed under the old key for good.
#[tokio::test]
async fn an_entry_that_never_expires_moves_to_the_new_key() {
    let dir = tempfile::tempdir().unwrap();
    let (bucket, mut ring) = bucket(dir.path()).await;
    let b: &dyn Backend = bucket.as_ref();
    let old = ring.cipher().unwrap();
    put(b, &old, &NOTES, "kept", 1).await;
    set_ttl(b, &old, &NOTES, "kept", Duration::MAX).await.unwrap();

    rotate(b, &mut ring, "p2").await.unwrap();
    let report = reencrypt(b, &ring, NO_LIMIT).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    let never = expiry_of(b, &ring.cipher().unwrap(), &NOTES, "kept").await.unwrap();
    assert!(never.is_some_and(|due| due > SystemTime::now()));
}

/// Leaves `write` in `spool` as a sweep does a write that the store can never hold.
fn set_aside(spool: &Path, file: &str, write: &serde_json::Value) -> PathBuf {
    let path = spool.join("rejected").join(file);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, write.to_string()).unwrap();
    path
}

fn rejected_write(cipher: &Cipher, key: &str) -> serde_json::Value {
    let body = cipher.seal(key, b"v", CompressionStrategy::None).unwrap();
    let body = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, body);
    serde_json::json!({ "key": key, "expected_etag": "\"e\"", "body": body })
}

/// The value of a file, if `cipher` opens it.
fn value_of(cipher: &Cipher, path: &Path) -> Option<Vec<u8>> {
    let write: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let body = write["body"].as_str().unwrap();
    let body = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, body).unwrap();
    cipher.open(write["key"].as_str().unwrap(), &body).ok()
}

#[tokio::test]
async fn a_write_set_aside_keeps_everything_but_its_seal() {
    let dir = tempfile::tempdir().unwrap();
    let (bucket, mut ring) = bucket(dir.path()).await;
    let old = ring.active_key_id().to_string();
    let old_cipher = ring.active_only().clone();
    rotate(bucket.as_ref(), &mut ring, "p2").await.unwrap();
    let spool = dir.path().join("spool");
    let backend = RequestCache::new(Arc::new(SpooledBackend::new(bucket.clone(), &spool)));
    let mut write = rejected_write(&old_cipher, "notes/a.json");
    write["note"] = "ask Ana".into();
    let path = set_aside(&spool, "0a.json", &write);
    let current = set_aside(&spool, "0b.json", &rejected_write(ring.active_only(), "notes/b.json"));
    let current_before = std::fs::read(&current).unwrap();
    assert!(value_of(&old_cipher, &path).is_some());

    let usage = |prefix| scan_key_usage(&backend, &ring, &old, prefix);
    assert_eq!(
        usage("notes/").await.unwrap().set_aside_under_this_key.kept(),
        std::slice::from_ref(&path)
    );
    assert!(usage("users/").await.unwrap().is_unused());

    let report = reencrypt(&backend, &ring, 10).await.unwrap();
    let skipped = [
        (path.clone(), SkipReason::TooLarge),
        (current.clone(), SkipReason::TooLarge),
    ];
    assert_eq!(report.set_aside_skipped, skipped);
    assert!(!report.is_complete());

    let report = reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(report.set_aside_rewritten, 1);
    assert_eq!(value_of(ring.active_only(), &path).unwrap(), b"v");
    let after: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    write["body"] = after["body"].clone();
    assert_eq!(after, write);
    assert_eq!(std::fs::read(&current).unwrap(), current_before);
    assert_eq!(std::fs::read_dir(spool.join("rejected")).unwrap().count(), 2);
    forget_key(&backend, &ring, &old).await.unwrap();
}

/// They may hold what somebody still wants, so they are reported, never touched.
#[tokio::test]
async fn a_write_set_aside_that_no_key_opens_blocks_forgetting() {
    let dir = tempfile::tempdir().unwrap();
    let (bucket, ring, old) = rotated(dir.path(), &[]).await;
    let spool = dir.path().join("spool");
    let backend = SpooledBackend::new(bucket.clone(), &spool);
    let stranger = Cipher::from_key(&Cipher::random_key().unwrap(), CipherAlgorithm::default());
    let foreign = rejected_write(&stranger, "notes/a.json");
    // Named for a store that isn't this one, whose keys are its own.
    set_aside(&spool, "s3-0123456789abcdef-0c.json", &foreign);
    let report = reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
    assert!(report.is_complete(), "{report:?}");

    let sealed = set_aside(&spool, "0a.json", &foreign);
    let damaged = set_aside(&spool, "0b.json", &serde_json::json!({ "key": "notes/b.json" }));
    let both = [sealed.clone(), damaged.clone()];
    let before = both.clone().map(|path| std::fs::read(path).unwrap());
    let report = reencrypt(&backend, &ring, NO_LIMIT).await.unwrap();
    assert_eq!(report.set_aside_unreadable, both);
    assert!(!report.is_complete());
    let usage = scan_key_usage(&backend, &ring, &old, "").await.unwrap();
    assert_eq!(usage.set_aside_unreadable, both);
    let refused = forget_key(&backend, &ring, &old).await.unwrap_err();
    assert!(format!("{refused:#}").contains("0a.json"), "{refused:#}");
    assert_eq!(both.map(|path| std::fs::read(path).unwrap()), before);

    std::fs::remove_file(sealed).unwrap();
    std::fs::remove_file(damaged).unwrap();
    forget_key(&backend, &ring, &old).await.unwrap();
}

const PROBES: &str = ".conf/s3-delete-probe";
const RANDOM: &str = "0123456789abcdef0123456789abcdef";

/// A process that died, or credentials that can't delete there, leave these for good.
#[tokio::test]
async fn what_the_checks_of_a_store_leave_behind_needs_no_key() {
    let dir = tempfile::tempdir().unwrap();
    let (bucket, ring, old) = rotated(dir.path(), &["a"]).await;
    let left = [
        (format!("{PROBES}/{RANDOM}"), "s3db conditional delete probe"),
        (
            format!("{PROBES}/2{RANDOM}"),
            "s3db conditional delete probe, writer 3 of round 3",
        ),
        (format!("{PROBES}/1{RANDOM}"), "s3db listing probe"),
        (format!("{PROBES}/1{RANDOM}/below"), "s3db listing probe"),
        (format!("{PROBES}/put-{RANDOM}"), "s3db conditional write probe"),
        (
            format!("{PROBES}/put-1{RANDOM}"),
            "s3db conditional write probe, writer 3 of round 2",
        ),
        (
            format!("idx/file/x/\u{10fffd}s3db-listing-witness-{RANDOM}"),
            "s3db listing witness",
        ),
    ];
    for (key, body) in &left {
        let stored = bucket.put_cas(key, body.as_bytes().to_vec(), None).await.unwrap();
        assert_eq!(stored, Cas::Ok);
    }

    let usage = scan_key_usage(bucket.as_ref(), &ring, &old, "").await.unwrap();
    assert_eq!(usage.unreadable, [""; 0]);
    // The entry, and when it was created.
    assert_eq!((usage.checked, usage.still_encrypted_under_this_key), (2, 2));
    let report = reencrypt(bucket.as_ref(), &ring, NO_LIMIT).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!((report.checked, report.rewritten), (2, 2));
    forget_key(bucket.as_ref(), &ring, &old).await.unwrap();
    for (key, body) in &left {
        assert_eq!(bucket.get(key).await.unwrap().0, body.as_bytes(), "{key}");
    }
}

/// The name alone says nothing: an entry of a collection without `.json` can have it.
#[tokio::test]
async fn what_is_only_named_as_a_leftover_is_looked_at() {
    const BARE: Collection = Collection::new_with_suffix("some/bare", "");
    let witness = format!("\u{10fffd}s3db-listing-witness-{RANDOM}");
    let dir = tempfile::tempdir().unwrap();
    let (bucket, mut ring) = bucket(dir.path()).await;
    let old = ring.active_key_id().to_string();
    put(bucket.as_ref(), ring.active_only(), &BARE, &witness, 7).await;
    let probe = format!("{PROBES}/{RANDOM}");
    let sealed = ring
        .active_only()
        .seal(&probe, b"s3db listing probe", CompressionStrategy::None)
        .unwrap();
    assert_eq!(bucket.put_cas(&probe, sealed, None).await.unwrap(), Cas::Ok);
    rotate(bucket.as_ref(), &mut ring, "p2").await.unwrap();

    let usage = scan_key_usage(bucket.as_ref(), &ring, &old, "").await.unwrap();
    // With the record of when the entry was created.
    assert_eq!(usage.still_encrypted_under_this_key, 3);
    let refused = forget_key(bucket.as_ref(), &ring, &old).await.unwrap_err();
    assert_eq!(s3db::ErrorKind::of(&refused), s3db::ErrorKind::Conflict, "{refused:#}");
    let report = reencrypt(bucket.as_ref(), &ring, NO_LIMIT).await.unwrap();
    assert!(report.is_complete() && report.rewritten == 3, "{report:?}");
    let (kept, _) = BARE
        .get::<u32>(bucket.as_ref(), ring.active_only(), &witness)
        .await
        .unwrap();
    assert_eq!(kept, Some(7));

    // Nor does what it holds, unless it is all of it and at a key of that kind.
    let foreign = [
        (format!("{PROBES}/1{RANDOM}"), "s3db listing probe."),
        (format!("{PROBES}/2{RANDOM}"), "s3db listing witness"),
        (
            format!("{PROBES}/3{RANDOM}"),
            "s3db conditional write probe, writer 9 of round 0",
        ),
        (
            format!("{PROBES}/4{RANDOM}"),
            "s3db conditional delete probe, writer 0 of round 4",
        ),
        ("notes/a.json".to_string(), "s3db listing probe"),
        (format!("some/{witness}"), "s3db listing probe"),
    ];
    for (key, body) in &foreign {
        let stored = bucket.put_cas(key, body.as_bytes().to_vec(), None).await.unwrap();
        assert_eq!(stored, Cas::Ok);
    }
    let mut expected = foreign.map(|(key, _)| key);
    expected.sort();
    let report = reencrypt(bucket.as_ref(), &ring, NO_LIMIT).await.unwrap();
    assert_eq!(report.unreadable, expected);
    let usage = scan_key_usage(bucket.as_ref(), &ring, &old, "").await.unwrap();
    assert_eq!(usage.unreadable, expected);
    forget_key(bucket.as_ref(), &ring, &old).await.unwrap_err();
}
