//! `rehash` moves the entries of an index to the next secret by itself, whatever
//! happens in the bucket meanwhile, and says which ones it can't.

#![allow(deprecated)] // LocalEngine::Files, still supported.

mod hashed_entries;

use anyhow::{Result, bail};
use hashed_entries::drop_values;
use s3db::backend::{ListPage, permanent};
use s3db::backup::{BackupOptions, Destination, RestoreOptions, Source, backup_collection, restore_collection};
use s3db::index_hash::HashedEntry;
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, CompressionStrategy, DeleteOutcome, ErrorKind, IndexHasher,
    LocalBackend, LocalEngine, LocalParams, MultiIndex, RehashReport, SecondaryIndex, Segment, ShardedIndex,
    UnhashedClearReport, list_all_keys, put_json,
};
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

const VALUES: [(&str, u32); 5] = [("ana", 1), ("bob", 1), ("eve", 2), ("joe", 3), ("zoe", 4)];

/// What another process does at some point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    /// One of the application, still on the old secret: a claim of `late`.
    Claim,
    BeginRebalance,
    Rebalance,
    Abandon,
    Complete,
    /// Moves the index too, and completes the rehash.
    RehashAll,
}

/// A bucket with small pages, whose writes can run out, and where `event` happens
/// right before one of the calls.
#[derive(Debug)]
struct Bucket {
    inner: LocalBackend,
    can_delete_cas: bool,
    writes_left: AtomicU32,
    event: Mutex<Option<(Event, Index)>>,
    calls_before: AtomicU32,
    happened: AtomicBool,
}

impl Bucket {
    fn new(root: &Path, engine: LocalEngine) -> Self {
        Bucket {
            inner: LocalBackend::new(&LocalParams::new(root.to_string_lossy().into_owned(), engine)),
            can_delete_cas: true,
            writes_left: AtomicU32::new(u32::MAX),
            event: Mutex::default(),
            calls_before: AtomicU32::new(u32::MAX),
            happened: AtomicBool::new(false),
        }
    }

    fn without_conditional_delete(mut self) -> Self {
        self.can_delete_cas = false;
        self
    }

    fn after(&self, calls: u32, event: Event, index: Index) {
        *self.event.lock().unwrap() = Some((event, index));
        self.happened.store(false, Ordering::SeqCst);
        self.calls_before.store(calls, Ordering::SeqCst);
    }

    fn stop(&self) -> bool {
        self.calls_before.store(u32::MAX, Ordering::SeqCst);
        self.happened.load(Ordering::SeqCst)
    }

    async fn turn(&self) {
        if self.calls_before.fetch_sub(1, Ordering::SeqCst) != 0 {
            return;
        }
        self.happened.store(true, Ordering::SeqCst);
        let (event, index) = self.event.lock().unwrap().take().unwrap();
        let (b, c) = (&self.inner, cipher());
        let current = IndexHasher::open(b, &c).await.unwrap();
        match event {
            Event::Claim => index.claim(b, &current, "late", 9).await,
            Event::BeginRebalance => nicks(&current).begin_rebalance(b, &c).await.unwrap(),
            Event::Rebalance => {
                nicks(&current).begin_rebalance(b, &c).await.unwrap();
                nicks(&current).complete_rebalance(b, &c).await.unwrap();
            }
            // Begun already in both, so this is only how to get to its secret.
            Event::Abandon => {
                let next = IndexHasher::begin_rehash(b, &c).await.unwrap();
                IndexHasher::abandon_rehash(b, &c, &next).await.unwrap();
            }
            Event::Complete => {
                let next = IndexHasher::begin_rehash(b, &c).await.unwrap();
                IndexHasher::complete_rehash(b, &c, &next).await.unwrap();
            }
            Event::RehashAll => {
                let next = IndexHasher::begin_rehash(b, &c).await.unwrap();
                assert!(index.rehash(b, &next).await.unwrap().is_complete());
                IndexHasher::complete_rehash(b, &c, &next).await.unwrap();
            }
        }
    }
}

#[async_trait::async_trait]
impl Backend for Bucket {
    /// Or finding out would use up the writes left.
    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.turn().await;
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.turn().await;
        let left = self.writes_left.load(Ordering::SeqCst);
        if left == 0 {
            bail!("no more writes");
        }
        self.writes_left.store(left - 1, Ordering::SeqCst);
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
        if !self.can_delete_cas {
            return Err(permanent(anyhow::anyhow!("{key}: no conditional delete here")));
        }
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.turn().await;
        self.inner.list_prefix(prefix).await
    }
    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        self.turn().await;
        self.inner.list_page(prefix, after, limit.min(2)).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

fn cipher() -> Cipher {
    Cipher::from_key(&[12; 32], CipherAlgorithm::default())
}

fn emails(hasher: &IndexHasher) -> SecondaryIndex {
    SecondaryIndex::new("users.index", "email", Segment::Hashed(hasher.clone()))
}

fn roles(hasher: &IndexHasher) -> MultiIndex {
    MultiIndex::new("users.index", "role", Segment::Hashed(hasher.clone()))
}

fn nicks(hasher: &IndexHasher) -> ShardedIndex {
    ShardedIndex::new("users.index", "nick", Segment::Hashed(hasher.clone()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Index {
    Emails,
    Roles,
    Nicks,
}

const INDEXES: [Index; 3] = [Index::Emails, Index::Roles, Index::Nicks];

impl Index {
    async fn claim(self, b: &dyn Backend, hasher: &IndexHasher, value: &str, id: u32) {
        let c = cipher();
        match self {
            Index::Emails => assert!(emails(hasher).claim_once(b, &c, value, &id).await.unwrap()),
            Index::Roles => roles(hasher).add(b, &c, value, "team/ana", &id).await.unwrap(),
            Index::Nicks => assert!(nicks(hasher).claim_once(b, &c, value, &id).await.unwrap()),
        }
    }

    async fn claim_all(self, b: &dyn Backend, hasher: &IndexHasher) {
        for (value, id) in VALUES {
            self.claim(b, hasher, value, id).await;
        }
    }

    async fn find(self, b: &dyn Backend, hasher: &IndexHasher, value: &str) -> Option<u32> {
        let c = cipher();
        match self {
            Index::Emails => emails(hasher).resolve(b, &c, value).await.unwrap().0,
            Index::Roles => roles(hasher).payload(b, &c, value, "team/ana").await.unwrap(),
            Index::Nicks => nicks(hasher).resolve(b, &c, value).await.unwrap().0,
        }
    }

    async fn assert_has_all(self, b: &dyn Backend, hasher: &IndexHasher, at: &str) {
        for (value, id) in VALUES {
            assert_eq!(self.find(b, hasher, value).await, Some(id), "{self:?} {value} {at}");
        }
    }

    async fn rehash(self, b: &dyn Backend, next: &IndexHasher) -> Result<RehashReport> {
        match self {
            Index::Emails => emails(next).rehash(b, &cipher()).await,
            Index::Roles => roles(next).rehash(b, &cipher()).await,
            Index::Nicks => nicks(next).rehash(b, &cipher()).await,
        }
    }

    async fn clear(self, b: &dyn Backend, hasher: &IndexHasher) -> Result<UnhashedClearReport> {
        let c = cipher();
        match self {
            Index::Emails => emails(hasher).clear_unhashed(b, &c, Segment::Raw, "ana").await,
            Index::Roles => roles(hasher).clear_unhashed(b, &c, Segment::Raw, "ana").await,
            Index::Nicks => nicks(hasher).clear_unhashed(b, &c, Segment::Raw, "ana").await,
        }
    }

    fn prefix(self, generation: &str) -> String {
        let kind = match self {
            Index::Emails => "email",
            Index::Roles => "role",
            Index::Nicks => "nick",
        };
        format!("users.index/{kind}/{generation}/")
    }

    async fn entries(self, b: &dyn Backend, generation: &str) -> Vec<String> {
        let mut keys = list_all_keys(b, &self.prefix(generation)).await.unwrap();
        keys.retain(|key| !key.ends_with("/.shard-epoch.json"));
        keys.sort();
        keys
    }
}

async fn rebalance(hasher: &IndexHasher, b: &dyn Backend) {
    nicks(hasher).begin_rebalance(b, &cipher()).await.unwrap();
    nicks(hasher).complete_rebalance(b, &cipher()).await.unwrap();
}

/// None of these is of a collection: nothing but the index has them.
#[tokio::test]
async fn a_rehash_moves_every_entry_by_itself() {
    for (engine, can_delete_cas) in [
        (LocalEngine::Redb, true),
        (LocalEngine::Files, true),
        (LocalEngine::Redb, false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut b = Bucket::new(dir.path(), engine);
        let c = cipher();
        let old = IndexHasher::get_or_create(&b, &c).await.unwrap();
        for index in INDEXES {
            index.claim_all(&b, &old).await;
        }
        let long = "l".repeat(1000);
        assert!(emails(&old).claim_once_typed(&b, &c, &77u64, &7u32).await.unwrap());
        assert!(emails(&old).claim_inline(&b, &c, &long, &1u32, &"v").await.unwrap());
        for _ in 0..2 {
            rebalance(&old, &b).await;
        }
        b.can_delete_cas = can_delete_cas;

        let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
        for (index, more) in INDEXES.into_iter().zip([2, 0, 0]) {
            let entries = VALUES.len() as u64 + more;
            for copied in [entries, 0] {
                let report = index.rehash(&b, &next).await.unwrap();
                assert!(report.is_complete(), "{index:?}: {report:?}");
                assert_eq!((report.checked, report.copied), (entries, copied), "{index:?}");
            }
            index.assert_has_all(&b, &old, "still").await;
        }
        let next = IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
        for index in INDEXES {
            index.assert_has_all(&b, &next, "moved").await;
            let report = index.clear(&b, &next).await.unwrap();
            assert!(report.is_complete(), "{index:?}: {report:?}");
            index.assert_has_all(&b, &next, "alone").await;
            assert!(list_all_keys(&b, &index.prefix(".h1")).await.unwrap().is_empty());
        }
        let typed = emails(&next).resolve_typed::<u32>(&b, &c, &77u64).await.unwrap().0;
        assert_eq!(typed, Some(7));
        let inline = emails(&next)
            .resolve_inline::<u32, String>(&b, &c, &long)
            .await
            .unwrap();
        assert_eq!(inline.as_deref(), Some("v"));

        // What was moved has its value as well, for the next one.
        let third = IndexHasher::begin_rehash(&b, &c).await.unwrap();
        for index in INDEXES {
            assert!(index.rehash(&b, &third).await.unwrap().is_complete());
            index.assert_has_all(&b, &third, "again").await;
        }
    }
}

/// Entries of a build from before they had their value: each is reported, whatever
/// is done with it, and none is deleted before the new index has it.
#[tokio::test]
async fn entries_without_their_value_are_reported_and_kept() {
    let dir = tempfile::tempdir().unwrap();
    let b = Bucket::new(dir.path(), LocalEngine::Redb);
    let c = cipher();
    let old = IndexHasher::get_or_create(&b, &c).await.unwrap();
    for index in INDEXES {
        // `bob`, which holds the same as `ana`, and `eve` are the old ones.
        for value in [1, 2] {
            let (value, id) = VALUES[value];
            index.claim(&b, &old, value, id).await;
        }
        assert_eq!(drop_values(&b, &c, &index.prefix(".h1")).await, 2);
        let without = index.entries(&b, ".h1").await;
        for value in [0, 3, 4] {
            let (value, id) = VALUES[value];
            index.claim(&b, &old, value, id).await;
        }

        let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
        for copied in [3, 0] {
            let report = index.rehash(&b, &next).await.unwrap();
            let mut without_value = report.without_value.kept().to_vec();
            without_value.sort();
            assert_eq!((report.checked, report.copied), (5, copied), "{index:?}");
            assert_eq!(without_value, without, "{index:?}");
            assert!(report.conflicts.is_empty() && report.skipped.is_empty() && !report.is_complete());
        }
        index.assert_has_all(&b, &old, "in use").await;
    }
    // The application claims one of them and forgets the other.
    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    for index in INDEXES {
        index.claim(&b, &next, "eve", 2).await;
    }
    let next = IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
    for index in INDEXES {
        let bob_and_ana = index.entries(&b, ".h1").await;
        // Run twice: what the first deletes must not make up for `bob`.
        for deleted in [3, 0] {
            let report = index.clear(&b, &next).await.unwrap();
            assert_eq!(
                (report.deleted, report.missing.total()),
                (deleted, 2),
                "{index:?}: {report:?}"
            );
            assert!(report.missing.iter().all(|key| bob_and_ana.contains(key)));
        }
        assert_eq!(index.find(&b, &old, "bob").await, Some(1), "{index:?}");
        index.claim(&b, &next, "bob", 1).await;
        let report = index.clear(&b, &next).await.unwrap();
        assert!(report.is_complete(), "{index:?}: {report:?}");
        index.assert_has_all(&b, &next, "in the end").await;
    }
}

#[tokio::test]
async fn an_interrupted_rehash_is_finished_by_the_next_run() {
    for index in INDEXES {
        for writes in 0..VALUES.len() as u32 {
            let dir = tempfile::tempdir().unwrap();
            let b = Bucket::new(dir.path(), LocalEngine::Redb);
            let old = IndexHasher::get_or_create(&b, &cipher()).await.unwrap();
            index.claim_all(&b, &old).await;
            let next = IndexHasher::begin_rehash(&b, &cipher()).await.unwrap();

            b.writes_left.store(writes, Ordering::SeqCst);
            assert!(index.rehash(&b, &next).await.is_err());
            b.writes_left.store(u32::MAX, Ordering::SeqCst);
            index.assert_has_all(&b, &old, "in use").await;
            assert_eq!(index.entries(&b, ".h1-2").await.len(), writes as usize);
            let next = IndexHasher::begin_rehash(&b, &cipher()).await.unwrap();
            let report = index.rehash(&b, &next).await.unwrap();
            assert!(report.is_complete(), "{report:?}");
            assert_eq!(report.copied, 5 - u64::from(writes));
            index.assert_has_all(&b, &next, "moved").await;
        }
    }
}

/// Objects under the index's prefix that aren't its entries, whoever wrote them.
#[tokio::test]
async fn what_is_not_an_entry_is_reported_and_not_moved() {
    let dir = tempfile::tempdir().unwrap();
    let b = Bucket::new(dir.path(), LocalEngine::Redb);
    let c = cipher();
    let old = IndexHasher::get_or_create(&b, &c).await.unwrap();
    let index = emails(&old);
    Index::Emails.claim_all(&b, &old).await;
    let mut expected = Vec::new();
    let mut forge = async |key: String, body: Vec<u8>| {
        assert_eq!(b.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
        expected.push(key);
    };
    // Written without the key, and moved there without it.
    forge(index.key("forged").unwrap(), b"forged".to_vec()).await;
    let sealed_for_ana = b.get(&index.key("ana").unwrap()).await.unwrap().0;
    forge(index.key("victim").unwrap(), sealed_for_ana.clone()).await;
    // With the key, but of another value than its name says.
    let elsewhere = index.key("elsewhere").unwrap();
    let of_ana = c.open(&index.key("ana").unwrap(), &sealed_for_ana).unwrap();
    let resealed = c.seal(&elsewhere, &of_ana, CompressionStrategy::None).unwrap();
    forge(elsewhere, resealed).await;
    let nested = "users.index/email/.h1/a/b.json".to_string();
    let sealed = c.seal(&nested, &of_ana, CompressionStrategy::None).unwrap();
    forge(nested, sealed).await;
    expected.sort();

    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    // The application gave one to somebody else already.
    assert!(emails(&next).claim_once(&b, &c, "joe", &8u32).await.unwrap());
    let report = emails(&next).rehash(&b, &c).await.unwrap();
    let mut skipped = report.skipped.kept().to_vec();
    skipped.sort();
    assert_eq!(skipped, expected);
    assert_eq!(report.conflicts, [index.key("joe").unwrap()]);
    assert_eq!((report.checked, report.copied), (9, 4));
    assert_eq!(emails(&next).resolve::<u32>(&b, &c, "joe").await.unwrap().0, Some(8));
    for value in ["forged", "victim", "elsewhere"] {
        assert_eq!(emails(&next).resolve::<u32>(&b, &c, value).await.unwrap().0, None);
    }
}

#[tokio::test]
async fn only_the_secret_of_the_rehash_under_way_is_moved_to() {
    let dir = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let b = Bucket::new(dir.path(), LocalEngine::Redb);
    let other = Bucket::new(elsewhere.path(), LocalEngine::Redb);
    let c = cipher();
    let old = IndexHasher::get_or_create(&b, &c).await.unwrap();
    IndexHasher::get_or_create(&other, &c).await.unwrap();
    let foreign = IndexHasher::begin_rehash(&other, &c).await.unwrap();
    for index in INDEXES {
        index.claim_all(&b, &old).await;
    }
    let refused = async |hasher: &IndexHasher| {
        let before = list_all_keys(&b, "").await.unwrap();
        for index in INDEXES {
            let error = index.rehash(&b, hasher).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
        }
        assert_eq!(list_all_keys(&b, "").await.unwrap(), before);
    };
    refused(&old).await;
    let abandoned = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    refused(&old).await;
    refused(&foreign).await;
    IndexHasher::abandon_rehash(&b, &c, &abandoned).await.unwrap();
    refused(&abandoned).await;
    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    refused(&abandoned).await;
    IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
    refused(&next).await;

    for segment in [Segment::Raw, Segment::Base64] {
        let error = SecondaryIndex::new("users.index", "email", segment.clone())
            .rehash(&b, &c)
            .await
            .unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput);
        let error = ShardedIndex::new("users.index", "nick", segment)
            .rehash(&b, &c)
            .await
            .unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput);
    }
}

/// That the rehash ended while the index was being moved. A sharded one looks at its
/// layout once more after that, and what happens then is as if it did afterwards.
fn assert_told(index: Index, result: Result<RehashReport>, at: &str) {
    match result {
        Err(error) => assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{at}: {error:#}"),
        Ok(report) => assert!(index == Index::Nicks && report.is_complete(), "{at}: {report:?}"),
    }
}

/// With `event` before each of the calls that `rehash` makes, one after another.
/// Whatever comes of that, no entry is lost and another try gets there.
async fn moves_whatever_happens(index: Index, event: Event, can_delete_cas: bool) {
    let c = cipher();
    for calls in 0.. {
        let at = format!("{index:?} {event:?} {can_delete_cas} {calls}");
        let dir = tempfile::tempdir().unwrap();
        let mut b = Bucket::new(dir.path(), LocalEngine::Redb);
        if !can_delete_cas {
            b = b.without_conditional_delete();
        }
        let old = IndexHasher::get_or_create(&b, &c).await.unwrap();
        index.claim_all(&b, &old).await;
        let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
        b.after(calls, event, index);
        let result = index.rehash(&b, &next).await;
        if !b.stop() {
            assert!(result.unwrap().is_complete(), "{at}");
            assert!(calls > 5, "{at}");
            return;
        }
        index.assert_has_all(&b, &old, &at).await;
        if result.is_ok() {
            index.assert_has_all(&b, &next, &at).await;
        }

        match event {
            Event::Claim => {
                // Seen by the listing or not, it is never lost: found by its value
                // once the secret changes, or listed with it.
                let moved = result.unwrap().checked == 6;
                assert_eq!(index.find(&b, &next, "late").await.is_some(), moved, "{at}");
                let next = IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
                for _ in 0..2 {
                    let report = index.clear(&b, &next).await.unwrap();
                    assert_eq!(report.is_complete(), moved, "{at}: {report:?}");
                    if let [key] = report.missing.kept() {
                        let plain = c.open(key, &b.get(key).await.unwrap().0).unwrap();
                        assert_eq!(HashedEntry::parse(&plain).unwrap().indexed, Some(&b"late"[..]), "{at}");
                        assert_eq!(index.find(&b, &old, "late").await, Some(9), "{at}");
                    } else {
                        assert!(moved, "{at}: {report:?}");
                    }
                }
            }
            Event::BeginRebalance | Event::Rebalance => {
                if let Err(error) = &result {
                    assert_eq!(ErrorKind::of(error), ErrorKind::Conflict, "{at}: {error:#}");
                }
                nicks(&old).complete_rebalance(&b, &c).await.unwrap();
                assert!(index.rehash(&b, &next).await.unwrap().is_complete(), "{at}");
                index.assert_has_all(&b, &next, &at).await;
            }
            Event::Abandon => {
                assert_told(index, result, &at);
                let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
                assert!(index.rehash(&b, &next).await.unwrap().is_complete(), "{at}");
                let next = IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
                assert!(index.clear(&b, &next).await.unwrap().is_complete(), "{at}");
                index.assert_has_all(&b, &next, &at).await;
            }
            // Too early, which is the caller's to avoid. Nothing is lost for it.
            Event::Complete => {
                assert_told(index, result, &at);
                let next = IndexHasher::open(&b, &c).await.unwrap();
                if index.find(&b, &next, "ana").await.is_none() {
                    assert!(index.clear(&b, &next).await.is_err(), "{at}");
                } else {
                    let report = index.clear(&b, &next).await.unwrap();
                    assert_eq!(report.deleted + report.missing.total() as u64, 5, "{at}: {report:?}");
                }
                for (value, id) in VALUES {
                    let found = index.find(&b, &next, value).await.or(index.find(&b, &old, value).await);
                    assert_eq!(found, Some(id), "{at} {value}");
                }
            }
            Event::RehashAll => unreachable!(),
        }
    }
}

#[tokio::test]
async fn a_claim_made_while_an_index_is_moved_is_not_lost() {
    for index in INDEXES {
        for can_delete_cas in [true, false] {
            moves_whatever_happens(index, Event::Claim, can_delete_cas).await;
        }
    }
}

#[tokio::test]
async fn a_rebalance_while_an_index_is_moved_loses_nothing() {
    moves_whatever_happens(Index::Nicks, Event::BeginRebalance, true).await;
    moves_whatever_happens(Index::Nicks, Event::Rebalance, true).await;
}

#[tokio::test]
async fn a_rehash_that_ends_while_an_index_is_moved_loses_nothing() {
    for index in INDEXES {
        moves_whatever_happens(index, Event::Abandon, true).await;
        moves_whatever_happens(index, Event::Complete, false).await;
    }
}

/// The hashed layout moves its claims from one shard to another while the clear
/// looks for them where they were.
#[tokio::test]
async fn a_rebalance_begun_while_a_sharded_index_is_cleared_loses_nothing() {
    let c = cipher();
    for (event, has_values) in [
        (Event::BeginRebalance, true),
        (Event::Rebalance, true),
        (Event::Rebalance, false),
    ] {
        for calls in 0.. {
            let at = format!("{event:?} {has_values} {calls}");
            let dir = tempfile::tempdir().unwrap();
            let b = Bucket::new(dir.path(), LocalEngine::Redb);
            let plain = ShardedIndex::new("users.index", "nick", Segment::Raw);
            for (value, id) in VALUES {
                assert!(plain.claim_once(&b, &c, value, &id).await.unwrap());
            }
            let first = IndexHasher::get_or_create(&b, &c).await.unwrap();
            Index::Nicks.claim_all(&b, &first).await;
            let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
            assert!(Index::Nicks.rehash(&b, &next).await.unwrap().is_complete());
            // Only the old secret has it, so a clear must leave it there.
            Index::Nicks.claim(&b, &first, "late", 9).await;
            if !has_values {
                assert_eq!(drop_values(&b, &c, &Index::Nicks.prefix(".h1")).await, 6);
            }
            let next = IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();

            b.after(calls, event, Index::Nicks);
            let result = Index::Nicks.clear(&b, &next).await;
            if !b.stop() {
                assert_eq!(result.unwrap().missing.total(), 1, "{at}");
                assert!(calls > 10, "{at}");
                break;
            }
            Index::Nicks.assert_has_all(&b, &next, &at).await;
            assert_eq!(Index::Nicks.find(&b, &first, "late").await, Some(9), "{at}");
            nicks(&next).complete_rebalance(&b, &c).await.unwrap();
            let report = Index::Nicks.clear(&b, &next).await.unwrap();
            assert_eq!(report.missing.total(), 1, "{at}: {report:?}");
            Index::Nicks.assert_has_all(&b, &next, &at).await;
            assert_eq!(Index::Nicks.find(&b, &first, "late").await, Some(9), "{at}");
            assert_eq!(plain.resolve::<u32>(&b, &c, "ana").await.unwrap().0, None, "{at}");
        }
    }
}

/// Its entries sort after those already listed, so the clear comes to them on a
/// later page without having known of that secret when it began.
#[tokio::test]
async fn a_whole_rehash_between_two_listing_pages_is_not_cleared() {
    let c = cipher();
    for index in INDEXES {
        for can_delete_cas in [true, false] {
            let mut saw_its_entries = false;
            for calls in 0.. {
                let at = format!("{index:?} {can_delete_cas} {calls}");
                let dir = tempfile::tempdir().unwrap();
                let mut b = Bucket::new(dir.path(), LocalEngine::Redb);
                b.can_delete_cas = can_delete_cas;
                let first = IndexHasher::get_or_create(&b, &c).await.unwrap();
                index.claim_all(&b, &first).await;
                let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
                assert!(index.rehash(&b, &next).await.unwrap().is_complete());
                let current = IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();

                b.after(calls, Event::RehashAll, index);
                let result = index.clear(&b, &current).await;
                if !b.stop() {
                    assert!(result.unwrap().is_complete(), "{at}");
                    break;
                }
                let newest = IndexHasher::open(&b, &c).await.unwrap();
                assert_eq!(newest.generation(), 3, "{at}");
                index.assert_has_all(&b, &newest, &at).await;
                if let Ok(report) = result {
                    assert!(
                        report.missing.is_empty() && report.conflicts.is_empty(),
                        "{at}: {report:?}"
                    );
                    saw_its_entries |= report.unconfirmed == VALUES.len() as u64;
                }
                let report = index.clear(&b, &newest).await.unwrap();
                assert!(report.is_complete(), "{at}: {report:?}");
                index.assert_has_all(&b, &newest, &at).await;
            }
            assert!(saw_its_entries, "{index:?}");
        }
    }
}

/// A backup has no index and no hash secret: the bucket it is restored to makes
/// both of its own, with the values, and can be rehashed like any other.
#[tokio::test]
async fn an_index_made_again_after_a_restore_can_be_moved() {
    let users = Collection::new("users");
    let c = cipher();
    let (dir, elsewhere) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let b = Bucket::new(dir.path(), LocalEngine::Redb);
    let restored = Bucket::new(elsewhere.path(), LocalEngine::Redb);
    for (name, id) in VALUES {
        assert_eq!(users.put(&b, &c, name, &id, None).await.unwrap(), Cas::Ok);
    }
    let hasher = IndexHasher::get_or_create(&b, &c).await.unwrap();
    Index::Emails.claim_all(&b, &hasher).await;
    let (from, to) = (Source::new(&b, &c), Destination::new(&restored, &c));
    backup_collection(from, to, &users, "b1", BackupOptions::default())
        .await
        .unwrap();
    let from = Source::new(&restored, &c);
    restore_collection(from, to, &users, "b1", RestoreOptions::default())
        .await
        .unwrap();
    assert!(list_all_keys(&restored, "users.index/").await.unwrap().is_empty());

    let first = IndexHasher::get_or_create(&restored, &c).await.unwrap();
    let report = emails(&first)
        .reindex(&restored, &c, &users, |name: &str, id: &u32| {
            Some((name.to_string(), *id))
        })
        .await
        .unwrap();
    assert_eq!(report.indexed, 5);
    let next = IndexHasher::begin_rehash(&restored, &c).await.unwrap();
    assert!(Index::Emails.rehash(&restored, &next).await.unwrap().is_complete());
    Index::Emails.assert_has_all(&restored, &next, "restored").await;
}

/// The one way left to make an entry that can't be moved.
#[tokio::test]
async fn an_entry_written_at_its_key_answers_and_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let b = Bucket::new(dir.path(), LocalEngine::Redb);
    let c = cipher();
    let old = IndexHasher::get_or_create(&b, &c).await.unwrap();
    let key = emails(&old).key("ana").unwrap();
    assert_eq!(put_json(&b, &key, &1u32, None, &c).await.unwrap(), Cas::Ok);
    assert_eq!(Index::Emails.find(&b, &old, "ana").await, Some(1));
    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    assert_eq!(
        emails(&next).rehash(&b, &c).await.unwrap().without_value,
        [key.as_str()]
    );

    // Through the index it gets its value.
    let etag = b.get(&key).await.unwrap().1;
    let written = emails(&old).put_raw(&b, &c, "ana", &1u32, etag.as_deref()).await;
    assert_eq!(written.unwrap(), Cas::Ok);
    assert!(emails(&next).rehash(&b, &c).await.unwrap().is_complete());
    assert_eq!(Index::Emails.find(&b, &next, "ana").await, Some(1));
}
