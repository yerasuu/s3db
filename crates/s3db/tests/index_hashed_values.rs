//! A hashed index entry holds the value it is of, sealed with the rest, and one
//! written before it did is still read, released and brought up to date.

#![allow(deprecated)] // LocalEngine::Files, a store without transactions of its own.

mod hashed_entries;

use hashed_entries::drop_values;
use s3db::compat::{CheckOptions, Issue, Severity, check};
use s3db::index_hash::{HashedEntry, VALUE_BLOCK};
use s3db::key_rotation::{forget_key, get_or_create_keyring, reencrypt, rotate, scan_key_usage};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, Entity, ErrorKind, INDEX_HASH_KEY, IndexHasher, LocalBackend,
    LocalEngine, LocalParams, MAX_OBJECT_BYTES, MultiIndex, SecondaryIndex, Segment, ShardedIndex, get_json,
    list_all_keys, put_json, run_update, txn,
};
use std::collections::HashMap;
use std::path::Path;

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

const EMAIL: &str = "ana@example.org";
const USERS: Collection = Collection::new("users");

fn local(root: &Path, engine: LocalEngine) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(root.to_string_lossy().into_owned(), engine))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[9; 32], CipherAlgorithm::default())
}

async fn hashed(backend: &dyn Backend, cipher: &Cipher) -> Segment {
    Segment::Hashed(IndexHasher::get_or_create(backend, cipher).await.unwrap())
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

async fn plain(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Vec<u8> {
    cipher.open(key, &backend.get(key).await.unwrap().0).unwrap()
}

/// The value that the entry at `key` says it is of.
async fn value_at(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Option<Vec<u8>> {
    let plain = plain(backend, cipher, key).await;
    HashedEntry::parse(&plain).unwrap().indexed.map(<[u8]>::to_vec)
}

/// Stored for good: changing this makes entries that are out there unreadable.
#[tokio::test]
async fn the_stored_form_is_the_documented_one() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path(), LocalEngine::Redb);
    let c = cipher();
    let index = emails(&hashed(&b, &c).await);
    assert!(index.claim_once(&b, &c, "ana", &7u32).await.unwrap());

    let mut expected = vec![0xc1, 2, 0, 0, 0, 3];
    expected.extend(b"ana");
    expected.resize(6 + 256, 0);
    expected.push(7);
    let stored = plain(&b, &c, &index.key("ana").unwrap()).await;
    assert_eq!(stored, expected);

    let entry = HashedEntry::parse(&stored).unwrap();
    assert_eq!((entry.indexed, entry.stored), (Some(&b"ana"[..]), &[7u8][..]));
    let shown = format!("{entry:?}");
    assert!(!shown.contains("ana") && !shown.contains("97"), "{shown}");
    let old = HashedEntry::parse(&[7]).unwrap();
    assert_eq!((old.indexed, old.stored), (None, &[7u8][..]));
}

/// Sizes are listed next to the names.
#[tokio::test]
async fn the_size_of_an_entry_does_not_show_how_long_its_value_is() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path(), LocalEngine::Redb);
    let c = cipher();
    let index = emails(&hashed(&b, &c).await);
    let mut sizes = Vec::new();
    for len in [1, 20, VALUE_BLOCK, VALUE_BLOCK + 1] {
        let raw = "x".repeat(len);
        assert!(index.claim_once(&b, &c, &raw, &1u32).await.unwrap());
        sizes.push(b.get(&index.key(&raw).unwrap()).await.unwrap().0.len());
    }
    assert_eq!((sizes[0], sizes[1]), (sizes[2], sizes[2]));
    assert_eq!(sizes[3], sizes[0] + VALUE_BLOCK);
}

#[tokio::test]
async fn the_value_takes_nothing_from_the_limit_of_what_is_stored() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path(), LocalEngine::Files);
    let c = cipher();
    let segment = hashed(&b, &c).await;
    let index = emails(&segment);
    // With the five bytes that MessagePack puts before a text of this length.
    let largest = "x".repeat(MAX_OBJECT_BYTES - 5);
    let value = "v".repeat(1000);
    assert!(index.claim_once(&b, &c, &value, &largest).await.unwrap());
    roles(&segment).add(&b, &c, &value, "ana", &largest).await.unwrap();
    assert!(nicks(&segment).claim_once(&b, &c, &value, &largest).await.unwrap());
    let op = index.put_op("another", &largest, None).unwrap();
    // The record of that transaction doesn't fit, but not for what the entry has.
    assert!(run_update(&b, &c, vec![op]).await.is_err());
    assert_eq!(
        index.resolve::<String>(&b, &c, &value).await.unwrap().0,
        Some(largest.clone())
    );

    let too_long = "v".repeat(MAX_OBJECT_BYTES + 1);
    for refused in [
        index.claim_once(&b, &c, &too_long, &1u32).await.unwrap_err(),
        nicks(&segment).claim_once(&b, &c, &too_long, &1u32).await.unwrap_err(),
        roles(&segment).add_member(&b, &c, &too_long, "ana").await.unwrap_err(),
        index.claim_op(&too_long, &1u32).unwrap_err(),
    ] {
        assert_eq!(ErrorKind::of(&refused), ErrorKind::InvalidInput);
    }
}

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize, Entity)]
#[entity(collection = "users")]
struct User {
    #[entity(key)]
    id: String,
    #[entity(index(segment = "hashed"))]
    email: String,
}

/// Whatever writes an entry, it has its value, on a store with transactions of
/// its own and on one without.
#[tokio::test]
async fn every_way_to_write_an_entry_stores_its_value() {
    for engine in [LocalEngine::Redb, LocalEngine::Files] {
        let dir = tempfile::tempdir().unwrap();
        let b = local(dir.path(), engine);
        let c = cipher();
        let segment = hashed(&b, &c).await;
        let Segment::Hashed(hasher) = &segment else {
            unreachable!()
        };
        let (index, members) = (emails(&segment), roles(&segment));

        assert!(index.claim_once(&b, &c, "once", &1u32).await.unwrap());
        assert!(index.claim_inline(&b, &c, "inline", &1u32, &2u32).await.unwrap());
        index.claim_best_effort(&b, &c, "effort", &1u32).await;
        assert!(
            index
                .claim_self_healing(&b, &c, "once", &2u32, |_| async { Ok(false) })
                .await
                .unwrap()
        );
        assert!(index.claim_once_typed(&b, &c, &5u64, &1u32).await.unwrap());
        assert_eq!(index.put_raw(&b, &c, "raw", &1u32, None).await.unwrap(), Cas::Ok);
        let ana = User {
            id: "ana".into(),
            email: EMAIL.into(),
        };
        // An `IpAddr` is stored in one form in JSON and in another in MessagePack.
        let ip: std::net::IpAddr = "10.0.0.1".parse().unwrap();
        let ops = vec![
            ana.email_claim_op(hasher).unwrap().unwrap(),
            index.claim_op("ip", &ip).unwrap(),
            members.add_op("admin", "ana", &3u32).unwrap(),
        ];
        assert_eq!(txn::run(&b, &c, ops).await.unwrap(), Cas::Ok);
        let etag = index.resolve::<u32>(&b, &c, "raw").await.unwrap().1;
        let ops = vec![
            index.put_op("raw", &9u32, etag.as_deref()).unwrap(),
            index.put_op("new", &ip, None).unwrap(),
            members.put_op("admin", "eve", &4u32, None).unwrap(),
        ];
        assert!(run_update(&b, &c, ops).await.unwrap().is_committed());

        let mut found = Vec::new();
        for raw in ["once", "inline", "effort", "raw", EMAIL, "ip", "new"] {
            let key = index.key(raw).unwrap();
            assert_eq!(value_at(&b, &c, &key).await.as_deref(), Some(raw.as_bytes()), "{raw}");
            found.push(key);
        }
        let typed = index.key_typed(&5u64);
        assert_eq!(value_at(&b, &c, &typed).await.unwrap(), 5u64.to_be_bytes());
        for member in ["ana", "eve"] {
            let key = members.entry_key("admin", member).unwrap();
            assert_eq!(value_at(&b, &c, &key).await.as_deref(), Some(&b"admin"[..]));
        }
        let hashed_keys = list_all_keys(&b, "users.index/").await.unwrap();
        assert_eq!(hashed_keys.len(), found.len() + 3, "{hashed_keys:?}");

        // Each reads back as what was stored, by its key too.
        assert_eq!(index.resolve::<u32>(&b, &c, "raw").await.unwrap().0, Some(9));
        for raw in ["ip", "new"] {
            assert_eq!(
                index.resolve::<Option<std::net::IpAddr>>(&b, &c, raw).await.unwrap().0,
                Some(Some(ip))
            );
        }
        assert_eq!(members.payload::<u32>(&b, &c, "admin", "eve").await.unwrap(), Some(4));
        let by_key = get_json::<u32>(&b, &index.key("raw").unwrap(), &c).await.unwrap().0;
        assert_eq!(by_key, 9);
        assert_eq!(User::find_by_email(&b, &c, hasher, EMAIL).await.unwrap(), None);
        assert_eq!(ana.put(&b, &c, None).await.unwrap(), Cas::Ok);
        assert_eq!(User::find_by_email(&b, &c, hasher, EMAIL).await.unwrap(), Some(ana));
    }
}

crate::not_over_ballots! {
    "S3 has no native transaction",
#[tokio::test]
async fn a_row_and_its_pointer_are_written_with_the_value() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path(), LocalEngine::Redb);
    let c = cipher();
    let index = emails(&hashed(&b, &c).await);
    let users = USERS;
    let row = s3db::atomic::RowPut::new(&users, "ana", &1u32, None);
    let pointer = s3db::atomic::PointerPut::new(&index, EMAIL, &"ana", None);
    let outcome = s3db::put_with_index(&b, &c, row, pointer).await.unwrap();
    assert_eq!(outcome, s3db::BatchOutcome::Applied);
    let key = index.key(EMAIL).unwrap();
    assert_eq!(value_at(&b, &c, &key).await.as_deref(), Some(EMAIL.as_bytes()));
}
}

/// An index that isn't hashed stores what every release stored.
#[tokio::test]
async fn the_entries_of_other_segments_did_not_change() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path(), LocalEngine::Files);
    let c = cipher();
    for segment in [Segment::Raw, Segment::Base64] {
        let index = emails(&segment);
        assert!(index.claim_once(&b, &c, "ana", &7u32).await.unwrap());
        assert_eq!(plain(&b, &c, &index.key("ana").unwrap()).await, [7]);
        let ops = vec![index.claim_op("op", &7u32).unwrap()];
        assert_eq!(txn::run(&b, &c, ops).await.unwrap(), Cas::Ok);
        assert_eq!(plain(&b, &c, &index.key("op").unwrap()).await, [7]);
        index.release(&b, "ana").await.unwrap();
        index.release(&b, "op").await.unwrap();
    }
}

#[tokio::test]
async fn entries_without_their_value_go_on_working() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path(), LocalEngine::Redb);
    let c = cipher();
    let segment = hashed(&b, &c).await;
    let (index, members, sharded) = (emails(&segment), roles(&segment), nicks(&segment));
    // As a build of v0.8.0 from before the value wrote them.
    for raw in ["ana", "eve"] {
        assert_eq!(
            put_json(&b, &index.key(raw).unwrap(), &1u32, None, &c).await.unwrap(),
            Cas::Ok
        );
        let member = members.entry_key("admin", raw).unwrap();
        assert_eq!(put_json(&b, &member, &(), None, &c).await.unwrap(), Cas::Ok);
        assert!(sharded.claim_once(&b, &c, raw, &1u32).await.unwrap());
    }
    assert_eq!(drop_values(&b, &c, "users.index/").await, 2);

    assert!(!index.claim_once(&b, &c, "ana", &2u32).await.unwrap());
    assert!(!sharded.claim_once(&b, &c, "ana", &2u32).await.unwrap());
    // Moved between shards as they are, next to one that has its value.
    assert!(sharded.claim_once(&b, &c, "joe", &3u32).await.unwrap());
    for _ in 0..3 {
        sharded.begin_rebalance(&b, &c).await.unwrap();
        sharded.complete_rebalance(&b, &c).await.unwrap();
    }
    let mut values = Vec::new();
    for key in list_all_keys(&b, "users.index/nick/").await.unwrap() {
        if !key.ends_with("/.shard-epoch.json") {
            values.extend(value_at(&b, &c, &key).await);
        }
    }
    assert_eq!(values, [b"joe"]);
    for (raw, id) in [("ana", 1), ("joe", 3)] {
        assert_eq!(sharded.resolve::<u32>(&b, &c, raw).await.unwrap().0, Some(id));
    }
    assert_eq!(index.resolve::<u32>(&b, &c, "ana").await.unwrap().0, Some(1));
    assert_eq!(members.members(&b, &c, "admin").await.unwrap(), ["ana", "eve"]);

    assert!(index.release_if_held_by(&b, &c, "ana", &1u32).await.unwrap());
    sharded.release(&b, &c, "ana").await.unwrap();
    members.remove(&b, "admin", "ana").await.unwrap();
    assert_eq!(index.resolve::<u32>(&b, &c, "ana").await.unwrap().0, None);
    assert_eq!(sharded.resolve::<u32>(&b, &c, "ana").await.unwrap().0, None);
    assert_eq!(members.members(&b, &c, "admin").await.unwrap(), ["eve"]);
}

/// What the check finds, the reindex of each index mends, and leaves the etag of
/// the entries that needed nothing.
#[tokio::test]
async fn a_reindex_gives_the_entries_their_value() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path(), LocalEngine::Redb);
    let c = cipher();
    let segment = hashed(&b, &c).await;
    let (index, members, sharded) = (emails(&segment), roles(&segment), nicks(&segment));
    for name in ["ana", "eve"] {
        assert_eq!(USERS.put(&b, &c, name, &name.to_string(), None).await.unwrap(), Cas::Ok);
        assert!(index.claim_once(&b, &c, name, &name).await.unwrap());
        assert!(sharded.claim_once(&b, &c, name, &name).await.unwrap());
        members.add_member(&b, &c, name, name).await.unwrap();
    }
    sharded.begin_rebalance(&b, &c).await.unwrap();
    sharded.complete_rebalance(&b, &c).await.unwrap();
    let without_value = async || {
        let report = check(&b, Some(&c), &CheckOptions::default()).await.unwrap();
        assert_eq!(report.of(Issue::UnreadableRecords).count(), 0, "{report:?}");
        assert!(report.is_clean(), "{report:?}");
        let found = report.of(Issue::HashedWithoutValue).next().cloned();
        found.map_or(0, |found| {
            assert_eq!(found.severity, Severity::Info);
            found.count
        })
    };
    assert_eq!(without_value().await, 0);
    let untouched = b.get(&index.key("eve").unwrap()).await.unwrap().1;
    let key = index.key("ana").unwrap();
    assert_eq!(drop_values(&b, &c, &key).await, 1);
    for prefix in ["users.index/role/.h1/", "users.index/nick/.h1/"] {
        let keys = list_all_keys(&b, prefix).await.unwrap();
        for key in keys.iter().filter(|key| !key.contains("/.shard-epoch")) {
            assert_eq!(drop_values(&b, &c, key).await, 1);
        }
    }
    assert_eq!(without_value().await, 5);

    let report = index
        .reindex(&b, &c, &USERS, |name: &str, _: &String| {
            Some((name.to_string(), name.to_string()))
        })
        .await
        .unwrap();
    assert_eq!((report.indexed, report.conflicts.total()), (2, 0));
    let report = sharded
        .reindex(&b, &c, &USERS, |name: &str, _: &String| {
            Some((name.to_string(), name.to_string()))
        })
        .await
        .unwrap();
    assert!(report.is_complete(), "{report:?}");
    let report = members
        .reindex(&b, &c, &USERS, |name: &str, _: &String| {
            Some((name.to_string(), name.to_string(), ()))
        })
        .await
        .unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(without_value().await, 0);
    assert_eq!(value_at(&b, &c, &key).await.as_deref(), Some(&b"ana"[..]));
    assert_eq!(b.get(&index.key("eve").unwrap()).await.unwrap().1, untouched);
    assert_eq!(
        sharded.resolve::<String>(&b, &c, "eve").await.unwrap().0.unwrap(),
        "eve"
    );
}

/// Those of a copy made before entries had it get it from another copy.
#[tokio::test]
async fn another_copy_gives_the_entries_their_value() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path(), LocalEngine::Redb);
    let c = cipher();
    let old = emails(&Segment::Raw);
    let new = emails(&hashed(&b, &c).await);
    for raw in ["ana@x", "eve@x"] {
        assert!(old.claim_once(&b, &c, raw, &1u32).await.unwrap());
    }
    let report = new.copy_to_hashed(&b, &c, Segment::Raw, "ana@x").await.unwrap();
    assert_eq!(report.copied, 2);
    assert_eq!(drop_values(&b, &c, "users.index/email/.h1/").await, 2);
    for copied in [2, 0] {
        let report = new.copy_to_hashed(&b, &c, Segment::Raw, "ana@x").await.unwrap();
        assert!(report.is_complete() && report.copied == copied, "{report:?}");
    }
    let key = new.key("eve@x").unwrap();
    assert_eq!(value_at(&b, &c, &key).await.as_deref(), Some(&b"eve@x"[..]));
}

/// The value is under the data key like the rest of the entry, so a rotation
/// can't leave it behind: until it is moved the old key is in use.
#[tokio::test]
async fn a_key_rotation_takes_the_values_along() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path(), LocalEngine::Redb);
    let mut ring = get_or_create_keyring(&b, "first passphrase", &HashMap::new())
        .await
        .unwrap();
    let old_cipher = ring.cipher().unwrap();
    let old_key = ring.active_key_id().to_string();
    let segment = hashed(&b, &old_cipher).await;
    let (index, sharded) = (emails(&segment), nicks(&segment));
    assert!(index.claim_once(&b, &old_cipher, EMAIL, &1u32).await.unwrap());
    assert!(sharded.claim_once(&b, &old_cipher, EMAIL, &1u32).await.unwrap());
    roles(&segment)
        .add_member(&b, &old_cipher, "admin", "ana")
        .await
        .unwrap();

    rotate(&b, &mut ring, "second passphrase").await.unwrap();
    let usage = scan_key_usage(&b, &ring, &old_key, "").await.unwrap();
    // The three entries and the hash secret.
    assert_eq!(usage.still_encrypted_under_this_key, 4, "{usage:?}");
    assert!(forget_key(&b, &ring, &old_key).await.is_err());
    assert!(reencrypt(&b, &ring, u64::MAX).await.unwrap().is_complete());
    forget_key(&b, &ring, &old_key).await.unwrap();
    ring.forget_retired(&old_key);

    let c = ring.cipher().unwrap();
    for key in list_all_keys(&b, "users.index/").await.unwrap() {
        assert!(old_cipher.open(&key, &b.get(&key).await.unwrap().0).is_err());
        assert!(value_at(&b, &c, &key).await.is_some(), "{key}");
    }
    assert!(
        old_cipher
            .open(INDEX_HASH_KEY, &b.get(INDEX_HASH_KEY).await.unwrap().0)
            .is_err()
    );
    assert_eq!(sharded.resolve::<u32>(&b, &c, EMAIL).await.unwrap().0, Some(1));
}

/// Sealed with the key, so authentic, and still not in a form this crate writes.
#[tokio::test]
async fn an_entry_that_says_wrong_what_it_holds_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path(), LocalEngine::Redb);
    let c = cipher();
    let index = emails(&hashed(&b, &c).await);
    let key = index.key("ana").unwrap();
    let mut short = vec![0xc1, 2, 0, 0, 0, 3];
    short.extend([0; 255]);
    let mut empty = vec![0xc1, 2, 0, 0, 0, 0];
    empty.extend([0; 300]);
    let longest = vec![0xc1, 2, 0xff, 0xff, 0xff, 0xff, 1];
    for damaged in [vec![0xc1], vec![0xc1, 2], vec![0xc1, 9, 7], short, empty, longest] {
        assert_eq!(
            ErrorKind::of(&HashedEntry::parse(&damaged).unwrap_err()),
            ErrorKind::Corrupt
        );
        let etag = b.get(&key).await.unwrap().1;
        let sealed = c.seal(&key, &damaged, s3db::CompressionStrategy::None).unwrap();
        assert_eq!(b.put_cas(&key, sealed, etag.as_deref()).await.unwrap(), Cas::Ok);
        let error = index.resolve::<u32>(&b, &c, "ana").await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{damaged:?}");
        assert!(!index.claim_once(&b, &c, "ana", &1u32).await.unwrap());
        let report = check(&b, Some(&c), &CheckOptions::default()).await.unwrap();
        assert_eq!(report.of(Issue::UnreadableRecords).count(), 1);
    }
    index.release(&b, "ana").await.unwrap();
    assert!(index.claim_once(&b, &c, "ana", &1u32).await.unwrap());
}
