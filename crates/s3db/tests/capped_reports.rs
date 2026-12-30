//! Anybody who can write to a bucket can leave any number of objects in it that no pass can read. The report of a pass
//! lists some of them and counts the rest, and the pass does its work all the same.

#![allow(deprecated)] // the `files` engine

use s3db::compat::{ApplyOptions, HashedIndex, Step, apply};
use s3db::gc::{GcConfig, sweep};
use s3db::key_rotation::{forget_key, get_or_create_keyring, reencrypt, rotate, scan_key_usage};
use s3db::ordinal::encode_u64;
use s3db::ttl::{ExpiryConfig, expire_due, set_expiry};
use s3db::{
    Backend, BatchOp, BatchOutcome, Blob, Capped, Cas, Cipher, Collection, FilesBackend, IndexHasher, LocalEngine,
    LocalParams, MIN_ORPHAN_PART_AGE, RedbBackend, SecondaryIndex, Segment, ShardedIndex, get_json, put_json,
};
use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, SystemTime};

const NOTES: Collection = Collection::new("notes");
/// How many entries a report keeps.
const KEPT: usize = 1000;
const DAMAGED: usize = KEPT + 3;

fn cipher() -> Cipher {
    Cipher::derive("a passphrase", &[5; 16]).unwrap()
}

fn bucket(dir: &Path) -> RedbBackend {
    RedbBackend::new(&LocalParams::new(dir.to_str().unwrap(), LocalEngine::Redb))
}

/// Leaves [`DAMAGED`] objects that nothing opens, each at what `key` gives.
async fn damage(b: &RedbBackend, key: impl Fn(usize) -> String) {
    let garbage = (0..DAMAGED).map(|at| BatchOp::put(key(at), b"garbage".to_vec(), None));
    let stored = b.as_atomic().unwrap().commit_batch(garbage.collect()).await.unwrap();
    assert!(matches!(stored, BatchOutcome::Applied), "{stored:?}");
}

/// Where the test knows that nothing is.
async fn put(b: &RedbBackend, key: &str, value: &str) {
    assert_eq!(put_json(b, key, &value, None, &cipher()).await.unwrap(), Cas::Ok);
}

#[track_caller]
fn assert_capped<T: std::fmt::Debug>(listed: &Capped<T>) {
    assert_eq!(listed.kept().len(), KEPT);
    assert_eq!((listed.total(), listed.omitted()), (DAMAGED as u64, 3));
    assert!(!listed.is_empty());
    // Nor does it show as a whole one where it is logged.
    assert!(format!("{listed:?}").ends_with("and 3 more]"));
}

#[tokio::test]
async fn a_reindex_counts_the_entries_that_it_does_not_list() {
    let dir = tempfile::tempdir().unwrap();
    let (b, c) = (bucket(dir.path()), cipher());
    damage(&b, |at| format!("notes/{at:05}.json")).await;
    let index = SecondaryIndex::new("idx", "title", Segment::Raw);
    put(&b, "notes/z.json", "title").await;
    let title = |name: &str, title: &String| [(title.clone(), name.to_string())];
    let report = index.reindex(&b, &c, &NOTES, title).await.unwrap();
    assert_capped(&report.unreadable);
    assert!(!report.is_complete());
    // It comes after all of them.
    assert_eq!(index.resolve::<String>(&b, &c, "title").await.unwrap().0.unwrap(), "z");
}

#[tokio::test]
async fn a_reindex_counts_the_conflicts_that_it_does_not_list() {
    let dir = tempfile::tempdir().unwrap();
    let (b, c) = (bucket(dir.path()), cipher());
    damage(&b, |at| format!("other/{at:05}.json")).await;
    let index = SecondaryIndex::new("idx", "title", Segment::Raw);
    assert!(index.claim_once(&b, &c, "taken", &"somebody").await.unwrap());
    put(&b, "notes/a.json", "taken").await;
    let same = |_: &str, title: &String| vec![(title.clone(), "me".to_string()); DAMAGED];
    let report = index.reindex(&b, &c, &NOTES, same).await.unwrap();
    assert_capped(&report.conflicts);
    assert!(!report.is_complete());
}

/// A sweep comes to one tombstone for each archived version of its name as well, and still counts it once.
#[tokio::test]
async fn a_gc_sweep_counts_each_tombstone_that_it_does_not_list_once() {
    let dir = tempfile::tempdir().unwrap();
    let (b, c) = (bucket(dir.path()), cipher());
    damage(&b, |at| format!("notes/.deleted/{at:05}.json")).await;
    for at in DAMAGED - 5..DAMAGED {
        for version in 1..3 {
            let archived = format!("notes/.history/{at:05}/{version}.json");
            put(&b, &archived, "old").await;
        }
    }
    let config = GcConfig::default().with_history_max_age(Some(Duration::ZERO));
    // The first one only writes down since when the versions are there.
    for _ in 0..2 {
        tokio::time::sleep(Duration::from_millis(5)).await;
        let report = sweep(&b, &c, &NOTES, &config).await.unwrap();
        assert_capped(&report.unreadable);
        assert!(!report.is_complete());
        assert_eq!(report.history_versions_pruned, 0);
    }
}

#[tokio::test]
async fn an_orphan_sweep_counts_the_blobs_that_it_does_not_list() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    damage(&b, |at| format!("files/.parts/.{at:05}/1-a/0")).await;
    let report = Blob::new("files")
        .sweep_all_orphan_parts(&b, &cipher(), MIN_ORPHAN_PART_AGE)
        .await
        .unwrap();
    assert_capped(&report.unreadable);
    assert!(!report.is_complete());
    assert_eq!(report.attempted, 0);
}

#[tokio::test]
async fn an_expiry_counts_the_failures_that_it_does_not_list() {
    let dir = tempfile::tempdir().unwrap();
    let hash = |at: usize| format!("{at:064x}");
    // Due in 1970, of names that nothing tells.
    let marker = |at| format!("notes/.expiry/{}/.by-hash/{}-{:016x}.json", encode_u64(1), hash(at), 1);
    let (b, c) = (bucket(dir.path()), cipher());
    damage(&b, marker).await;
    put(&b, "notes/a.json", "due").await;
    let due = SystemTime::now() - Duration::from_secs(60);
    set_expiry(&b, &c, &NOTES, "a", due).await.unwrap();
    let config = ExpiryConfig::default();
    let report = expire_due(&b, &c, &NOTES, SystemTime::now(), &config).await.unwrap();
    assert_capped(&report.failures);
    assert!(!report.is_complete());
    assert_eq!(report.expired, 1);
    assert_eq!(get_json::<String>(&b, "notes/a.json", &c).await.unwrap().1, None);
}

#[tokio::test]
async fn moving_an_index_counts_the_entries_that_it_does_not_list() {
    let dir = tempfile::tempdir().unwrap();
    let (b, c) = (bucket(dir.path()), cipher());
    damage(&b, |at| format!("idx/title/{at:05}.json")).await;
    let old = SecondaryIndex::new("idx", "title", Segment::Raw);
    assert!(old.claim_once(&b, &c, "z", &1u32).await.unwrap());
    let hasher = IndexHasher::get_or_create(&b, &c).await.unwrap();
    let new = SecondaryIndex::new("idx", "title", Segment::Hashed(hasher));

    let copied = new.copy_to_hashed(&b, &c, Segment::Raw, "z").await.unwrap();
    assert_capped(&copied.skipped);
    assert!(!copied.is_complete());
    assert_eq!(new.resolve::<u32>(&b, &c, "z").await.unwrap().0, Some(1));

    let index = HashedIndex::secondary(&new, Segment::Raw, b"z");
    let options = ApplyOptions::default()
        .with_steps([Step::HashIndexes])
        .with_hashed_indexes([index]);
    let applied = apply(&b, &c, &options).await.unwrap();
    assert_capped(&applied.unmigrated);
    assert!(!applied.is_complete());

    let cleared = new.clear_unhashed(&b, &c, Segment::Raw, "z").await.unwrap();
    assert_capped(&cleared.skipped);
    assert!(!cleared.is_complete());
    assert_eq!(cleared.deleted, 1);
}

#[tokio::test]
async fn a_rehash_counts_the_entries_that_it_does_not_list() {
    let dir = tempfile::tempdir().unwrap();
    let (b, c) = (bucket(dir.path()), cipher());
    IndexHasher::get_or_create(&b, &c).await.unwrap();
    damage(&b, |at| format!("idx/title/.h1/{at:064x}.json")).await;
    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    let index = SecondaryIndex::new("idx", "title", Segment::Hashed(next));
    let report = index.rehash(&b, &c).await.unwrap();
    assert_capped(&report.skipped);
    assert!(!report.is_complete());
}

/// The record without which the claims of a sharded index aren't found goes after the last of them. Whether any is left
/// has to be told by all of them.
#[tokio::test]
async fn an_epoch_record_stays_with_the_claims_that_are_not_listed() {
    let dir = tempfile::tempdir().unwrap();
    let (b, c) = (bucket(dir.path()), cipher());
    let old = ShardedIndex::new("idx", "title", Segment::Raw);
    assert!(old.claim_once(&b, &c, "z", &1u32).await.unwrap());
    old.begin_rebalance(&b, &c).await.unwrap();
    old.complete_rebalance(&b, &c).await.unwrap();
    let hasher = IndexHasher::get_or_create(&b, &c).await.unwrap();
    let new = ShardedIndex::new("idx", "title", Segment::Hashed(hasher));
    assert!(new.claim_once(&b, &c, "z", &1u32).await.unwrap());
    damage(&b, |at| format!("idx/title/00/{at:05}.json")).await;
    let cleared = new.clear_unhashed(&b, &c, Segment::Raw, "z").await.unwrap();
    // The record is one more.
    assert_eq!((cleared.skipped.total(), cleared.deleted), (DAMAGED as u64 + 1, 1));
    let record = b.get("idx/title/.shard-epoch.json").await.unwrap();
    assert!(record.1.is_some());
}

/// What a caller does after each run is right: nothing is left out for good.
#[tokio::test]
async fn what_a_report_omits_is_in_the_next_one() {
    let dir = tempfile::tempdir().unwrap();
    let (b, c) = (bucket(dir.path()), cipher());
    damage(&b, |at| format!("notes/{at:05}.json")).await;
    let index = SecondaryIndex::new("idx", "title", Segment::Raw);
    let title = |name: &str, title: &String| [(title.clone(), name.to_string())];
    let report = index.reindex(&b, &c, &NOTES, title).await.unwrap();
    let listed: Vec<String> = report.unreadable.iter().map(|left| left.key.clone()).collect();
    b.delete_many(&listed).await.unwrap().ensure_complete().unwrap();
    let report = index.reindex(&b, &c, &NOTES, title).await.unwrap();
    assert_eq!((report.unreadable.total(), report.unreadable.omitted()), (3, 0));
}

#[tokio::test]
async fn a_key_is_neither_unused_nor_forgotten_over_objects_that_are_not_listed() {
    let dir = tempfile::tempdir().unwrap();
    let b = bucket(dir.path());
    let mut ring = get_or_create_keyring(&b, "first", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    rotate(&b, &mut ring, "second").await.unwrap();
    damage(&b, |at| format!("notes/{at:05}.json")).await;

    let usage = scan_key_usage(&b, &ring, &old, "").await.unwrap();
    assert_capped(&usage.unreadable);
    assert_eq!(usage.still_encrypted_under_this_key, 0);
    assert!(!usage.is_unused());
    let refused = forget_key(&b, &ring, &old).await.unwrap_err();
    assert!(format!("{refused:#}").contains("1003 can't be read"), "{refused:#}");

    let report = reencrypt(&b, &ring, u64::MAX).await.unwrap();
    assert_capped(&report.unreadable);
    assert!(!report.is_complete());
}

#[tokio::test]
async fn a_counter_check_counts_the_keys_that_it_does_not_list() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("notes")).unwrap();
    for at in 0..DAMAGED {
        std::fs::write(dir.path().join(format!("notes/{at:05}")), "v").unwrap();
    }
    let b = FilesBackend::new(&LocalParams::new(dir.path().to_str().unwrap(), LocalEngine::Files));
    let found = b.check_counters().await.unwrap();
    assert_capped(&found.missing);
    assert_eq!(found.missing.kept()[0], "notes/00000");
    assert!(!found.is_clean());
    // All of them are repaired, listed or not.
    assert_capped(&b.repair_counters().await.unwrap().missing);
    assert!(b.check_counters().await.unwrap().is_clean());
}
