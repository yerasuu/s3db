//! What sweeps do about a delete when the records of the rewrites it needs are gone
//! or were never stored, and how long those records stay.

use crate::faulty::{Fault, Op};
use crate::migrate_deletes::{Bucket, New, Old, PLAIN, REENCRYPTED, Step, delete_during, records_at, with_keyring};
use s3db::ErrorKind;
use s3db::compat::{self, ApplyOptions, Step as Upgrade};
use s3db::gc::sweep;
use s3db::key_rotation::{KeyRing, reencrypt, rotate};
use s3db::{Backend, Cas, Collection, CompressionStrategy, GcConfig, GcReport, PurgeState, get_json, put_json};
use serde_json::Value;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const DAY_MS: u64 = 24 * 3600 * 1000;
const MIGRATED: &str = "people/.rewrites/";
const OTHER: Collection = Collection::new("other");

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

async fn sweep_of(bucket: &Bucket, collection: &Collection) -> GcReport {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = GcConfig::default().with_tombstone_retry_age(Duration::ZERO);
    sweep(bucket.b(), &bucket.cipher, collection, &config).await.unwrap()
}

/// Makes the records under `prefix` look `days` older.
async fn age_records(bucket: &Bucket, prefix: &str, days: u64) {
    for key in records_at(bucket.b(), prefix).await {
        age_record(bucket, prefix, &key, days).await;
    }
}

async fn age_record(bucket: &Bucket, prefix: &str, key: &str, days: u64) {
    let (b, cipher) = (bucket.b(), &bucket.cipher);
    let (record, _) = get_json::<Value>(b, key, cipher).await.unwrap();
    let stored_at: u64 = key[prefix.len()..].strip_suffix(".json").unwrap().parse().unwrap();
    let aged = format!("{prefix}{:020}.json", stored_at - days * DAY_MS);
    assert_eq!(put_json(b, &aged, &record, None, cipher).await.unwrap(), Cas::Ok);
    b.delete(key).await.unwrap().ensure_complete().unwrap();
}

/// Changes the only tombstone there is.
async fn edit_tombstone(bucket: &Bucket, edit: impl FnOnce(&mut Value)) {
    let [(key, _)] = bucket
        .b()
        .list_prefix("people/.deleted/")
        .await
        .unwrap()
        .try_into()
        .unwrap();
    let (mut tombstone, etag) = get_json::<Value>(bucket.b(), &key, &bucket.cipher).await.unwrap();
    edit(&mut tombstone);
    let stored = put_json(bucket.b(), &key, &tombstone, etag.as_deref(), &bucket.cipher).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
}

/// The process of the delete was stopped that long between reading the entry and
/// storing its tombstone.
async fn stopped_for(bucket: &Bucket, days: u64) {
    edit_tombstone(bucket, |tombstone| {
        tombstone["read_at_ms"] = (now_ms() - days * DAY_MS).into();
    })
    .await;
}

async fn state(bucket: &Bucket) -> PurgeState {
    let all = PLAIN.list_tombstones(bucket.b(), &bucket.cipher).await.unwrap();
    let [(_, tombstone)] = all.try_into().unwrap();
    tombstone.purge_state
}

async fn assert_in_doubt(bucket: &Bucket) {
    let report = sweep_of(bucket, &PLAIN).await;
    assert_eq!(
        (
            report.tombstones_retried,
            report.tombstones_purged_now,
            report.tombstones_in_doubt
        ),
        (1, 0, 1)
    );
    assert_eq!(state(bucket).await, PurgeState::Pending);
    assert!(exists(bucket).await);
}

async fn exists(bucket: &Bucket) -> bool {
    let read = PLAIN.get::<Value>(bucket.b(), &bucket.cipher, "a").await;
    read.unwrap().0.is_some()
}

/// `a` was rewritten twice while its delete was stopped for three days, and what was
/// recorded of that a day after it stopped is gone.
async fn late_delete(dir: &std::path::Path, steps: &'static [Step]) -> Bucket {
    let (bucket, _) = delete_during(dir, steps).await;
    // The sweep below isn't to see it: it hasn't been stored yet.
    let b = bucket.b();
    let (key, _) = b.list_prefix("people/.deleted/").await.unwrap().remove(0);
    let (tombstone, _) = get_json::<Value>(b, &key, &bucket.cipher).await.unwrap();
    b.delete(&key).await.unwrap().ensure_complete().unwrap();
    for prefix in [MIGRATED, REENCRYPTED] {
        age_records(&bucket, prefix, 2).await;
    }
    assert!(sweep_of(&bucket, &PLAIN).await.is_complete());
    for prefix in [MIGRATED, REENCRYPTED] {
        assert_eq!(records_at(b, prefix).await, Vec::<String>::new());
    }
    let stored = put_json(b, &key, &tombstone, None, &bucket.cipher).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    stopped_for(&bucket, 3).await;
    // Which is after the entry was created.
    let created = "people/.created/a.json";
    let (mut record, etag) = get_json::<Value>(b, created, &bucket.cipher).await.unwrap();
    record["created_at_ms"] = (now_ms() - 4 * DAY_MS).into();
    let stored = put_json(b, created, &record, etag.as_deref(), &bucket.cipher).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    bucket
}

const LATE: [&[Step]; 3] = [
    &[Step::Migrate, Step::MigrateAgain],
    &[Step::Reencrypt, Step::Reencrypt],
    &[Step::Migrate, Step::Reencrypt],
];

#[tokio::test]
async fn a_delete_recorded_once_the_records_are_gone_is_not_taken_for_done() {
    for steps in LATE {
        let dir = tempfile::tempdir().unwrap();
        let bucket = late_delete(dir.path(), steps).await;
        for _ in 0..2 {
            assert_in_doubt(&bucket).await;
        }
        // Whoever wanted it gone asks again.
        let deleted = PLAIN.delete(bucket.b(), &bucket.cipher, "a").await;
        assert_eq!(deleted.unwrap(), PurgeState::Purged, "{steps:?}");
        assert_eq!(sweep_of(&bucket, &PLAIN).await.tombstones_retried, 0);
        assert!(!exists(&bucket).await);
    }
}

/// Nothing tells it from the rewritten entry any more, so it must not go either.
#[tokio::test]
async fn a_value_written_over_the_entry_of_such_a_delete_stays() {
    for steps in LATE {
        let dir = tempfile::tempdir().unwrap();
        let bucket = late_delete(dir.path(), steps).await;
        let display = "Another".to_string();
        bucket.write("a", &New { display }).await;
        assert_in_doubt(&bucket).await;
        let restored = PLAIN.restore::<Old>(bucket.b(), &bucket.cipher, "a").await;
        let error = restored.err().unwrap_or_else(|| panic!("{steps:?}"));
        assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{:#}", error);
        assert_eq!(bucket.display("a").await.as_deref(), Some("Another"), "{steps:?}");
    }
}

/// It could only be created because it was gone.
#[tokio::test]
async fn such_a_delete_is_done_once_the_entry_was_created_again() {
    for steps in LATE {
        let dir = tempfile::tempdir().unwrap();
        let bucket = late_delete(dir.path(), steps).await;
        bucket
            .backend
            .delete("people/a.json")
            .await
            .unwrap()
            .ensure_complete()
            .unwrap();
        let display = "Another".to_string();
        bucket.write("a", &New { display }).await;
        assert_eq!(sweep_of(&bucket, &PLAIN).await.tombstones_purged_now, 1, "{steps:?}");
        assert_eq!(state(&bucket).await, PurgeState::Purged, "{steps:?}");
        assert_eq!(bucket.display("a").await.as_deref(), Some("Another"), "{steps:?}");
    }
}

/// The tombstone is from today, and the rewrites it needs from before.
#[tokio::test]
async fn a_delete_stopped_for_days_is_finished_while_the_records_are_there() {
    for steps in LATE {
        let dir = tempfile::tempdir().unwrap();
        let (bucket, ring) = delete_during(dir.path(), steps).await;
        for prefix in [MIGRATED, REENCRYPTED] {
            age_records(&bucket, prefix, 2).await;
        }
        stopped_for(&bucket, 3).await;
        assert!(reencrypt(bucket.b(), &ring, u64::MAX).await.unwrap().is_complete());
        let report = sweep_of(&bucket, &PLAIN).await;
        assert_eq!((report.tombstones_purged_now, report.tombstones_in_doubt), (1, 0));
        assert!(!exists(&bucket).await, "{steps:?}");
    }
}

#[tokio::test]
async fn a_tombstone_says_when_its_entry_was_last_read() {
    let dir = tempfile::tempdir().unwrap();
    let (bucket, _) = with_keyring(dir.path()).await;
    // The second read is the one that counts.
    bucket
        .backend
        .next(Op::Get, "people/a.json", Fault::After(Box::pin(async {})));
    let stopped = async { tokio::time::sleep(Duration::from_millis(80)).await };
    bucket
        .backend
        .next(Op::Get, "people/a.json", Fault::After(Box::pin(stopped)));
    PLAIN.delete(bucket.b(), &bucket.cipher, "a").await.unwrap();
    edit_tombstone(&bucket, |tombstone| {
        let time = |field: &str| tombstone[field].as_u64().unwrap();
        assert!(
            time("read_at_ms") + 80 <= time("deleted_at_ms") + 1,
            "{tombstone} doesn't count the time stopped"
        );
    })
    .await;
}

/// `a` as v0.7.1 leaves it when its delete isn't confirmed and a `reencrypt` rewrites
/// it and is killed.
async fn rewritten_by_v0_7_1(dir: &std::path::Path) -> Bucket {
    let (mut bucket, mut ring) = with_keyring(dir).await;
    bucket.delete_unconfirmed("a").await;
    let (b, cipher) = (bucket.b(), &bucket.cipher);
    let (key, _) = b.list_prefix("people/.deleted/").await.unwrap().remove(0);
    let (mut tombstone, _) = get_json::<Value>(b, &key, cipher).await.unwrap();
    for field in ["format", "name", "seen", "read_at_ms"] {
        tombstone.as_object_mut().unwrap().remove(field);
    }
    b.delete(&key).await.unwrap().ensure_complete().unwrap();
    let stored = put_json(b, "people/.deleted/a.json", &tombstone, None, cipher).await;
    assert_eq!(stored.unwrap(), Cas::Ok);

    rotate(b, &mut ring, "p2").await.unwrap();
    let cipher = ring.cipher().unwrap();
    let (sealed, etag) = b.get("people/a.json").await.unwrap();
    let plain = cipher.open("people/a.json", &sealed).unwrap();
    let resealed = cipher.seal("people/a.json", &plain, CompressionStrategy::None).unwrap();
    let stored = b.put_cas("people/a.json", resealed, etag.as_deref()).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    bucket.cipher = Arc::new(cipher);
    bucket
}

#[tokio::test]
async fn a_delete_whose_entry_v0_7_1_encrypted_again_is_not_taken_for_done() {
    for moved in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let bucket = rewritten_by_v0_7_1(dir.path()).await;
        if moved {
            let options = ApplyOptions::default().with_steps([Upgrade::MoveTombstones]);
            assert!(
                compat::apply(bucket.b(), &bucket.cipher, &options)
                    .await
                    .unwrap()
                    .is_complete()
            );
            assert!(bucket.b().get("people/.deleted/a.json").await.unwrap().1.is_none());
        }
        assert_in_doubt(&bucket).await;
        assert!(bucket.migrate().await.unwrap().is_clean());
        assert_in_doubt(&bucket).await;
        let deleted = PLAIN.delete(bucket.b(), &bucket.cipher, "a").await;
        assert_eq!(deleted.unwrap(), PurgeState::Purged);
        assert_eq!(sweep_of(&bucket, &PLAIN).await.tombstones_in_doubt, 0);
        assert!(!exists(&bucket).await);
        assert_eq!(state(&bucket).await, PurgeState::Purged);
    }
}

#[tokio::test]
async fn restoring_an_entry_that_v0_7_1_encrypted_again_settles_its_delete() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = rewritten_by_v0_7_1(dir.path()).await;
    PLAIN.restore::<Old>(bucket.b(), &bucket.cipher, "a").await.unwrap();
    assert_eq!(sweep_of(&bucket, &PLAIN).await.tombstones_retried, 0);
    assert!(exists(&bucket).await);
}

#[tokio::test]
async fn a_delete_of_v0_7_1_is_done_if_the_entry_is_clearly_another() {
    for created_again in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let bucket = rewritten_by_v0_7_1(dir.path()).await;
        let full_name = if created_again {
            bucket
                .backend
                .delete("people/a.json")
                .await
                .unwrap()
                .ensure_complete()
                .unwrap();
            "A" // as the deleted one
        } else {
            "Another"
        };
        let full_name = full_name.to_string();
        bucket.write("a", &Old { full_name }).await;
        assert_eq!(sweep_of(&bucket, &PLAIN).await.tombstones_purged_now, 1);
        assert_eq!(state(&bucket).await, PurgeState::Purged);
        assert!(exists(&bucket).await);
    }
}

#[tokio::test]
async fn a_sweep_removes_the_records_of_a_reencrypt() {
    let dir = tempfile::tempdir().unwrap();
    let (mut bucket, mut ring) = with_keyring(dir.path()).await;
    rotate(bucket.b(), &mut ring, "p2").await.unwrap();
    assert!(reencrypt(bucket.b(), &ring, u64::MAX).await.unwrap().is_complete());
    bucket.cipher = Arc::new(ring.cipher().unwrap());

    // A delete may still be on its way to storing its tombstone.
    assert!(sweep_of(&bucket, &PLAIN).await.is_complete());
    assert_eq!(records_at(bucket.b(), REENCRYPTED).await.len(), 1);

    age_records(&bucket, REENCRYPTED, 2).await;
    assert!(sweep_of(&bucket, &OTHER).await.is_complete());
    assert_eq!(records_at(bucket.b(), REENCRYPTED).await, Vec::<String>::new());
    // What it leaves is an object like any other to the rest of the crate.
    assert!(reencrypt(bucket.b(), &ring, u64::MAX).await.unwrap().is_complete());
}

/// Sweeps of one collection know nothing of the deletes of another.
#[tokio::test]
async fn a_sweep_keeps_the_records_that_a_delete_in_another_collection_needs() {
    let dir = tempfile::tempdir().unwrap();
    let (bucket, _) = delete_during(dir.path(), &[Step::Reencrypt, Step::Reencrypt]).await;
    age_records(&bucket, REENCRYPTED, 2).await;
    stopped_for(&bucket, 3).await;
    assert!(sweep_of(&bucket, &OTHER).await.is_complete());
    assert_eq!(records_at(bucket.b(), REENCRYPTED).await.len(), 2);

    // Listing everything is too much to do in every sweep.
    bucket.backend.next(Op::List, "", Fault::Fail);
    assert!(sweep_of(&bucket, &OTHER).await.is_complete());
    assert!(bucket.backend.has_faults(), "it listed the bucket again");

    assert_eq!(sweep_of(&bucket, &PLAIN).await.tombstones_purged_now, 1);
    assert!(!exists(&bucket).await);
}

/// Nothing goes before it is noted that it is gone.
#[tokio::test]
async fn records_stay_if_it_cannot_be_noted_that_they_go() {
    for prefix in [MIGRATED, REENCRYPTED] {
        let dir = tempfile::tempdir().unwrap();
        let (bucket, _) = delete_during(dir.path(), &[Step::Migrate, Step::Reencrypt]).await;
        assert_eq!(sweep_of(&bucket, &PLAIN).await.tombstones_purged_now, 1);
        age_records(&bucket, prefix, 2).await;
        let note = format!("{prefix}pruned.json");
        bucket.backend.next(Op::Put, &note, Fault::Fail);
        assert!(sweep_of(&bucket, &PLAIN).await.is_complete());
        assert!(!bucket.backend.has_faults());
        assert_eq!(records_at(bucket.b(), prefix).await.len(), 1, "{prefix}");
        assert!(sweep_of(&bucket, &PLAIN).await.is_complete());
        assert_eq!(records_at(bucket.b(), prefix).await, Vec::<String>::new(), "{prefix}");
    }
}

/// `a` was rewritten by a `reencrypt` that had stopped for two days between recording it
/// and writing it, and once more after that. Its delete had read it just before.
async fn rewritten_long_after_its_record(dir: &std::path::Path, steps: &'static [Step]) -> (Bucket, KeyRing) {
    let (bucket, ring) = delete_during(dir, steps).await;
    let first = records_at(bucket.b(), REENCRYPTED).await.remove(0);
    age_record(&bucket, REENCRYPTED, &first, 2).await;
    (bucket, ring)
}

const REWRITTEN_LATE: [&[Step]; 2] = [&[Step::Reencrypt, Step::Reencrypt], &[Step::Reencrypt, Step::Migrate]];

#[tokio::test]
async fn a_delete_of_an_entry_rewritten_long_after_its_record_is_finished() {
    for steps in REWRITTEN_LATE {
        let dir = tempfile::tempdir().unwrap();
        let (bucket, _) = rewritten_long_after_its_record(dir.path(), steps).await;
        let report = sweep_of(&bucket, &PLAIN).await;
        assert!(!exists(&bucket).await, "{steps:?}");
        assert_eq!((report.tombstones_purged_now, report.tombstones_in_doubt), (1, 0));
    }
}

/// Going by its age, no delete could need that record any more.
#[tokio::test]
async fn a_delete_of_such_an_entry_is_not_taken_for_done_without_the_record() {
    for steps in REWRITTEN_LATE {
        let dir = tempfile::tempdir().unwrap();
        let (bucket, _) = rewritten_long_after_its_record(dir.path(), steps).await;
        let before = records_at(bucket.b(), REENCRYPTED).await.len();
        assert!(sweep_of(&bucket, &OTHER).await.is_complete());
        assert_eq!(records_at(bucket.b(), REENCRYPTED).await.len(), before - 1);
        assert_in_doubt(&bucket).await;
    }
}

/// So a run that was stopped like that records it again.
#[tokio::test]
async fn a_rewrite_made_long_after_its_record_is_recorded_again() {
    const STOPPED: [&[Step]; 2] = [
        &[Step::ReencryptStopped, Step::Reencrypt],
        &[Step::ReencryptStopped, Step::Migrate],
    ];
    for steps in STOPPED {
        let dir = tempfile::tempdir().unwrap();
        let (bucket, _) = delete_during(dir.path(), steps).await;
        // Unless the second run has done so already.
        assert!(sweep_of(&bucket, &OTHER).await.is_complete());
        for key in records_at(bucket.b(), REENCRYPTED).await {
            let stored_at: u64 = key[REENCRYPTED.len()..].strip_suffix(".json").unwrap().parse().unwrap();
            assert!(now_ms() - stored_at < DAY_MS, "the first record is gone: {steps:?}");
        }
        let report = sweep_of(&bucket, &PLAIN).await;
        assert_eq!((report.tombstones_purged_now, report.tombstones_in_doubt), (1, 0));
        assert!(!exists(&bucket).await, "{steps:?}");
    }
}

/// What was recorded along with it and wasn't written yet, all at once and not one by one.
#[tokio::test]
async fn the_rewrites_after_it_are_recorded_again_before_they_are_made() {
    let dir = tempfile::tempdir().unwrap();
    let (bucket, _) = delete_during(dir.path(), &[Step::ReencryptStopped]).await;
    let mut names = Vec::new();
    for key in records_at(bucket.b(), REENCRYPTED).await {
        let (record, _) = get_json::<Value>(bucket.b(), &key, &bucket.cipher).await.unwrap();
        let rewrites = record["rewrites"].as_array().unwrap().iter();
        names.push(
            rewrites
                .map(|rewrite| rewrite["name"].as_str().unwrap().to_string())
                .collect::<Vec<_>>(),
        );
    }
    let [first, stopped_at, rest] = names.try_into().unwrap();
    assert!(first.contains(&"people/a.json".to_string()) && first.contains(&"people/b.json".to_string()));
    assert_eq!(stopped_at, ["people/a.json"]);
    assert_eq!(rest, ["people/b.json"]);
}

/// Nothing stored tells an equal value from the entry rewritten without a record, so the
/// delete stays in doubt rather than take somebody's value with it.
#[tokio::test]
async fn an_equal_value_encrypted_again_is_only_left_in_doubt() {
    let dir = tempfile::tempdir().unwrap();
    let steps = &[Step::Reencrypt, Step::WriteEqual, Step::Reencrypt];
    let (bucket, _) = rewritten_long_after_its_record(dir.path(), steps).await;
    assert!(sweep_of(&bucket, &OTHER).await.is_complete());
    assert_in_doubt(&bucket).await;
    PLAIN.restore::<Old>(bucket.b(), &bucket.cipher, "a").await.unwrap();
    assert_eq!(sweep_of(&bucket, &PLAIN).await.tombstones_retried, 0);
    assert!(exists(&bucket).await);
}

/// That records are gone is no reason to doubt what clearly is another value.
#[tokio::test]
async fn another_value_encrypted_again_stays_and_settles_such_a_delete() {
    let dir = tempfile::tempdir().unwrap();
    let (mut bucket, mut ring) = rewritten_long_after_its_record(dir.path(), REWRITTEN_LATE[0]).await;
    assert!(sweep_of(&bucket, &OTHER).await.is_complete());
    let full_name = "Another".to_string();
    bucket.write("a", &Old { full_name }).await;
    rotate(bucket.b(), &mut ring, "p9").await.unwrap();
    bucket.cipher = Arc::new(ring.cipher().unwrap());
    assert!(reencrypt(bucket.b(), &ring, u64::MAX).await.unwrap().is_complete());
    let report = sweep_of(&bucket, &PLAIN).await;
    assert_eq!((report.tombstones_purged_now, report.tombstones_in_doubt), (1, 0));
    assert!(exists(&bucket).await);
}
