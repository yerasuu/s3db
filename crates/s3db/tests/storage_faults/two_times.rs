//! A version with a time under both keys one can have, of which the usual one can't
//! be read.

use crate::faulty::{Fault, Faulty, Op, Unconditional};
use crate::history_undated::{
    HOUR, UNREADABLE, WIDGETS, back_up, exists, overwrite, overwritten, put, remove, seen, sweep_older_than, tick,
    time_key, time_of, unreadable, value_key,
};
use s3db::backup::{Destination, RestoreOptions, Source, restore_collection};
use s3db::{Backend, Cas, Cipher, ReadSnapshot, put_json};
use serde_json::{Value, json};
use std::time::Duration;

const NEWER: &str = "newer format";

fn short_key(version: &str) -> String {
    time_key(version).replace(".meta.json", ".time")
}

/// Gives `version` its own time at the short key, and `what` at the usual one.
async fn spoil_usual(backend: &dyn Backend, cipher: &Cipher, version: &str, what: &str) {
    let usual = time_key(version);
    let (record, _) = s3db::get_json::<Value>(backend, &usual, cipher).await.unwrap();
    let moved = put_json(backend, &short_key(version), &record, None, cipher).await;
    assert_eq!(moved.unwrap(), Cas::Ok);
    overwrite(backend, &usual, unreadable(what, cipher, &usual)).await;
}

fn damaged() -> impl Iterator<Item = &'static str> {
    UNREADABLE.into_iter().filter(|what| *what != NEWER)
}

#[tokio::test]
async fn a_damaged_usual_time_gives_way_to_the_short_one() {
    for what in damaged() {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let backend = backend.as_ref();
        assert_eq!(put(backend, &cipher, 1).await.unwrap(), Cas::Ok);
        tick().await;
        let snapshot = ReadSnapshot::open(backend, &cipher, HOUR).await.unwrap();
        tick().await;
        let version = backend.get("widgets/a.json").await.unwrap().1.unwrap();
        assert_eq!(put(backend, &cipher, 2).await.unwrap(), Cas::Ok);
        let archived_at = time_of(backend, &cipher, &version).await;
        assert!(archived_at.is_some());
        spoil_usual(backend, &cipher, &version, what).await;

        assert_eq!(time_of(backend, &cipher, &version).await, archived_at, "{what}");
        assert_eq!(seen(&snapshot, backend, &cipher).await, Some(1), "{what}");
        snapshot.close(backend).await.unwrap();

        let report = sweep_older_than(backend, &cipher, Duration::ZERO).await;
        assert_eq!(report.history_versions_pruned, 1, "{what}");
        assert!(!exists(backend, &value_key(&version)).await, "{what}");
        // Of a version that is gone, so it doesn't matter what it said.
        assert!(!exists(backend, &time_key(&version)).await, "{what}");
        assert!(!exists(backend, &short_key(&version)).await, "{what}");
        let next = sweep_older_than(backend, &cipher, Duration::ZERO).await;
        assert_eq!(next, s3db::GcReport::default(), "{what}");
    }
}

/// As a sweep leaves them that dies right after deleting the version.
#[tokio::test]
async fn both_times_go_when_their_version_is_gone_already() {
    for what in damaged() {
        for conditional in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            let version = overwritten(backend.as_ref(), &cipher).await;
            spoil_usual(backend.as_ref(), &cipher, &version, what).await;
            remove(backend.as_ref(), &value_key(&version)).await;

            let young = sweep_older_than(backend.as_ref(), &cipher, HOUR).await;
            assert_eq!(young, s3db::GcReport::default(), "{what}");
            assert!(exists(backend.as_ref(), &time_key(&version)).await, "{what}");
            let store = Unconditional(backend.clone());
            let store: &dyn Backend = if conditional { backend.as_ref() } else { &store };
            assert!(sweep_older_than(store, &cipher, Duration::ZERO).await.is_complete());

            for key in [time_key(&version), short_key(&version)] {
                assert!(!exists(backend.as_ref(), &key).await, "{what}, {conditional}: {key}");
            }
        }
    }
}

/// A restored backup brings the version back once the sweep has deleted it.
#[tokio::test]
async fn both_times_stay_with_a_version_that_comes_back() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let version = overwritten(backend.as_ref(), &cipher).await;
    let archived_at = time_of(backend.as_ref(), &cipher, &version).await;
    spoil_usual(backend.as_ref(), &cipher, &version, "damaged").await;
    let (value, _) = backend.get(&value_key(&version)).await.unwrap();
    let (other, key) = (backend.sibling(), value_key(&version));
    let comes_back = async move {
        assert_eq!(other.put_cas(&key, value, None).await.unwrap(), Cas::Ok);
    };
    backend.next(Op::DeleteCas, &time_key(&version), Fault::After(Box::pin(comes_back)));

    assert!(
        sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO)
            .await
            .is_complete()
    );

    assert!(!backend.has_faults(), "the race was never set up");
    assert!(archived_at.is_some());
    assert_eq!(time_of(backend.as_ref(), &cipher, &version).await, archived_at);
}

#[tokio::test]
async fn forgetting_a_version_takes_both_its_times() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let version = overwritten(backend.as_ref(), &cipher).await;
    spoil_usual(backend.as_ref(), &cipher, &version, "damaged").await;

    let had_value = WIDGETS.forget_history_version(backend.as_ref(), "a", &version).await;

    assert!(had_value.unwrap());
    for key in [time_key(&version), short_key(&version)] {
        assert!(!exists(backend.as_ref(), &key).await, "{key}");
    }
}

/// The next release can read it, so the version isn't dated by the other one.
#[tokio::test]
async fn a_newer_usual_time_does_not_give_way() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let version = overwritten(backend.as_ref(), &cipher).await;
    spoil_usual(backend.as_ref(), &cipher, &version, NEWER).await;

    assert_eq!(time_of(backend.as_ref(), &cipher, &version).await, None);
    let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;
    assert_eq!(report.history_times_newer_format, 1);
    assert!(exists(backend.as_ref(), &value_key(&version)).await);
}

#[tokio::test]
async fn a_newer_short_time_behind_a_damaged_one_is_not_taken_for_damage() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let version = overwritten(backend.as_ref(), &cipher).await;
    spoil_usual(backend.as_ref(), &cipher, &version, "damaged").await;
    let short = short_key(&version);
    overwrite(backend.as_ref(), &short, unreadable(NEWER, &cipher, &short)).await;
    let before = backend.get(&short).await.unwrap();

    let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;

    assert_eq!(
        (report.history_times_newer_format, report.history_times_unreadable),
        (1, 0)
    );
    assert_eq!(backend.get(&short).await.unwrap(), before);
}

/// Neither says when, so the version stays as with one.
#[tokio::test]
async fn two_damaged_times_are_an_unknown_one() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let version = overwritten(backend.as_ref(), &cipher).await;
    spoil_usual(backend.as_ref(), &cipher, &version, "damaged").await;
    let short = short_key(&version);
    overwrite(backend.as_ref(), &short, unreadable("damaged", &cipher, &short)).await;

    let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;

    assert_eq!(report.history_times_unreadable, 1);
    assert!(exists(backend.as_ref(), &value_key(&version)).await);
}

#[tokio::test]
async fn a_restore_takes_the_short_time_of_the_backup_behind_a_damaged_one() {
    let dir = tempfile::tempdir().unwrap();
    let (live, cipher) = Faulty::new(&dir.path().join("live"));
    let version = overwritten(live.as_ref(), &cipher).await;
    let archived_at = time_of(live.as_ref(), &cipher, &version).await;
    // As both of them are left by releases that copied each one.
    let (stored, _) = Faulty::new(&dir.path().join("backup"));
    back_up(live.as_ref(), stored.as_ref(), &cipher).await;
    let usual = format!(".conf/backups/daily/{}", time_key(&version));
    let short = usual.replace(".meta.json", ".time");
    let (record, _) = s3db::get_json::<Value>(stored.as_ref(), &usual, &cipher).await.unwrap();
    assert_eq!(
        put_json(stored.as_ref(), &short, &record, None, &cipher).await.unwrap(),
        Cas::Ok
    );
    overwrite(stored.as_ref(), &usual, unreadable("damaged", &cipher, &usual)).await;
    let manifest = ".conf/backups/daily/widgets.manifest.json";
    let (mut counted, etag) = s3db::get_json::<Value>(stored.as_ref(), manifest, &cipher)
        .await
        .unwrap();
    counted["history_objects"] = json!(3);
    let recounted = put_json(stored.as_ref(), manifest, &counted, etag.as_deref(), &cipher).await;
    assert_eq!(recounted.unwrap(), Cas::Ok);
    let (fresh, _) = Faulty::new(&dir.path().join("fresh"));

    restore_collection(
        Source::new(stored.as_ref(), &cipher),
        Destination::new(fresh.as_ref(), &cipher),
        &WIDGETS,
        "daily",
        RestoreOptions::default(),
    )
    .await
    .unwrap();

    assert_eq!(time_of(fresh.as_ref(), &cipher, &version).await, archived_at);
}

/// An attempt to replace the live value left both, and the next one moves up the
/// one that is read.
#[tokio::test]
async fn replacing_the_live_value_moves_up_the_time_that_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let entry = "widgets/a.json";
    assert_eq!(put(backend.as_ref(), &cipher, 1).await.unwrap(), Cas::Ok);
    let version = backend.get(entry).await.unwrap().1.unwrap();
    backend.next(Op::Put, entry, Fault::Fail);
    assert!(put(backend.as_ref(), &cipher, 2).await.is_err());
    let attempted_at = time_of(backend.as_ref(), &cipher, &version).await.unwrap();
    spoil_usual(backend.as_ref(), &cipher, &version, "damaged").await;
    tick().await;

    assert_eq!(put(backend.as_ref(), &cipher, 2).await.unwrap(), Cas::Ok);

    let archived_at = time_of(backend.as_ref(), &cipher, &version).await.unwrap();
    assert!(archived_at > attempted_at);
    remove(backend.as_ref(), &short_key(&version)).await;
    assert_eq!(time_of(backend.as_ref(), &cipher, &version).await, None);
}
