//! What overwriting an entry leaves of the value that was there.

use super::LocalBackend;
use super::faulty::{Fault, Faulty, Op};
use s3db::gc::sweep;
use s3db::{
    Backend, BatchOutcome, Cas, Cipher, CipherAlgorithm, Collection, GcConfig, LocalEngine, LocalParams, PointerPut,
    ReadSnapshot, RowPut, SecondaryIndex, Segment, Singleton, Update, list_all_keys, put_json, put_with_index,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const COUNTERS: Collection = Collection::new("counters");
const ENTRY: &str = "counters/a.json";

/// A backend with the native transaction `put_with_index` needs, which `Faulty`
/// doesn't pass on.
fn native(root: &Path) -> (LocalBackend, Cipher) {
    let backend = LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ));
    (backend, Cipher::from_key(&[7; 32], CipherAlgorithm::default()))
}

/// Record times are in milliseconds: this puts the next one strictly later.
async fn tick() {
    tokio::time::sleep(Duration::from_millis(5)).await;
}

async fn snapshot(backend: &dyn Backend, cipher: &Cipher) -> ReadSnapshot {
    tick().await;
    let snapshot = ReadSnapshot::open(backend, cipher, Duration::from_secs(60))
        .await
        .unwrap();
    tick().await;
    snapshot
}

async fn increment(collection: &Collection, backend: &dyn Backend, cipher: &Cipher) -> anyhow::Result<u32> {
    collection
        .update(backend, cipher, "a", |value: &mut u32| {
            *value += 1;
            Ok(Update::Write)
        })
        .await
}

/// Writes `a` with a claim of its own for the value, on whatever version is there.
async fn put_claimed(collection: &Collection, backend: &dyn Backend, cipher: &Cipher, value: u32) -> BatchOutcome {
    let etag = backend.get(ENTRY).await.unwrap().1;
    let index = SecondaryIndex::new("by", "value", Segment::Raw);
    let raw = value.to_string();
    put_with_index(
        backend,
        cipher,
        RowPut::new(collection, "a", &value, etag.as_deref()),
        PointerPut::new(&index, &raw, &"a", None),
    )
    .await
    .unwrap()
}

async fn values(backend: &Faulty, cipher: &Cipher) -> Vec<u32> {
    let mut values = Vec::new();
    for version in COUNTERS.list_versions(backend, "a").await.unwrap() {
        let value = COUNTERS.get_version::<u32>(backend, cipher, "a", &version).await;
        values.push(value.unwrap().unwrap());
    }
    values.sort_unstable();
    values
}

not_over_ballots! {
    "S3 has no native transaction",
#[tokio::test]
async fn a_snapshot_sees_what_an_update_and_an_indexed_write_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = native(dir.path());
    let mut snapshots = vec![(snapshot(&backend, &cipher).await, None)];
    for value in 1..=4 {
        if value % 2 == 1 {
            assert_eq!(increment(&COUNTERS, &backend, &cipher).await.unwrap(), value);
        } else {
            let outcome = put_claimed(&COUNTERS, &backend, &cipher, value).await;
            assert_eq!(outcome, BatchOutcome::Applied);
        }
        snapshots.push((snapshot(&backend, &cipher).await, Some(value)));
    }

    for (snapshot, expected) in &snapshots {
        let seen = snapshot.get::<u32>(&backend, &cipher, &COUNTERS, "a").await;
        assert_eq!(seen.unwrap(), *expected);
    }
}
}

not_over_ballots! {
    "S3 has no native transaction",
#[tokio::test]
async fn an_entry_created_by_an_indexed_write_is_not_in_an_earlier_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = native(dir.path());
    let before = snapshot(&backend, &cipher).await;
    put_claimed(&COUNTERS, &backend, &cipher, 1).await;

    let seen = before.get::<u32>(&backend, &cipher, &COUNTERS, "a").await;
    assert_eq!(seen.unwrap(), None);
}
}

not_over_ballots! {
    "S3 has no native transaction",
#[tokio::test]
async fn a_collection_without_history_leaves_nothing_but_its_entries() {
    const PLAIN: Collection = Collection::new("counters").without_history();
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = native(dir.path());
    let created = PLAIN.put(&backend, &cipher, "a", &1u32, None).await;
    assert_eq!(created.unwrap(), Cas::Ok);
    increment(&PLAIN, &backend, &cipher).await.unwrap();
    put_claimed(&PLAIN, &backend, &cipher, 3).await;
    let etag = backend.get(ENTRY).await.unwrap().1;
    let stale = PLAIN.put(&backend, &cipher, "a", &9u32, Some("stale")).await;
    assert_eq!(stale.unwrap(), Cas::Conflict);
    let replaced = PLAIN.put(&backend, &cipher, "a", &4u32, etag.as_deref()).await;
    assert_eq!(replaced.unwrap(), Cas::Ok);
    assert_eq!(list_all_keys(&backend, "counters/").await.unwrap(), [ENTRY]);

    PLAIN.delete(&backend, &cipher, "a").await.unwrap();
    PLAIN.restore::<u32>(&backend, &cipher, "a").await.unwrap();
    let (restored, _) = PLAIN.get::<u32>(&backend, &cipher, "a").await.unwrap();
    assert_eq!(restored, Some(4));
}
}

#[tokio::test]
async fn a_singleton_keeps_no_history() {
    const SETTINGS: Singleton = Singleton::new("settings.json");
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    for _ in 0..2 {
        let increment = |value: &mut u32| {
            *value += 1;
            Ok(Update::Write)
        };
        SETTINGS.update(backend.as_ref(), &cipher, increment).await.unwrap();
    }
    assert_eq!(list_all_keys(backend.as_ref(), "").await.unwrap(), ["settings.json"]);
}

/// The value has to be in the archive before anything takes its place.
#[tokio::test]
async fn nothing_is_overwritten_if_its_value_or_time_cannot_be_archived() {
    for object in ["json", "meta.json"] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        increment(&COUNTERS, backend.as_ref(), &cipher).await.unwrap();
        let etag = backend.get(ENTRY).await.unwrap().1.unwrap();
        let archive = format!("counters/.history/a/{etag}.{object}");

        backend.next(Op::Put, &archive, Fault::Fail);
        let error = increment(&COUNTERS, backend.as_ref(), &cipher).await.unwrap_err();
        assert!(error.to_string().contains("was not overwritten"), "{error}");
        assert_eq!(backend.get(ENTRY).await.unwrap().1.as_deref(), Some(etag.as_str()));

        assert_eq!(increment(&COUNTERS, backend.as_ref(), &cipher).await.unwrap(), 2);
        assert_eq!(values(&backend, &cipher).await, [1]);
    }
}

/// Wherever the other writer lands, every value replaced is archived once and
/// no increment is lost.
#[tokio::test]
async fn an_update_that_loses_the_race_archives_what_the_winner_wrote_too() {
    for (op, key) in [
        (Op::Get, ENTRY.to_string()),
        (Op::Put, "counters/.history/a/{etag}.json".to_string()),
        (Op::Put, "counters/.history/a/{etag}.meta.json".to_string()),
        (Op::Put, ENTRY.to_string()),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        increment(&COUNTERS, backend.as_ref(), &cipher).await.unwrap();
        let etag = backend.get(ENTRY).await.unwrap().1.unwrap();
        let key = key.replace("{etag}", &etag);

        let (other, other_cipher) = (backend.sibling(), Arc::clone(&cipher));
        let wins = async move {
            increment(&COUNTERS, other.as_ref(), &other_cipher).await.unwrap();
        };
        if op == Op::Get {
            // Between the read the change is made on and the one that archives.
            backend.next(op, &key, Fault::After(Box::pin(async {})));
        }
        backend.next(op, &key, Fault::After(Box::pin(wins)));
        assert_eq!(
            increment(&COUNTERS, backend.as_ref(), &cipher).await.unwrap(),
            3,
            "{op:?} {key}"
        );
        assert!(!backend.has_faults(), "{op:?} {key}: the race was never set up");
        assert_eq!(values(&backend, &cipher).await, [1, 2], "{op:?} {key}");
    }
}

#[tokio::test]
async fn an_entry_that_cannot_be_decrypted_is_only_overwritten_without_history() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let lost = Cipher::derive("another passphrase", &[1u8; s3db::cipher::SALT_LEN]).unwrap();
    assert_eq!(
        put_json(backend.as_ref(), ENTRY, &1u32, None, &lost).await.unwrap(),
        Cas::Ok
    );
    let etag = backend.get(ENTRY).await.unwrap().1;

    let refused = COUNTERS
        .put(backend.as_ref(), &cipher, "a", &2u32, etag.as_deref())
        .await;
    let error = refused.unwrap_err().to_string();
    assert!(error.contains("without_history"), "{error}");
    assert_eq!(backend.get(ENTRY).await.unwrap().1, etag);

    let overwritten = COUNTERS
        .without_history()
        .put(backend.as_ref(), &cipher, "a", &2u32, etag.as_deref())
        .await;
    assert_eq!(overwritten.unwrap(), Cas::Ok);
}

/// An overwrite that failed long ago left the live value archived under that
/// time. The one that lands during the sweep moves it up, and a snapshot opened
/// in between counts on that version.
#[tokio::test]
async fn the_history_sweep_keeps_a_version_replaced_while_it_runs() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    increment(&COUNTERS, backend.as_ref(), &cipher).await.unwrap();
    backend.next(Op::Put, ENTRY, Fault::Fail);
    assert!(increment(&COUNTERS, backend.as_ref(), &cipher).await.is_err());
    let snapshot = snapshot(backend.as_ref(), &cipher).await;

    let (other, other_cipher) = (backend.sibling(), Arc::clone(&cipher));
    let overwrites = async move {
        increment(&COUNTERS, other.as_ref(), &other_cipher).await.unwrap();
    };
    backend.next(Op::Get, ENTRY, Fault::After(Box::pin(overwrites)));
    let config = {
        let mut built = GcConfig::default();
        built.history_max_age = Some(Duration::ZERO);
        built
    };
    assert!(
        sweep(backend.as_ref(), &cipher, &COUNTERS, &config)
            .await
            .unwrap()
            .is_complete()
    );

    assert!(!backend.has_faults(), "the race was never set up");
    let seen = snapshot.get::<u32>(backend.as_ref(), &cipher, &COUNTERS, "a").await;
    assert_eq!(seen.unwrap(), Some(1));
}
