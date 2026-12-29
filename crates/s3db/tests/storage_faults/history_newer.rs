//! Times of archived versions that a newer version of s3db writes again while a sweep is
//! removing them. They stay, and the sweep can't claim that it finished.

use crate::faulty::{Fault, Faulty, Op};
use crate::history_undated::{overwritten, remove, sweep_older_than, time_key, value_key};
use crate::tombstone_forgets::store;
use crate::tombstone_races::record;
use futures::future::BoxFuture;
use s3db::{Backend, Cas, Cipher, GcReport, put_json};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

/// What a newer version does to the time at `key`, as another process.
fn upgrade(backend: &Arc<Faulty>, cipher: &Arc<Cipher>, key: &str) -> BoxFuture<'static, ()> {
    let (other, cipher, key) = (backend.sibling(), cipher.clone(), key.to_string());
    Box::pin(async move {
        let mut newer = record(other.as_ref(), &cipher, &key).await;
        newer["format"] = json!(99);
        let (_, etag) = other.get(&key).await.unwrap();
        let stored = put_json(other.as_ref(), &key, &newer, etag.as_deref(), &cipher).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
    })
}

/// The request that removing a time begins with.
fn removal(conditional: bool) -> Op {
    if conditional { Op::DeleteCas } else { Op::Put }
}

async fn assert_left(backend: &Faulty, cipher: &Cipher, report: &GcReport, key: &str, case: &str) {
    assert!(!backend.has_faults(), "{case}: the race was never set up");
    assert_eq!(report.history_times_newer_format, 1, "{case}: {report:?}");
    assert_eq!(report.history_versions_pruned, 0, "{case}");
    assert!(!report.is_complete(), "{case}");
    assert_eq!(record(backend, cipher, key).await["format"], 99, "{case}");
}

/// Whether the sweep removes the version itself or finds it gone already.
#[tokio::test]
async fn a_sweep_reports_a_time_that_a_newer_version_has_just_written() {
    for conditional in [true, false] {
        for is_orphan in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            let version = overwritten(backend.as_ref(), &cipher).await;
            if is_orphan {
                remove(backend.as_ref(), &value_key(&version)).await;
            }
            let key = time_key(&version);
            backend.next(
                removal(conditional),
                &key,
                Fault::After(upgrade(&backend, &cipher, &key)),
            );

            let store = store(backend.clone(), conditional);
            let report = sweep_older_than(store.as_ref(), &cipher, Duration::ZERO).await;

            let case = format!("{conditional}, {is_orphan}");
            assert_left(&backend, &cipher, &report, &key, &case).await;
        }
    }
}

/// The version goes while the sweep is dating it, so the sweep takes its own time back.
#[tokio::test]
async fn a_sweep_reports_a_time_it_made_up_that_a_newer_version_has_just_written() {
    for conditional in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let version = overwritten(backend.as_ref(), &cipher).await;
        let (value, key) = (value_key(&version), time_key(&version));
        remove(backend.as_ref(), &key).await;
        let other = backend.sibling();
        let gone = async move { remove(other.as_ref(), &value).await };
        backend.next(Op::Put, &key, Fault::After(Box::pin(gone)));
        // The second write of the time, where there is no conditional delete, is the claim.
        let upgrade = upgrade(&backend, &cipher, &key);
        backend.next(removal(conditional), &key, Fault::After(upgrade));

        let store = store(backend.clone(), conditional);
        let report = sweep_older_than(store.as_ref(), &cipher, Duration::ZERO).await;

        assert_eq!(report.history_versions_dated, 0, "{conditional}");
        assert_left(&backend, &cipher, &report, &key, &format!("{conditional}")).await;
    }
}
