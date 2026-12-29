//! Times of archived versions that a newer version of s3db writes again while a sweep is
//! removing them, or that can't be read by then. They stay, and the sweep can't claim that
//! it finished.

use crate::faulty::{Fault, Faulty, Op};
use crate::history_undated::{
    WIDGETS, exists, overwrite, overwritten, remove, sweep_older_than, time_key, unreadable, value_key,
};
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

/// Without a conditional delete, a removal that somebody else began is finished by a plain
/// one, with no write before it that would notice.
#[tokio::test]
async fn a_removal_begun_by_another_sweep_is_not_finished_on_what_a_newer_version_wrote() {
    // One that a sweep made up is never deleted there, but it is not to be ignored either.
    for is_made_up in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let version = overwritten(backend.as_ref(), &cipher).await;
        let key = time_key(&version);
        let store = store(backend.clone(), false);
        if is_made_up {
            remove(backend.as_ref(), &key).await;
            let dated = sweep_older_than(store.as_ref(), &cipher, Duration::ZERO).await;
            assert_eq!(dated.history_versions_dated, 1);
        } else {
            backend.next(Op::Delete, &key, Fault::Fail);
        }
        let begun = sweep_older_than(store.as_ref(), &cipher, Duration::ZERO).await;
        assert_eq!(begun.history_versions_pruned, 1);
        assert!(record(backend.as_ref(), &cipher, &key).await["removed_by"].is_string());
        // It is looked for once its time has been read.
        let upgrade = upgrade(&backend, &cipher, &key);
        backend.next(Op::Get, &value_key(&version), Fault::After(upgrade));

        let report = sweep_older_than(store.as_ref(), &cipher, Duration::ZERO).await;

        assert_left(&backend, &cipher, &report, &key, &format!("{is_made_up}")).await;
    }
}

/// Neither where the store couldn't give what was there when it was read.
#[tokio::test]
async fn forgetting_a_version_leaves_a_time_that_a_newer_version_has_just_written() {
    for is_damaged in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let version = overwritten(backend.as_ref(), &cipher).await;
        let key = time_key(&version);
        if is_damaged {
            backend.next(Op::Get, &key, Fault::Corrupt);
        }
        // It is looked for right before a plain delete.
        let upgrade = upgrade(&backend, &cipher, &key);
        backend.next(Op::Get, &value_key(&version), Fault::After(upgrade));

        let store = store(backend.clone(), false);
        let was_there = WIDGETS.forget_history_version(store.as_ref(), "a", &version).await;

        assert!(was_there.unwrap());
        assert!(!backend.has_faults(), "{is_damaged}: the race was never set up");
        let left = record(backend.as_ref(), &cipher, &key).await;
        assert_eq!(left["format"], 99, "{is_damaged}");
    }
}

/// Gives `version` a second time, as moving a bucket between stores may, and returns its key.
async fn date_twice(backend: &Faulty, cipher: &Cipher, version: &str) -> String {
    let usual = time_key(version);
    let short = usual.replace(".meta.json", ".time");
    let copy = record(backend, cipher, &usual).await;
    let stored = put_json(backend, &short, &copy, None, cipher).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    short
}

/// The usual one goes all the same, and the next sweep finds the other alone.
#[tokio::test]
async fn a_sweep_reports_a_second_time_that_a_newer_version_has_just_written() {
    for conditional in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let version = overwritten(backend.as_ref(), &cipher).await;
        let short = date_twice(&backend, &cipher, &version).await;
        let (op, at) = if conditional {
            (Op::DeleteCas, short.clone())
        } else {
            // It is looked for right before a plain delete.
            (Op::Get, value_key(&version))
        };
        backend.next(op, &at, Fault::After(upgrade(&backend, &cipher, &short)));
        let store = store(backend.clone(), conditional);

        for pruned in [1, 0] {
            let report = sweep_older_than(store.as_ref(), &cipher, Duration::ZERO).await;

            assert!(!backend.has_faults(), "{conditional}: the race was never set up");
            assert_eq!(report.history_times_newer_format, 1, "{conditional}: {report:?}");
            assert_eq!(report.history_versions_pruned, pruned, "{conditional}");
            assert_eq!(record(backend.as_ref(), &cipher, &short).await["format"], 99);
            assert!(!exists(backend.as_ref(), &time_key(&version)).await, "{conditional}");
        }
    }
}

/// Another process leaves at `key` what this version can't read.
fn spoil(backend: &Arc<Faulty>, cipher: &Arc<Cipher>, key: &str) -> BoxFuture<'static, ()> {
    let (other, cipher, key) = (backend.sibling(), cipher.clone(), key.to_string());
    Box::pin(async move { overwrite(other.as_ref(), &key, unreadable("another key", &cipher, &key)).await })
}

fn assert_damage_reported(backend: &Faulty, report: &GcReport, case: &str) {
    assert!(!backend.has_faults(), "{case}: the race was never set up");
    let unreadable = (report.history_times_unreadable, report.history_times_newer_format);
    assert_eq!(unreadable, (1, 0), "{case}: {report:?}");
    assert!(!report.is_complete(), "{case}");
}

#[tokio::test]
async fn a_sweep_reports_a_time_that_stops_being_readable_during_its_removal() {
    for conditional in [true, false] {
        for is_second in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            let version = overwritten(backend.as_ref(), &cipher).await;
            let key = if is_second {
                date_twice(&backend, &cipher, &version).await
            } else {
                time_key(&version)
            };
            let (op, at) = if is_second && !conditional {
                (Op::Get, value_key(&version))
            } else {
                (removal(conditional), key.clone())
            };
            backend.next(op, &at, Fault::After(spoil(&backend, &cipher, &key)));

            let store = store(backend.clone(), conditional);
            let report = sweep_older_than(store.as_ref(), &cipher, Duration::ZERO).await;

            let case = format!("{conditional}, {is_second}");
            assert_damage_reported(&backend, &report, &case);
            assert!(exists(backend.as_ref(), &key).await, "{case}");
        }
    }
}

/// Nor can the store give it, which it says instead of answering what is there.
#[tokio::test]
async fn a_sweep_reports_a_time_that_the_store_stops_giving_during_its_removal() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let version = overwritten(backend.as_ref(), &cipher).await;
    let key = time_key(&version);
    let (faulty, spoiled, at) = (backend.clone(), spoil(&backend, &cipher, &key), key.clone());
    let stops = async move {
        spoiled.await;
        faulty.next(Op::Get, &at, Fault::Corrupt);
    };
    backend.next(Op::DeleteCas, &key, Fault::After(Box::pin(stops)));

    let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;

    assert_damage_reported(&backend, &report, "refused");
}

/// It was there before the sweep, which goes by the usual one.
#[tokio::test]
async fn a_sweep_reports_a_second_time_that_cannot_be_read() {
    for is_newer in [true, false] {
        for is_orphan in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            let version = overwritten(backend.as_ref(), &cipher).await;
            let short = date_twice(&backend, &cipher, &version).await;
            if is_newer {
                upgrade(&backend, &cipher, &short).await;
            } else {
                spoil(&backend, &cipher, &short).await;
            }
            if is_orphan {
                remove(backend.as_ref(), &value_key(&version)).await;
            }

            let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;

            let case = format!("{is_newer}, {is_orphan}");
            let unreadable = (report.history_times_unreadable, report.history_times_newer_format);
            let expected = (usize::from(!is_newer), usize::from(is_newer));
            assert_eq!(unreadable, expected, "{case}");
            assert_eq!(report.history_versions_pruned, 1, "{case}");
            assert!(exists(backend.as_ref(), &short).await, "{case}");
        }
    }
}

/// The request that fails says nothing of what is there by then.
#[tokio::test]
async fn a_sweep_that_fails_to_remove_a_time_reports_what_a_newer_version_wrote() {
    for conditional in [true, false] {
        for is_second in [true, false] {
            if is_second && !conditional {
                continue; // it is looked at again before the only request that changes it
            }
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            let version = overwritten(backend.as_ref(), &cipher).await;
            let key = if is_second {
                date_twice(&backend, &cipher, &version).await
            } else {
                time_key(&version)
            };
            let (faulty, upgraded, at) = (backend.clone(), upgrade(&backend, &cipher, &key), key.clone());
            let fails = async move {
                upgraded.await;
                faulty.next(removal(conditional), &at, Fault::Fail);
            };
            // The version goes between the reading of its times and their removal.
            backend.next(Op::Delete, &value_key(&version), Fault::After(Box::pin(fails)));

            let store = store(backend.clone(), conditional);
            let report = sweep_older_than(store.as_ref(), &cipher, Duration::ZERO).await;

            let case = format!("{conditional}, {is_second}");
            assert_left(&backend, &cipher, &report, &key, &case).await;
        }
    }
}

/// The sweep would put its time back, and finds that one.
#[tokio::test]
async fn a_sweep_reports_the_time_of_a_newer_version_that_brought_the_version_back() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let version = overwritten(backend.as_ref(), &cipher).await;
    let (value, key) = (value_key(&version), time_key(&version));
    let (sealed, _) = backend.get(&value).await.unwrap();
    let (other, other_cipher, at) = (backend.sibling(), cipher.clone(), key.clone());
    let back = value.clone();
    let comes_back = async move {
        assert_eq!(other.put_cas(&back, sealed, None).await.unwrap(), Cas::Ok);
        let newer = unreadable("newer format", &other_cipher, &at);
        assert_eq!(other.put_cas(&at, newer, None).await.unwrap(), Cas::Ok);
    };
    // First looked for once its time is gone.
    backend.next(Op::Get, &value, Fault::After(Box::pin(comes_back)));

    let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;

    assert!(!backend.has_faults(), "the race was never set up");
    assert_eq!(report.history_times_newer_format, 1, "{report:?}");
    assert!(exists(backend.as_ref(), &value).await && exists(backend.as_ref(), &key).await);
}

/// Whether that is what keeps the sweep from dating the version, or the version is gone
/// once it has.
#[tokio::test]
async fn a_sweep_reports_a_newer_time_found_where_it_dates_a_version() {
    for is_gone in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let version = overwritten(backend.as_ref(), &cipher).await;
        let (value, key) = (value_key(&version), time_key(&version));
        remove(backend.as_ref(), &key).await;
        let (faulty, other_cipher, at) = (backend.clone(), cipher.clone(), key.clone());
        let writes = async move {
            let newer = unreadable("newer format", &other_cipher, &at);
            let other = faulty.sibling();
            if !is_gone {
                assert_eq!(other.put_cas(&at, newer, None).await.unwrap(), Cas::Ok);
                return;
            }
            let goes = async move {
                remove(other.as_ref(), &value).await;
                overwrite(other.as_ref(), &at, newer).await;
            };
            // Looked for again after the write that this runs before.
            faulty.next(Op::Get, "widgets/.history/a/*", Fault::After(Box::pin(goes)));
        };
        backend.next(Op::Put, &key, Fault::After(Box::pin(writes)));

        let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;

        assert!(!backend.has_faults(), "{is_gone}: the race was never set up");
        assert_eq!(report.history_times_newer_format, 1, "{is_gone}: {report:?}");
        assert_eq!(report.history_versions_dated, 0, "{is_gone}");
        assert!(exists(backend.as_ref(), &key).await, "{is_gone}");
    }
}

/// Each is an object of its own that somebody has to look at, whichever way it came to that.
#[tokio::test]
async fn a_sweep_counts_each_of_two_times_that_stop_being_readable() {
    for conditional in [true, false] {
        for is_newer in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            let version = overwritten(backend.as_ref(), &cipher).await;
            let (usual, short) = (time_key(&version), date_twice(&backend, &cipher, &version).await);
            if is_newer {
                upgrade(&backend, &cipher, &short).await;
            } else {
                spoil(&backend, &cipher, &short).await;
            }
            let spoiled = spoil(&backend, &cipher, &usual);
            backend.next(removal(conditional), &usual, Fault::After(spoiled));
            let store = store(backend.clone(), conditional);

            let report = sweep_older_than(store.as_ref(), &cipher, Duration::ZERO).await;

            let case = format!("{conditional}, {is_newer}");
            assert!(!backend.has_faults(), "{case}: the race was never set up");
            let counted = (report.history_times_unreadable, report.history_times_newer_format);
            assert_eq!(counted, if is_newer { (1, 1) } else { (2, 0) }, "{case}");
            if !is_newer {
                let next = sweep_older_than(store.as_ref(), &cipher, Duration::ZERO).await;
                assert_eq!(next.history_times_unreadable, 2, "{case}");
            }
        }
    }
}

/// The version comes back with a time of a newer release, and before that is seen the
/// removal of the old one fails, and so does looking at why.
#[tokio::test]
async fn a_failed_removal_does_not_hide_the_newer_time_found_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let version = overwritten(backend.as_ref(), &cipher).await;
    let (value, key) = (value_key(&version), time_key(&version));
    let (sealed, _) = backend.get(&value).await.unwrap();
    let (faulty, upgraded, at, back) = (
        backend.clone(),
        upgrade(&backend, &cipher, &key),
        key.clone(),
        value.clone(),
    );
    let fails = async move {
        let other = faulty.sibling();
        let comes_back = async move {
            assert_eq!(other.put_cas(&back, sealed, None).await.unwrap(), Cas::Ok);
            upgraded.await;
        };
        faulty.next(Op::DeleteCas, &at, Fault::Fail);
        faulty.next(Op::Get, &at, Fault::Fail);
        faulty.next(Op::Get, "widgets/.history/a/*", Fault::After(Box::pin(comes_back)));
    };
    backend.next(Op::Delete, &value, Fault::After(Box::pin(fails)));

    let report = sweep_older_than(backend.as_ref(), &cipher, Duration::ZERO).await;

    assert!(!backend.has_faults(), "the race was never set up");
    assert_eq!(report.history_times_newer_format, 1, "{report:?}");
}
