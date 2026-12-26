//! That each archived version is counted by one `gc::sweep`, whatever other sweeps,
//! failures and restores there are meanwhile, and dated by none once it is gone.

use crate::faulty::{Fault, Faulty, Op};
use crate::history_undated::{
    HOUR, WIDGETS, back_up, exists, overwrite, overwritten, remove, sweep_older_than, time_key, time_of, value_key,
};
use crate::tombstone_forgets::store;
use crate::tombstone_races::dies;
use s3db::{Backend, Cas, Cipher, GcReport, get_json, list_all_keys, put_json};
use serde_json::{Value, json};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

/// A store with one version archived.
async fn archived(root: &Path) -> (Arc<Faulty>, Arc<Cipher>, String) {
    let (backend, cipher) = Faulty::new(root);
    let version = overwritten(backend.as_ref(), &cipher).await;
    (backend, cipher, version)
}

async fn prune(backend: &Arc<Faulty>, cipher: &Cipher, conditional: bool) -> GcReport {
    let store = store(backend.clone(), conditional);
    sweep_older_than(store.as_ref(), cipher, Duration::ZERO).await
}

/// All of a sweep by another process, and what it reports.
fn other_sweep(backend: &Arc<Faulty>, cipher: &Arc<Cipher>, conditional: bool) -> (Fault, oneshot::Receiver<GcReport>) {
    let (other, cipher) = (backend.sibling(), cipher.clone());
    let (tell, told) = oneshot::channel();
    let whole = async move { tell.send(prune(&other, &cipher, conditional).await).unwrap() };
    (Fault::After(Box::pin(whole)), told)
}

async fn history(backend: &Faulty) -> Vec<String> {
    list_all_keys(backend, "widgets/.history/").await.unwrap()
}

/// With nothing left of the version, and nothing for another sweep to say.
async fn assert_over(backend: &Arc<Faulty>, cipher: &Cipher, conditional: bool, case: &str) {
    assert!(!backend.has_faults(), "{case}: the fault was never reached");
    assert_eq!(history(backend).await, Vec::<String>::new(), "{case}");
    assert_eq!(prune(backend, cipher, conditional).await, GcReport::default(), "{case}");
}

/// Sweeps until the fault that [`dies`] made is reached.
async fn prune_until_it_dies(backend: &Arc<Faulty>, cipher: &Cipher, conditional: bool, (op, key): (Op, &str)) {
    let (stop, died) = dies();
    backend.next(op, key, stop);
    tokio::select! {
        report = prune(backend, cipher, conditional) => panic!("it was meant to die: {report:?}"),
        _ = died => {}
    }
}

/// The requests of a sweep that prunes one version, from the first that changes something.
fn steps(conditional: bool, version: &str) -> Vec<(Op, String)> {
    let (value, time) = (value_key(version), time_key(version));
    if conditional {
        vec![(Op::Delete, value), (Op::DeleteCas, time)]
    } else {
        vec![(Op::Delete, value), (Op::Put, time.clone()), (Op::Delete, time)]
    }
}

#[tokio::test]
async fn a_version_pruned_by_another_sweep_since_it_was_listed_is_not_dated() {
    for conditional in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, version) = archived(dir.path()).await;
        let (whole, told) = other_sweep(&backend, &cipher, conditional);
        backend.next(Op::Get, &time_key(&version), whole);

        let ours = prune(&backend, &cipher, conditional).await;

        assert_eq!(ours, GcReport::default(), "{conditional}");
        assert_eq!(told.await.unwrap().history_versions_pruned, 1, "{conditional}");
        assert_over(&backend, &cipher, conditional, &format!("{conditional}")).await;
    }
}

/// The call that removes it found no time to take along.
#[tokio::test]
async fn a_version_removed_while_it_is_dated_is_not_counted_as_dated() {
    for conditional in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, version) = archived(dir.path()).await;
        remove(backend.as_ref(), &time_key(&version)).await;
        let (other, gone) = (backend.sibling(), version.clone());
        let forgets = async move {
            let removed = WIDGETS.forget_history_version(other.as_ref(), "a", &gone).await;
            assert!(removed.unwrap());
        };
        backend.next(Op::Put, &time_key(&version), Fault::After(Box::pin(forgets)));

        let report = prune(&backend, &cipher, conditional).await;

        assert_eq!(report, GcReport::default(), "{conditional}");
        assert!(!backend.has_faults(), "{conditional}: the race was never set up");
        // Without conditional deletes it stays, as any other that a sweep made up.
        assert_eq!(exists(backend.as_ref(), &time_key(&version)).await, !conditional);
        let next = prune(&backend, &cipher, conditional).await;
        assert_eq!(next, GcReport::default(), "{conditional}");
    }
}

#[tokio::test]
async fn of_two_sweeps_at_once_one_counts_the_version_at_every_step() {
    for conditional in [true, false] {
        for step in 0..steps(conditional, "").len() {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher, version) = archived(dir.path()).await;
            let (op, key) = steps(conditional, &version).remove(step);
            let case = format!("{conditional}, {op:?} {key}");
            let (whole, told) = other_sweep(&backend, &cipher, conditional);
            backend.next(op, &key, whole);

            let ours = prune(&backend, &cipher, conditional).await;

            assert!(!backend.has_faults(), "{case}: the race was never set up");
            let theirs = told.await.unwrap();
            let counted = ours.history_versions_pruned + theirs.history_versions_pruned;
            assert_eq!(counted, 1, "{case}");
            assert_eq!((ours.history_versions_dated, theirs.history_versions_dated), (0, 0));
            assert_over(&backend, &cipher, conditional, &case).await;
        }
    }
}

/// The version goes in the first step, and what a later sweep finds is only its time.
#[tokio::test]
async fn a_sweep_that_dies_at_any_step_is_finished_by_the_next() {
    for conditional in [true, false] {
        for step in 0..steps(conditional, "").len() {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher, version) = archived(dir.path()).await;
            let (op, key) = steps(conditional, &version).remove(step);
            let case = format!("{conditional}, {op:?} {key}");
            prune_until_it_dies(&backend, &cipher, conditional, (op, &key)).await;

            let next = prune(&backend, &cipher, conditional).await;

            // Once it says in the time that it removes it, it is the one to count it.
            let is_claimed = !conditional && step == 2;
            assert_eq!(next.history_versions_pruned, usize::from(!is_claimed), "{case}");
            assert!(next.is_complete(), "{case}");
            assert_over(&backend, &cipher, conditional, &case).await;
        }
    }
}

/// Whether the request landed or not, and whatever its reply says.
#[tokio::test]
async fn a_time_that_fails_to_go_does_not_change_the_count() {
    let conditional = [(true, Op::DeleteCas), (false, Op::Put)];
    for (conditional, op) in conditional {
        for (fault, first) in [(Fault::Fail, 0), (Fault::LandThenFail, 1)] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher, version) = archived(dir.path()).await;
            backend.next(op, &time_key(&version), fault);

            let failed = prune(&backend, &cipher, conditional).await;
            assert_eq!(failed.history_versions_pruned, first, "{conditional}");
            let next = prune(&backend, &cipher, conditional).await;

            assert_eq!(next.history_versions_pruned, 1 - first, "{conditional}");
            assert_over(&backend, &cipher, conditional, &format!("{conditional}, {first}")).await;
        }
    }
}

/// As by a client that sends it again after losing the reply.
#[tokio::test]
async fn a_sweep_knows_its_own_mark_after_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher, version) = archived(dir.path()).await;
    backend.next(Op::Put, &time_key(&version), Fault::LandThenConflict);

    let report = prune(&backend, &cipher, false).await;

    assert_eq!(report.history_versions_pruned, 1);
    assert_over(&backend, &cipher, false, "conflict").await;
}

#[tokio::test]
async fn a_marked_time_that_fails_to_go_is_not_counted_again() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher, version) = archived(dir.path()).await;
    backend.next(Op::Delete, &time_key(&version), Fault::Fail);

    assert_eq!(prune(&backend, &cipher, false).await.history_versions_pruned, 1);
    assert!(exists(backend.as_ref(), &time_key(&version)).await);

    assert_eq!(prune(&backend, &cipher, false).await, GcReport::default());
    assert_over(&backend, &cipher, false, "marked").await;
}

#[tokio::test]
async fn with_conditional_deletes_pruning_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher, _) = archived(dir.path()).await;
    backend.next(Op::Put, "widgets/*", Fault::Fail);

    let report = prune(&backend, &cipher, true).await;

    assert_eq!(report.history_versions_pruned, 1);
    assert!(report.is_complete());
    assert!(backend.has_faults(), "it wrote something");
}

/// The sweep that wrote the mark died, and the version came back with its time marked.
#[tokio::test]
async fn a_restored_version_is_counted_again_when_it_is_pruned_again() {
    for conditional in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher, version) = archived(&dir.path().join("live")).await;
        let archived_at = time_of(backend.as_ref(), &cipher, &version).await;
        let (sealed, _) = backend.get(&value_key(&version)).await.unwrap();
        prune_until_it_dies(&backend, &cipher, false, (Op::Delete, &time_key(&version))).await;
        let back = backend.put_cas(&value_key(&version), sealed, None).await;
        assert_eq!(back.unwrap(), Cas::Ok);
        assert!(archived_at.is_some());
        assert_eq!(time_of(backend.as_ref(), &cipher, &version).await, archived_at);

        // A backup of it is of a version that nobody is removing.
        let (stored, _) = Faulty::new(&dir.path().join("backup"));
        back_up(backend.as_ref(), stored.as_ref(), &cipher).await;
        let copy = format!(".conf/backups/daily/{}", time_key(&version));
        let (copy, _) = get_json::<Value>(stored.as_ref(), &copy, &cipher).await.unwrap();
        assert_eq!(copy["archived_at_ms"].as_u64(), archived_at);
        assert!(copy.get("removed_by").is_none(), "{copy}");

        let report = prune(&backend, &cipher, conditional).await;
        assert_eq!(report.history_versions_pruned, 1, "{conditional}");
        assert_over(&backend, &cipher, conditional, &format!("{conditional}")).await;
    }
}

/// It is put back without the mark of the sweep that was removing it.
#[tokio::test]
async fn a_time_put_back_with_its_version_is_not_marked() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher, version) = archived(dir.path()).await;
    let (sealed, _) = backend.get(&value_key(&version)).await.unwrap();
    let (other, key) = (backend.sibling(), value_key(&version));
    let comes_back = async move { assert_eq!(other.put_cas(&key, sealed, None).await.unwrap(), Cas::Ok) };
    backend.next(Op::Delete, &time_key(&version), Fault::After(Box::pin(comes_back)));

    assert_eq!(prune(&backend, &cipher, false).await.history_versions_pruned, 1);

    let (time, etag) = get_json::<Value>(backend.as_ref(), &time_key(&version), &cipher)
        .await
        .unwrap();
    assert!(etag.is_some() && time.get("removed_by").is_none(), "{time}");
    assert_eq!(prune(&backend, &cipher, false).await.history_versions_pruned, 1);
    assert_over(&backend, &cipher, false, "put back").await;
}

/// As after moving a bucket to where the longer key fits. Its version may be gone.
#[tokio::test]
async fn a_version_with_two_times_counts_once() {
    for conditional in [true, false] {
        for is_gone in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher, version) = archived(dir.path()).await;
            let usual = time_key(&version);
            let (record, _) = get_json::<Value>(backend.as_ref(), &usual, &cipher).await.unwrap();
            let short = usual.replace(".meta.json", ".time");
            let second = put_json(backend.as_ref(), &short, &record, None, &cipher).await;
            assert_eq!(second.unwrap(), Cas::Ok);
            if is_gone {
                remove(backend.as_ref(), &value_key(&version)).await;
            }

            let report = prune(&backend, &cipher, conditional).await;

            assert_eq!(report.history_versions_pruned, 1, "{conditional}, {is_gone}");
            assert_over(&backend, &cipher, conditional, &format!("{conditional}, {is_gone}")).await;
        }
    }
}

/// Without conditional deletes such a time stays for good, and says that it was counted.
#[tokio::test]
async fn a_version_dated_by_a_sweep_counts_once_though_its_time_stays() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher, version) = archived(dir.path()).await;
    remove(backend.as_ref(), &time_key(&version)).await;
    let store = store(backend.clone(), false);
    let found = sweep_older_than(store.as_ref(), &cipher, HOUR).await;
    assert_eq!(found.history_versions_dated, 1);

    assert_eq!(prune(&backend, &cipher, false).await.history_versions_pruned, 1);
    assert!(exists(backend.as_ref(), &time_key(&version)).await);
    assert_eq!(prune(&backend, &cipher, false).await, GcReport::default());
}

/// As v0.7.1 stored it, and v0.6.3.
#[tokio::test]
async fn a_time_of_an_older_release_is_read_and_removed() {
    for conditional in [true, false] {
        for record in [
            json!({ "archived_at_ms": 7 }),
            json!({ "format": 1, "archived_at_ms": 7, "created_at_ms": 3 }),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher, version) = archived(dir.path()).await;
            let key = time_key(&version);
            let plain = rmp_serde::to_vec_named(&record).unwrap();
            let sealed = cipher.seal(&key, &plain, s3db::CompressionStrategy::None).unwrap();
            overwrite(backend.as_ref(), &key, sealed).await;
            assert_eq!(time_of(backend.as_ref(), &cipher, &version).await, Some(7));

            let report = prune(&backend, &cipher, conditional).await;

            assert_eq!(report.history_versions_pruned, 1, "{conditional}, {record}");
            assert_over(&backend, &cipher, conditional, &format!("{conditional}, {record}")).await;
        }
    }
}
