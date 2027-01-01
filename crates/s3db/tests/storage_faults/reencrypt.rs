//! Deletes that aren't confirmed while `reencrypt` rewrites their entries: the
//! sweep has to finish them all the same, and nothing else.

use super::faulty::{Fault, Faulty, Op, Unconditional};
use s3db::gc::sweep;
use s3db::key_rotation::{KeyRing, ReencryptReport, SkipReason, get_or_create_keyring, reencrypt, rotate};
use s3db::lsm::WriterLease;
use s3db::{
    Acknowledge, Backend, Cas, Cipher, Collection, ErrorKind, GcConfig, LocalEngine, LocalParams, PurgeState,
    RedbBackend, Table, TableConfig, Tombstone, WriterAccess, get_json, list_all_keys, put_json,
};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const PLAIN: Collection = Collection::new("plain");
const HASHED: Collection = Collection::new("hashed").with_hash_prefix(16);
const NESTED: Collection = Collection::new_with_suffix("nested", "/.conf/config.json");

/// `entries` of `collection`, all holding 1 under a key that has been rotated.
async fn rotated(dir: &Path, collection: &Collection, entries: &[&str]) -> (Arc<Faulty>, KeyRing) {
    let (backend, _) = Faulty::new(dir);
    let b = backend.as_ref();
    let mut ring = get_or_create_keyring(b, "p1", &HashMap::new()).await.unwrap();
    for name in entries {
        write(b, ring.active_only(), collection, name, 1).await;
    }
    rotate(b, &mut ring, "p2").await.unwrap();
    (backend, ring)
}

async fn write(backend: &dyn Backend, cipher: &Cipher, collection: &Collection, name: &str, value: u32) {
    let (_, etag) = collection.get::<u32>(backend, cipher, name).await.unwrap();
    let cas = collection.put(backend, cipher, name, &value, etag.as_deref()).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

async fn value(backend: &Faulty, ring: &KeyRing, collection: &Collection, name: &str) -> Option<u32> {
    collection.get(backend, ring.active_only(), name).await.unwrap().0
}

/// Another process deletes `name` right before `reencrypt` rewrites the entry
/// `at`, and its delete goes wrong as `fault` says.
fn delete_before_rewriting(
    backend: &Arc<Faulty>,
    ring: &KeyRing,
    collection: &Collection,
    name: &'static str,
    at: &str,
    fault: Fault,
) {
    let (other, cipher, owner) = (backend.sibling(), ring.cipher().unwrap(), collection.clone());
    other.next(Op::DeleteCas, &collection.key(name).unwrap(), fault);
    let delete = async move { assert!(owner.delete(other.as_ref(), &cipher, name).await.is_err()) };
    backend.next(Op::Put, &collection.key(at).unwrap(), Fault::After(Box::pin(delete)));
}

async fn run(backend: &Faulty, ring: &KeyRing) -> anyhow::Result<ReencryptReport> {
    reencrypt(backend, ring, u64::MAX).await
}

async fn sweep_now(backend: &Faulty, cipher: &Cipher, collection: &Collection) {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = {
        let mut built = GcConfig::default();
        built.tombstone_retry_age = Duration::ZERO;
        built
    };
    // Some scenarios leave the delete pending on purpose: callers assert what it left.
    let _ = sweep(backend, cipher, collection, &config).await.unwrap();
}

async fn tombstone(backend: &Faulty, ring: &KeyRing, collection: &Collection) -> Tombstone {
    let all = collection.list_tombstones(backend, ring.active_only()).await.unwrap();
    let [(_, tombstone)] = all.try_into().unwrap();
    tombstone
}

#[tokio::test]
async fn an_unconfirmed_delete_of_a_rewritten_entry_is_still_finished() {
    for collection in [PLAIN, HASHED, NESTED] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, ring) = rotated(dir.path(), &collection, &["a", "b"]).await;
        delete_before_rewriting(&backend, &ring, &collection, "a", "a", Fault::Fail);

        let report = run(&backend, &ring).await.unwrap();
        assert!(!backend.has_faults(), "{collection:?}");
        assert!(report.is_complete(), "{collection:?}: {report:?}");
        assert_eq!(
            value(&backend, &ring, &collection, "a").await,
            Some(1),
            "{collection:?}"
        );

        sweep_now(&backend, ring.active_only(), &collection).await;
        assert_eq!(value(&backend, &ring, &collection, "a").await, None, "{collection:?}");
        assert_eq!(
            value(&backend, &ring, &collection, "b").await,
            Some(1),
            "{collection:?}"
        );
        let settled = tombstone(&backend, &ring, &collection).await;
        assert_eq!(settled.purge_state, PurgeState::Purged, "{collection:?}");

        let restored = collection
            .restore::<u32>(backend.as_ref(), ring.active_only(), "a")
            .await;
        restored.unwrap();
        assert_eq!(
            value(&backend, &ring, &collection, "a").await,
            Some(1),
            "{collection:?}"
        );
    }
}

/// There the delete can't be finished, but what lives at the name is still what was
/// deleted: it isn't to be taken for a newer entry.
#[tokio::test]
async fn a_delete_of_a_rewritten_entry_stays_owed_without_conditional_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, ring) = rotated(dir.path(), &PLAIN, &["a"]).await;
    delete_before_rewriting(&backend, &ring, &PLAIN, "a", "a", Fault::Fail);
    assert!(run(&backend, &ring).await.unwrap().is_complete());

    let refusing = Unconditional(Arc::clone(&backend));
    let settled = PLAIN.retry_pending_purge(&refusing, ring.active_only(), "a").await;
    assert!(!settled.unwrap());
    assert_eq!(value(&backend, &ring, &PLAIN, "a").await, Some(1));
    let owed = tombstone(&backend, &ring, &PLAIN).await;
    assert_eq!(owed.purge_state, PurgeState::Pending);
}

/// The delete moves to the rewritten entry, and the time of what it deleted with it.
#[tokio::test]
async fn an_unreadable_time_of_what_was_deleted_stops_the_run_only_if_it_is_newer() {
    for newer in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, ring) = rotated(dir.path(), &PLAIN, &["a", "b"]).await;
        delete_before_rewriting(&backend, &ring, &PLAIN, "a", "a", Fault::Fail);
        // Once the scan is past the history, or it would leave the object out as one
        // that no key opens.
        let (other, cipher) = (backend.sibling(), ring.cipher().unwrap());
        let spoil = async move {
            let mut times = list_all_keys(other.as_ref(), "plain/.history/a/").await.unwrap();
            times.retain(|key| key.ends_with(".meta.json"));
            let [time] = times.try_into().unwrap();
            let (_, etag) = other.get(&time).await.unwrap();
            let spoiled = if newer {
                let record = serde_json::json!({ "format": 2, "archived_at_ms": 1 });
                put_json(other.as_ref(), &time, &record, etag.as_deref(), &cipher).await
            } else {
                other.put_cas(&time, b"damaged".to_vec(), etag.as_deref()).await
            };
            assert_eq!(spoiled.unwrap(), Cas::Ok);
        };
        backend.next(Op::Put, "plain/b.json", Fault::After(Box::pin(spoil)));

        let report = run(&backend, &ring).await;
        assert!(!backend.has_faults());

        if newer {
            let error = report.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
        } else {
            report.unwrap();
            sweep_now(&backend, ring.active_only(), &PLAIN).await;
            assert_eq!(value(&backend, &ring, &PLAIN, "a").await, None);
            let restored = PLAIN.restore::<u32>(backend.as_ref(), ring.active_only(), "a").await;
            restored.unwrap();
            assert_eq!(value(&backend, &ring, &PLAIN, "a").await, Some(1));
        }
        assert_eq!(value(&backend, &ring, &PLAIN, "b").await, Some(1));
    }
}

/// The next run can't do it: it finds the entry already rewritten.
#[tokio::test]
async fn a_run_that_fails_later_on_keeps_the_delete_owed_too() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, ring) = rotated(dir.path(), &PLAIN, &["a", "b"]).await;
    delete_before_rewriting(&backend, &ring, &PLAIN, "a", "a", Fault::Fail);
    backend.next(Op::Put, "plain/b.json", Fault::Fail);
    assert!(run(&backend, &ring).await.is_err());

    sweep_now(&backend, ring.active_only(), &PLAIN).await;
    assert_eq!(value(&backend, &ring, &PLAIN, "a").await, None);
}

/// A run can outlast the age at which a sweep retries a delete.
#[tokio::test]
async fn a_sweep_during_the_run_does_not_settle_it_for_good() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, ring) = rotated(dir.path(), &PLAIN, &["a", "b"]).await;
    delete_before_rewriting(&backend, &ring, &PLAIN, "a", "a", Fault::Fail);
    let (other, cipher) = (backend.sibling(), ring.cipher().unwrap());
    let meanwhile = async move { sweep_now(&other, &cipher, &PLAIN).await };
    backend.next(Op::Put, "plain/b.json", Fault::After(Box::pin(meanwhile)));
    run(&backend, &ring).await.unwrap();
    assert!(!backend.has_faults());

    sweep_now(&backend, ring.active_only(), &PLAIN).await;
    assert_eq!(value(&backend, &ring, &PLAIN, "a").await, None);
}

/// A sweep of v0.7.1 takes the rewritten entry for another. One of any release may
/// be about to remove that tombstone, being settled, so the delete that is owed
/// again needs one at another key.
#[tokio::test]
async fn a_delete_recorded_as_done_by_an_older_sweep_is_owed_under_another_key() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, ring) = rotated(dir.path(), &PLAIN, &["a", "b"]).await;
    delete_before_rewriting(&backend, &ring, &PLAIN, "a", "a", Fault::Fail);
    let (other, cipher) = (backend.sibling(), ring.cipher().unwrap());
    let (settled, was_at) = tokio::sync::oneshot::channel();
    let older_sweep = async move {
        let (key, _) = other.list_prefix("plain/.deleted/").await.unwrap().remove(0);
        let (mut tombstone, etag) = get_json::<serde_json::Value>(other.as_ref(), &key, &cipher)
            .await
            .unwrap();
        tombstone["purge_state"] = "Purged".into();
        let cas = put_json(other.as_ref(), &key, &tombstone, etag.as_deref(), &cipher).await;
        assert_eq!(cas.unwrap(), Cas::Ok);
        settled.send(key).unwrap();
    };
    backend.next(Op::Put, "plain/b.json", Fault::After(Box::pin(older_sweep)));
    run(&backend, &ring).await.unwrap();

    let was_at = was_at.await.unwrap();
    let listed = backend.list_prefix("plain/.deleted/").await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_ne!(listed[0].0, was_at);
    sweep_now(&backend, ring.active_only(), &PLAIN).await;
    assert_eq!(value(&backend, &ring, &PLAIN, "a").await, None);
}

not_over_ballots! {
    "loads a redb bucket with etags of its own",
/// Up to v0.6.3 the `local` engines numbered every entry from 1, so these two
/// have the same etag, and the same value. The delete of "a" did land.
#[tokio::test]
async fn the_delete_of_one_entry_is_not_passed_on_to_another() {
    let now = tempfile::tempdir().unwrap();
    let (backend, ring) = rotated(now.path(), &PLAIN, &["a", "a.b"]).await;
    let mut objects = Vec::new();
    for (key, _) in backend.list_prefix("").await.unwrap() {
        let (body, _) = backend.get(&key).await.unwrap();
        objects.push((key, body, Some("1".to_string())));
    }
    let old = tempfile::tempdir().unwrap();
    let loader = RedbBackend::new(&LocalParams::new(
        old.path().to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ));
    loader.bulk_load_with_etags(objects, 1).await.unwrap();
    drop(loader);
    let (backend, _) = Faulty::new(old.path());
    delete_before_rewriting(&backend, &ring, &PLAIN, "a", "a.b", Fault::LandThenFail);
    run(&backend, &ring).await.unwrap();
    assert!(!backend.has_faults());

    assert_eq!(
        tombstone(&backend, &ring, &PLAIN).await.restore_etag.as_deref(),
        Some("1")
    );
    sweep_now(&backend, ring.active_only(), &PLAIN).await;
    assert_eq!(value(&backend, &ring, &PLAIN, "a.b").await, Some(1));
}
}

/// Written after the delete, by somebody who wants it to stay.
#[tokio::test]
async fn a_value_written_after_the_unconfirmed_delete_stays() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, ring) = rotated(dir.path(), &PLAIN, &["a", "b"]).await;
    delete_before_rewriting(&backend, &ring, &PLAIN, "a", "a", Fault::Fail);
    let (other, cipher) = (backend.sibling(), ring.cipher().unwrap());
    let update = async move { write(other.as_ref(), &cipher, &PLAIN, "a", 1).await };
    backend.next(Op::Put, "plain/b.json", Fault::After(Box::pin(update)));
    run(&backend, &ring).await.unwrap();
    assert!(!backend.has_faults());

    sweep_now(&backend, ring.active_only(), &PLAIN).await;
    assert_eq!(value(&backend, &ring, &PLAIN, "a").await, Some(1));
}

/// The whole run fits between the last look a delete takes at its entry and the
/// tombstone it writes, which the run therefore never sees.
#[tokio::test]
async fn a_delete_whose_tombstone_comes_after_the_run_is_still_finished() {
    for collection in [PLAIN, HASHED, NESTED] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, ring) = rotated(dir.path(), &collection, &["a"]).await;
        let ring = Arc::new(ring);
        let (other, cipher) = (backend.sibling(), ring.cipher().unwrap());
        let (running, whole_ring) = (backend.clone(), ring.clone());
        let whole_run = async move {
            let report = run(&running, &whole_ring).await.unwrap();
            assert!(report.is_complete(), "{report:?}");
        };
        let tombstone_key = format!("{}/.deleted/.by-hash/*", collection.prefix);
        other.next(Op::Put, &tombstone_key, Fault::After(Box::pin(whole_run)));
        other.next(Op::DeleteCas, &collection.key("a").unwrap(), Fault::Fail);
        assert!(collection.delete(other.as_ref(), &cipher, "a").await.is_err());
        assert!(!other.has_faults(), "{collection:?}");

        sweep_now(&backend, ring.active_only(), &collection).await;
        assert_eq!(value(&backend, &ring, &collection, "a").await, None, "{collection:?}");
    }
}

/// The run makes the tombstone name the rewritten entry after `restore` has
/// found that entry in place and before it removes the tombstone.
#[tokio::test]
async fn an_entry_restored_while_its_delete_is_kept_owed_stays() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, ring) = rotated(dir.path(), &PLAIN, &["a", "b"]).await;
    delete_before_rewriting(&backend, &ring, &PLAIN, "a", "a", Fault::Fail);

    let (other, cipher) = (backend.sibling(), ring.cipher().unwrap());
    let (reached, at_removal) = tokio::sync::oneshot::channel();
    let (finish_run, run_finished) = tokio::sync::oneshot::channel();
    let pause = async move {
        reached.send(()).unwrap();
        run_finished.await.unwrap();
    };
    other.next(
        Op::DeleteCas,
        "plain/.deleted/.by-hash/*",
        Fault::After(Box::pin(pause)),
    );
    let (restoring, restored) = tokio::sync::oneshot::channel();
    let start_restore = async move {
        let restore = tokio::spawn(async move { PLAIN.restore::<u32>(other.as_ref(), &cipher, "a").await });
        at_removal.await.unwrap();
        restoring.send(restore).unwrap();
    };
    backend.next(Op::Put, "plain/b.json", Fault::After(Box::pin(start_restore)));
    run(&backend, &ring).await.unwrap();
    assert!(!backend.has_faults());
    finish_run.send(()).unwrap();
    restored.await.unwrap().await.unwrap().unwrap();

    sweep_now(&backend, ring.active_only(), &PLAIN).await;
    assert_eq!(value(&backend, &ring, &PLAIN, "a").await, Some(1));
}

/// Starts a run and kills it when it is about to write `at`.
async fn run_killed_at(backend: &Arc<Faulty>, ring: &KeyRing, at: &str) {
    let (reached, waiting) = tokio::sync::oneshot::channel();
    let stop = async move {
        reached.send(()).unwrap();
        std::future::pending().await
    };
    backend.next(Op::Put, at, Fault::After(Box::pin(stop)));
    tokio::select! {
        _ = run(backend, ring) => panic!("it was meant to be killed"),
        _ = waiting => {}
    }
    assert!(!backend.has_faults());
}

#[tokio::test]
async fn a_delete_is_still_finished_after_the_run_was_killed() {
    for collection in [PLAIN, HASHED, NESTED] {
        for runs_again in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, ring) = rotated(dir.path(), &collection, &["a", "b"]).await;
            // The hash prefix decides which of the two is rewritten first.
            let mut entries = ["a", "b"].map(|name| (collection.key(name).unwrap(), name));
            entries.sort();
            let [(_, first), (last_key, last)] = entries;
            delete_before_rewriting(&backend, &ring, &collection, first, first, Fault::Fail);
            run_killed_at(&backend, &ring, &last_key).await;
            if runs_again {
                assert!(run(&backend, &ring).await.unwrap().is_complete());
            }

            // The other one still needs the retired key.
            let cipher = ring.cipher().unwrap();
            let value = async |name| collection.get::<u32>(backend.as_ref(), &cipher, name).await.unwrap().0;
            assert_eq!(value(first).await, Some(1), "{collection:?}");
            sweep_now(&backend, &cipher, &collection).await;
            assert_eq!(value(first).await, None, "{collection:?}");
            assert_eq!(value(last).await, Some(1), "{collection:?}");
            let settled = tombstone(&backend, &ring, &collection).await;
            assert_eq!(settled.purge_state, PurgeState::Purged, "{collection:?}");

            let restored = collection.restore::<u32>(backend.as_ref(), &cipher, first).await;
            restored.unwrap();
            assert_eq!(value(first).await, Some(1), "{collection:?}");
        }
    }
}

/// `a` was rewritten by a run that was killed, and its delete is still owed.
async fn killed_with_a_delete_owed(dir: &Path) -> (Arc<Faulty>, KeyRing) {
    let (backend, ring) = rotated(dir, &PLAIN, &["a", "b"]).await;
    delete_before_rewriting(&backend, &ring, &PLAIN, "a", "a", Fault::Fail);
    run_killed_at(&backend, &ring, "plain/b.json").await;
    (backend, ring)
}

/// Equal to the deleted one, but somebody wants it to stay.
#[tokio::test]
async fn a_value_written_after_the_killed_run_stays() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, ring) = killed_with_a_delete_owed(dir.path()).await;
    write(backend.as_ref(), ring.active_only(), &PLAIN, "a", 1).await;
    sweep_now(&backend, &ring.cipher().unwrap(), &PLAIN).await;
    assert_eq!(value(&backend, &ring, &PLAIN, "a").await, Some(1));

    let dir = tempfile::tempdir().unwrap();
    let (backend, ring) = killed_with_a_delete_owed(dir.path()).await;
    let restored = PLAIN.restore::<u32>(backend.as_ref(), ring.active_only(), "a").await;
    restored.unwrap();
    sweep_now(&backend, &ring.cipher().unwrap(), &PLAIN).await;
    assert_eq!(value(&backend, &ring, &PLAIN, "a").await, Some(1));
}

/// Between the sweep recognising the rewritten entry and deleting it.
#[tokio::test]
async fn a_value_written_while_the_sweep_finishes_the_delete_stays() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, ring) = killed_with_a_delete_owed(dir.path()).await;
    let cipher = ring.cipher().unwrap();
    // The first one is for the version the tombstone names.
    backend.next(Op::DeleteCas, "plain/a.json", Fault::After(Box::pin(async {})));
    let (other, writer) = (backend.sibling(), cipher.clone());
    let update = async move { write(other.as_ref(), &writer, &PLAIN, "a", 1).await };
    backend.next(Op::DeleteCas, "plain/a.json", Fault::After(Box::pin(update)));
    for _ in 0..2 {
        sweep_now(&backend, &cipher, &PLAIN).await;
        assert!(!backend.has_faults());
        assert_eq!(value(&backend, &ring, &PLAIN, "a").await, Some(1));
    }
    let settled = tombstone(&backend, &ring, &PLAIN).await;
    assert_eq!(settled.purge_state, PurgeState::Purged);
}

/// Rewriting the entry once more would lose the trace of what it was at first.
#[tokio::test]
async fn a_delete_is_still_finished_after_another_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, mut ring) = killed_with_a_delete_owed(dir.path()).await;
    rotate(backend.as_ref(), &mut ring, "p3").await.unwrap();
    let report = run(&backend, &ring).await.unwrap();
    assert_eq!(
        report.skipped,
        [("plain/a.json".to_string(), SkipReason::PendingDelete)]
    );

    let cipher = ring.cipher().unwrap();
    sweep_now(&backend, &cipher, &PLAIN).await;
    let left = PLAIN.get::<u32>(backend.as_ref(), &cipher, "a").await.unwrap().0;
    assert_eq!(left, None);
    assert!(run(&backend, &ring).await.unwrap().is_complete());
}

/// It can't open the rewritten entry, so it can't say that the delete is done.
#[tokio::test]
async fn a_sweep_without_the_new_key_leaves_the_delete_pending() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let mut ring = get_or_create_keyring(backend.as_ref(), "p1", &HashMap::new())
        .await
        .unwrap();
    let outdated = ring.cipher().unwrap();
    for name in ["a", "b"] {
        write(backend.as_ref(), &outdated, &PLAIN, name, 1).await;
    }
    rotate(backend.as_ref(), &mut ring, "p2").await.unwrap();
    let other = backend.sibling();
    other.next(Op::DeleteCas, "plain/a.json", Fault::Fail);
    let deleter = outdated.clone();
    let delete = async move { assert!(PLAIN.delete(other.as_ref(), &deleter, "a").await.is_err()) };
    backend.next(Op::Put, "plain/a.json", Fault::After(Box::pin(delete)));
    run_killed_at(&backend, &ring, "plain/b.json").await;

    sweep_now(&backend, &outdated, &PLAIN).await;
    assert_eq!(value(&backend, &ring, &PLAIN, "a").await, Some(1));
    sweep_now(&backend, &ring.cipher().unwrap(), &PLAIN).await;
    assert_eq!(value(&backend, &ring, &PLAIN, "a").await, None);
}

const LEASE: &str = "t/WRITER-LEASE.json";
const TTL: Duration = Duration::from_secs(600);

fn table_config(backend: &Arc<Faulty>, ring: &KeyRing, dir: &Path) -> TableConfig {
    TableConfig::new(backend.clone(), ring.cipher().unwrap(), "t", dir.join("t.wal"))
}

/// A table whose lease nobody holds, stored under a key that has been rotated.
async fn closed_table(dir: &Path) -> (Arc<Faulty>, KeyRing) {
    let (backend, _) = Faulty::new(&dir.join("bucket"));
    let mut ring = get_or_create_keyring(backend.as_ref(), "p1", &HashMap::new())
        .await
        .unwrap();
    let table = Table::open(
        table_config(&backend, &ring, dir),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await;
    table.unwrap().put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
    rotate(backend.as_ref(), &mut ring, "p2").await.unwrap();
    (backend, ring)
}

/// Another process rewrites the bucket, the lease included, right before the
/// next write of the lease.
fn reencrypt_before_the_next_lease_write(backend: &Arc<Faulty>, ring: &Arc<KeyRing>) {
    let (other, ring) = (backend.sibling(), ring.clone());
    let rewrite = async move { assert!(run(&other, &ring).await.unwrap().rewritten > 0) };
    backend.next(Op::Put, LEASE, Fault::After(Box::pin(rewrite)));
}

#[tokio::test]
async fn a_table_opens_while_its_lease_is_rewritten() {
    for leased in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, ring) = closed_table(dir.path()).await;
        let ring = Arc::new(ring);
        let cipher = ring.cipher().unwrap();
        reencrypt_before_the_next_lease_write(&backend, &ring);

        let access = match leased {
            true => WriterAccess::Leased(
                WriterLease::acquire(backend.as_ref(), &cipher, "t", "a", TTL)
                    .await
                    .unwrap(),
            ),
            false => WriterAccess::SingleProcess,
        };
        let table = Table::open(
            table_config(&backend, &ring, dir.path()),
            access,
            Acknowledge::InLocalLog,
        )
        .await
        .unwrap_or_else(|e| panic!("leased: {leased}: {e:#}"));
        assert!(!backend.has_faults());
        table.flush().await.unwrap().unwrap();
        table.renew_lease().await.unwrap();
        assert_eq!(table.get(b"k").await.unwrap(), Some(b"v".to_vec()));
    }
}

/// It expired, so `reencrypt` didn't take it for one in use; but nobody took it.
#[tokio::test]
async fn a_late_renewal_finds_its_lease_rewritten_and_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, mut ring) = closed_table(dir.path()).await;
    let b = backend.as_ref();
    let mut lease = WriterLease::acquire(b, &ring.cipher().unwrap(), "t", "a", Duration::ZERO)
        .await
        .unwrap();
    rotate(b, &mut ring, "p3").await.unwrap();
    let ring = Arc::new(ring);
    reencrypt_before_the_next_lease_write(&backend, &ring);
    tokio::time::sleep(Duration::from_millis(5)).await;

    let cipher = ring.cipher().unwrap();
    lease.renew(b, &cipher).await.unwrap();
    assert!(!backend.has_faults());
    let current = WriterLease::current(b, &cipher, "t").await.unwrap().unwrap();
    assert_eq!(current.holder_id, "a");
    lease.release(b, &cipher).await;
    assert_eq!(WriterLease::current(b, &cipher, "t").await.unwrap(), None);
}

/// The rewrite is no cover for someone who took the lease as well.
#[tokio::test]
async fn a_lease_taken_after_it_was_rewritten_is_not_acquired() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, ring) = closed_table(dir.path()).await;
    let ring = Arc::new(ring);
    let cipher = ring.cipher().unwrap();
    let (other, other_ring, other_cipher) = (backend.sibling(), ring.clone(), cipher.clone());
    let overtake = async move {
        run(&other, &other_ring).await.unwrap();
        // With the same id, as a process configured alike.
        let taken = WriterLease::acquire(other.as_ref(), &other_cipher, "t", "a", TTL).await;
        taken.unwrap();
    };
    backend.next(Op::Put, LEASE, Fault::After(Box::pin(overtake)));

    let refused = WriterLease::acquire(backend.as_ref(), &cipher, "t", "a", TTL).await;
    assert_eq!(ErrorKind::of(&refused.unwrap_err()), ErrorKind::Conflict);
}
