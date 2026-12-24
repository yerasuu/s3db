//! Deletes that aren't confirmed while `reencrypt` rewrites their entries: the
//! sweep has to finish them all the same, and nothing else.

use crate::faulty::{Fault, Faulty, Op};
use s3db::gc::sweep;
use s3db::key_rotation::{KeyRing, ReencryptReport, get_or_create_keyring, reencrypt, rotate};
use s3db::{Backend, Cas, Cipher, Collection, GcConfig, LocalEngine, LocalParams, PurgeState, RedbBackend, Tombstone};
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
    let config = GcConfig {
        tombstone_retry_age: Duration::ZERO,
        ..GcConfig::default()
    };
    sweep(backend, cipher, collection, &config).await.unwrap();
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
    let loader = RedbBackend::new(&LocalParams {
        bucket: old.path().to_string_lossy().into_owned(),
        engine: LocalEngine::Redb,
    });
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
        let tombstone_key = format!("{}/.deleted/a.json", collection.prefix);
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
    other.next(Op::DeleteCas, "plain/.deleted/a.json", Fault::After(Box::pin(pause)));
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
