//! Tombstones that two calls are at, or that a call left behind when it died.

use crate::faulty::{Fault, Faulty, Op, Unconditional};
use futures::future::BoxFuture;
use s3db::gc::sweep;
use s3db::{Backend, Cas, Cipher, Collection, GcConfig, GcReport, get_json, put_json};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

const USERS: Collection = Collection::new("users");
const ENTRY: &str = "users/a.json";
const OWN: &str = "users/.deleted/.by-hash/*";
const HOUR: Duration = Duration::from_secs(3600);

async fn write(backend: &dyn Backend, cipher: &Cipher, value: u32) {
    let (_, etag) = USERS.get::<u32>(backend, cipher, "a").await.unwrap();
    let cas = USERS.put(backend, cipher, "a", &value, etag.as_deref()).await.unwrap();
    assert_eq!(cas, Cas::Ok);
}

async fn value(backend: &dyn Backend, cipher: &Cipher) -> Option<u32> {
    USERS.get(backend, cipher, "a").await.unwrap().0
}

async fn keys(backend: &dyn Backend) -> Vec<String> {
    let listed = backend.list_prefix("users/.deleted/").await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

async fn record(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Value {
    get_json::<Value>(backend, key, cipher).await.unwrap().0
}

async fn sweep_with(backend: &dyn Backend, cipher: &Cipher, retry_age: Duration, purge_age: Duration) -> GcReport {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = GcConfig::default()
        .with_tombstone_retry_age(retry_age)
        .with_tombstone_purge_age(purge_age);
    sweep(backend, cipher, &USERS, &config).await.unwrap()
}

/// A fault that tells it was reached and never goes on.
fn dies() -> (Fault, oneshot::Receiver<()>) {
    let (reached, waiting) = oneshot::channel();
    let stop: BoxFuture<'static, ()> = Box::pin(async move {
        reached.send(()).unwrap();
        std::future::pending().await
    });
    (Fault::After(stop), waiting)
}

/// Deletes until the fault that [`dies`] made is reached.
async fn delete_and_die(backend: Arc<Faulty>, cipher: Arc<Cipher>, waiting: oneshot::Receiver<()>) {
    let users = USERS;
    tokio::select! {
        _ = users.delete(backend.as_ref(), &cipher, "a") => panic!("it was meant to die"),
        _ = waiting => {}
    }
}

/// A delete of 1 whose tombstone lands once 1 has been replaced by 2 and another
/// delete has removed that one, both dying before they settled theirs. Returns the
/// keys of the tombstones, that of 1 first.
async fn both_died(backend: &Arc<Faulty>, cipher: &Arc<Cipher>) -> Vec<String> {
    write(backend.as_ref(), cipher, 1).await;
    let (slow, other) = (backend.sibling(), backend.sibling());
    let (stop_slow, slow_died) = dies();
    let (faulty, other_cipher) = (slow.clone(), cipher.clone());
    let meanwhile = async move {
        // The times recorded are in milliseconds.
        tokio::time::sleep(Duration::from_millis(5)).await;
        write(other.as_ref(), &other_cipher, 2).await;
        let (stop, died) = dies();
        other.next(Op::Get, OWN, stop);
        delete_and_die(other, other_cipher, died).await;
        faulty.next(Op::Get, ENTRY, stop_slow);
    };
    slow.next(Op::Put, OWN, Fault::After(Box::pin(meanwhile)));
    delete_and_die(slow, cipher.clone(), slow_died).await;

    let b = backend.as_ref();
    assert_eq!(value(b, cipher).await, None);
    let keys = keys(b).await;
    assert_eq!(keys.len(), 2);
    for key in &keys {
        assert_eq!(record(b, cipher, key).await["purge_state"], "Pending");
    }
    keys
}

#[tokio::test]
async fn of_two_deletes_that_died_the_one_of_the_newer_value_counts() {
    for sweeps in 0..4 {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        both_died(&backend, &cipher).await;
        let b = backend.as_ref();
        for _ in 0..sweeps {
            sweep_with(b, &cipher, Duration::ZERO, 24 * HOUR).await;
        }
        USERS.restore::<u32>(b, &cipher, "a").await.unwrap();
        assert_eq!(value(b, &cipher).await, Some(2), "after {sweeps} sweeps");
        assert!(keys(b).await.is_empty());
    }
}

/// Settling the older one alone must not make it look like the one that was confirmed.
#[tokio::test]
async fn a_sweep_between_the_ages_of_two_deletes_that_died_keeps_the_newer() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let older = both_died(&backend, &cipher).await.remove(0);
    let b = backend.as_ref();
    let mut aged = record(b, &cipher, &older).await;
    for time in ["deleted_at_ms", "read_at_ms"] {
        aged[time] = Value::from(aged[time].as_u64().unwrap() - 7_200_000);
    }
    let (_, etag) = b.get(&older).await.unwrap();
    let stored = put_json(b, &older, &aged, etag.as_deref(), &cipher).await.unwrap();
    assert_eq!(stored, Cas::Ok);

    sweep_with(b, &cipher, HOUR, 24 * HOUR).await;
    assert!(USERS.retry_pending_purge(b, &cipher, "a").await.unwrap());
    sweep_with(b, &cipher, Duration::ZERO, 24 * HOUR).await;
    assert_eq!(keys(b).await.len(), 1);
    USERS.restore::<u32>(b, &cipher, "a").await.unwrap();
    assert_eq!(value(b, &cipher).await, Some(2));
}
