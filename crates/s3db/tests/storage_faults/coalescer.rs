#![allow(deprecated)] // `write` still has to keep what it promises

use crate::faulty::{Fault, Faulty, Op};
use s3db::{Backend, Cas, ErrorKind, WriteCoalescer};
use std::sync::Arc;
use std::time::Duration;

/// Longer than any test here runs, so only explicit flushes happen.
const NEVER: Duration = Duration::from_secs(3600);

async fn stored(backend: &Faulty) -> Vec<u8> {
    backend.get("k").await.unwrap().0
}

/// Waits for `expected` to be stored by a flush the test didn't call.
async fn wait_for(backend: &Faulty, expected: &[u8]) {
    let landed = async {
        while stored(backend).await != expected {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), landed)
        .await
        .expect("the pending write never landed");
}

#[tokio::test]
async fn a_write_whose_flush_failed_is_flushed_again() {
    for op in [Op::Get, Op::Put] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, _) = Faulty::new(dir.path());
        let coalescer = WriteCoalescer::new(backend.clone(), Duration::from_millis(5));
        backend.next(op, "k", Fault::Fail);
        // Not through `stored`, which would trip the injected read failure.
        coalescer.write("k".into(), b"v1".to_vec());
        while backend.has_faults() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        wait_for(&backend, b"v1").await;
    }
}

#[tokio::test]
async fn a_write_whose_explicit_flush_failed_stays_pending() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let coalescer = WriteCoalescer::new(backend.clone(), NEVER);
    coalescer.write("k".into(), b"v1".to_vec());

    backend.next(Op::Put, "k", Fault::Fail);
    assert!(coalescer.flush("k").await.is_err());
    assert_eq!(coalescer.flush("k").await.unwrap(), Cas::Ok);
    assert_eq!(stored(&backend).await, b"v1");
}

#[tokio::test]
async fn a_slow_flush_does_not_overwrite_a_newer_one() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let coalescer = WriteCoalescer::new(backend.clone(), NEVER);
    coalescer.write("k".into(), b"old".to_vec());

    // The newer write is flushed whole while the older one waits on its read.
    let newer = Arc::clone(&coalescer);
    let newer = async move {
        newer.write("k".into(), b"new".to_vec());
        assert_eq!(newer.flush("k").await.unwrap(), Cas::Ok);
    };
    backend.next(Op::Get, "k", Fault::After(Box::pin(newer)));

    assert_eq!(coalescer.flush("k").await.unwrap(), Cas::Conflict);
    assert_eq!(stored(&backend).await, b"new");
}

/// A caller flushes before exiting; `Ok` while another flush still holds the
/// value would let it exit with nothing stored.
#[tokio::test]
async fn flush_does_not_report_a_value_another_flush_has_not_stored_yet() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let coalescer = WriteCoalescer::new(backend.clone(), NEVER);
    coalescer.write("k".into(), b"v1".to_vec());

    backend.next(Op::Put, "k", Fault::After(Box::pin(std::future::pending())));
    let stuck = Arc::clone(&coalescer);
    let stuck = tokio::spawn(async move { stuck.flush("k").await });
    while backend.has_faults() {
        tokio::task::yield_now().await;
    }

    assert_eq!(coalescer.flush("k").await.unwrap(), Cas::Ok);
    assert_eq!(stored(&backend).await, b"v1");
    stuck.abort();
}

/// The write arrives while the flush its debounce window scheduled is already
/// running, so nothing else would flush it.
#[tokio::test]
async fn a_write_during_a_running_flush_gets_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let coalescer = WriteCoalescer::new(backend.clone(), Duration::from_millis(5));
    let newer = Arc::clone(&coalescer);
    let newer = async move { newer.write("k".into(), b"v2".to_vec()) };
    backend.next(Op::Put, "k", Fault::After(Box::pin(newer)));

    coalescer.write("k".into(), b"v1".to_vec());
    wait_for(&backend, b"v2").await;
}

const SOON: Duration = Duration::from_millis(5);

fn confirm(
    coalescer: &Arc<WriteCoalescer>,
    value: &'static [u8],
) -> impl Future<Output = anyhow::Result<Cas>> + Send + 'static {
    let coalescer = Arc::clone(coalescer);
    async move { coalescer.write_confirmed("k".into(), value.to_vec()).await }
}

#[tokio::test]
async fn a_confirmed_write_is_stored_when_it_returns() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let coalescer = WriteCoalescer::new(backend.clone(), SOON);
    for value in [&b"v1"[..], b"v2"] {
        assert_eq!(confirm(&coalescer, value).await.unwrap(), Cas::Ok);
        assert_eq!(stored(&backend.sibling()).await, value);
    }
}

/// What another process stored after the write was asked for is newer than it.
#[tokio::test]
async fn a_confirmed_write_never_replaces_what_another_process_stored_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let coalescer = WriteCoalescer::new(backend.clone(), SOON);
    let other = backend.sibling();
    let other = async move {
        assert_eq!(other.put_cas("k", b"newer".to_vec(), None).await.unwrap(), Cas::Ok);
    };
    backend.next(Op::Put, "k", Fault::After(Box::pin(other)));

    let calls = futures::future::join(confirm(&coalescer, b"a"), confirm(&coalescer, b"b"));
    let (a, b) = calls.await;
    assert_eq!((a.unwrap(), b.unwrap()), (Cas::Conflict, Cas::Conflict));
    assert_eq!(stored(&backend).await, b"newer");
}

#[tokio::test]
async fn a_confirmed_write_that_fails_tells_every_caller_and_is_not_stored_later() {
    for op in [Op::Get, Op::Put] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, _) = Faulty::new(dir.path());
        let coalescer = WriteCoalescer::new(backend.clone(), SOON);
        backend.next(op, "k", Fault::Fail);
        let calls = futures::future::join(confirm(&coalescer, b"a"), confirm(&coalescer, b"b"));
        let (a, b) = calls.await;
        for outcome in [a, b] {
            assert!(format!("{:#}", outcome.unwrap_err()).contains("injected"), "{op:?}");
        }
        tokio::time::sleep(SOON * 10).await;
        assert_eq!(stored(&backend).await, b"", "{op:?}");

        assert_eq!(confirm(&coalescer, b"again").await.unwrap(), Cas::Ok);
        assert_eq!(stored(&backend).await, b"again");
    }
}

/// Its own earlier write, still on its way, isn't somebody else's.
#[tokio::test]
async fn a_confirmed_write_during_another_one_waits_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let coalescer = WriteCoalescer::new(backend.clone(), SOON);
    let (tell, told) = tokio::sync::oneshot::channel();
    let second = confirm(&coalescer, b"second");
    let arrives = async move {
        let _ = tell.send(tokio::spawn(second));
        tokio::time::sleep(SOON * 4).await;
    };
    backend.next(Op::Put, "k", Fault::After(Box::pin(arrives)));

    assert_eq!(confirm(&coalescer, b"first").await.unwrap(), Cas::Ok);
    assert_eq!(told.await.unwrap().await.unwrap().unwrap(), Cas::Ok);
    assert_eq!(stored(&backend).await, b"second");
}

/// Cancelling the first call, whose task stores the value of all.
#[tokio::test]
async fn a_cancelled_call_does_not_take_the_others_with_it() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let coalescer = WriteCoalescer::new(backend.clone(), Duration::from_millis(50));
    let mut first = Box::pin(confirm(&coalescer, b"first"));
    assert!(futures::poll!(&mut first).is_pending());
    let second = tokio::spawn(confirm(&coalescer, b"second"));
    drop(first);
    assert_eq!(second.await.unwrap().unwrap(), Cas::Ok);
    assert_eq!(stored(&backend).await, b"second");
}

/// The task that stores them is gone: neither may its callers wait for good nor the key
/// stay with it.
#[tokio::test]
async fn a_backend_that_panics_fails_the_call_and_not_the_next_one() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let coalescer = WriteCoalescer::new(backend.clone(), SOON);
    backend.next(Op::Put, "k", Fault::After(Box::pin(async { panic!("injected panic") })));
    let error = confirm(&coalescer, b"lost").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert_eq!(confirm(&coalescer, b"next").await.unwrap(), Cas::Ok);
}

/// Flushed after it, the older value would replace the confirmed one.
#[tokio::test]
async fn an_older_unconfirmed_write_does_not_land_on_a_confirmed_one() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let coalescer = WriteCoalescer::new(backend.clone(), SOON);
    coalescer.write("k".into(), b"old".to_vec());
    assert_eq!(confirm(&coalescer, b"new").await.unwrap(), Cas::Ok);
    tokio::time::sleep(SOON * 10).await;
    coalescer.flush_all().await.unwrap();
    assert_eq!(stored(&backend).await, b"new");
}

#[tokio::test]
async fn flush_all_stores_every_key_and_reports_the_one_it_could_not() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let coalescer = WriteCoalescer::new(backend.clone(), NEVER);
    let keys: Vec<String> = (0..40).map(|n| format!("k{n}")).collect();
    for key in &keys {
        coalescer.write(key.clone(), key.clone().into_bytes());
    }
    backend.next(Op::Put, "k7", Fault::Fail);
    assert!(coalescer.flush_all().await.is_err());
    for key in keys.iter().filter(|key| *key != "k7") {
        assert_eq!(backend.get(key).await.unwrap().0, key.as_bytes());
    }
    coalescer.flush_all().await.unwrap();
    assert_eq!(backend.get("k7").await.unwrap().0, b"k7");
}

/// A newer value replaces the one being flushed: `Ok` before it is stored too would let
/// the process exit without it.
#[tokio::test]
async fn flush_all_goes_on_with_a_value_that_arrives_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let coalescer = WriteCoalescer::new(backend.clone(), NEVER);
    let newer = Arc::clone(&coalescer);
    let newer = async move { newer.write("k".into(), b"v2".to_vec()) };
    backend.next(Op::Get, "k", Fault::After(Box::pin(newer)));
    coalescer.write("k".into(), b"v1".to_vec());
    coalescer.flush_all().await.unwrap();
    assert_eq!(stored(&backend).await, b"v2");
}
