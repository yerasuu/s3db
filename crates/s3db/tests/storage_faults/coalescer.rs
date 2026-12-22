use crate::faulty::{Fault, Faulty, Op};
use s3db::{Backend, Cas, WriteCoalescer};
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
