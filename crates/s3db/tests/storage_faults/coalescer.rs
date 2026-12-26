use crate::faulty::{Fault, Faulty, Op};
use s3db::{Backend, Cas, ErrorKind, WriteCoalescer};
use std::sync::Arc;
use std::time::Duration;

async fn stored(backend: &Faulty) -> Vec<u8> {
    backend.get("k").await.unwrap().0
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
