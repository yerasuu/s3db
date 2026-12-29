//! A write that returned an error, or whose call was dropped, is never applied later: by
//! then the key may have been deleted from another machine, or its caller may have acted on
//! the error.

use crate::spool_order::{KEY, Setup, sweep};
use s3db::{Backend, SpooledBackend};
use std::sync::atomic::Ordering;

/// Every sweep there may be: that of the process that wrote, and that of the next one.
async fn sweep_all(s: &Setup, process: SpooledBackend) {
    let _ = sweep(&process).await;
    drop(process);
    if s.spool().exists() {
        s.age();
    }
    let _ = sweep(&s.process()).await;
}

#[tokio::test]
async fn a_write_that_failed_is_not_applied_later() {
    for has_first in [false, true] {
        let s = Setup::new(has_first).await;
        let (before, etag) = s.store.get(KEY).await.unwrap();
        let process = s.process();
        s.store.down.store(true, Ordering::SeqCst);
        assert!(process.put_cas(KEY, b"late".to_vec(), etag.as_deref()).await.is_err());
        s.store.down.store(false, Ordering::SeqCst);

        sweep_all(&s, process).await;

        assert_eq!(s.store.get(KEY).await.unwrap(), (before, etag));
    }
}

/// The store looks the same as if the creation had never arrived.
#[tokio::test]
async fn a_creation_without_an_answer_does_not_bring_back_a_key_deleted_from_another_machine() {
    let s = Setup::new(false).await;
    let process = s.process();
    s.store.hold_write(KEY, true);
    let cut_off = async {
        s.store.wait_held().await;
        s.store.down.store(true, Ordering::SeqCst);
        s.store.let_go();
    };
    let (put, ()) = tokio::join!(process.put_cas(KEY, b"v".to_vec(), None), cut_off);
    assert!(put.is_err());
    s.store.down.store(false, Ordering::SeqCst);
    assert_eq!(s.value().await, b"v", "it had landed");
    s.store.delete(KEY).await.unwrap().ensure_complete().unwrap();

    sweep_all(&s, process).await;

    assert_eq!(s.etag().await, None, "a deleted key must stay deleted");
}

#[tokio::test]
async fn a_write_whose_call_was_dropped_is_not_applied_later() {
    let s = Setup::new(false).await;
    let process = s.process();
    s.store.hold_write(KEY, false);
    tokio::select! {
        _ = process.put_cas(KEY, b"v".to_vec(), None) => unreachable!(),
        () = s.store.wait_held() => {}
    }

    sweep_all(&s, process).await;

    assert_eq!(s.etag().await, None);
}
