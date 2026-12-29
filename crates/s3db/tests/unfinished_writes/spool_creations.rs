//! A creation that stays queued never replaces what is at its key by the time it is
//! delivered, whoever put it there: it is set aside for a person.

use crate::spool_order::{KEY, Setup, sweep};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use s3db::{Backend, Cas, Cipher, CompressionStrategy, SecondaryIndex, Segment};
use std::sync::atomic::Ordering;

/// The values set aside, which nobody else has.
fn set_aside(s: &Setup) -> Vec<Vec<u8>> {
    let Ok(files) = std::fs::read_dir(s.spool().join("rejected")) else {
        return Vec::new();
    };
    let body = |file: std::io::Result<std::fs::DirEntry>| {
        let write = std::fs::read(file.unwrap().path()).unwrap();
        let write: serde_json::Value = serde_json::from_slice(&write).unwrap();
        assert_eq!(write["key"], KEY);
        assert!(write["expected_etag"].is_null());
        BASE64.decode(write["body"].as_str().unwrap()).unwrap()
    };
    let mut bodies: Vec<_> = files.map(body).collect();
    bodies.sort();
    bodies
}

#[tokio::test]
async fn the_first_of_the_creations_queued_by_one_process_stays() {
    for _ in 0..10 {
        let s = Setup::new(false).await;
        let process = s.process();
        for body in [b"v1", b"v2", b"v3"] {
            s.enqueue(&process, body, None).await;
        }
        let report = sweep(&process).await;
        assert_eq!((report.resolved, report.set_aside, report.still_pending), (1, 2, 0));
        assert_eq!(s.value().await, b"v1");
        assert_eq!(set_aside(&s), [b"v2", b"v3"]);
        assert_eq!(sweep(&process).await, Default::default());
    }
}

/// The one that was delivered may have been seen by now.
#[tokio::test]
async fn the_creation_that_two_processes_delivered_first_stays() {
    for has_landed in [false, true] {
        for older_sweeps_first in [false, true] {
            let when = format!("{has_landed} {older_sweeps_first}");
            let s = Setup::new(false).await;
            let (older, newer) = (s.process(), s.process());
            if has_landed {
                s.land_unheard(&older, b"v1", None).await;
            } else {
                s.enqueue(&older, b"v1", None).await;
            }
            s.enqueue(&newer, b"v2", None).await;
            let mut order = [&newer, &older];
            if older_sweeps_first {
                order.reverse();
            }
            let mut set_aside_count = 0;
            for process in order {
                let report = sweep(process).await;
                assert_eq!(report.still_pending, 0, "{when}");
                set_aside_count += report.set_aside;
            }
            assert_eq!(set_aside_count, 1, "{when}");
            let (stays, goes) = if has_landed || older_sweeps_first {
                (b"v1", b"v2")
            } else {
                (b"v2", b"v1")
            };
            assert_eq!(s.value().await, stays, "{when}");
            assert_eq!(set_aside(&s), [goes], "{when}");
        }
    }
}

#[tokio::test]
async fn a_creation_queued_behind_a_value_of_somebody_else_is_set_aside() {
    let s = Setup::new(false).await;
    let process = s.process();
    s.enqueue(&process, b"v1", None).await;
    let theirs = s.store.put_cas(KEY, b"theirs".to_vec(), None).await;
    assert_eq!(theirs.unwrap(), Cas::Ok);
    let report = sweep(&process).await;
    assert_eq!((report.resolved, report.set_aside, report.still_pending), (0, 1, 0));
    assert_eq!(s.value().await, b"theirs");
    assert_eq!(set_aside(&s), [b"v1"]);
}

/// The purpose of a unique index, also for claims made during an outage.
#[tokio::test]
async fn a_claim_that_was_delivered_is_not_taken_by_a_later_one() {
    let index = SecondaryIndex::new("index", "owner", Segment::Base64);
    let cipher = Cipher::disabled();
    let s = Setup::new(false).await;
    let (ana, bob) = (s.process(), s.process());
    let key = index.key("name").unwrap();
    for (process, owner) in [(&ana, 1_u32), (&bob, 2)] {
        let owner = rmp_serde::to_vec_named(&owner).unwrap();
        let sealed = cipher.seal(&key, &owner, CompressionStrategy::None).unwrap();
        process.enqueue(&key, sealed, None).await.unwrap();
    }
    assert_eq!(sweep(&ana).await.resolved, 1);
    assert_eq!(sweep(&bob).await.set_aside, 1);
    let owner = index.resolve::<u32>(s.store.as_ref(), &cipher, "name").await;
    assert_eq!(owner.unwrap().0, Some(1));
}

/// The key was there when the creation was sent, so it isn't owed once the key is deleted,
/// even if the sweep couldn't read whose value it was.
#[tokio::test]
async fn a_creation_that_met_another_value_does_not_wait_for_its_deletion() {
    let s = Setup::new(false).await;
    let process = s.process();
    s.enqueue(&process, b"v1", None).await;
    // After the read of the key, right before it is written.
    s.store.hold_nth(1, false);
    let others = async {
        s.store.wait_held().await;
        let theirs = s.store.put_cas(KEY, b"theirs".to_vec(), None).await;
        assert_eq!(theirs.unwrap(), Cas::Ok);
        s.store.hold_nth(0, false);
        s.store.let_go();
        s.store.wait_held().await;
        s.store.down.store(true, Ordering::SeqCst);
        s.store.let_go();
    };
    let (report, ()) = tokio::join!(sweep(&process), others);
    assert_eq!((report.set_aside, report.still_pending), (0, 1));
    s.store.down.store(false, Ordering::SeqCst);
    s.store.delete(KEY).await.unwrap().ensure_complete().unwrap();

    assert_eq!(sweep(&process).await.set_aside, 1);
    assert_eq!(s.etag().await, None);
    assert_eq!(set_aside(&s), [b"v1"]);
}
