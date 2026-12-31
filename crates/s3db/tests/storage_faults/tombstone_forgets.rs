//! Several calls forgetting a tombstone of v0.7.1 while it is being moved: for a while
//! there are two of the same delete, and still only one call may say that it forgot it.

use crate::faulty::{Fault, Faulty, Marking, Op};
use crate::tombstone_races::{
    HOUR, OWN, SHARED, USERS, deleted_by_v0_7_1, dies, keys, move_tombstones, sweep_with, write,
};
use futures::future::BoxFuture;
use s3db::{Backend, Cipher};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

pub fn store(backend: Arc<Faulty>, conditional: bool) -> Arc<dyn Backend> {
    if conditional {
        backend
    } else {
        Arc::new(Marking::new(&backend, "/.restore.json"))
    }
}

async fn forget(backend: Arc<Faulty>, cipher: &Cipher, conditional: bool) -> bool {
    let backend = store(backend, conditional);
    USERS.forget_tombstone(backend.as_ref(), cipher, "a").await.unwrap()
}

/// All of a call by another process, and what it answers.
fn other_call(
    backend: &Arc<Faulty>,
    cipher: &Arc<Cipher>,
    conditional: bool,
) -> (BoxFuture<'static, ()>, oneshot::Receiver<bool>) {
    let (other, cipher) = (backend.sibling(), cipher.clone());
    let (tell, told) = oneshot::channel();
    let call = async move { tell.send(forget(other, &cipher, conditional).await).unwrap() };
    (Box::pin(call), told)
}

/// A move by another process that is stopped for good at `last`, if any.
async fn move_until(last: Option<Op>, backend: Arc<Faulty>, cipher: Arc<Cipher>, conditional: bool) {
    let store = store(backend.clone(), conditional);
    let Some(last) = last else {
        return move_tombstones(store.as_ref(), &cipher).await;
    };
    let (stop, died) = dies();
    backend.next(last, SHARED, stop);
    tokio::select! {
        () = move_tombstones(store.as_ref(), &cipher) => panic!("it was meant to die"),
        _ = died => {}
    }
}

/// One call has read the tombstone and is removing it when it is moved, and has yet to
/// look for the copy, or to remove it, when all of another call happens.
#[tokio::test]
async fn only_one_of_two_calls_forgets_a_tombstone_that_is_being_moved() {
    // The request that the move dies at, and the one that the second call precedes.
    let moves = |delete| [Some(delete), Some(Op::Put), None];
    let conditional = moves(Op::DeleteCas).map(|last| [(last, Op::Get), (last, Op::DeleteCas)]);
    let plain = moves(Op::Delete).map(|last| [(last, Op::Get), (last, Op::Put)]);
    let conditional = conditional.into_iter().flatten().map(|case| (true, case));
    let plain = plain.into_iter().flatten().map(|case| (false, case));
    for (conditional, (last, then)) in conditional.chain(plain) {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        deleted_by_v0_7_1(backend.as_ref(), &cipher).await;
        let (whole_call, told) = other_call(&backend, &cipher, conditional);
        let (faulty, other, other_cipher) = (backend.clone(), backend.sibling(), cipher.clone());
        let meanwhile = async move {
            move_until(last, other, other_cipher, conditional).await;
            faulty.next(then, OWN, Fault::After(whole_call));
        };
        let removal = if conditional { Op::DeleteCas } else { Op::Put };
        backend.next(removal, SHARED, Fault::After(Box::pin(meanwhile)));

        let ours = forget(backend.clone(), &cipher, conditional).await;
        assert!(!backend.has_faults(), "{conditional}, {last:?}, {then:?}");
        let theirs = told.await.unwrap();
        assert_ne!(ours, theirs, "{conditional}, {last:?}, {then:?}");
        assert!(keys(backend.as_ref()).await.is_empty());
        assert!(!forget(backend.clone(), &cipher, conditional).await);
    }
}

/// The tombstone says that a call is removing it, and that one is about to answer.
#[tokio::test]
async fn a_move_gives_no_second_chance_to_a_tombstone_being_removed() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    deleted_by_v0_7_1(backend.as_ref(), &cipher).await;
    let (whole_call, told) = other_call(&backend, &cipher, false);
    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let meanwhile = async move {
        move_until(None, other, other_cipher, false).await;
        whole_call.await;
    };
    backend.next(Op::Delete, SHARED, Fault::After(Box::pin(meanwhile)));
    assert!(forget(backend.clone(), &cipher, false).await);
    assert!(!backend.has_faults());
    assert!(!told.await.unwrap());
    assert!(keys(backend.as_ref()).await.is_empty());
}

/// What two sweeps count between them as forgotten and as replaced.
async fn two_sweeps(store: &dyn Backend, cipher: &Cipher, purge_age: Duration) -> (usize, usize) {
    let mut counted = (0, 0);
    for _ in 0..2 {
        let report = sweep_with(store, cipher, HOUR, purge_age).await;
        assert!(report.is_complete(), "{report:?}");
        counted.0 += report.tombstones_forgotten;
        counted.1 += report.tombstones_replaced;
    }
    counted
}

/// Moved once the first sweep has read it, whether it is old enough to go or a later
/// delete has taken its place.
#[tokio::test]
async fn sweeps_count_once_a_tombstone_that_is_being_moved() {
    for conditional in [true, false] {
        let (delete, removal) = if conditional {
            (Op::DeleteCas, Op::DeleteCas)
        } else {
            (Op::Delete, Op::Put)
        };
        for last in [Some(delete), Some(Op::Put), None] {
            for is_replaced in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let (backend, cipher) = Faulty::new(dir.path());
                let b = backend.as_ref();
                deleted_by_v0_7_1(b, &cipher).await;
                if is_replaced {
                    write(b, &cipher, 2).await;
                    USERS.delete(b, &cipher, "a").await.unwrap();
                }
                let meanwhile = move_until(last, backend.sibling(), cipher.clone(), conditional);
                backend.next(removal, SHARED, Fault::After(Box::pin(meanwhile)));
                let store = store(backend.clone(), conditional);
                let purge_age = if is_replaced { HOUR } else { Duration::ZERO };
                let counted = two_sweeps(store.as_ref(), &cipher, purge_age).await;
                assert!(!backend.has_faults());
                let expected = if is_replaced { (0, 1) } else { (1, 0) };
                assert_eq!(counted, expected, "{conditional}, {last:?}");
                assert_eq!(keys(b).await.len(), usize::from(is_replaced));
            }
        }
    }
}

/// The move died before the sweeps, with its copy checked or not.
#[tokio::test]
async fn sweeps_count_once_a_tombstone_whose_move_died() {
    for conditional in [true, false] {
        let delete = if conditional { Op::DeleteCas } else { Op::Delete };
        for last in [delete, Op::Put] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            deleted_by_v0_7_1(backend.as_ref(), &cipher).await;
            move_until(Some(last), backend.clone(), cipher.clone(), conditional).await;
            assert_eq!(keys(backend.as_ref()).await.len(), 2);
            let store = store(backend.clone(), conditional);
            // No later delete has replaced it: the two are of the same one.
            let counted = two_sweeps(store.as_ref(), &cipher, HOUR).await;
            assert_eq!(counted, (0, 0), "{conditional}, {last:?}");
            assert_eq!(USERS.list_tombstones(store.as_ref(), &cipher).await.unwrap().len(), 1);
            let counted = two_sweeps(store.as_ref(), &cipher, Duration::ZERO).await;
            assert_eq!(counted, (1, 0), "{conditional}, {last:?}");
            assert!(keys(backend.as_ref()).await.is_empty());
        }
    }
}
