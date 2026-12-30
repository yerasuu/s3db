//! Destroying a database on a store that fails, by somebody who dies halfway, and while others write.
//! The clock is paused.

use crate::checkpoint::{has_all, key as checkpoint_key, overwrite, put_row, with_checkpoint_in_memory};
use crate::commit::{WAIT, one, read, with_table};
use crate::destroy::{BOTH, Remains, assert_destroyed, destroy, fenced, id_there, is_fence};
use crate::log::{HEADER, key};
use crate::open::{create, open};
use crate::outcomes::unknown;
use crate::store::{Dying, Fault, Op, Store, objects, put};
use s3db::db::Database;
use s3db::{Backend, Cas, ErrorKind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Notify;

const FORMAT: &str = "app/main/FORMAT";

/// Whoever opens it finds all that it had, or that it can't be opened. Never less, nor an empty one. It can
/// be as long as nothing was changed: `FORMAT` is as in `before`, and nothing ends the log.
async fn is_whole_or_closed(backend: &Arc<dyn Backend>, before: &(Vec<u8>, Option<String>), what: &str) {
    let is_unchanged = backend.get(FORMAT).await.unwrap() == *before && backend.get(&key(8)).await.unwrap().1.is_none();
    match open(Arc::clone(backend)).await {
        Ok(database) => has_all(&database).await,
        Err(error) => {
            assert!(!is_unchanged, "{what}: {error:#}");
            let kind = ErrorKind::of(&error);
            assert!(
                matches!(kind, ErrorKind::Refused | ErrorKind::Corrupt),
                "{what}: {error:#}"
            );
            // Nor is a new one created over it.
            assert!(create(Arc::clone(backend)).await.is_err(), "{what}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn whoever_dies_at_any_request_is_followed_by_another_call() {
    for remains in BOTH {
        for dying in [Dying::Before, Dying::After, Dying::Refused] {
            let mut first = 1;
            loop {
                let what = format!("{remains:?}, {dying:?} {first}");
                let (backend, database) = with_checkpoint_in_memory().await;
                let id = database.id();
                let before = backend.get(FORMAT).await.unwrap();
                let store = Store::over(&backend);
                store.die_at(first, dying);
                let through: Arc<dyn Backend> = store.clone();
                let ended = destroy(&through, id, remains).await;
                if store.requests() < first {
                    ended.unwrap();
                    break;
                }
                assert!(
                    ended.is_err() || matches!(dying, Dying::After | Dying::Before),
                    "{what}"
                );
                if backend.get(FORMAT).await.unwrap().1.is_some() {
                    is_whole_or_closed(&backend, &before, &what).await;
                    destroy(&backend, id, remains).await.unwrap();
                }
                match remains {
                    Remains::Fence => {
                        let (remnants, _) = fenced(backend.as_ref()).await;
                        assert_eq!(remnants, 7, "{what}");
                        assert_destroyed(open(Arc::clone(&backend)).await);
                        assert_destroyed(database.commit(one("t", "k", "late"), WAIT).await);
                    }
                    Remains::Nothing => {
                        assert_eq!(objects(backend.as_ref()).await, [], "{what}");
                        create(Arc::clone(&backend)).await.unwrap();
                    }
                }
                first += 1;
            }
            assert!(first > 30, "{first}");
        }
    }
}

/// Whoever dies right after it puts one there leaves it, in a database that nothing else happened to.
#[tokio::test(start_paused = true)]
async fn what_a_listing_is_checked_with_is_no_record() {
    let (backend, database) = with_checkpoint_in_memory().await;
    let store = Store::over(&backend);
    // The first two requests read `FORMAT` and put it in `log/`.
    store.die_at(3, Dying::Before);
    let through: Arc<dyn Backend> = store.clone();
    destroy(&through, database.id(), Remains::Fence).await.unwrap_err();
    let listed = backend.list_prefix("app/main/log/").await.unwrap();
    assert_eq!(listed.len(), 8);
    assert!(listed[7].0.contains("s3db-listing-witness-"), "{listed:?}");
    has_all(&open(Arc::clone(&backend)).await.unwrap()).await;
    database.commit(one("t", "late", "4"), WAIT).await.unwrap();
    has_all(&open(backend).await.unwrap()).await;
}

/// There can be more of what isn't a record than one page of a listing has, and a record behind it.
#[tokio::test(start_paused = true)]
async fn only_a_record_shows_that_another_one_is_lost() {
    let (backend, _) = with_checkpoint_in_memory().await;
    for nth in 0..1001 {
        put(backend.as_ref(), &format!("{}-{nth:04}", key(8)), b"of the application").await;
    }
    has_all(&open(Arc::clone(&backend)).await.unwrap()).await;
    put(backend.as_ref(), &key(9), b"a record").await;
    let error = open(backend).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
}

/// Then the positions are free already, and get a fence of their own.
#[tokio::test(start_paused = true)]
async fn what_began_to_leave_nothing_can_end_with_a_fence() {
    let (backend, database) = with_checkpoint_in_memory().await;
    let store = Store::over(&backend);
    for _ in 0..8 {
        store.next(Op::Delete, FORMAT, Fault::Fail);
    }
    let through: Arc<dyn Backend> = store.clone();
    let error = destroy(&through, database.id(), Remains::Nothing).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert_eq!(backend.list_prefix("").await.unwrap().len(), 1);
    // That is what a call that leaves nothing can't keep from happening.
    for value in ["lost", "as well"] {
        put_row(&database, "k", value).await;
    }
    destroy(&backend, database.id(), Remains::Fence).await.unwrap();
    assert_destroyed(database.commit(one("t", "k", "late"), WAIT).await);
    are_taken(&backend, 10).await;
    destroy(&backend, database.id(), Remains::Nothing).await.unwrap();
    assert_eq!(objects(backend.as_ref()).await, []);
}

/// What is at each position up to `end` is what a destroyed database leaves there.
async fn are_taken(backend: &Arc<dyn Backend>, end: u64) {
    for lsn in 1..=end {
        let (body, etag) = backend.get(&key(lsn)).await.unwrap();
        assert!(etag.is_some(), "position {lsn} is free");
        assert!(body.starts_with(HEADER) || is_fence(&key(lsn), &body), "{lsn}");
    }
}

/// More of them than are looked at to find where trimming goes on.
#[tokio::test(start_paused = true)]
async fn a_position_that_was_lost_is_taken_again() {
    let (backend, database) = with_checkpoint_in_memory().await;
    for nth in 0..53 {
        put_row(&database, "k", &nth.to_string()).await;
    }
    destroy(&backend, database.id(), Remains::Fence).await.unwrap();
    are_taken(&backend, 61).await;
    for lost in [1, 5, 6, 40, 61] {
        backend.delete(&key(lost)).await.unwrap().ensure_complete().unwrap();
    }
    destroy(&backend, database.id(), Remains::Fence).await.unwrap();
    are_taken(&backend, 61).await;
    assert_destroyed(database.commit(one("t", "k", "late"), WAIT).await);
}

/// A handle that is behind gets there first. What it wrote goes as well.
#[tokio::test(start_paused = true)]
async fn a_commit_in_the_place_of_a_lost_one_is_destroyed() {
    let (backend, database) = with_checkpoint_in_memory().await;
    // Without the checkpoint, so that it reads the log and stops there.
    let rest = backend.get(&key(3)).await.unwrap().0;
    let checkpoint = backend.get(&checkpoint_key(7)).await.unwrap().0;
    for gone in [checkpoint_key(7), key(3), key(4), key(5), key(6), key(7)] {
        backend.delete(&gone).await.unwrap().ensure_complete().unwrap();
    }
    let behind = open(Arc::clone(&backend)).await.unwrap();
    assert_eq!(behind.snapshot().lsn(), 2);
    put(backend.as_ref(), &checkpoint_key(7), &checkpoint).await;
    put(backend.as_ref(), &key(4), &rest).await;
    let store = Store::over(&backend);
    let commit = async move { put_row(&behind, "k", "lost").await };
    store.next(Op::Put, &key(3), Fault::After(Box::pin(commit)));
    let through: Arc<dyn Backend> = store.clone();
    let error = destroy(&through, database.id(), Remains::Fence).await.unwrap_err();
    // The one at 4 is of another position.
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    backend.delete(&key(4)).await.unwrap().ensure_complete().unwrap();
    destroy(&through, database.id(), Remains::Fence).await.unwrap();
    assert!(!store.has_faults());
    are_taken(&backend, 5).await;
}

#[tokio::test(start_paused = true)]
async fn a_request_that_fails_for_a_moment_is_repeated() {
    for fault in [
        || Fault::Fail,
        || Fault::LandThenFail,
        || Fault::Twice,
        || Fault::Conflict,
    ] {
        for at in [key(8), FORMAT.to_string(), key(3)] {
            let (backend, database) = with_checkpoint_in_memory().await;
            let store = Store::over(&backend);
            store.next(Op::Put, &at, fault());
            let through: Arc<dyn Backend> = store.clone();
            destroy(&through, database.id(), Remains::Fence).await.unwrap();
            assert!(!store.has_faults(), "{at}");
            assert_eq!(fenced(backend.as_ref()).await, (7, 8), "{at}");
        }
    }
}

/// It gets the position that the fence was for each time, so the fence has to get ahead of it. All that
/// it was told is stored was so before the end of the log.
#[tokio::test(start_paused = true)]
async fn a_writer_that_never_stops_is_stopped() {
    let (_dir, backend, database) = with_table().await;
    let store = Store::over(&backend);
    for lsn in [2, 3, 5] {
        let writer = database.clone();
        store.next(
            Op::Put,
            &key(lsn),
            Fault::After(Box::pin(async move {
                while writer.snapshot().lsn() < lsn {
                    put_row(&writer, "k", "v").await;
                }
            })),
        );
    }
    let through: Arc<dyn Backend> = store.clone();
    destroy(&through, database.id(), Remains::Fence).await.unwrap();
    assert!(!store.has_faults());
    assert_eq!(fenced(backend.as_ref()).await, (5, 9));
    assert_destroyed(database.commit(one("t", "k", "late"), WAIT).await);
}

/// Whatever goes on at once, what is confirmed is before every fence.
#[tokio::test]
async fn nothing_is_confirmed_past_the_fence() {
    let (_dir, backend, database) = with_table().await;
    let is_over = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..3)
        .map(|_| {
            let (backend, is_over) = (Arc::clone(&backend), Arc::clone(&is_over));
            tokio::spawn(async move {
                let database = open(backend).await.unwrap();
                let mut last = 0;
                loop {
                    let was_over = is_over.load(Ordering::SeqCst);
                    match database.commit(one("t", "k", "v"), WAIT).await {
                        Ok(version) => {
                            assert!(!was_over, "confirmed after the end");
                            last = version.lsn();
                        }
                        Err(error) => {
                            assert_destroyed::<()>(Err(error));
                            return last;
                        }
                    }
                }
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(100)).await;
    destroy(&backend, database.id(), Remains::Fence).await.unwrap();
    is_over.store(true, Ordering::SeqCst);
    let (remnants, _) = fenced(backend.as_ref()).await;
    for writer in writers {
        assert!(writer.await.unwrap() <= remnants);
    }
}

/// Its writer doesn't know whether it is stored, and is told right whatever became of it.
#[tokio::test(start_paused = true)]
async fn a_commit_on_its_way_is_settled_after_the_end() {
    for lands_first in [false, true] {
        let (_dir, backend, _) = with_table().await;
        let store = Store::over(&backend);
        let writer = open(store.clone()).await.unwrap();
        store.next(Op::Put, &key(2), Fault::Strand);
        store.next(Op::Get, &key(2), Fault::Refuse);
        let unknown = unknown(&writer.commit(one("t", "k", "v"), WAIT).await.unwrap_err());
        if lands_first {
            assert_eq!(store.land_late().await, Cas::Ok);
        }
        destroy(&backend, writer.id(), Remains::Fence).await.unwrap();
        if !lands_first {
            assert_eq!(store.land_late().await, Cas::Conflict);
        }
        assert_eq!(writer.settle(&unknown, WAIT).await.unwrap(), lands_first);
        assert_destroyed(writer.commit(one("t", "k", "w"), WAIT).await);
    }
}

/// It has read `FORMAT`, and by the time that it looks for the log there is nothing.
#[tokio::test(start_paused = true)]
async fn one_that_goes_while_it_is_opened_does_not_open_empty() {
    for remains in BOTH {
        for at in ["app/main/ckpt/", "app/main/log/", "app/main/sst/"] {
            let (backend, database) = with_checkpoint_in_memory().await;
            let id = database.id();
            // So that the listing of `sst/`, which is only for an empty log, is asked for too.
            if at == "app/main/sst/" {
                destroy(&backend, id, Remains::Nothing).await.unwrap();
                create(Arc::clone(&backend)).await.unwrap();
            }
            let id = Database::id_at(backend.as_ref(), &crate::store::cipher(), "app/main")
                .await
                .unwrap();
            let store = Store::over(&backend);
            let other = Arc::clone(&backend);
            let gone = async move { destroy(&other, id, remains).await.unwrap() };
            store.next(Op::List, at, Fault::After(Box::pin(gone)));
            let opened = open(store.clone()).await;
            assert!(!store.has_faults(), "{at}");
            assert_destroyed(opened);
        }
    }
}

/// Wherever the reading of the log is by then: what is gone of it isn't its end, nor is it damaged.
#[tokio::test(start_paused = true)]
async fn one_that_goes_while_it_is_opened_is_not_opened_in_part() {
    for has_checkpoint in [false, true] {
        for remains in BOTH {
            let mut number = 1;
            loop {
                let (backend, database) = with_checkpoint_in_memory().await;
                if !has_checkpoint {
                    let gone = backend.delete(&checkpoint_key(7)).await.unwrap();
                    gone.ensure_complete().unwrap();
                }
                let id = database.id();
                let store = Store::over(&backend);
                let other = Arc::clone(&backend);
                store.before_request(number, async move { destroy(&other, id, remains).await.unwrap() });
                let opened = open(store.clone()).await;
                if store.requests() < number {
                    assert_eq!(opened.unwrap().snapshot().lsn(), 7);
                    break;
                }
                if number == 1 && remains == Remains::Nothing {
                    assert_eq!(ErrorKind::of(&opened.unwrap_err()), ErrorKind::NotFound);
                } else {
                    assert_destroyed(opened);
                }
                number += 1;
            }
            assert!(number > 5, "{number}");
        }
    }
}

/// The other one deletes everything between two requests of the first, which must leave nothing either.
#[tokio::test(start_paused = true)]
async fn several_calls_at_once_do_as_one() {
    let mut first = 1;
    loop {
        let (backend, database) = with_checkpoint_in_memory().await;
        let (id, count) = (database.id(), first);
        let store = Store::over(&backend);
        let other = Arc::clone(&backend);
        store.before_request(
            first,
            async move { destroy(&other, id, Remains::Nothing).await.unwrap() },
        );
        let through: Arc<dyn Backend> = store.clone();
        let ended = destroy(&through, id, Remains::Nothing).await;
        if store.requests() < count {
            ended.unwrap();
            break;
        }
        if let Err(error) = ended {
            assert_eq!(ErrorKind::of(&error), ErrorKind::NotFound, "{first}: {error:#}");
        }
        assert_eq!(objects(backend.as_ref()).await, [], "{first}");
        first += 1;
    }
    assert!(first > 30, "{first}");

    let (backend, database) = with_checkpoint_in_memory().await;
    let id = database.id();
    let (a, b, c) = tokio::join!(
        destroy(&backend, id, Remains::Fence),
        destroy(&backend, id, Remains::Fence),
        destroy(&backend, id, Remains::Fence)
    );
    for ended in [a, b, c] {
        ended.unwrap();
    }
    assert_eq!(fenced(backend.as_ref()).await.0, 7);
}

/// Its fence lands once the other call has emptied the log, which then ends before this one deletes
/// anything.
#[tokio::test(start_paused = true)]
async fn a_fence_that_lands_behind_another_call_does_not_stay() {
    for remains in BOTH {
        let (backend, database) = with_checkpoint_in_memory().await;
        let id = database.id();
        let (store, others) = (Store::over(&backend), Store::over(&backend));
        let (is_last, may_end, has_ended) = (
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
        );
        let (last, end) = (Arc::clone(&is_last), Arc::clone(&may_end));
        let gate = async move {
            last.notify_one();
            end.notified().await;
        };
        others.next(Op::Delete, FORMAT, Fault::After(Box::pin(gate)));
        let (then, ended) = (Arc::clone(&store), Arc::clone(&has_ended));
        let meanwhile = async move {
            tokio::spawn(async move {
                let through: Arc<dyn Backend> = others;
                destroy(&through, id, Remains::Nothing).await.unwrap();
                ended.notify_one();
            });
            is_last.notified().await;
            // This one finds in `FORMAT` where the other one ended the log, and lists the checkpoints next.
            let end = async move {
                may_end.notify_one();
                has_ended.notified().await;
            };
            then.next(Op::List, "app/main/ckpt/", Fault::After(Box::pin(end)));
        };
        store.next(Op::Put, &key(8), Fault::After(Box::pin(meanwhile)));
        let through: Arc<dyn Backend> = store.clone();
        destroy(&through, id, remains).await.unwrap();
        assert!(!store.has_faults());
        assert_eq!(backend.list_prefix("").await.unwrap(), [], "{remains:?}");
    }
}

/// It never learns that its fence is there.
#[tokio::test(start_paused = true)]
async fn a_fence_does_not_stay_after_an_error_either() {
    for remains in BOTH {
        let (backend, database) = with_checkpoint_in_memory().await;
        let id = database.id();
        let store = Store::over(&backend);
        let (then, other) = (Arc::clone(&store), Arc::clone(&backend));
        let meanwhile = async move {
            destroy(&other, id, Remains::Nothing).await.unwrap();
            then.next(Op::Get, &key(8), Fault::Refuse);
        };
        let fault = Fault::Then(Box::pin(meanwhile), Box::new(Fault::LandThenFail));
        store.next(Op::Put, &key(8), fault);
        let through: Arc<dyn Backend> = store.clone();
        let error = destroy(&through, id, remains).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        assert!(!store.has_faults());
        assert_eq!(backend.list_prefix("").await.unwrap(), [], "{remains:?}");
    }
}

/// There is a new database by the time that the first request of this call is repeated, or that it gets to
/// put its fence.
#[tokio::test(start_paused = true)]
async fn a_call_that_is_late_leaves_a_new_database_alone() {
    // The last one looks for the end of the log, and finds position 5 free by then.
    for (op, at, fence) in [
        (Op::Delete, key(1), 8),
        (Op::Delete, checkpoint_key(7), 8),
        (Op::Get, key(8), 5),
    ] {
        let (backend, database) = with_checkpoint_in_memory().await;
        let id = database.id();
        let store = Store::over(&backend);
        let other = Arc::clone(&backend);
        let meanwhile = async move {
            destroy(&other, id, Remains::Nothing).await.unwrap();
            let database = create(other).await.unwrap();
            database.create_table("t", WAIT).await.unwrap();
            put_row(&database, "new", "1").await;
        };
        // Nothing is sent there, not even to be taken back.
        store.next(Op::Put, &key(fence), Fault::Fail);
        let fault = match op {
            Op::Delete => Fault::Then(Box::pin(meanwhile), Box::new(Fault::Fail)),
            _ => Fault::After(Box::pin(meanwhile)),
        };
        store.next(op, &at, fault);
        let through: Arc<dyn Backend> = store.clone();
        destroy(&through, id, Remains::Nothing).await.unwrap();
        assert_eq!(store.has_faults(), op == Op::Get, "{op:?} {at}");
        let database = open(backend).await.unwrap();
        assert_eq!(database.snapshot().lsn(), 2, "{op:?} {at}");
        assert_eq!(read(&database.snapshot(), "t", "new").await.unwrap(), "1");
    }
}

/// As far as it says, nobody could ever get there, nor put a fence at each position before it.
#[tokio::test(start_paused = true)]
async fn a_stray_object_is_not_the_end_of_the_log() {
    let far = 9_000_000_000_000_000;
    for remains in BOTH {
        // 16 is the first position that is looked at behind the end of a log of 8.
        for strays in [
            vec![far],
            vec![16],
            vec![3000, 3001, far],
            vec![u64::MAX - 1],
            vec![u64::MAX],
        ] {
            let (backend, database) = with_checkpoint_in_memory().await;
            put_row(&database, "k", "8").await;
            for stray in &strays {
                put(backend.as_ref(), &key(*stray), b"a stray object").await;
            }
            let store = Store::over(&backend);
            store.die_at(500, Dying::Refused);
            let through: Arc<dyn Backend> = store.clone();
            let ended = destroy(&through, database.id(), remains).await;
            if remains == Remains::Nothing {
                ended.unwrap();
                assert_eq!(backend.list_prefix("").await.unwrap(), [], "{strays:?}");
                continue;
            }
            assert_destroyed(open(Arc::clone(&backend)).await);
            // So close to the end it may as well be a record that is damaged.
            if strays == [16] {
                assert_eq!(ErrorKind::of(&ended.unwrap_err()), ErrorKind::Corrupt);
            } else {
                ended.unwrap();
            }
            assert_destroyed(database.commit(one("t", "k", "late"), WAIT).await);
            for (stray, next) in [(3000, 3002), (far, far + 1)] {
                // Nor could anybody who does go on from there.
                let has_fence = backend.get(&key(next)).await.unwrap().1.is_some();
                assert_eq!(has_fence, strays.contains(&stray), "{strays:?} {next}");
            }
        }
    }
}

/// With the one before it lost, only the handles that had read it know how far the log goes.
#[tokio::test(start_paused = true)]
async fn a_damaged_record_behind_a_lost_one_is_still_the_last() {
    for lost in [vec![6], vec![1, 2, 3, 4, 5, 6]] {
        let (backend, database) = with_checkpoint_in_memory().await;
        for lsn in lost.iter().chain([&7]) {
            backend.delete(&key(*lsn)).await.unwrap().ensure_complete().unwrap();
        }
        put(backend.as_ref(), &key(7), b"it was a record").await;
        let store = Store::over(&backend);
        // It ends the log, and dies before it says so in `FORMAT`.
        store.next(Op::Put, FORMAT, Fault::Refuse);
        let through: Arc<dyn Backend> = store.clone();
        destroy(&through, database.id(), Remains::Nothing).await.unwrap_err();
        assert!(!store.has_faults());
        assert_destroyed(database.commit(one("t", "k", "late"), WAIT).await);
        for lsn in &lost {
            assert!(
                backend.get(&key(*lsn)).await.unwrap().1.is_some(),
                "{lost:?}: {lsn} is free"
            );
        }
        destroy(&backend, database.id(), Remains::Nothing).await.unwrap();
        assert_eq!(backend.list_prefix("").await.unwrap(), []);
    }
}

/// The fence behind a stray object isn't taken for the end by the next call.
#[tokio::test(start_paused = true)]
async fn whoever_dies_with_a_stray_object_there_is_followed_too() {
    for remains in BOTH {
        let mut first = 1;
        loop {
            let (backend, database) = with_checkpoint_in_memory().await;
            put(backend.as_ref(), &key(9_000_000_000_000_000), b"a stray object").await;
            let store = Store::over(&backend);
            store.die_at(first, Dying::Refused);
            let through: Arc<dyn Backend> = store.clone();
            if destroy(&through, database.id(), remains).await.is_ok() {
                break;
            }
            let again = Store::over(&backend);
            again.die_at(500, Dying::Refused);
            let through: Arc<dyn Backend> = again.clone();
            destroy(&through, database.id(), remains).await.unwrap();
            assert_destroyed_or_none(&backend).await;
            first += 1;
        }
        assert!(first > 30, "{first}");
    }
}

async fn assert_destroyed_or_none(backend: &Arc<dyn Backend>) {
    match backend.get(FORMAT).await.unwrap().1 {
        Some(_) => assert_destroyed(open(Arc::clone(backend)).await),
        None => assert_eq!(backend.list_prefix("").await.unwrap(), []),
    }
}

/// At no point can a new database be created over the rest, nor is it left without anything that tells whose
/// it is.
#[tokio::test(start_paused = true)]
async fn whoever_dies_without_format_is_followed_by_another_call() {
    for remains in BOTH {
        for dying in [Dying::Before, Dying::After, Dying::Refused] {
            let mut first = 1;
            loop {
                let what = format!("{remains:?}, {dying:?} {first}");
                let (backend, database) = with_checkpoint_in_memory().await;
                let id = database.id();
                backend.delete(FORMAT).await.unwrap().ensure_complete().unwrap();
                let store = Store::over(&backend);
                store.die_at(first, dying);
                let through: Arc<dyn Backend> = store.clone();
                let ended = destroy(&through, id, remains).await;
                if store.requests() < first {
                    ended.unwrap();
                    break;
                }
                if !backend.list_prefix("").await.unwrap().is_empty() {
                    let kind = ErrorKind::of(&create(Arc::clone(&backend)).await.unwrap_err());
                    assert!(
                        matches!(kind, ErrorKind::Corrupt | ErrorKind::Refused),
                        "{what}: {kind:?}"
                    );
                    assert_eq!(id_there(&backend).await.unwrap(), id, "{what}");
                    destroy(&backend, id, remains).await.unwrap();
                }
                match remains {
                    Remains::Fence => assert_eq!(fenced(backend.as_ref()).await.0, 7, "{what}"),
                    Remains::Nothing => assert_eq!(backend.list_prefix("").await.unwrap(), [], "{what}"),
                }
                first += 1;
            }
            assert!(first > 30, "{first}");
        }
    }
}

/// What a listing was checked with isn't of any database, and says nothing of one.
#[tokio::test(start_paused = true)]
async fn what_a_listing_is_checked_with_is_nothing_of_a_database() {
    let (backend, database) = with_checkpoint_in_memory().await;
    let store = Store::over(&backend);
    store.die_at(3, Dying::Before);
    let through: Arc<dyn Backend> = store.clone();
    destroy(&through, database.id(), Remains::Nothing).await.unwrap_err();
    for (key, _) in backend.list_prefix("").await.unwrap() {
        if !key.contains("s3db-listing-witness-") {
            backend.delete(&key).await.unwrap().ensure_complete().unwrap();
        }
    }
    assert_eq!(backend.list_prefix("").await.unwrap().len(), 1);
    let error = destroy(&backend, database.id(), Remains::Nothing).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::NotFound, "{error:#}");
    let database = create(Arc::clone(&backend)).await.unwrap();
    database.create_table("t", WAIT).await.unwrap();
    assert_eq!(open(backend).await.unwrap().snapshot().lsn(), 1);
}

/// Somebody puts it back while the rest is being deleted. That isn't another call having ended.
#[tokio::test(start_paused = true)]
async fn a_format_that_comes_back_does_not_end_it_well() {
    for remains in BOTH {
        let (backend, database) = with_checkpoint_in_memory().await;
        let id = database.id();
        let store = Store::over(&backend);
        let (before, other) = (backend.get(FORMAT).await.unwrap().0, Arc::clone(&backend));
        let restored = async move { overwrite(other.as_ref(), FORMAT, before).await };
        let fault = Fault::Then(Box::pin(restored), Box::new(Fault::Fail));
        store.next(Op::Delete, &checkpoint_key(7), fault);
        let through: Arc<dyn Backend> = store.clone();
        let error = destroy(&through, id, remains).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
        assert_destroyed(open(Arc::clone(&backend)).await);
        destroy(&backend, id, remains).await.unwrap();
        if remains == Remains::Nothing {
            assert_eq!(backend.list_prefix("").await.unwrap(), []);
        }
    }
}
