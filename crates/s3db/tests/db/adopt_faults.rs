//! What becomes of making a database out of a copy if whoever does it dies, isn't alone, or isn't answered: section 9.2
//! of `docs/s3db-commit-log.md`. The clock is paused.

use crate::adopt::{
    COPY, Contents, EACH, Has, NEW, ORIGINAL, adopt, contents, copied, copy, open_at, original, others,
};
use crate::bucket::{Link, Memory, Mishap};
use crate::checkpoint::hiding_ssts;
use crate::commit::{WAIT, one};
use crate::large::large;
use crate::store::{Dying, Op, Store, cipher, objects};
use futures::future::join_all;
use s3db::db::{Database, DatabaseId};
use s3db::{Backend, Cipher, ErrorKind};
use std::sync::Arc;
use std::time::Duration;

/// Whether there is a whole database at the new root, which has to be the copy with the identifier `id`. If there is
/// none, nobody can take what is there for one.
async fn is_whole(backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>, of: &Contents, id: Option<DatabaseId>) -> bool {
    match open_at(backend, cipher, NEW).await {
        Ok(new) => {
            assert_eq!(contents(&new).await.1, of.1);
            assert!(id.is_none_or(|id| new.id() == id));
            true
        }
        Err(error) => {
            assert!(
                [ErrorKind::NotFound, ErrorKind::Refused].contains(&ErrorKind::of(&error)),
                "{error:#}"
            );
            false
        }
    }
}

/// Of the half that there is, if there is any.
async fn id_of_half(backend: &Arc<dyn Backend>, cipher: &Cipher) -> Option<DatabaseId> {
    Database::id_at(backend.as_ref(), cipher, NEW).await.ok()
}

#[tokio::test(start_paused = true)]
async fn dying_at_any_request_leaves_nothing_that_opens_wrongly() {
    for cipher in [cipher(), Arc::new(Cipher::disabled())] {
        for (has, dying) in EACH
            .iter()
            .flat_map(|has| [Dying::Before, Dying::After, Dying::Refused].map(|how| (*has, how)))
        {
            let mut halves = 0;
            for request in 1.. {
                let (backend, database) = copied(&cipher, has).await;
                let of = contents(&database).await;
                let before = objects(backend.as_ref()).await;
                let store = Store::over(&backend);
                store.die_at(request, dying);
                let failing: Arc<dyn Backend> = store.clone();
                let died = adopt(&failing, &cipher).await;
                let is_over = store.requests() < request;
                assert_eq!(others(backend.as_ref()).await, before, "{has:?}, {dying:?}, {request}");

                let half = id_of_half(&backend, &cipher).await;
                let was_whole = is_whole(&backend, &cipher, &of, half).await;
                if let Ok(id) = &died {
                    assert!(was_whole && half == Some(*id), "{has:?}, {dying:?}, {request}");
                }
                halves += usize::from(half.is_some() && !was_whole);
                // Another process, once the store is back.
                let id = adopt(&backend, &cipher).await.unwrap();
                assert!(half.is_none_or(|half| half == id), "{has:?}, {dying:?}, {request}");
                assert!(is_whole(&backend, &cipher, &of, Some(id)).await);
                assert_eq!(others(backend.as_ref()).await, before, "{has:?}, {dying:?}, {request}");
                if is_over {
                    died.unwrap();
                    break;
                }
            }
            assert!(
                halves >= if has == Has::All { 30 } else { 1 },
                "{halves}, {has:?}, {dying:?}"
            );
        }
    }
}

/// Dropped by whoever asked for it, where it waits for the store.
#[tokio::test(start_paused = true)]
async fn a_call_that_is_dropped_at_any_request_is_gone_on_with() {
    let cipher = cipher();
    for request in 1.. {
        let (backend, database) = copied(&cipher, Has::All).await;
        let of = contents(&database).await;
        let store = Store::over(&backend);
        store.before_request(request, std::future::pending());
        let stuck: Arc<dyn Backend> = store.clone();
        let left = tokio::time::timeout(Duration::from_secs(60), adopt(&stuck, &cipher)).await;
        let id = adopt(&backend, &cipher).await.unwrap();
        assert!(is_whole(&backend, &cipher, &of, Some(id)).await, "{request}");
        if let Ok(done) = left {
            assert_eq!(done.unwrap(), id);
            assert!(request > 30, "{request}");
            break;
        }
    }
}

/// What was sent and not answered arrives when the database is in use.
#[tokio::test(start_paused = true)]
async fn a_late_request_changes_nothing() {
    let cipher = cipher();
    for late in 1.. {
        let (backend, _database) = copied(&cipher, Has::All).await;
        let link = Link::new(Arc::clone(&backend), move |number, op| {
            let is_held = number == late && op == Op::Put;
            (Duration::ZERO, if is_held { Mishap::Held } else { Mishap::None })
        });
        let through: Arc<dyn Backend> = link.clone();
        let id = adopt(&through, &cipher).await.unwrap();
        let new = open_at(&backend, &cipher, NEW).await.unwrap();
        new.commit(one("t", "last", "2"), WAIT).await.unwrap();
        let (of, before) = (contents(&new).await, objects(backend.as_ref()).await);
        link.release().await;
        assert_eq!(objects(backend.as_ref()).await, before, "{late}");
        assert!(is_whole(&backend, &cipher, &of, Some(id)).await);
        if link.requests() < late {
            assert!(late > 30, "{late}");
            break;
        }
    }
}

/// Some stores leave keys out of their listings. What is there is found all the same.
#[tokio::test(start_paused = true)]
async fn an_object_that_is_not_listed_is_not_taken_for_missing() {
    let cipher = cipher();
    let (backend, database) = copied(&cipher, Has::All).await;
    let of = contents(&database).await;
    let hiding = hiding_ssts(&backend);
    let store = Store::over(&backend);
    let failing: Arc<dyn Backend> = store.clone();
    // By then some objects with rows are stored.
    let is_stored = async || !backend.list_prefix("app/new/sst/").await.unwrap().is_empty();
    while !is_stored().await {
        store.die_at(store.requests() + 50, Dying::Before);
        adopt(&failing, &cipher).await.unwrap_err();
    }
    let id = adopt(&hiding, &cipher).await.unwrap();
    assert!(is_whole(&backend, &cipher, &of, Some(id)).await);
}

#[tokio::test(start_paused = true)]
async fn several_calls_at_once_make_one_database() {
    for cipher in [cipher(), Arc::new(Cipher::disabled())] {
        for has in EACH {
            let (backend, database) = copied(&cipher, has).await;
            let of = contents(&database).await;
            // Each at its own pace.
            let links = (1..=4).map(|pace| {
                let link = Link::new(Arc::clone(&backend), move |number, _| {
                    let delay = Duration::from_millis(number as u64 * 7 % (pace * 5) + 1);
                    (delay, Mishap::None)
                });
                let link: Arc<dyn Backend> = link;
                let cipher = Arc::clone(&cipher);
                async move { adopt(&link, &cipher).await.unwrap() }
            });
            let ids = join_all(links).await;
            assert!(ids.iter().all(|id| *id == ids[0]), "{ids:?}");
            assert!(is_whole(&backend, &cipher, &of, Some(ids[0])).await);
        }
    }
}

/// A call that is behind another one may find anything there: the database has gone on, and trimmed its log.
#[tokio::test(start_paused = true)]
async fn a_call_that_is_overtaken_at_any_request_does_no_harm() {
    let cipher = cipher();
    for request in 1.. {
        let (backend, _database) = copied(&cipher, Has::All).await;
        let store = Store::over(&backend);
        store.before_request(request, {
            let (backend, cipher) = (Arc::clone(&backend), Arc::clone(&cipher));
            async move {
                adopt(&backend, &cipher).await.unwrap();
                let new = open_at(&backend, &cipher, NEW).await.unwrap();
                for value in ["2", "3", "4"] {
                    new.commit(one("t", "last", value), WAIT).await.unwrap();
                    new.commit(large("large", value), WAIT).await.unwrap();
                    assert!(new.flush(WAIT).await.unwrap());
                    new.checkpoint().await.unwrap();
                    new.trim().await.unwrap();
                }
            }
        });
        let slow: Arc<dyn Backend> = store.clone();
        let id = adopt(&slow, &cipher).await.unwrap();
        if store.requests() < request {
            assert!(request > 30, "{request}");
            break;
        }
        let new = open_at(&backend, &cipher, NEW).await.unwrap();
        assert_eq!(new.id(), id, "{request}");
        for key in ["last", "large"] {
            let row = new.snapshot().get("t", key).await.unwrap().unwrap();
            assert_eq!(row.value, b"4", "{key}, {request}");
        }
        new.commit(one("t", "last", "5"), WAIT).await.unwrap();
        assert!(new.flush(WAIT).await.unwrap());
        new.checkpoint().await.unwrap();
        new.trim().await.unwrap();
        open_at(&backend, &cipher, NEW).await.unwrap();
    }
}

/// The half that there is can be given up, whatever it has.
#[tokio::test(start_paused = true)]
async fn a_half_can_be_destroyed() {
    let cipher = cipher();
    for leaves_nothing in [false, true] {
        for request in 1.. {
            let (backend, database) = copied(&cipher, Has::All).await;
            let of = contents(&database).await;
            let store = Store::over(&backend);
            store.die_at(request, Dying::After);
            let failing: Arc<dyn Backend> = store.clone();
            let died = adopt(&failing, &cipher).await;
            let Some(half) = id_of_half(&backend, &cipher).await else {
                continue;
            };
            if died.is_ok() {
                assert!(request > 30, "{request}");
                break;
            }
            let before = others(backend.as_ref()).await;
            let (shared, its) = (Arc::clone(&backend), Arc::clone(&cipher));
            match leaves_nothing {
                false => Database::destroy(shared, its, NEW, half).await.unwrap(),
                true => Database::destroy_leaving_nothing(shared, its, NEW, half).await.unwrap(),
            }
            assert_eq!(others(backend.as_ref()).await, before);
            assert!(!is_whole(&backend, &cipher, &of, None).await);
            let again = adopt(&backend, &cipher).await;
            if leaves_nothing {
                let id = again.unwrap();
                assert_ne!(id, half);
                assert!(is_whole(&backend, &cipher, &of, Some(id)).await);
            } else {
                assert_eq!(ErrorKind::of(&again.unwrap_err()), ErrorKind::Refused);
            }
        }
    }
}

/// The new one would have some of before and some of after.
#[tokio::test(start_paused = true)]
async fn a_copy_that_changed_since_is_not_gone_on_with() {
    let cipher = cipher();
    let (backend, database) = copied(&cipher, Has::All).await;
    let adopt = |backend: &Arc<dyn Backend>| {
        // From the original, which goes on.
        Database::adopt(Arc::clone(backend), Arc::clone(&cipher), NEW, ORIGINAL, ORIGINAL)
    };
    let store = Store::over(&backend);
    let failing: Arc<dyn Backend> = store.clone();
    let mut request = 30;
    while id_of_half(&backend, &cipher).await.is_none() {
        store.die_at(store.requests() + request, Dying::Before);
        adopt(&failing).await.unwrap_err();
        request += 1;
    }
    store.come_back();
    let half = id_of_half(&backend, &cipher).await.unwrap();
    database.commit(one("t", "last", "2"), WAIT).await.unwrap();
    let before = objects(backend.as_ref()).await;
    let error = adopt(&failing).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(format!("{error:#}").contains(&half.to_string()), "{error:#}");
    assert_eq!(objects(backend.as_ref()).await, before);
    let error = open_at(&backend, &cipher, NEW).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    // The copy is of the moment that it was begun at.
    assert_eq!(crate::adopt::adopt(&backend, &cipher).await.unwrap(), half);
}

/// Or a long log would never get to its end, with a process that is always stopped too soon.
#[tokio::test(start_paused = true)]
async fn whoever_goes_on_does_not_start_again() {
    let cipher = cipher();
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    let database = original(&backend, &cipher, Has::Records).await;
    for number in 0..500 {
        database
            .commit(one("t", "last", &number.to_string()), WAIT)
            .await
            .unwrap();
    }
    assert!(database.flush(WAIT).await.unwrap());
    copy(backend.as_ref(), ORIGINAL, backend.as_ref(), COPY).await;
    let of = contents(&database).await;

    let store = Store::over(&backend);
    let through: Arc<dyn Backend> = store.clone();
    let mut id = None;
    let mut calls = 0;
    // Opening the copy takes some 520 of them each time, and seeing that it is whole a few more the first one.
    while id.is_none() {
        calls += 1;
        store.die_at(store.requests() + 800, Dying::Before);
        id = adopt(&through, &cipher).await.ok();
        assert!(calls < 10);
    }
    assert!(calls > 3, "{calls}");
    assert!(is_whole(&backend, &cipher, &of, id).await);
}
