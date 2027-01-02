//! Commits that share a record, their conditions, and the queue where they wait. The clock is
//! paused but where several handles race.

use super::commit::{WAIT, one, read, with_table};
use super::commit_faults::{rival, through_store};
use super::log::{key, records};
use super::open::{create, open, open_with};
use super::outcomes::{assert_not_stored, hold, unknown, values};
use super::store::{Dying, Fault, Op, Store, redb};
use anyhow::Result;
use futures::future::join_all;
use s3db::backend::is_permanent;
use s3db::db::{Batch, Database, Options, Version};
use s3db::{Backend, ErrorKind};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, sleep};

const SHORT: Duration = Duration::from_secs(5);
const MIB: usize = 1024 * 1024;

/// How many transactions each record has, from the second on: the first one creates the table.
async fn sizes(backend: &dyn Backend) -> Vec<usize> {
    let records = records(backend).await.into_iter().skip(1);
    records.map(|record| record.txns.len()).collect()
}

fn insert(key: &str, value: &str) -> Batch {
    let mut batch = one("t", key, value);
    batch.require_absent("t", key);
    batch
}

fn replace(key: &str, value: &str, version: Version) -> Batch {
    let mut batch = one("t", key, value);
    batch.require_version("t", key, version);
    batch
}

fn place(version: Version) -> (u64, u32) {
    (version.lsn(), version.index())
}

/// `commit`, asked for after `delay`.
async fn after(delay: Duration, database: &Database, batch: Batch, timeout: Duration) -> Result<Version> {
    sleep(delay).await;
    database.commit(batch, timeout).await
}

#[tokio::test(start_paused = true)]
async fn commits_asked_for_at_once_share_records() {
    let (_dir, backend, database) = with_table().await;
    let batches = (0..100).map(|number| one("t", &format!("k{number}"), &number.to_string()));
    let commits = batches.map(|batch| database.commit(batch, WAIT));
    let versions: Vec<Version> = join_all(commits).await.into_iter().map(Result::unwrap).collect();
    assert_eq!(sizes(backend.as_ref()).await, [100]);
    for (index, version) in (0..).zip(&versions) {
        assert_eq!(place(*version), (2, index));
    }
    for database in [database, open(backend).await.unwrap()] {
        for (number, version) in versions.iter().enumerate() {
            let row = database.snapshot().get("t", format!("k{number}")).await.unwrap();
            let row = row.unwrap();
            assert_eq!((row.value, row.version), (number.to_string().into_bytes(), *version));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn what_does_not_fit_in_a_record_goes_in_the_next_one_in_order() {
    let (_dir, backend, _) = with_table().await;
    let minute = Duration::from_secs(60);
    let options = Options::default().with_batch_wait(minute);
    let database = open_with(Arc::clone(&backend), options).await.unwrap();
    let start = Instant::now();
    // The last one would fit in the first record, but it doesn't overtake the one before.
    // Of 17, and none of them is large enough to go in an object of its own.
    let lens: Vec<usize> = [60 * 1024; 18].into_iter().chain([10]).collect();
    let commits = lens.iter().enumerate().map(|(number, len)| {
        let mut batch = Batch::new();
        batch.put("t", number.to_string(), vec![0; *len]);
        let database = &database;
        async move { (database.commit(batch, WAIT).await.unwrap(), start.elapsed()) }
    });
    let ended = join_all(commits).await;
    let places: Vec<_> = ended.iter().map(|(version, _)| place(*version)).collect();
    let expected: Vec<_> = (0..17).map(|index| (2, index)).chain([(3, 0), (3, 1)]).collect();
    assert_eq!(places, expected);
    // One that is full doesn't wait for more.
    assert!(ended[16].1 < minute && ended[17].1 >= minute, "{ended:?}");

    let start = Instant::now();
    let commits = (0..1001).map(|_| database.commit(one("t", "k", "v"), WAIT));
    let places: Vec<_> = join_all(commits).await.into_iter().map(Result::unwrap).collect();
    assert_eq!((place(places[999]), place(places[1000])), ((4, 999), (5, 0)));
    assert!(start.elapsed() >= minute);
}

#[tokio::test(start_paused = true)]
async fn a_commit_waits_for_others_for_as_long_as_it_was_told_to() {
    let (_dir, backend, _) = with_table().await;
    let at_once = Options::default().with_batch_wait(Duration::ZERO);
    let database = open_with(Arc::clone(&backend), at_once).await.unwrap();
    let start = Instant::now();
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    assert_eq!(start.elapsed(), Duration::ZERO);

    let patient = Options::default().with_batch_wait(SHORT * 2);
    let database = open_with(Arc::clone(&backend), patient).await.unwrap();
    let (first, second, third) = tokio::join!(
        database.commit(one("t", "k", "first"), WAIT),
        after(SHORT, &database, one("t", "k", "second"), WAIT),
        after(SHORT * 3, &database, one("t", "k", "third"), WAIT),
    );
    let places = [first, second, third].map(|version| place(version.unwrap()));
    assert_eq!(places, [(3, 0), (3, 1), (4, 0)]);

    // Nothing can join it once there is a change behind.
    let start = Instant::now();
    let (commit, table) = tokio::join!(
        database.commit(one("t", "k", "v"), WAIT),
        database.create_table("u", WAIT)
    );
    assert_eq!(place(commit.unwrap()), (5, 0));
    table.unwrap();
    assert_eq!(start.elapsed(), Duration::ZERO);

    // Nobody is held up by one who left.
    let (left, next) = tokio::join!(
        tokio::time::timeout(SHORT, database.commit(one("t", "k", "left"), WAIT)),
        after(SHORT + SHORT / 2, &database, one("t", "k", "next"), WAIT),
    );
    assert!(left.is_err());
    assert_eq!(place(next.unwrap()), (7, 0));
    assert!(!values(backend.as_ref()).await.contains(&"left".to_string()));
}

#[tokio::test(start_paused = true)]
async fn a_condition_is_checked_right_before_its_batch() {
    let (_dir, backend, database) = with_table().await;
    let first = database.commit(insert("k", "1"), WAIT).await.unwrap();
    assert_not_stored(database.commit(insert("k", "x"), WAIT).await, ErrorKind::Conflict);
    let second = database.commit(replace("k", "2", first), WAIT).await.unwrap();
    assert_eq!(
        database.snapshot().get("t", "k").await.unwrap().unwrap().version,
        second
    );
    assert_not_stored(
        database.commit(replace("k", "x", first), WAIT).await,
        ErrorKind::Conflict,
    );
    assert_not_stored(
        database.commit(replace("never", "x", second), WAIT).await,
        ErrorKind::Conflict,
    );

    // On a row that the batch doesn't write, and one broken condition is enough.
    let mut other = one("t", "other", "yes");
    other.require_version("t", "k", second).require_absent("t", "never");
    database.commit(other.clone(), WAIT).await.unwrap();
    other.require_absent("t", "other");
    assert_not_stored(database.commit(other, WAIT).await, ErrorKind::Conflict);
    let mut both = one("t", "x", "x");
    both.require_version("t", "k", second).require_version("t", "k", first);
    assert_not_stored(database.commit(both, WAIT).await, ErrorKind::Conflict);

    // A row that was deleted isn't there, not even at the version of the deletion.
    let mut delete = Batch::new();
    delete.delete("t", "k").require_version("t", "k", second);
    let deleted = database.commit(delete, WAIT).await.unwrap();
    for version in [second, deleted] {
        assert_not_stored(
            database.commit(replace("k", "x", version), WAIT).await,
            ErrorKind::Conflict,
        );
    }
    database.commit(insert("k", "3"), WAIT).await.unwrap();
    assert_eq!(sizes(backend.as_ref()).await, [1; 5], "nothing of the others");
}

#[tokio::test(start_paused = true)]
async fn conditions_count_for_the_limits_and_need_their_table() {
    let (_dir, _backend, store, database) = through_store().await;
    let requests = store.requests();
    let mut only_conditions = Batch::new();
    only_conditions.require_absent("t", "k");
    assert!(only_conditions.is_empty());
    let mut too_many = one("t", "k", "v");
    for number in 0..10_000_u32 {
        too_many.require_absent("t", number.to_be_bytes());
    }
    let mut too_big = Batch::new();
    for number in 0..16_u8 {
        too_big.put("t", [number], vec![0; MIB - 1]);
    }
    let fits = too_big.clone();
    too_big.require_absent("t", "k");
    let mut no_key = one("t", "k", "v");
    no_key.require_absent("t", "");
    let mut no_name = one("t", "k", "v");
    no_name.require_absent("a/b", "k");
    for batch in [only_conditions, too_many, too_big, no_key, no_name] {
        assert_not_stored(database.commit(batch, WAIT).await, ErrorKind::InvalidInput);
    }
    assert_eq!(store.requests(), requests);
    database.commit(fits, WAIT).await.unwrap();

    let mut elsewhere = one("t", "k", "v");
    elsewhere.require_absent("nowhere", "secret");
    assert!(!format!("{elsewhere:?}").contains("secret"));
    assert_not_stored(database.commit(elsewhere, WAIT).await, ErrorKind::NotFound);
    database.commit(one("t", "secret", "v"), WAIT).await.unwrap();
    let error = database.commit(insert("secret", "secret"), WAIT).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict);
    assert!(!format!("{error:?}").contains("secret"));
}

#[tokio::test(start_paused = true)]
async fn of_several_inserts_of_a_row_in_a_record_one_wins() {
    let (_dir, backend, database) = with_table().await;
    let (first, second, other, third) = tokio::join!(
        database.commit(insert("k", "first"), WAIT),
        database.commit(insert("k", "second"), WAIT),
        database.commit(insert("other", "other"), WAIT),
        database.commit(insert("k", "third"), WAIT),
    );
    assert_eq!((place(first.unwrap()), place(other.unwrap())), ((2, 0), (2, 1)));
    assert_not_stored(second, ErrorKind::Conflict);
    assert_not_stored(third, ErrorKind::Conflict);
    assert_eq!(values(backend.as_ref()).await, ["first", "other"]);

    // What the ones before did counts, also if it makes room.
    let version = database.snapshot().get("t", "k").await.unwrap().unwrap().version;
    let mut delete = Batch::new();
    delete.delete("t", "k");
    let (deleted, replaced, inserted) = tokio::join!(
        database.commit(delete, WAIT),
        database.commit(replace("k", "x", version), WAIT),
        database.commit(insert("k", "again"), WAIT),
    );
    assert_eq!((place(deleted.unwrap()), place(inserted.unwrap())), ((3, 0), (3, 1)));
    assert_not_stored(replaced, ErrorKind::Conflict);
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "again");
}

/// It would be told of a row that isn't there, nor ever was.
#[tokio::test(start_paused = true)]
async fn nobody_is_beaten_by_a_commit_that_is_not_stored() {
    // Refused: the second one goes on without it.
    let (_dir, backend, store, database) = through_store().await;
    store.next(Op::Put, &key(2), Fault::Refuse);
    let (first, second) = tokio::join!(
        database.commit(insert("k", "first"), WAIT),
        database.commit(insert("k", "second"), WAIT),
    );
    assert_not_stored(first, ErrorKind::Refused);
    assert_eq!(second.unwrap().lsn(), 2);
    assert_eq!(values(backend.as_ref()).await, ["second"]);

    // In doubt: whatever becomes of it, the second one was not sent.
    let (_dir, backend, store, database) = through_store().await;
    store.next(Op::Put, &key(2), Fault::Fail);
    store.next(Op::Get, &key(2), Fault::Refuse);
    let (first, second) = tokio::join!(
        database.commit(insert("k", "first"), WAIT),
        database.commit(insert("k", "second"), WAIT),
    );
    unknown(&first.unwrap_err());
    assert_not_stored(second, ErrorKind::Refused);
    assert!(values(backend.as_ref()).await.is_empty());

    // Its position is lost once its caller has left, so it isn't sent again.
    let (_dir, backend, store, database) = through_store().await;
    let (release, held) = hold();
    store.next(Op::Put, &key(2), held);
    let taken = async {
        sleep(SHORT * 2).await;
        let other = open(Arc::clone(&backend)).await.unwrap();
        other.commit(one("t", "rival", "rival"), WAIT).await.unwrap();
        release.send(()).unwrap();
    };
    let (first, second, ()) = tokio::join!(
        database.commit(insert("k", "first"), SHORT),
        database.commit(insert("k", "second"), WAIT),
        taken,
    );
    let first = unknown(&first.unwrap_err());
    assert_eq!(second.unwrap().lsn(), 3);
    assert!(!database.settle(&first, WAIT).await.unwrap());
    assert_eq!(values(backend.as_ref()).await, ["rival", "second"]);
}

#[tokio::test(start_paused = true)]
async fn everything_is_checked_again_when_a_position_is_lost() {
    let (_dir, backend, store, database) = through_store().await;
    store.next(Op::Put, &key(2), rival(&backend, "theirs"));
    let (blind, broken, kept, last) = tokio::join!(
        database.commit(one("t", "k", "blind"), WAIT),
        database.commit(insert("rival", "ours"), WAIT),
        database.commit(insert("new", "kept"), WAIT),
        database.commit(one("t", "k", "last"), WAIT),
    );
    assert_not_stored(broken, ErrorKind::Conflict);
    let places = [blind, kept, last].map(|version| place(version.unwrap()));
    assert!(places.is_sorted(), "{places:?}");
    assert_eq!(values(backend.as_ref()).await, ["theirs", "blind", "kept", "last"]);
    assert_eq!(read(&database.snapshot(), "t", "k").await.unwrap(), "last");
}

/// Otherwise it would go on being broken forever, as a handle doesn't follow the log on its own.
#[tokio::test(start_paused = true)]
async fn a_condition_is_not_broken_by_what_others_have_undone() {
    let (_dir, backend, store, database) = through_store().await;
    let old = database.commit(one("t", "lock", "held"), WAIT).await.unwrap();
    let other = open(Arc::clone(&backend)).await.unwrap();
    let mut release = Batch::new();
    release.delete("t", "lock").require_version("t", "lock", old);
    other.commit(release, WAIT).await.unwrap();
    let theirs = other.commit(insert("new", "theirs"), WAIT).await.unwrap();

    let (taken, replaced, last) = tokio::join!(
        database.commit(insert("lock", "ours"), WAIT),
        database.commit(replace("new", "ours", theirs), WAIT),
        database.commit(one("t", "last", "v"), WAIT),
    );
    let places = [taken, replaced, last].map(|version| place(version.unwrap()));
    assert_eq!(places, [(5, 0), (5, 1), (5, 2)]);

    // One look is enough for all that are waiting, and the one that isn't broken keeps its turn.
    let requests = store.requests();
    let batches = (0..50).map(|number| match number {
        25 => one("t", "k", "in between"),
        _ => insert("lock", "x"),
    });
    let ended = join_all(batches.map(|batch| database.commit(batch, WAIT))).await;
    for (number, ended) in ended.into_iter().enumerate() {
        match number {
            25 => assert_eq!(place(ended.unwrap()), (6, 0)),
            _ => assert_not_stored(ended, ErrorKind::Conflict),
        }
    }
    assert_eq!(store.requests(), requests + 2, "a look and a write");
}

#[tokio::test(start_paused = true)]
async fn a_condition_that_can_not_be_looked_into_is_not_called_broken() {
    let (_dir, backend, store, database) = through_store().await;
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    for (how, expected) in [
        (Dying::Before, ErrorKind::Unavailable),
        (Dying::Refused, ErrorKind::Refused),
    ] {
        store.go_down(how);
        assert_not_stored(database.commit(insert("k", "x"), WAIT).await, expected);
        store.come_back();
    }
    let (_release, held) = hold();
    store.next(Op::Get, &key(3), held);
    let (looking, next) = tokio::join!(
        database.commit(insert("k", "x"), SHORT),
        database.commit(one("t", "next", "next"), WAIT),
    );
    assert_not_stored(looking, ErrorKind::Unavailable);
    assert_eq!(next.unwrap().lsn(), 3);
    assert_eq!(values(backend.as_ref()).await, ["v", "next"]);
}

#[tokio::test(start_paused = true)]
async fn a_deadline_of_one_in_a_record_is_only_its_own() {
    for is_lost in [false, true] {
        let (_dir, backend, store, database) = through_store().await;
        let (release, held) = hold();
        store.next(Op::Put, &key(2), held);
        let go_on = async {
            sleep(SHORT * 2).await;
            if is_lost {
                let other = open(Arc::clone(&backend)).await.unwrap();
                other.commit(one("t", "rival", "rival"), WAIT).await.unwrap();
            }
            release.send(()).unwrap();
        };
        let (a, b, c, ()) = tokio::join!(
            database.commit(one("t", "k", "a"), WAIT),
            database.commit(one("t", "k", "b"), SHORT),
            database.commit(one("t", "k", "c"), WAIT),
            go_on,
        );
        let b = unknown(&b.unwrap_err());
        assert_eq!(b.lsn(), 2);
        let places = [a, c].map(|version| place(version.unwrap()));
        let (expected, written): (_, &[&str]) = match is_lost {
            false => ([(2, 0), (2, 2)], &["a", "b", "c"]),
            true => ([(3, 0), (3, 1)], &["rival", "a", "c"]),
        };
        assert_eq!((places, database.settle(&b, WAIT).await.unwrap()), (expected, !is_lost));
        assert_eq!(values(backend.as_ref()).await, written);
    }
}

#[tokio::test(start_paused = true)]
async fn a_record_that_is_turned_down_fails_the_same_way_for_all_in_it() {
    let (_dir, backend, store, database) = through_store().await;
    store.next(Op::Put, &key(2), Fault::Refuse);
    let commits = (0..3).map(|_| database.commit(one("t", "k", "v"), WAIT));
    for ended in join_all(commits).await {
        let error = ended.unwrap_err();
        assert!(is_permanent(&error), "{error:#}");
        assert_not_stored(Err(error), ErrorKind::Refused);
    }
    assert!(values(backend.as_ref()).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_full_queue_makes_the_next_one_wait_for_room() {
    let (_dir, backend, _) = with_table().await;
    let store = Store::over(&backend);
    let two = Options::default().with_max_queued_commits(2);
    let database = open_with(store.clone(), two).await.unwrap();
    let (release, held) = hold();
    store.next(Op::Put, &key(2), held);
    let go_on = async {
        sleep(SHORT * 3).await;
        release.send(()).unwrap();
    };
    // The one that is on its way counts, also once its caller has left.
    let (a, b, c, d, e, ()) = tokio::join!(
        database.commit(one("t", "k", "a"), SHORT),
        after(SHORT / 5, &database, one("t", "k", "b"), WAIT),
        after(SHORT / 4, &database, one("t", "k", "c"), SHORT),
        after(SHORT / 3, &database, one("t", "k", "d"), WAIT),
        after(SHORT / 2, &database, one("t", "k", "e"), WAIT),
        go_on,
    );
    unknown(&a.unwrap_err());
    assert_not_stored(c, ErrorKind::Overloaded);
    assert!(b.unwrap() < d.as_ref().copied().unwrap() && d.unwrap() < e.unwrap());
    assert_eq!(values(backend.as_ref()).await, ["a", "b", "d", "e"]);

    // One who leaves makes room, so the next one was only waiting for its turn.
    let (_release, held) = hold();
    let next = key(u64::try_from(records(backend.as_ref()).await.len()).unwrap() + 1);
    store.next(Op::Put, &next, held);
    let (_, b, c, table) = tokio::join!(
        database.commit(one("t", "k", "a"), SHORT * 2),
        after(SHORT / 5, &database, one("t", "k", "b"), SHORT / 5),
        after(SHORT / 4, &database, one("t", "k", "c"), SHORT * 2),
        async {
            sleep(SHORT / 3).await;
            database.create_table("u", SHORT).await
        },
    );
    assert_not_stored(b, ErrorKind::Unavailable);
    assert_not_stored(c, ErrorKind::Unavailable);
    assert_eq!(ErrorKind::of(&table.unwrap_err()), ErrorKind::Overloaded);
}

#[tokio::test(start_paused = true)]
async fn the_queue_is_limited_by_bytes_too() {
    let (_dir, backend, _) = with_table().await;
    for options in [
        Options::default().with_max_queued_bytes(16 * MIB - 1),
        Options::default().with_max_queued_commits(0),
    ] {
        let error = open_with(Arc::clone(&backend), options).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
    }
    let store = Store::over(&backend);
    let least = Options::default().with_max_queued_bytes(16 * MIB);
    let database = open_with(store.clone(), least).await.unwrap();
    let mut biggest = Batch::new();
    for number in 0..16_u8 {
        biggest.put("t", [number], vec![b'v'; MIB - 1]);
    }
    let (release, held) = hold();
    store.next(Op::Put, &key(2), held);
    let go_on = async {
        sleep(SHORT * 2).await;
        release.send(()).unwrap();
    };
    let (big, late, next, ()) = tokio::join!(
        database.commit(biggest, WAIT),
        after(SHORT / 5, &database, one("t", "k", "late"), SHORT),
        after(SHORT / 4, &database, one("t", "k", "next"), WAIT),
        go_on,
    );
    assert_eq!((big.unwrap().lsn(), next.unwrap().lsn()), (2, 3));
    assert_not_stored(late, ErrorKind::Overloaded);
}

/// Each round reads the counter, so a lost update would show as a repeated value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_counter_that_several_handles_add_to_loses_nothing() {
    const ROUNDS: usize = 15;
    let (_dir, backend, _) = with_table().await;
    let writers = (0..3).map(|writer| {
        let store = Store::over(&backend);
        for lsn in (3 + writer..200).step_by(7) {
            store.next(Op::Put, &key(lsn), Fault::LandThenFail);
            store.next(Op::Put, &key(lsn + 1), Fault::Fail);
            store.next(Op::Put, &key(lsn + 2), Fault::Twice);
        }
        tokio::spawn(async move {
            let database = open(store).await.unwrap();
            // Two at once, so that they also meet in a record.
            tokio::join!(add(&database, ROUNDS), add(&database, ROUNDS));
        })
    });
    join_all(writers).await.into_iter().for_each(Result::unwrap);
    let written = values(backend.as_ref()).await;
    let expected: Vec<String> = (1..=3 * 2 * ROUNDS).map(|count| count.to_string()).collect();
    assert_eq!(written, expected);
}

async fn add(database: &Database, rounds: usize) {
    let mut done = 0;
    while done < rounds {
        let row = database.latest().await.unwrap().get("t", "count").await.unwrap();
        let batch = match row {
            None => insert("count", "1"),
            Some(row) => {
                let count: usize = String::from_utf8(row.value).unwrap().parse().unwrap();
                replace("count", &(count + 1).to_string(), row.version)
            }
        };
        let is_stored = match database.commit(batch, Duration::from_millis(40)).await {
            Ok(_) => true,
            Err(error) => match ErrorKind::of(&error) {
                ErrorKind::Conflict | ErrorKind::Unavailable => false,
                _ => database.settle(&unknown(&error), WAIT).await.unwrap(),
            },
        };
        done += usize::from(is_stored);
    }
}

/// Whatever request it dies at: of a record all is there or nothing, and what was confirmed is.
#[tokio::test(start_paused = true)]
async fn a_process_that_dies_with_several_commits_on_their_way_loses_nothing_confirmed() {
    const ROUNDS: usize = 3;
    for dying in [Dying::Before, Dying::After, Dying::Refused] {
        for request in 1.. {
            let dir = tempfile::tempdir().unwrap();
            let backend = redb(dir.path());
            create(Arc::clone(&backend)).await.unwrap();
            open(Arc::clone(&backend))
                .await
                .unwrap()
                .create_table("t", WAIT)
                .await
                .unwrap();
            let store = Store::over(&backend);
            store.next(Op::Put, &key(3), rival(&backend, "rival"));
            store.next(Op::Put, &key(4), Fault::LandThenFail);
            store.die_at(request, dying);

            let mut answers = Vec::new();
            let opened = match open(store.clone()).await {
                Ok(database) => {
                    for round in 0..ROUNDS {
                        let batches = ["a", "b", "c"].map(|name| insert(&format!("{round}{name}"), name));
                        let twice = insert(&format!("{round}a"), "twice");
                        let batches = batches.into_iter().chain([twice]);
                        let ended = join_all(batches.map(|batch| database.commit(batch, SHORT))).await;
                        answers.push(ended);
                    }
                    Ok(())
                }
                Err(error) => Err(error),
            };
            let snapshot = open(Arc::clone(&backend)).await.unwrap().snapshot();
            for (round, ended) in answers.into_iter().enumerate() {
                for (name, answer) in ["a", "b", "c", "a"].into_iter().zip(ended) {
                    let row = snapshot.get("t", format!("{round}{name}")).await.unwrap();
                    let stored = row.map(|row| (row.version, row.value));
                    let what = format!("{dying:?} {request} {round}{name}: {answer:?}");
                    match answer {
                        Ok(version) => assert_eq!(stored, Some((version, name.as_bytes().to_vec())), "{what}"),
                        Err(error) if ErrorKind::of(&error) == ErrorKind::Unconfirmed => {
                            let lsn = unknown(&error).lsn();
                            assert!(stored.is_none_or(|(version, _)| version.lsn() == lsn), "{what}");
                        }
                        Err(_) => assert!(stored.is_none_or(|(_, value)| value != b"twice"), "{what}"),
                    }
                }
            }
            for txns in sizes(backend.as_ref()).await {
                assert!([1, 3].contains(&txns), "{dying:?} {request}: {txns}");
            }
            if store.requests() < request {
                let stored = values(backend.as_ref()).await.len();
                assert_eq!(stored, 3 * ROUNDS + 1, "{dying:?} {request}: {opened:?}");
                break;
            }
        }
    }
}
