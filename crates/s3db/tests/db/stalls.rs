//! For how long a handle keeps the thread of its runtime from everything else, with many rows in memory.

use super::bucket::Memory;
use super::checkpoint::another_checkpoint;
use super::commit::{WAIT, one, read, with_table};
use super::flush::has;
use super::log::{Edit, append, txn};
use super::many_rows::{all_but, fill, name, with_room};
use super::open::{create, open, open_with};
use super::sst::named;
use super::trim::trimmed;
use futures::future::join_all;
use s3db::db::{Batch, Database, Options, Snapshot, Version};
use s3db::{Backend, ErrorKind};
use sha2::{Digest, Sha256};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio::runtime::{Builder, Runtime};

/// How long some work took, and the longest that another task of the same thread waited for its turn.
#[derive(Debug)]
struct Stall {
    took: Duration,
    longest: Duration,
}

async fn stall_of<T>(work: impl Future<Output = T>) -> (T, Stall) {
    let is_over = Arc::new(AtomicBool::new(false));
    let ticker = tokio::spawn({
        let is_over = Arc::clone(&is_over);
        // Before its first turn, which it may have to wait for behind others.
        let (mut last, mut longest) = (Instant::now(), Duration::ZERO);
        async move {
            while !is_over.load(Ordering::Relaxed) {
                tokio::task::yield_now().await;
                longest = longest.max(last.elapsed());
                last = Instant::now();
            }
            longest
        }
    });
    let start = Instant::now();
    tokio::task::yield_now().await;
    let done = work.await;
    let took = start.elapsed();
    is_over.store(true, Ordering::Relaxed);
    let longest = ticker.await.unwrap();
    (done, Stall { took, longest })
}

/// Makes `behind` go on from a checkpoint: the next record that it would read is trimmed.
pub async fn leave_behind(backend: &Arc<dyn Backend>, database: &Database, behind: &Database) {
    database.checkpoint().await.unwrap();
    another_checkpoint(database).await;
    database.trim().await.unwrap();
    assert!(trimmed(backend.as_ref()).await > behind.snapshot().lsn());
}

/// The stalls of everything that goes over all the rows, with `rows` of them in memory, each with the
/// longest time that is fine. They are committed `at_once`, up to some 40 000 in each record.
async fn stalls(rows: usize, at_once: usize) -> [(&'static str, Stall, Duration); 4] {
    let (_dir, backend, database) = with_room().await;
    let fill_all = async |value| {
        for first in (0..rows).step_by(at_once) {
            fill(&database, first..rows.min(first + at_once), value).await;
        }
    };
    fill_all("old").await;
    let follower = open(Arc::clone(&backend)).await.unwrap();
    let behind = open(Arc::clone(&backend)).await.unwrap();
    let held = behind.snapshot();
    database.commit(one("t", "later", "x"), WAIT).await.unwrap();

    let (flushed, flush) = stall_of(database.flush(WAIT)).await;
    assert!(flushed.unwrap());
    let (latest, follow) = stall_of(follower.latest()).await;
    drop(latest.unwrap());

    fill_all("new").await;
    leave_behind(&backend, &database, &behind).await;
    let (latest, jump) = stall_of(behind.latest()).await;
    let latest = latest.unwrap();
    for row in (0..rows).step_by(rows / 100) {
        assert_eq!(read(&held, "t", &name(row)).await.unwrap(), "old");
        assert_eq!(read(&latest, "t", &name(row)).await.unwrap(), "new");
    }
    let ((), release) = stall_of(async { drop(held) }).await;

    let limits = [flush.took / 8, follow.took / 4, jump.took / 8, jump.took / 40];
    [
        ("flush", flush, limits[0]),
        ("follow a flush", follow, limits[1]),
        ("jump to a checkpoint", jump, limits[2]),
        // It returns at once, so its own time says nothing.
        ("drop a snapshot", release, limits[3]),
    ]
}

/// Other tasks may have no other thread to run in.
#[tokio::test]
async fn the_thread_is_not_kept_while_many_rows_are_gone_over() {
    let mut least = [f64::INFINITY; 4];
    for round in 0..3 {
        for (least, (what, stall, limit)) in least.iter_mut().zip(stalls(100_000, 1000).await) {
            println!("{round}, {what}: {stall:?}, up to {limit:?}");
            *least = least.min(stall.longest.as_secs_f64() / limit.as_secs_f64());
        }
    }
    // The least of all rounds, as in some of them the machine may be busy with something else.
    assert!(
        least.iter().all(|share| *share < 1.0),
        "the thread was kept for {least:?} of the limits"
    );
}

/// What a snapshot has of the rows that [`write_round`] writes, after that `round`.
async fn is_of_round(snapshot: &Snapshot, round: usize) {
    for row in (0..ROWS).step_by(61).chain([1023, 1024, ROWS - 1]) {
        let last = (0..=round).rev().find(|round| row % (round + 1) == 0).unwrap_or(0);
        let value = (row % 7 != last % 7 || last == 0).then(|| last.to_string());
        assert_eq!(read(snapshot, "t", &name(row)).await, value, "row {row}, round {round}");
    }
}

/// All the rows in round 0, and fewer in each one after it. Some are deleted.
async fn write_round(database: &Database, round: usize) {
    let rows: Vec<_> = (0..ROWS).step_by(round + 1).collect();
    for some in rows.chunks(1000) {
        let mut batch = Batch::new();
        for row in some {
            if row % 7 != round % 7 || round == 0 {
                batch.put("t", name(*row), round.to_string());
            } else {
                batch.delete("t", name(*row));
            }
        }
        database.commit(batch, WAIT).await.unwrap();
    }
}

/// Several times what is gone over at once.
const ROWS: usize = 5000;

/// A handle that goes from one checkpoint to the next has rows of several stretches of the log.
#[tokio::test]
async fn snapshots_from_before_several_jumps_keep_their_rows() {
    for oldest_first in [true, false] {
        let (_dir, backend, database) = with_table().await;
        write_round(&database, 0).await;
        let behind = open(Arc::clone(&backend)).await.unwrap();
        let mut held = vec![(behind.snapshot(), 0)];
        for round in 1..=5 {
            // Some of its rows are flushed, and the others are only in the log.
            write_round(&database, round).await;
            database.flush(WAIT).await.unwrap();
            write_round(&database, round).await;
            leave_behind(&backend, &database, &behind).await;
            held.push((behind.latest().await.unwrap(), round));
            for (snapshot, round) in &held {
                is_of_round(snapshot, *round).await;
            }
        }
        while !held.is_empty() {
            held.remove(if oldest_first { 0 } else { held.len() - 1 });
            for (snapshot, round) in &held {
                is_of_round(snapshot, *round).await;
            }
        }
        is_of_round(&behind.snapshot(), 5).await;
        // From the one that jumped, which would lose what it doesn't have.
        assert!(behind.flush(WAIT).await.unwrap());
        is_of_round(&behind.snapshot(), 5).await;
        is_of_round(&open(backend).await.unwrap().snapshot(), 5).await;
    }
}

/// Polls `work` so many times at most, and drops it.
async fn leave_after<T>(polls: usize, work: impl Future<Output = T>) -> Option<T> {
    let mut work = pin!(work);
    let mut left = polls;
    std::future::poll_fn(|context| {
        if left == 0 {
            return Poll::Ready(None);
        }
        left -= 1;
        work.as_mut().poll(context).map(Some)
    })
    .await
}

/// Nothing is seen half done, and what is left is done by the next call.
#[tokio::test]
async fn following_can_be_dropped_at_any_step() {
    let (_dir, backend, database) = with_table().await;
    write_round(&database, 0).await;
    let handles = [
        open(Arc::clone(&backend)).await.unwrap(),
        open(Arc::clone(&backend)).await.unwrap(),
    ];
    let [follower, behind] = &handles;
    let held = [follower.snapshot(), behind.snapshot()];

    database.commit(one("t", "later", "x"), WAIT).await.unwrap();
    for (handle, round) in [(follower, 0), (behind, 1)] {
        if round == 0 {
            assert!(database.flush(WAIT).await.unwrap());
        } else {
            write_round(&database, round).await;
            leave_behind(&backend, &database, handle).await;
        }
        let before = handle.snapshot().lsn();
        let mut dropped = 0;
        for polls in 1.. {
            let left = leave_after(polls, handle.latest()).await.is_none();
            let now = handle.snapshot();
            let is_changed = now.lsn() > before;
            is_of_round(&now, if is_changed { round } else { 0 }).await;
            if !left {
                assert!(is_changed);
                break;
            }
            dropped += 1;
        }
        // Each one goes on from where the one before was dropped, so there are few.
        assert!(dropped > 1, "dropped {dropped} times");
    }
    for snapshot in &held {
        is_of_round(snapshot, 0).await;
    }
    drop(held);
    is_of_round(&behind.latest().await.unwrap(), 1).await;
    has(&database, &backend, &[(&name(1), Some("0")), (&name(2), Some("1"))]).await;
}

/// How many times `work` is polled until it ends.
pub async fn polls_of(work: impl Future) -> usize {
    let mut work = pin!(work);
    let mut polls = 0;
    std::future::poll_fn(|context| {
        polls += 1;
        work.as_mut().poll(context).map(drop)
    })
    .await;
    polls
}

/// Nobody who calls it waits for as long as going over all the rows takes. A row that would be lost is
/// still found, wherever the calls end.
#[tokio::test]
async fn following_gets_past_a_flush_also_if_every_call_is_dropped_early() {
    const MANY: usize = 50_000;
    for lost in [None, Some(0), Some(20_000), Some(MANY - 1)] {
        let (_dir, backend, database) = with_table().await;
        let names: Vec<_> = (0..MANY).map(name).collect();
        let rows: Vec<_> = names.iter().map(|name| (1, name.as_str(), Some("x"))).collect();
        append(backend.as_ref(), vec![txn(&rows)], Vec::new()).await;
        drop(database.latest().await.unwrap());
        let other = open(Arc::clone(&backend)).await.unwrap();
        let change = |from, to, add| Edit::Tables {
            from,
            to,
            remove: Vec::new(),
            add,
        };
        // The second change is also gone over, and has nothing to lose.
        let changes = vec![change(0, 2, all_but(lost, MANY)), change(2, 2, Vec::new())];
        append(backend.as_ref(), Vec::new(), changes).await;

        let whole = polls_of(other.latest()).await;
        let mut dropped = 0;
        let ended = loop {
            // Several at once, as each of them may be at another place.
            let (first, second) = tokio::join!(
                leave_after(whole / 3, database.latest()),
                leave_after(whole / 4, database.latest())
            );
            if let Some(ended) = first.or(second) {
                break ended;
            }
            dropped += 1;
            assert!(dropped < 50, "{lost:?}: still at {:?}", database.snapshot());
        };
        match lost {
            None => assert_eq!(ended.unwrap().lsn(), 3),
            Some(_) => {
                for error in [ended.unwrap_err(), database.latest().await.unwrap_err()] {
                    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{lost:?}: {error:#}");
                }
                assert_eq!(database.snapshot().lsn(), 2, "{lost:?}");
            }
        }
        // One that is lost at the start ends the first change at once, and there is still the second one.
        assert!(dropped > 0, "{lost:?}: {whole} polls");
    }
}

/// How long it takes to drop a flush of so many rows halfway, as a share of the time until then. The least of
/// several, as in some of them the machine may be busy with something else.
async fn drop_of_a_flush(rows: usize) -> f64 {
    let (_dir, _backend, database) = with_room().await;
    fill(&database, 0..rows, "x").await;
    // It gives way once for each block, after a few times to gather the rows. So it is among the blocks here.
    let polls = rows * 40 / (64 * 1024) / 2;
    let mut least = f64::INFINITY;
    for round in 0..5 {
        let start = Instant::now();
        let mut flush = Box::pin(database.flush(WAIT));
        assert!(leave_after(polls, flush.as_mut()).await.is_none());
        let half = start.elapsed();
        let start = Instant::now();
        drop(flush);
        let dropped = start.elapsed();
        println!("{round}: dropped in {dropped:?}, after {half:?}");
        least = least.min(dropped.as_secs_f64() / half.as_secs_f64());
    }
    // Nothing of those counts, and the next one does it all.
    assert!(database.flush(WAIT).await.unwrap());
    let latest = database.latest().await.unwrap();
    for row in (0..rows).step_by(rows / 100) {
        assert_eq!(read(&latest, "t", &name(row)).await.unwrap(), "x");
    }
    least
}

/// Whoever stops waiting for a flush drops it in a thread of the runtime.
#[tokio::test]
async fn a_flush_that_is_dropped_halfway_does_not_free_its_rows_there() {
    let least = drop_of_a_flush(500_000).await;
    assert!(least < 0.015, "dropping it took {least} of the time until then");
}

/// Run it alone, with `--release --ignored --nocapture`.
#[tokio::test]
#[ignore = "a measurement, not a test"]
async fn how_long_dropping_a_flush_takes_with_many_rows() {
    drop_of_a_flush(1_500_000).await;
}

/// The longest that the thread is kept by a flush of so many rows with the longest keys, which has them all
/// in memory. Nearly every one is the first of its block or the last one, so the footer has it.
async fn flush_with_long_keys(rows: usize) -> Stall {
    let (_dir, backend, database) = with_table().await;
    let key = |row: usize| {
        // Without anything that repeats, or it would be sealed much faster.
        let digests = (0..32).map(|part| Sha256::digest(format!("{row} {part}")).to_vec());
        digests.collect::<Vec<_>>().concat()
    };
    let batch = |row| {
        let mut batch = Batch::new();
        batch.put("t", key(row), "x".repeat(34_000));
        batch
    };
    let batches: Vec<_> = (0..rows).map(batch).collect();
    for some in batches.chunks(100) {
        for done in join_all(some.iter().map(|batch| database.commit(batch.clone(), WAIT))).await {
            done.unwrap();
        }
    }
    let (flushed, stall) = stall_of(database.flush(WAIT)).await;
    assert!(flushed.unwrap());
    let [sst] = named(backend.as_ref()).await.try_into().unwrap();
    println!("footer of {} bytes: {stall:?}", sst.footer);
    // More than what is sealed in the thread itself.
    assert!(sst.footer > 512 * 1024);
    let opened = open(backend).await.unwrap().snapshot();
    for row in (0..rows).step_by(rows / 50) {
        let found = opened.get("t", key(row)).await.unwrap().unwrap();
        assert_eq!(found.value.len(), 34_000);
    }
    stall
}

#[tokio::test]
async fn the_thread_is_not_kept_while_a_large_footer_is_sealed() {
    let mut least = f64::INFINITY;
    for _ in 0..3 {
        let stall = flush_with_long_keys(600).await;
        least = least.min(stall.longest.as_secs_f64() / stall.took.as_secs_f64());
    }
    assert!(least < 0.05, "the thread was kept for {least} of the flush");
}

/// Run it alone, with `--release --ignored --nocapture`.
#[tokio::test]
#[ignore = "a measurement, not a test"]
async fn how_long_the_thread_is_kept_with_many_rows() {
    for at_once in [1000, 1_000_000] {
        for (what, stall, _) in stalls(1_000_000, at_once).await {
            println!("{at_once} at once, {what}: {stall:?}");
        }
    }
}

/// A large transaction with `rows` rows of the length `len`, all of them behind those of [`fill`].
fn large_batch(txn: usize, rows: usize, len: usize) -> Batch {
    // Without anything that repeats, or it would be opened much faster.
    let digests = (0..len.div_ceil(32)).flat_map(|part| Sha256::digest(format!("{txn} {part}")).to_vec());
    let value: Vec<u8> = digests.take(len).collect();
    let mut batch = Batch::new();
    for row in 0..rows {
        batch.put("t", format!("z{txn:04}{row:06}"), value.as_slice());
    }
    batch
}

/// The rows of large transactions are read ahead, and opened, many blocks at a time.
#[tokio::test]
async fn the_thread_is_not_kept_while_large_transactions_are_flushed() {
    // One with many blocks, many with a few that are far larger, and many with rows so small that all of
    // them are read ahead at once.
    for (count, rows, len) in [(1, 9000, 1600), (16, 1, 500_000), (60, 10_000, 1)] {
        let mut least = f64::INFINITY;
        for _ in 0..3 {
            let (_dir, backend, database) = with_table().await;
            for txn in 0..count {
                database.commit(large_batch(txn, rows, len), WAIT).await.unwrap();
            }
            let (flushed, stall) = stall_of(database.flush(WAIT)).await;
            assert!(flushed.unwrap());
            println!("{count} with {rows} rows of {len} bytes: {stall:?}");
            least = least.min(stall.longest.as_secs_f64() / stall.took.as_secs_f64());
            let opened = open(backend).await.unwrap().snapshot();
            for txn in 0..count {
                let found = opened.get("t", format!("z{txn:04}{:06}", rows - 1)).await.unwrap();
                assert_eq!(found.unwrap().value.len(), len);
            }
        }
        assert!(
            least < 0.1,
            "{count} with {rows} rows: the thread was kept for {least} of the flush"
        );
    }
}

/// Whoever stops waiting for a flush also drops what it has read ahead of large transactions.
#[tokio::test]
async fn a_flush_that_is_dropped_halfway_does_not_free_what_it_read_ahead_there() {
    const TXNS: usize = 20;
    const EACH: usize = 10_000;
    let (_dir, _backend, database) = with_table().await;
    // More than what is copied at once, so that it gives way with everything read ahead.
    fill(&database, 0..60_000, "x").await;
    for txn in 0..TXNS {
        database.commit(large_batch(txn, EACH, 1), WAIT).await.unwrap();
    }
    let (mut least, mut least_here) = (Duration::MAX, Duration::MAX);
    for round in 0..3 {
        // As many rows as that, dropped here.
        let rows: Vec<_> = (0..TXNS * EACH).map(|row| (name(row), vec![b'x'])).collect();
        let start = Instant::now();
        drop(rows);
        let here = start.elapsed();
        let mut longest = Duration::ZERO;
        // How many times it gives way until it has read them depends on the store.
        for polls in [20, 80, 160] {
            let mut flush = Box::pin(database.flush(WAIT));
            assert!(leave_after(polls, flush.as_mut()).await.is_none());
            let start = Instant::now();
            drop(flush);
            longest = longest.max(start.elapsed());
        }
        println!("{round}: dropped in {longest:?}, and as many rows here in {here:?}");
        (least, least_here) = (least.min(longest), least_here.min(here));
    }
    // Nothing of those counts, and the next one does it all.
    assert!(database.flush(WAIT).await.unwrap());
    let latest = database.latest().await.unwrap();
    for txn in 0..TXNS {
        for row in [0, EACH / 2, EACH - 1] {
            assert!(latest.get("t", format!("z{txn:04}{row:06}")).await.unwrap().is_some());
        }
    }
    let share = least.as_secs_f64() / least_here.as_secs_f64();
    assert!(share < 0.4, "dropping it took {share} of the time that its rows take");
}

/// Commits `batches` in one go, and says how long the thread was kept once all were waiting.
async fn commit_together(database: &Database, batches: Vec<Batch>) -> (Vec<anyhow::Result<Version>>, Stall) {
    let mut commits = Box::pin(join_all(batches.into_iter().map(|batch| database.commit(batch, WAIT))));
    // Checking them is done by the callers, here all of them at once.
    let polled = futures::poll!(commits.as_mut());
    assert!(polled.is_pending(), "{polled:?}");
    stall_of(commits).await
}

/// Batches with so many of the smallest rows, or with one row and as many conditions.
fn many_batches(count: usize, rows: usize, are_conditions: bool) -> Vec<Batch> {
    let batch = |txn: usize| {
        let mut batch = Batch::new();
        batch.put("t", format!("{txn:04}"), "");
        for row in 1..rows {
            let key = format!("{txn:04}{row:05}");
            match are_conditions {
                true => batch.require_absent("t", key),
                false => batch.put("t", key, ""),
            };
        }
        batch
    };
    (0..count).map(batch).collect()
}

/// Their rows are stored apart, but the committer goes over all of them first.
#[tokio::test]
async fn the_thread_is_not_kept_while_many_large_commits_are_resolved() {
    let mut least = f64::INFINITY;
    for _ in 0..3 {
        let (_dir, _backend, database) = with_table().await;
        let (done, stall) = commit_together(&database, many_batches(60, 10_000, false)).await;
        assert!(done.iter().all(Result::is_ok));
        println!("{stall:?}");
        least = least.min(stall.longest.as_secs_f64() / stall.took.as_secs_f64());
    }
    assert!(least < 0.12, "the thread was kept for {least} of the commits");
}

/// In a store that answers at once, so that everything is where it is after so many turns, and with commits
/// that don't wait for others.
async fn at_once() -> (Arc<dyn Backend>, Database) {
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    create(Arc::clone(&backend)).await.unwrap();
    let options = Options::default().with_batch_wait(Duration::ZERO);
    let database = open_with(Arc::clone(&backend), options).await.unwrap();
    database.create_table("t", WAIT).await.unwrap();
    (backend, database)
}

/// How many large commits are resolved together, each of them in a turn of its own.
const LARGE: usize = 8;

/// They all write the row `last`, and each one some that only it has.
fn large_batches() -> Vec<Batch> {
    let mut batches = many_batches(LARGE, 5000, false);
    for (number, batch) in batches.iter_mut().enumerate() {
        batch.put("t", "last", number.to_string());
    }
    batches
}

/// Whether the first and the last row that only the large commit `number` writes are there.
async fn has_rows_of(database: &Database, number: usize) -> bool {
    let latest = database.latest().await.unwrap();
    let first = latest.get("t", format!("{number:04}")).await.unwrap().is_some();
    let last = latest.get("t", format!("{number:04}04999")).await.unwrap().is_some();
    assert_eq!(first, last, "half of {number}");
    first
}

/// While the committer goes over them others get in: callers leave, more commits are asked for, and the handle
/// reads what somebody else has committed.
#[tokio::test]
async fn whatever_happens_while_commits_are_resolved_they_keep_their_order_and_conditions() {
    for turns in 0..=LARGE + 4 {
        let (backend, database) = at_once().await;
        let rival = open(Arc::clone(&backend)).await.unwrap();
        rival.commit(one("t", "taken", "rival"), WAIT).await.unwrap();
        let mut batches = large_batches();
        // One is broken by the rival, whom the handle doesn't know of yet, and another by the one before it.
        batches[4].require_absent("t", "taken");
        batches[6].require_absent("t", "000504999");
        let commits = batches.into_iter().map(|batch| Box::pin(database.commit(batch, WAIT)));
        let mut commits: Vec<_> = commits.map(Some).collect();
        for commit in commits.iter_mut().flatten() {
            assert!(futures::poll!(commit.as_mut()).is_pending());
        }
        for _ in 0..turns {
            tokio::task::yield_now().await;
        }
        for gone in [2, 7] {
            commits[gone] = None;
        }
        let mut late = Box::pin(database.commit(one("t", "last", "late"), WAIT));
        assert!(futures::poll!(late.as_mut()).is_pending());
        database.latest().await.unwrap();

        let mut before = None;
        for (number, commit) in commits.into_iter().enumerate() {
            let Some(commit) = commit else {
                // Nobody was told, but it is there whole or not at all.
                let is_there = has_rows_of(&database, number).await;
                assert!(!is_there || turns >= LARGE, "{number} after {turns} turns");
                continue;
            };
            match commit.await {
                Ok(version) => {
                    assert!(before < Some(version), "{number} after {turns} turns");
                    before = Some(version);
                    assert!(has_rows_of(&database, number).await, "{number} after {turns} turns");
                }
                Err(error) => {
                    assert!([4, 6].contains(&number), "{number} after {turns} turns: {error:#}");
                    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
                    assert!(!has_rows_of(&database, number).await, "{number} after {turns} turns");
                }
            }
        }
        for number in [4, 6] {
            assert!(!has_rows_of(&database, number).await, "{number} after {turns} turns");
        }
        assert!(before < Some(late.await.unwrap()), "after {turns} turns");
        let reopened = open(backend).await.unwrap().snapshot();
        assert_eq!(read(&reopened, "t", "last").await.unwrap(), "late");
        assert_eq!(read(&reopened, "t", "taken").await.unwrap(), "rival");
    }
}

fn runtime() -> Runtime {
    Builder::new_current_thread().enable_all().build().unwrap()
}

/// Another one goes on with all of them, in their order.
#[test]
fn a_runtime_can_be_shut_down_at_any_turn_while_commits_are_resolved() {
    let waiting = runtime();
    for turns in 0..=LARGE + 4 {
        let (backend, database) = waiting.block_on(at_once());
        let commits = large_batches().into_iter().map(|batch| database.commit(batch, WAIT));
        let mut commits: Vec<_> = commits.map(Box::pin).collect();
        let committing = runtime();
        committing.block_on(async {
            for commit in &mut commits {
                assert!(futures::poll!(commit.as_mut()).is_pending());
            }
            for _ in 0..turns {
                tokio::task::yield_now().await;
            }
        });
        drop(committing);
        waiting.block_on(async {
            let opened = open(Arc::clone(&backend)).await.unwrap();
            assert!(!has_rows_of(&opened, 0).await || turns >= LARGE, "after {turns} turns");
            let mut before = None;
            for (number, commit) in commits.into_iter().enumerate() {
                let version = commit.await.unwrap();
                assert!(before < Some(version), "{number} after {turns} turns");
                before = Some(version);
                assert!(has_rows_of(&database, number).await, "{number} after {turns} turns");
            }
            let latest = database.latest().await.unwrap();
            let last = (LARGE - 1).to_string();
            assert_eq!(read(&latest, "t", "last").await, Some(last), "after {turns} turns");
            database.commit(one("t", "last", "after"), WAIT).await.unwrap();
            let reopened = open(backend).await.unwrap().snapshot();
            assert_eq!(read(&reopened, "t", "last").await.unwrap(), "after");
        });
    }
}

/// Its tasks go no further once the last call returns, until the next one: what the committer still has to
/// free may not keep others from committing.
#[test]
fn a_runtime_that_nobody_drives_after_large_commits_does_not_keep_the_handle() {
    const SOON: Duration = Duration::from_secs(5);
    let (idle, other) = (runtime(), runtime());
    for count in [1, 2, LARGE] {
        let (backend, database) = other.block_on(at_once());
        let mut before = None;
        for round in 0..3 {
            let mut batches = large_batches();
            batches.truncate(count);
            for done in idle.block_on(join_all(batches.into_iter().map(|batch| database.commit(batch, WAIT)))) {
                let version = done.unwrap();
                assert!(before < Some(version), "{count} at once, round {round}");
                before = Some(version);
            }
            other.block_on(async {
                let last = read(&database.snapshot(), "t", "last").await.unwrap();
                assert_eq!(last, (count - 1).to_string());
                let after = database.commit(one("t", "last", "after"), SOON).await;
                let after = after.unwrap_or_else(|error| panic!("{count} at once, round {round}: {error:#}"));
                assert!(before < Some(after), "{count} at once, round {round}");
                before = Some(after);
                assert!(database.flush(SOON).await.unwrap());
                for number in 0..count {
                    assert!(
                        has_rows_of(&database, number).await,
                        "{number} of {count}, round {round}"
                    );
                }
                let reopened = open(Arc::clone(&backend)).await.unwrap().snapshot();
                assert_eq!(read(&reopened, "t", "last").await.unwrap(), "after");
            });
        }
    }
}

/// Run it alone, with `--release --ignored --nocapture`.
#[tokio::test]
#[ignore = "a measurement, not a test"]
async fn how_long_the_thread_is_kept_by_large_commits() {
    for (count, are_conditions) in [(500, false), (100, true), (500, true)] {
        for _ in 0..3 {
            // Rows of so many commits take more than the default limit, and here nobody flushes: they would wait.
            let (_dir, _backend, database) = with_room().await;
            let (done, stall) = commit_together(&database, many_batches(count, 10_000, are_conditions)).await;
            assert!(done.iter().all(Result::is_ok));
            println!("{count} commits, of conditions: {are_conditions}: {stall:?}");
        }
    }
    for (count, rows, len) in [(100, 10_000, 1), (4, 1, 1_000_000), (16, 1, 1_000_000)] {
        for _ in 0..3 {
            let (_dir, _backend, database) = with_table().await;
            let batches = (0..count).map(|txn| large_batch(txn, rows, len)).collect();
            let (done, commit) = commit_together(&database, batches).await;
            assert!(done.iter().all(Result::is_ok));
            let (flushed, flush) = stall_of(database.flush(WAIT)).await;
            assert!(flushed.unwrap());
            println!("{count} with {rows} rows of {len} bytes: commit {commit:?}, flush {flush:?}");
        }
    }
}

/// Stores a row before all those of [`many_batches`] and another one after them, so that only their object can tell
/// that none of those is there.
async fn flush_around(database: &Database) {
    let mut ends = Batch::new();
    ends.put("t", "0", "").put("t", "~", "");
    database.commit(ends, WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
}

/// The stalls of `count` commits with ten thousand conditions each: which hold, of which one breaks those of the rest,
/// which the log breaks, and which an object has to be read for.
async fn stalls_by_conditions(count: usize) -> [(&'static str, Stall); 4] {
    const EACH: usize = 10_000;
    let all_hold = |done: &[anyhow::Result<Version>]| assert!(done.iter().all(Result::is_ok));
    let all_break = |done: &[anyhow::Result<Version>], but: usize| {
        for error in done.iter().filter_map(|done| done.as_ref().err()) {
            assert_eq!(ErrorKind::of(error), ErrorKind::Conflict, "{error:#}");
        }
        assert_eq!(done.iter().filter(|done| done.is_ok()).count(), but);
    };
    // Behind all the others, so that every one of them is looked at.
    let on_taken = || {
        let mut batches = many_batches(count, EACH - 2, true);
        for batch in &mut batches {
            batch.require_absent("t", "taken").put("t", "taken", "");
        }
        batches
    };

    let (_dir, _backend, database) = with_table().await;
    let (done, hold) = commit_together(&database, many_batches(count, EACH, true)).await;
    all_hold(&done);
    let (done, beaten) = commit_together(&database, on_taken()).await;
    all_break(&done, 1);
    let (done, broken) = commit_together(&database, on_taken()).await;
    all_break(&done, 0);

    let (_dir, _backend, database) = with_table().await;
    flush_around(&database).await;
    let (done, read) = commit_together(&database, many_batches(count, EACH, true)).await;
    all_hold(&done);
    [("hold", hold), ("beaten", beaten), ("broken", broken), ("read", read)]
}

/// A record may have millions of them.
#[tokio::test]
async fn the_thread_is_not_kept_while_many_conditions_are_judged() {
    let mut least = [f64::INFINITY; 4];
    for _ in 0..3 {
        for (least, (what, stall)) in least.iter_mut().zip(stalls_by_conditions(60).await) {
            println!("{what}: {stall:?}");
            *least = least.min(stall.longest.as_secs_f64() / stall.took.as_secs_f64());
        }
    }
    assert!(
        least.iter().all(|share| *share < 0.12),
        "the thread was kept for {least:?} of the commits"
    );
}

/// Each of them has a block of its own to put together, and all could do it before anybody else.
#[tokio::test]
async fn the_thread_is_not_kept_while_many_large_transactions_are_stored() {
    let mut least = f64::INFINITY;
    for _ in 0..3 {
        let (_dir, _backend, database) = with_table().await;
        let batches = (0..16).map(|txn| large_batch(txn, 1, 1_000_000)).collect();
        let (done, stall) = commit_together(&database, batches).await;
        assert!(done.iter().all(Result::is_ok));
        println!("{stall:?}");
        least = least.min(stall.longest.as_secs_f64() / stall.took.as_secs_f64());
    }
    assert!(least < 0.25, "the thread was kept for {least} of the commits");
}

/// How many commits [`in_a_chain`] has, and how many turns of others are enough for all of them to be stored.
const LINKS: usize = 4;
const TURNS: usize = 24;

/// Each has thousands of conditions that hold, and one that the commit before it breaks.
fn in_a_chain() -> Vec<Batch> {
    let mut batches = many_batches(LINKS, 5000, true);
    for (number, batch) in batches.iter_mut().enumerate().skip(1) {
        batch.require_absent("t", format!("{:04}", number - 1));
    }
    batches
}

/// Each of [`in_a_chain`] is there if and only if the one before it isn't, and its caller, if there was one until
/// the end, was told so. Returns whether the first one is there.
async fn is_a_chain(database: &Database, commits: Vec<Option<anyhow::Result<Version>>>, turns: usize) -> bool {
    let latest = database.latest().await.unwrap();
    let mut before = None;
    let (mut is_first_there, mut was_there) = (false, false);
    for (number, done) in commits.into_iter().enumerate() {
        let is_there = latest.get("t", format!("{number:04}")).await.unwrap().is_some();
        match done {
            Some(Ok(version)) => {
                assert!(is_there && before < Some(version), "{number} after {turns} turns");
                before = Some(version);
            }
            Some(Err(error)) => {
                assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
                assert!(!is_there, "{number} after {turns} turns");
            }
            None => {}
        }
        match number {
            0 => is_first_there = is_there,
            _ => assert_eq!(is_there, !was_there, "{number} after {turns} turns"),
        }
        was_there = is_there;
    }
    is_first_there
}

/// Whoever is behind was judged by what the one who left was to write.
#[tokio::test]
async fn a_caller_who_leaves_while_conditions_are_judged_breaks_none_of_them() {
    let mut were_there = [0; 2];
    for turns in 0..=TURNS {
        let (_backend, database) = at_once().await;
        let commits = in_a_chain().into_iter().map(|batch| database.commit(batch, WAIT));
        let mut commits: Vec<_> = commits.map(|commit| Some(Box::pin(commit))).collect();
        for commit in commits.iter_mut().flatten() {
            assert!(futures::poll!(commit.as_mut()).is_pending());
        }
        for _ in 0..turns {
            tokio::task::yield_now().await;
        }
        commits[0] = None;
        let mut done = Vec::new();
        for commit in commits {
            done.push(match commit {
                Some(commit) => Some(commit.await),
                None => None,
            });
        }
        were_there[usize::from(is_a_chain(&database, done, turns).await)] += 1;
    }
    assert!(were_there.iter().all(|times| *times > 1), "{were_there:?}");
}

/// As [`a_runtime_can_be_shut_down_at_any_turn_while_commits_are_resolved`], with conditions.
#[test]
fn a_runtime_can_be_shut_down_at_any_turn_while_conditions_are_judged() {
    let waiting = runtime();
    for turns in 0..=TURNS {
        let (backend, database) = waiting.block_on(at_once());
        let commits = in_a_chain().into_iter().map(|batch| database.commit(batch, WAIT));
        let mut commits: Vec<_> = commits.map(Box::pin).collect();
        let committing = runtime();
        committing.block_on(async {
            for commit in &mut commits {
                assert!(futures::poll!(commit.as_mut()).is_pending());
            }
            for _ in 0..turns {
                tokio::task::yield_now().await;
            }
        });
        drop(committing);
        waiting.block_on(async {
            let mut done = Vec::new();
            for commit in commits {
                done.push(Some(commit.await));
            }
            assert!(is_a_chain(&database, done, turns).await, "after {turns} turns");
            let reopened = open(backend).await.unwrap();
            assert_eq!(reopened.snapshot().lsn(), database.snapshot().lsn());
        });
    }
}

/// Run it alone, with `--release --ignored --nocapture`.
#[tokio::test]
#[ignore = "a measurement, not a test"]
async fn how_long_the_thread_is_kept_by_conditions() {
    for _ in 0..3 {
        for (what, stall) in stalls_by_conditions(500).await {
            println!("{what}: {stall:?}");
        }
        for (count, len) in [(1, 1_000_000), (16, 1_000_000)] {
            let (_dir, _backend, database) = with_table().await;
            let batches = (0..count).map(|txn| large_batch(txn, 1, len)).collect();
            let (done, stall) = commit_together(&database, batches).await;
            assert!(done.iter().all(Result::is_ok));
            println!("{count} uploads: {stall:?}");
        }
    }
}
