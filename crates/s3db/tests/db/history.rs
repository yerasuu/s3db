//! G4, and what the others promise to whoever is running: several processes write, read and maintain
//! one database at once, over a network that loses, repeats and delays, and some of them die. Then
//! [`History::check`] goes over all that they were told.
//!
//! What each of them does and what becomes of its requests follows from a seed, which is printed with
//! the size of the run. To run one again:
//! `S3DB_HISTORY=<seed>,<steps>,<mishaps> cargo test -p s3db --test db history::one_again -- --ignored`.
//! Two runs of a seed aren't equal to the last request: the engine waits for random times between
//! attempts, and seals large objects in threads of their own.

use super::bucket::{Link, Memory, Mishap, Random, Witness};
use super::checker::{
    End, History, Place, TABLES, Tally, Watched, Who, Wish, assert_only_the_store_failed, maintenance, marker,
};
use super::commit::WAIT;
use super::open::{create, open};
use super::store::{Op, redb};
use futures::future::join_all;
use s3db::db::Database;
use s3db::{Backend, CacheConfig, CachedBackend, RetryBackend};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::time::Instant;

const PROCESSES: usize = 3;
/// The lines of a process that write, which share a handle.
const WRITERS: usize = 2;
const ROWS: u64 = 4;

/// How much there is of everything.
#[derive(Clone, Copy)]
struct Scale {
    /// How many processes there are one after another in the place of each. All but the last die.
    lives: usize,
    /// How many times each line of a process does something.
    steps: usize,
    /// How long a request takes at most. What waits for one goes by it.
    latency: Duration,
    /// Of a hundred requests, how many have a mishap.
    mishaps: u64,
}

const SHORT: Scale = Scale {
    lives: 3,
    steps: 20,
    latency: Duration::from_millis(40),
    mishaps: 12,
};

fn up_to(random: &mut Random, longest: Duration) -> Duration {
    Duration::from_micros(random.below(u64::try_from(longest.as_micros()).unwrap() + 1))
}

/// A connection that fails now and then, some more often than others.
fn faulty(inner: Arc<dyn Backend>, mut random: Random, scale: Scale) -> Arc<Link> {
    let mishaps = random.below(2 * scale.mishaps + 1);
    let mut back_at = Instant::now();
    Link::new(inner, move |_, op| {
        let delay = up_to(&mut random, scale.latency);
        if Instant::now() < back_at {
            return (delay, Mishap::Lost);
        }
        if !random.percent(mishaps) {
            return (delay, Mishap::None);
        }
        let mishap = match random.below(20) {
            // Of a write that is on its way for long, with everything that others do meanwhile.
            0..5 if op == Op::Put => Mishap::Late(up_to(&mut random, scale.latency * 200)),
            5..10 if op == Op::Put => {
                // Nor can it be asked for, until others have gone on from it and trimmed it.
                back_at = Instant::now() + up_to(&mut random, scale.latency * 200);
                Mishap::Unanswered
            }
            0..10 => Mishap::Unanswered,
            10..13 => Mishap::Twice,
            13..14 => Mishap::Refused,
            14..15 => {
                back_at = Instant::now() + up_to(&mut random, scale.latency * 100);
                Mishap::Lost
            }
            _ => Mishap::Lost,
        };
        (delay, mishap)
    })
}

fn decorated(link: Arc<Link>, random: &mut Random) -> Arc<dyn Backend> {
    let link: Arc<dyn Backend> = link;
    let retried = |inner| Arc::new(RetryBackend::new(inner, 2, Duration::from_millis(1)));
    let cached = |inner| Arc::new(CachedBackend::new(inner, CacheConfig::default()));
    match random.below(4) {
        0 => retried(link),
        1 => cached(link),
        2 => cached(retried(link)),
        _ => link,
    }
}

struct Process {
    history: History,
    database: Database,
    handle: usize,
    scale: Scale,
}

impl Process {
    fn place(random: &mut Random) -> Place {
        (random.pick(&TABLES), format!("k{}", random.below(ROWS)))
    }

    /// The timeout of a call: long enough for a store that fails, or so short that it may end with a
    /// request on its way.
    fn timeout(&self, random: &mut Random) -> Duration {
        match random.percent(60) {
            true => self.scale.latency * 400,
            false => up_to(random, self.scale.latency * 8),
        }
    }

    async fn wish(&self, random: &mut Random) -> Wish {
        let mut wish = Wish {
            is_large: random.percent(12),
            ..Wish::default()
        };
        for _ in 0..random.below(3) {
            wish.puts.push(Self::place(random));
        }
        if random.percent(40) {
            wish.deletes.push(Self::place(random));
        }
        if random.percent(15) {
            // Whatever this handle knows, which may be older than what everybody else does.
            let place = Self::place(random);
            wish.conditions.push((place.clone(), None));
            wish.puts.push(place);
        } else if random.percent(50) {
            let view = match random.percent(50) {
                true => self.history.latest(self.handle, &self.database).await,
                false => Some(self.history.snapshot(self.handle, &self.database)),
            };
            let place = Self::place(random);
            if let Some(view) = view {
                // One that couldn't be read passes for absent, which is a condition like any other.
                let version = view.read(&place).await.map(|(_, version)| version);
                wish.conditions.push((place.clone(), version));
                wish.puts.push(place);
            }
        }
        wish
    }

    /// Commits, some of them several at once, and some of which it doesn't wait for.
    async fn write(&self, line: usize, mut random: Random) {
        let who = Who {
            handle: self.handle,
            line,
        };
        for _ in 0..self.scale.steps {
            let mut burst = Vec::new();
            for _ in 0..=random.below(3) {
                let wish = self.wish(&mut random).await;
                burst.push((wish, self.timeout(&mut random)));
            }
            let commits = burst
                .into_iter()
                .map(|(wish, timeout)| self.history.commit(who, &self.database, wish, timeout));
            let patience = match random.percent(8) {
                true => up_to(&mut random, self.scale.latency * 4),
                false => WAIT,
            };
            let _ = tokio::time::timeout(patience, join_all(commits)).await;
            tokio::time::sleep(up_to(&mut random, self.scale.latency * 4)).await;
        }
    }

    /// Reads, also from snapshots taken long ago.
    async fn read(&self, mut random: Random) {
        let mut kept: VecDeque<Watched> = VecDeque::new();
        for _ in 0..self.scale.steps * 2 {
            let taken = match random.percent(50) {
                true => self.history.latest(self.handle, &self.database).await,
                false => Some(self.history.snapshot(self.handle, &self.database)),
            };
            kept.extend(taken);
            for view in &kept {
                for _ in 0..3 {
                    view.read(&Self::place(&mut random)).await;
                }
                let batch = random.below(self.history.len().max(1) as u64);
                view.read(&marker(usize::try_from(batch).unwrap())).await;
            }
            if kept.len() > 3 {
                kept.pop_front();
            }
            tokio::time::sleep(up_to(&mut random, self.scale.latency * 6)).await;
        }
    }

    async fn maintain(&self, mut random: Random) {
        let database = &self.database;
        for step in 0..self.scale.steps {
            let what = random.below(10);
            if what < 6 {
                maintenance(database.flush(self.timeout(&mut random)).await);
            }
            if what < 5 || what == 6 {
                maintenance(database.checkpoint().await);
            }
            if what < 4 || what == 7 {
                maintenance(database.trim().await);
            }
            if what == 8 {
                let name = format!("extra-{step}");
                maintenance(database.create_table(&name, self.timeout(&mut random)).await);
            }
            for unknown in self.history.unsettled() {
                if random.percent(30) {
                    self.history.settle(database, &unknown, self.timeout(&mut random)).await;
                }
            }
            tokio::time::sleep(up_to(&mut random, self.scale.latency * 12)).await;
        }
    }
}

/// One process after another, until the last one, which isn't killed. Returns every connection there
/// was, and what the last one is left with.
async fn lives(
    bucket: Arc<dyn Backend>,
    history: History,
    handles: Arc<AtomicUsize>,
    seed: u64,
    number: usize,
    scale: Scale,
) -> (Vec<Arc<Link>>, usize, Database) {
    let mut links = Vec::new();
    for life in 1.. {
        let line = |what: u64| Random::new(seed, (number as u64) << 32 | (life as u64) << 16 | what);
        let mut random = line(0);
        let link = faulty(Arc::clone(&bucket), line(1), scale);
        links.push(Arc::clone(&link));
        let connection = decorated(Arc::clone(&link), &mut random);
        let database = loop {
            match open(Arc::clone(&connection)).await {
                Ok(database) => break database,
                Err(error) => assert_only_the_store_failed(&error),
            }
        };
        let process = Process {
            history: history.clone(),
            database,
            handle: handles.fetch_add(1, Ordering::Relaxed),
            scale,
        };
        let writers = join_all((0..WRITERS).map(|writer| process.write(writer, line(2 + writer as u64))));
        let work = async { tokio::join!(writers, process.read(line(10)), process.maintain(line(11))) };
        if life == scale.lives {
            work.await;
            return (links, process.handle, process.database);
        }
        let steps = u32::try_from(scale.steps).unwrap();
        let _ = tokio::time::timeout(up_to(&mut random, scale.latency * 20 * steps), work).await;
        // What it had sent may still arrive, but it doesn't send anything else.
        link.becomes(Mishap::Lost);
    }
    unreachable!("the last one returns")
}

async fn run(seed: u64, inner: Arc<dyn Backend>, scale: Scale) -> Tally {
    println!("S3DB_HISTORY={seed},{},{}", scale.steps, scale.mishaps);
    let history = History::default();
    let witness = Witness::over(inner, &history.moments);
    let bucket: Arc<dyn Backend> = witness.clone();
    let database = create(Arc::clone(&bucket)).await.unwrap();
    for table in TABLES {
        database.create_table(table, WAIT).await.unwrap();
    }
    let handles = Arc::new(AtomicUsize::new(1));
    let processes = (0..PROCESSES).map(|number| {
        let lives = lives(
            Arc::clone(&bucket),
            history.clone(),
            Arc::clone(&handles),
            seed,
            number,
            scale,
        );
        tokio::spawn(lives)
    });
    let mut left = Vec::new();
    for ended in join_all(processes).await {
        match ended {
            Ok(ended) => left.push(ended),
            Err(error) => std::panic::resume_unwind(error.into_panic()),
        }
    }

    // Nothing is left on its way, and the store is fine again.
    for link in left.iter().flat_map(|(links, ..)| links) {
        link.becomes(Mishap::None);
        link.land_all().await;
    }
    for unknown in history.unsettled() {
        history.settle(&database, &unknown, WAIT).await.unwrap();
    }
    for (_, handle, database) in &left {
        history.read_all(*handle, database).await;
        // It works as if nothing had happened.
        let who = Who {
            handle: *handle,
            line: 0,
        };
        let end = history.commit(who, database, Wish::default(), WAIT).await;
        assert!(matches!(end, End::Stored(_)), "{end:?}");
    }
    database.flush(WAIT).await.unwrap();
    database.checkpoint().await.unwrap();
    database.trim().await.unwrap();
    let opened = open(bucket).await.unwrap();
    history.read_all(handles.fetch_add(1, Ordering::Relaxed), &opened).await;
    history.check(&witness)
}

fn random_seed() -> u64 {
    let mut seed = [0; 8];
    getrandom::fill(&mut seed).unwrap();
    u64::from_le_bytes(seed)
}

/// Always the same seeds, so that it is known what they get to.
#[tokio::test(start_paused = true)]
async fn everybody_sees_a_prefix_of_the_log() {
    let mut total = Tally::default();
    for seed in 0..6 {
        total += run(seed, Arc::new(Memory::default()), SHORT).await;
    }
    println!("{total:?}");
    let happened = [
        total.stored,
        total.not_stored,
        total.conflicts,
        total.unknown,
        total.stored_unknown,
        total.shared,
        total.large,
        total.reads,
        total.flushes,
        total.trimmed,
    ];
    assert!(
        happened.iter().all(|count| *count > 10),
        "too little to tell: {total:?}"
    );
}

/// Others each time. If it fails, the seed is in what it prints.
#[tokio::test(start_paused = true)]
async fn everybody_sees_a_prefix_of_the_log_with_a_new_seed() {
    for _ in 0..3 {
        run(random_seed(), Arc::new(Memory::default()), SHORT).await;
    }
}

/// With threads, and with the real driver and its real waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn everybody_sees_a_prefix_of_the_log_of_a_real_bucket() {
    let dir = tempfile::tempdir().unwrap();
    let scale = Scale {
        lives: 2,
        steps: 6,
        latency: Duration::from_millis(2),
        mishaps: 4,
    };
    run(random_seed(), redb(dir.path()), scale).await;
}

#[tokio::test(start_paused = true)]
#[ignore = "takes minutes: many seeds, and longer runs"]
async fn many_histories() {
    for round in 0..45 {
        let scale = Scale {
            steps: [20, 40, 100][round % 3],
            mishaps: [12, 3, 25][round / 3 % 3],
            ..SHORT
        };
        run(random_seed(), Arc::new(Memory::default()), scale).await;
    }
}

#[tokio::test(start_paused = true)]
#[ignore = "runs again the one in S3DB_HISTORY"]
async fn one_again() {
    let printed = std::env::var("S3DB_HISTORY").expect("what a failed run printed");
    let numbers: Vec<u64> = printed.split(',').map(|number| number.parse().unwrap()).collect();
    let [seed, steps, mishaps] = numbers[..] else {
        panic!("three numbers: {printed}");
    };
    let scale = Scale {
        steps: usize::try_from(steps).unwrap(),
        mishaps,
        ..SHORT
    };
    run(seed, Arc::new(Memory::default()), scale).await;
}
