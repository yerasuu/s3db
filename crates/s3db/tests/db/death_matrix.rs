//! G1, G2 and G6: a process stops at every request of a life that commits, flushes, stores checkpoints
//! and trims, some of it at once. Others go on from there, what it had sent arrives when they are done,
//! and then it comes back. Then [`History::check`] goes over all that each of them was told.

use super::bucket::{Link, Memory, Mishap, Witness};
use super::checker::{End, History, Place, TABLES, Tally, Who, Wish, assert_only_the_store_failed, maintenance};
use super::commit::WAIT;
use super::open::{create, open};
use super::store::{peer_of, redb};
use s3db::Backend;
use s3db::db::{Batch, Database};
use std::io::Write;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

/// Less than the store is away for, so that some commits end with a request on its way.
const TIMEOUT: Duration = Duration::from_secs(2);

/// What becomes of the requests of a process from one of them on. Whoever dies sends no more, which
/// for the bucket is the same as losing them.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Death {
    Before,
    /// That one is applied, and nobody hears of it.
    After,
    /// That one arrives after everything that the others do.
    Late,
    /// So do all the later ones: it is the network that stopped.
    AllLate,
    /// The store turns them down, as with a credential that was revoked.
    Refused,
}

fn dying(bucket: &Arc<dyn Backend>, first: usize, death: Death) -> Arc<Link> {
    Link::new(Arc::clone(bucket), move |number, _| {
        let mishap = match death {
            _ if number < first => Mishap::None,
            Death::AllLate => Mishap::Held,
            Death::Refused => Mishap::Refused,
            Death::After if number == first => Mishap::Unanswered,
            Death::Late if number == first => Mishap::Held,
            Death::Before | Death::After | Death::Late => Mishap::Lost,
        };
        // So that what goes on at once alternates.
        (Duration::from_millis(1), mishap)
    })
}

fn row(key: &str) -> Place {
    (TABLES[1], key.to_string())
}

fn put(keys: &[&str]) -> Wish {
    Wish {
        puts: keys.iter().map(|key| row(key)).collect(),
        ..Wish::default()
    }
}

fn large(keys: &[&str]) -> Wish {
    Wish {
        is_large: true,
        ..put(keys)
    }
}

/// A handle that writes down what it does.
struct Process {
    history: History,
    database: Database,
    who: Who,
}

impl Process {
    async fn commit(&self, wish: Wish) -> End {
        self.history.commit(self.who, &self.database, wish, TIMEOUT).await
    }

    /// Writes `key` if it is still as this handle knows it.
    async fn replace(&self, key: &str) -> End {
        let view = self.history.snapshot(self.who.handle, &self.database);
        let version = view.read(&row(key)).await.map(|(_, version)| version);
        self.commit(Wish {
            conditions: vec![(row(key), version)],
            ..put(&[key])
        })
        .await
    }

    async fn maintain(&self) {
        maintenance(self.database.flush(TIMEOUT).await);
        maintenance(self.database.checkpoint().await);
        maintenance(self.database.trim().await);
    }

    /// With every pair of a commit, or of large ones, and each part of the maintenance at once. It
    /// begins where the log has rows that weren't flushed, and ends so.
    async fn live(&self) {
        let database = &self.database;
        tokio::join!(
            self.commit(put(&["kept", "often"])),
            // In the record of the first one.
            self.commit(put(&["shared"])),
            self.replace("large"),
            self.commit(large(&["large"])),
            self.replace("often"),
            async { maintenance(database.flush(TIMEOUT).await) },
        );
        tokio::join!(
            self.commit(Wish {
                deletes: vec![row("kept")],
                ..put(&["often"])
            }),
            async { maintenance(database.checkpoint().await) },
        );
        tokio::join!(self.commit(large(&["often"])), async {
            maintenance(database.trim().await)
        });
        self.maintain().await;
        self.replace("large").await;
    }

    async fn settle_all(&self) {
        for unknown in self.history.unsettled() {
            self.history.settle(&self.database, &unknown, WAIT).await.unwrap();
        }
    }
}

/// How the one that finds the database goes about it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Next {
    /// What is on its way arrives once it has opened the database, and before it does anything.
    FindsAll,
    /// It asks what became of the commits in doubt before what is on its way arrives.
    SettlesFirst,
    /// After that.
    SettlesLast,
    /// It dies as well, at this request, and somebody else goes on.
    Dies(usize),
}

/// The last process to stop first.
async fn arrive(links: &[Arc<Link>]) {
    for link in links.iter().rev() {
        link.release().await;
    }
}

/// `None` if the process never got to the request `first`, or the next one to its own.
async fn run(first: usize, death: Death, next: Next) -> Option<Tally> {
    let what = format!("{death:?} at {first}, and the next one: {next:?}");
    // Shown only if it fails.
    println!("{what}");
    let history = History::default();
    let witness = Witness::over(Arc::new(Memory::default()), &history.moments);
    let bucket: Arc<dyn Backend> = witness.clone();
    let process = |handle, database| Process {
        history: history.clone(),
        database,
        who: Who { handle, line: 0 },
    };
    let founder = process(0, create(Arc::clone(&bucket)).await.unwrap());
    for table in TABLES {
        founder.database.create_table(table, WAIT).await.unwrap();
    }
    founder.commit(put(&["kept", "large", "often"])).await;
    founder.commit(large(&["kept"])).await;
    founder.maintain().await;
    founder.commit(put(&["often"])).await;
    founder.commit(large(&["kept", "often"])).await;

    let link = dying(&bucket, first, death);
    let stopped = match open(link.clone()).await {
        Ok(database) => Some(process(1, database)),
        Err(error) => {
            assert_only_the_store_failed(&error);
            None
        }
    };
    if let Some(stopped) = &stopped {
        stopped.live().await;
    }
    let mut was_reached = link.requests() >= first;

    let mut links = vec![link];
    if let Next::Dies(at) = next {
        let link = dying(&bucket, at, death);
        if let Ok(database) = open(link.clone()).await {
            process(2, database).live().await;
        }
        was_reached &= link.requests() >= at;
        links.push(link);
    }
    let survivor = process(3, open(Arc::clone(&bucket)).await.unwrap());
    history.read_all(3, &survivor.database).await;
    match next {
        Next::FindsAll => arrive(&links).await,
        Next::SettlesFirst => survivor.settle_all().await,
        Next::SettlesLast | Next::Dies(_) => {}
    }
    survivor.commit(put(&["kept", "often"])).await;
    survivor.replace("large").await;
    survivor.maintain().await;
    history.read_all(3, &survivor.database).await;

    arrive(&links).await;
    links.iter().for_each(|link| link.becomes(Mishap::None));
    history.read_all(3, &survivor.database).await;
    survivor.settle_all().await;
    let opened = process(4, open(bucket).await.unwrap());
    for process in stopped.iter().chain([&survivor, &opened]) {
        // Whatever it had in doubt, and however far behind it is. It may be waiting for the store yet.
        let end = history
            .commit(process.who, &process.database, put(&["often"]), WAIT)
            .await;
        assert!(matches!(end, End::Stored(_)), "{what}: {end:?}");
        process.maintain().await;
        history.read_all(process.who.handle, &process.database).await;
    }
    let tally = history.check(&witness);
    was_reached.then_some(tally)
}

async fn at_every_request(death: Death) {
    let mut total = Tally::default();
    for first in 1.. {
        let Some(tally) = run(first, death, Next::FindsAll).await else {
            println!("{death:?}: {first} requests, {total:?}");
            assert!(first > 60, "{death:?}: {first}");
            break;
        };
        total += tally;
        // The other one dies each time at another point of its life, which has more than 40 requests.
        for next in [Next::SettlesFirst, Next::SettlesLast, Next::Dies(1 + first * 7 % 40)] {
            total += run(first, death, next).await.expect("as far as before");
        }
    }
    assert!(total.stored > 0 && total.trimmed > 0 && total.flushes > 0);
    // Both ways, where there is a doubt: what was refused never left any.
    let can_arrive = !matches!(death, Death::Before | Death::Refused);
    assert_eq!(total.unknown > 0, death != Death::Refused);
    assert_eq!(total.stored_unknown > 0, can_arrive);
    assert!(!can_arrive || total.stored_unknown < total.unknown);
}

#[tokio::test(start_paused = true)]
async fn a_process_dies_before_a_request() {
    at_every_request(Death::Before).await;
}

#[tokio::test(start_paused = true)]
async fn a_process_dies_after_a_request() {
    at_every_request(Death::After).await;
}

#[tokio::test(start_paused = true)]
async fn a_process_dies_with_a_request_on_its_way() {
    at_every_request(Death::Late).await;
}

#[tokio::test(start_paused = true)]
async fn a_process_loses_the_network_and_all_it_sent_arrives_later() {
    at_every_request(Death::AllLate).await;
}

#[tokio::test(start_paused = true)]
async fn the_store_turns_a_process_down() {
    at_every_request(Death::Refused).await;
}

#[tokio::test(start_paused = true)]
#[ignore = "takes minutes: every pair of requests at which two processes die"]
async fn two_processes_die_one_after_another() {
    for death in [Death::Before, Death::After, Death::Late, Death::AllLate, Death::Refused] {
        for first in 1.. {
            for second in 1.. {
                if run(first, death, Next::Dies(second)).await.is_none() {
                    break;
                }
            }
            if run(first, death, Next::SettlesFirst).await.is_none() {
                break;
            }
        }
    }
}

const ROOT_VAR: &str = "S3DB_TEST_DB_MAINTAINER_ROOT";
const NAME_VAR: &str = "S3DB_TEST_DB_MAINTAINER_NAME";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "the other process of the test below, not a test"]
async fn peer_process() {
    let Ok(root) = std::env::var(ROOT_VAR) else { return };
    let name = std::env::var(NAME_VAR).unwrap();
    let database = open(redb(Path::new(&root))).await.unwrap();
    let write = async {
        let mut number = 0_u32;
        loop {
            let mut batch = Batch::new();
            batch.put("a", format!("{name}-{number}"), "v");
            batch.put("b", name.as_str(), number.to_string());
            if number.is_multiple_of(5) {
                batch.put("a", "padding", vec![b'x'; 64 * 1024]);
            }
            let version = database.commit(batch, WAIT).await.unwrap();
            // After it was confirmed, and in one write.
            let told = format!("\nstored {name}-{number} {} {}\n", version.lsn(), version.index());
            let mut stdout = std::io::stdout().lock();
            stdout.write_all(told.as_bytes()).unwrap();
            stdout.flush().unwrap();
            number += 1;
        }
    };
    let maintain = async {
        loop {
            database.flush(WAIT).await.unwrap();
            database.checkpoint().await.unwrap();
            database.trim().await.unwrap();
        }
    };
    tokio::join!(write, maintain);
}

fn peer(root: &Path, name: &str) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &peer_of(module_path!()), "--ignored", "--nocapture"])
        .env(ROOT_VAR, root)
        .env(NAME_VAR, name)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap()
}

/// Killed for real, wherever they are, with the driver that has to have stored it by then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn processes_that_are_killed_while_they_maintain_lose_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let database = create(Arc::clone(&backend)).await.unwrap();
    for table in TABLES {
        database.create_table(table, WAIT).await.unwrap();
    }
    let mut told = Vec::new();
    for round in 0..4_u64 {
        let names = [0, 1].map(|number| format!("{round}-{number}"));
        let mut peers = names.clone().map(|name| peer(dir.path(), &name));
        let begun = tokio::time::timeout(Duration::from_secs(60), async {
            for name in &names {
                while database.latest().await.unwrap().get("b", name).await.unwrap().is_none() {}
            }
        });
        begun.await.unwrap();
        tokio::time::sleep(Duration::from_millis(60 + round * 37)).await;
        peers.iter_mut().for_each(|peer| peer.kill().unwrap());
        for peer in peers {
            let output = String::from_utf8(peer.wait_with_output().unwrap().stdout).unwrap();
            let lines = output.lines().filter_map(|line| line.strip_prefix("stored "));
            told.extend(lines.map(str::to_string));
        }
        let opened = open(redb(dir.path())).await.unwrap();
        for snapshot in [opened.snapshot(), database.latest().await.unwrap()] {
            for line in &told {
                let (key, version) = line.split_once(' ').unwrap();
                let row = snapshot.get("a", key).await.unwrap().unwrap();
                assert_eq!(
                    format!("{} {}", row.version.lsn(), row.version.index()),
                    version,
                    "{key}"
                );
            }
        }
    }
    // Few on a machine that is busy, but not none.
    assert!(told.len() > 4, "{}", told.len());
}
