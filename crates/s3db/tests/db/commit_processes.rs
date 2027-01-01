//! Several processes on one `redb` bucket, which get killed: what one of them was told is
//! stored, or was read by another one, stays. Each is this same test binary, run again as
//! [`peer_process`].

use super::commit::{WAIT, one, with_table};
use super::log::records;
use super::open::open;
use super::store::{peer_of, redb};
use s3db::db::Snapshot;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

const ROOT_VAR: &str = "S3DB_TEST_DB_WRITER_ROOT";
const NAME_VAR: &str = "S3DB_TEST_DB_WRITER_NAME";

#[tokio::test]
#[ignore = "the other process of the test below, not a test"]
async fn peer_process() {
    let Ok(root) = std::env::var(ROOT_VAR) else { return };
    let name = std::env::var(NAME_VAR).unwrap();
    let database = open(redb(Path::new(&root))).await.unwrap();
    let mut number = 0_u32;
    loop {
        let mut batch = one("t", &format!("{name}-{number}"), "v");
        batch.put("t", name.as_str(), number.to_string());
        let version = database.commit(batch, WAIT).await.unwrap();
        // After the commit was confirmed, and in one write.
        let mut stdout = std::io::stdout().lock();
        stdout
            .write_all(format!("\nstored {name}-{number} {}\n", version.lsn()).as_bytes())
            .unwrap();
        stdout.flush().unwrap();
        number += 1;
    }
}

fn writer(root: &Path, name: &str) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &peer_of(module_path!()), "--ignored", "--nocapture"])
        .env(ROOT_VAR, root)
        .env(NAME_VAR, name)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap()
}

async fn count(snapshot: &Snapshot, name: &str) -> usize {
    let Some(last) = snapshot.get("t", name).await.unwrap() else {
        return 0;
    };
    String::from_utf8(last.value).unwrap().parse::<usize>().unwrap() + 1
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_was_confirmed_or_read_outlives_the_processes_that_wrote_it() {
    for round in 0..5_u64 {
        // A new one each time, as opening it takes longer the more commits it has.
        let (dir, backend, database) = with_table().await;
        let names = [0, 1, 2].map(|peer| format!("{round}-{peer}"));
        let mut peers: Vec<_> = names.iter().map(|name| writer(dir.path(), name)).collect();
        // Read while they are at it, so that all of them have begun when they are killed.
        let mut seen = Vec::new();
        let begun = tokio::time::timeout(Duration::from_secs(60), async {
            while seen.len() < names.len() || seen.contains(&0) {
                let snapshot = database.latest().await.unwrap();
                seen.clear();
                for name in &names {
                    seen.push(count(&snapshot, name).await);
                }
            }
        });
        begun.await.unwrap();
        tokio::time::sleep(Duration::from_millis(20 + round * 13)).await;
        peers.iter_mut().for_each(|peer| peer.kill().unwrap());

        let after = open(redb(dir.path())).await.unwrap().snapshot();
        for ((name, peer), seen) in names.iter().zip(peers).zip(seen) {
            let output = peer.wait_with_output().unwrap();
            let shown = BufReader::new(output.stdout.as_slice());
            let mut confirmed = 0;
            for line in shown.lines().map(Result::unwrap) {
                let Some((key, lsn)) = line.strip_prefix("stored ").and_then(|line| line.split_once(' ')) else {
                    continue;
                };
                let row = after.get("t", key).await.unwrap().unwrap();
                assert_eq!(row.version.lsn().to_string(), lsn, "{key}");
                confirmed += 1;
            }
            let stored = count(&after, name).await;
            assert!(stored >= seen, "{name}: {seen} were read and {stored} are left");
            assert!(
                (confirmed..=confirmed + 1).contains(&stored),
                "{name}: {confirmed}, {stored}"
            );
        }
        let own = database.commit(one("t", "survivor", "v"), WAIT).await.unwrap();
        assert!(own.lsn() > after.lsn());
        records(backend.as_ref()).await;
    }
}
