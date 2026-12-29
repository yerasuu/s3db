//! Writers meeting at one key, one key written without pause, and what is seen
//! right after a write.

use crate::run::{Run, Times, expect};
use crate::wire;
use md5::{Digest, Md5};
use s3db::{Backend, Cas, ErrorKind};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Barrier;

/// Both conditions of a `PUT` under contention: every writer of a round creates
/// the same new key, or replaces it under the same etag, so one of them may win.
pub async fn races(run: &Arc<Run>) {
    for condition in ["create", "replace"] {
        println!("\n## writers racing to {condition} one key");
        for (writers, rounds) in [(2usize, 20), (4, 20), (16, 10), (64, 10)] {
            race(run, condition, writers, rounds).await;
        }
    }
}

async fn race(run: &Arc<Run>, condition: &str, writers: usize, rounds: usize) {
    let before = wire::seen();
    let (mut winners_per_round, mut conflicts, mut errors) = (BTreeMap::new(), 0, BTreeMap::new());
    let (mut won, mut lost) = (Times::default(), Times::default());
    let (mut held_a_winner, mut late_refused) = (0, 0);
    for round in 0..rounds {
        let key = run.key(&format!("race/{condition}-{writers}-{round}"));
        let expected = if condition == "replace" {
            let seeded = run.writer.put_cas(&key, b"seed".to_vec(), None).await;
            assert_eq!(expect("seed of a race", seeded), Cas::Ok);
            expect("read of a seed", run.reader.get(&key).await).1
        } else {
            None
        };
        let start = Arc::new(Barrier::new(writers));
        let tasks: Vec<_> = (0..writers)
            .map(|writer| {
                let (run, key, start) = (Arc::clone(run), key.clone(), Arc::clone(&start));
                let expected = expected.clone();
                tokio::spawn(async move {
                    let body = format!("{writer:>1024}").into_bytes();
                    start.wait().await;
                    let sent = Instant::now();
                    let answer = run.writer.put_cas(&key, body.clone(), expected.as_deref()).await;
                    (answer, sent.elapsed(), body)
                })
            })
            .collect();
        let mut winning = Vec::new();
        for task in tasks {
            match task.await.unwrap() {
                (Ok(Cas::Ok), took, body) => {
                    won.add(took);
                    winning.push(body);
                }
                (Ok(Cas::Conflict), took, _) => {
                    lost.add(took);
                    conflicts += 1;
                }
                (Err(error), ..) => *errors.entry(format!("{:?}", ErrorKind::of(&error))).or_insert(0) += 1,
            }
        }
        *winners_per_round.entry(winning.len()).or_insert(0) += 1;
        let (stored, _) = expect("read of a race", run.reader.get(&key).await);
        held_a_winner += usize::from(winning.contains(&stored));
        // The same condition once everybody is done: tells a server that never
        // checks it from one that only fails to when writes overlap.
        let late = run.writer.put_cas(&key, b"late".to_vec(), expected.as_deref()).await;
        late_refused += usize::from(expect("late write", late) == Cas::Conflict);
    }
    println!(
        "N={writers} rounds={rounds} winners->rounds={winners_per_round:?} conflicts={conflicts} errors={errors:?}"
    );
    println!("  holds a winner's body: {held_a_winner}/{rounds}; late write refused: {late_refused}/{rounds}");
    println!("  winner: {}", won.summary());
    println!("  losers: {}", lost.summary());
    println!("  responses: {}", wire::since(&before));
}

/// The etag S3 gives a single `PUT`: the quoted MD5 of the body.
fn md5_etag(body: &[u8]) -> String {
    let digest: String = Md5::digest(body).iter().map(|b| format!("{b:02x}")).collect();
    format!("\"{digest}\"")
}

pub async fn one_busy_key(run: &Run) {
    println!("\n## one key replaced without pause for 60 s");
    let key = run.key("busy");
    let mut body = vec![0u8; 1024];
    assert_eq!(
        expect("create", run.writer.put_cas(&key, body.clone(), None).await),
        Cas::Ok
    );
    let mut etag = expect("read", run.reader.get(&key).await).1.expect("an etag");
    // Without it every write needs a read, which halves the rate being tried.
    let computed = etag == md5_etag(&body);
    println!("etag is the MD5 of the body: {computed}");

    let before = wire::seen();
    let mut times = Times::default();
    let (mut tenths, mut conflicts) = ([(0u32, 0u32); 6], 0u32);
    let start = Instant::now();
    let mut counter = 0u64;
    // The cap keeps the traffic modest on a server much faster than expected.
    while start.elapsed() < Duration::from_secs(60) && counter < 3000 {
        counter += 1;
        body[..8].copy_from_slice(&counter.to_be_bytes());
        let slot = (start.elapsed().as_secs() / 10).min(5) as usize;
        let answer = times.time(run.writer.put_cas(&key, body.clone(), Some(&etag))).await;
        match answer {
            Some(Cas::Ok) => tenths[slot].0 += 1,
            Some(Cas::Conflict) => conflicts += 1,
            None => {}
        }
        if answer == Some(Cas::Ok) && computed {
            etag = md5_etag(&body);
        } else {
            if answer != Some(Cas::Ok) {
                tenths[slot].1 += 1;
            }
            etag = expect("re-read", run.reader.get(&key).await).1.expect("an etag");
        }
    }
    let elapsed = start.elapsed().as_secs_f64();
    println!(
        "attempts={counter} in {elapsed:.1} s ({:.1}/s) conflicts={conflicts}",
        counter as f64 / elapsed
    );
    println!("(stored, not stored) per 10 s: {tenths:?}");
    println!("replace: {}", times.summary());
    println!("responses: {}", wire::since(&before));
}

pub async fn consistency(run: &Run) {
    const ROUNDS: usize = 100;
    println!("\n## what is seen right after a write ({ROUNDS} rounds)");
    let before = wire::seen();
    let [
        mut absent,
        mut created,
        mut listed,
        mut replaced,
        mut resized,
        mut deleted,
        mut unlisted,
    ] = [0usize; 7];
    let folder = run.under("seen/");
    for i in 0..ROUNDS {
        let key = run.key(&format!("seen/{i:03}"));
        let listed_size = async || {
            let entries = expect("list", run.reader.list_prefix(&folder).await);
            entries.into_iter().find(|(k, _)| *k == key).map(|(_, size)| size)
        };
        // Asked before it exists, in case "not found" is remembered.
        absent += usize::from(expect("read", run.reader.get(&key).await).1.is_none());
        assert_eq!(
            expect("create", run.writer.put_cas(&key, b"one".to_vec(), None).await),
            Cas::Ok
        );
        let (body, etag) = expect("read", run.reader.get(&key).await);
        created += usize::from(body == b"one");
        listed += usize::from(listed_size().await == Some(3));
        let Some(etag) = etag else { continue };
        let answer = run.writer.put_cas(&key, b"second".to_vec(), Some(&etag)).await;
        if expect("replace", answer) != Cas::Ok {
            continue;
        }
        replaced += usize::from(expect("read", run.reader.get(&key).await).0 == b"second");
        resized += usize::from(listed_size().await == Some(6));
        let outcome = expect("delete", run.writer.delete(&key).await);
        assert!(outcome.ensure_complete().is_ok(), "the delete was not confirmed");
        deleted += usize::from(expect("read", run.reader.get(&key).await).1.is_none());
        unlisted += usize::from(listed_size().await.is_none());
    }
    println!("absent before create: {absent}/{ROUNDS}");
    println!("read after create:    {created}/{ROUNDS}");
    println!("list after create:    {listed}/{ROUNDS}");
    println!("read after replace:   {replaced}/{ROUNDS}");
    println!("list after replace:   {resized}/{ROUNDS}");
    println!("read after delete:    {deleted}/{ROUNDS}");
    println!("list after delete:    {unlisted}/{ROUNDS}");
    println!("responses: {}", wire::since(&before));
}
