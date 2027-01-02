//! Several at once on one key, with answers that are missing and requests that land late.

use super::*;
use futures::future::join_all;
use history::{Answer, Call, Expected, History};

/// What the checker of the model takes from it.
mod store {
    pub type Value = Option<u8>;
    pub type CallId = u8;
}
#[path = "../../arbitration_model/history.rs"]
mod history;

/// A value that each adds to, so that one lost would be missed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_that_was_added_is_lost() {
    const ADDED: u8 = 5;
    let fake = start().await;
    let writers = (0..4u8).map(|writer| {
        let fake = Arc::clone(&fake);
        tokio::spawn(async move {
            let s3 = connect(&fake);
            let mut in_doubt = 0;
            for n in 0..ADDED {
                loop {
                    let (mut body, etag) = s3.get("k").await.unwrap();
                    body.push(writer * ADDED + n);
                    match s3.put_cas("k", body, etag.as_deref()).await {
                        Ok(Cas::Ok) => break,
                        Ok(Cas::Conflict) => {}
                        Err(error) if deaths::said_by(&error) => {
                            in_doubt += 1;
                            break;
                        }
                        Err(_) => {}
                    }
                }
            }
            in_doubt
        })
    });
    let in_doubt: usize = join_all(writers).await.into_iter().map(Result::unwrap).sum();
    let found = read(&*connect(&fake), "k").await.unwrap();
    let mut once = found.clone();
    once.sort_unstable();
    once.dedup();
    assert_eq!(once.len(), found.len(), "added twice: {found:?}");
    assert!(
        once.len() + in_doubt >= usize::from(4 * ADDED),
        "{found:?}, {in_doubt} in doubt"
    );
    assert_eq!(ballots(&fake).len(), 2, "{:?}", ballots(&fake));
}

/// A condition that is right once: of several that create, replace or delete the same version, one does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_several_changes_of_one_version_at_most_one_is_done() {
    let fake = start().await;
    let clients = join_all((0..5).map(|_| ready(&fake))).await;
    for round in 0..12u8 {
        let before = (round % 3 != 0).then(|| vec![round]);
        if let Some(before) = &before {
            create(&*clients[0], "k", before).await;
        }
        let etag = before.as_deref().map(md5_of);
        let changes = clients.iter().zip(100..).map(|(s3, body)| {
            let (s3, etag) = (Arc::clone(s3), etag.clone());
            tokio::spawn(async move {
                match etag {
                    Some(etag) if round % 3 == 2 => s3.delete_cas("k", &etag).await,
                    etag => s3.put_cas("k", vec![body], etag.as_deref()).await,
                }
            })
        });
        let said: Vec<_> = join_all(changes).await.into_iter().map(Result::unwrap).collect();
        let done = said.iter().filter(|said| matches!(said, Ok(Cas::Ok))).count();
        let in_doubt = said
            .iter()
            .filter(|said| said.as_ref().is_err_and(deaths::said_by))
            .count();
        assert!(done <= 1 && done + in_doubt >= 1, "round {round}: {said:?}");
        let found = read(&*connect(&fake), "k").await;
        if let Some(winner) = said.iter().position(|said| matches!(said, Ok(Cas::Ok))) {
            let winner = 100 + u8::try_from(winner).unwrap();
            assert_eq!(found, (round % 3 != 2).then(|| vec![winner]), "round {round}");
        }
        assert_eq!(clients[0].delete("k").await.unwrap().confirmed, 1);
        assert_eq!(ballots(&fake), Vec::<String>::new());
    }
}

/// From a seed, as `arbitration_model` does. The seed doesn't repeat a run, in which the requests race.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % limit
    }
}

/// The calls of one key, as its callers saw them.
struct Recorded {
    history: Mutex<History>,
    next: AtomicUsize,
    /// How many values there have been, none of which is used twice.
    values: AtomicUsize,
    /// Whether the store has other bytes in place of some of them. One that it cuts short nobody may see.
    garbles: bool,
}

/// How often a value is repeated in what is stored, so that it can be told from what the store made of it.
const REPEATED: usize = 8;
/// Of a value with other bytes than those that were sent: see [`garbled`].
const IS_GARBLED: u8 = 1 << 7;

fn value(body: &[u8]) -> u8 {
    assert_eq!(body.len(), REPEATED, "a part of a value was read");
    body[REPEATED - 1]
}

impl Recorded {
    fn begin(&self, call: Call) -> u8 {
        let id = u8::try_from(self.next.fetch_add(1, Ordering::Relaxed)).unwrap();
        let mut history = self.history.lock().unwrap();
        history.begin(id, call);
        if let Call::Write { new: Some(new), .. } = call
            && self.garbles
        {
            history.garble(id, Some(new | IS_GARBLED));
        }
        id
    }

    fn end(&self, id: u8, answer: Answer) {
        // One that was replaced before its caller saw it may have been garbled, which nothing tells any more.
        let answer = match answer {
            Answer::Written if self.garbles => Answer::WrittenOver,
            answer => answer,
        };
        let mut history = self.history.lock().unwrap();
        history.answer(id, answer);
        assert!(
            history.is_explained(),
            "no order of the calls gives {answer:?} to call {id}"
        );
    }
}

fn answer(said: anyhow::Result<Cas>) -> Answer {
    match said {
        Ok(Cas::Ok) => Answer::Written,
        Ok(Cas::Conflict) => Answer::Conflict,
        // From then on it doesn't land any more, which whoever finds out what became of it relies on.
        Err(error) if deaths::said_by(&error) && format!("{error:#}").ends_with("written since by somebody else") => {
            Answer::Overtaken
        }
        Err(error) if deaths::said_by(&error) => Answer::Unconfirmed,
        Err(_) => Answer::Failed,
    }
}

async fn client(fake: Arc<Fake>, recorded: Arc<Recorded>, mut random: Random) {
    let s3 = ready(&fake).await;
    let s3: Arc<dyn Backend> = match random.below(2) {
        0 => s3,
        _ => Arc::new(retrying(s3)),
    };
    for _ in 0..5 {
        let id = recorded.begin(Call::Read);
        let read = s3.get("k").await.unwrap();
        let (held, etag) = read;
        let found = etag.is_some().then(|| value(&held));
        recorded.end(id, Answer::Value(found));
        let expected = Expected::Is(found);
        let body = u8::try_from(recorded.values.fetch_add(1, Ordering::Relaxed)).unwrap();
        let kinds = if cfg!(feature = "streaming") { 5 } else { 4 };
        let (id, said) = match (random.below(kinds), &etag) {
            (0, _) => {
                let call = Call::Write {
                    expected: Expected::Any,
                    new: None,
                };
                let id = recorded.begin(call);
                (
                    id,
                    match s3.delete("k").await.unwrap().confirmed {
                        1 => Answer::Written,
                        _ => Answer::Unconfirmed,
                    },
                )
            }
            (1, Some(etag)) => {
                let id = recorded.begin(Call::Write { expected, new: None });
                (id, answer(s3.delete_cas("k", etag).await))
            }
            #[cfg(feature = "streaming")]
            (4, _) => {
                let source = tempfile::NamedTempFile::new().unwrap();
                std::fs::write(source.path(), [body; REPEATED]).unwrap();
                let id = recorded.begin(Call::Write {
                    expected: Expected::Any,
                    new: Some(body),
                });
                let stored = s3.put_stream("k", source.path()).await;
                (id, answer(stored.map(|()| Cas::Ok)))
            }
            _ => {
                let id = recorded.begin(Call::Write {
                    expected,
                    new: Some(body),
                });
                (id, answer(s3.put_cas("k", vec![body; REPEATED], etag.as_deref()).await))
            }
        };
        recorded.end(id, said);
    }
}

async fn run(seed: u64) {
    let fake = start().await;
    let mut random = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut held = Vec::new();
    drop(ready(&fake).await);
    let damage: Option<fn() -> Mishap> = match seed % 3 {
        0 => Some(|| Mishap::StoreHalf),
        1 => Some(|| Mishap::Garble),
        _ => None,
    };
    for _ in 0..12 {
        for _ in 0..random.below(8) {
            fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
        }
        let mishap = match (random.below(if damage.is_some() { 9 } else { 3 }), damage) {
            (3.., Some(damage)) => damage(),
            (0, _) => Mishap::CutRequest,
            (1, _) => Mishap::CutReply,
            _ => {
                let (hold, late) = unruly_store::hold();
                held.push(late);
                Mishap::CutAndHold(hold)
            }
        };
        fake.next(&format!("PUT {ROOT}*"), mishap);
    }
    let recorded = Arc::new(Recorded {
        history: Mutex::new(History::new(None)),
        next: AtomicUsize::new(0),
        values: AtomicUsize::new(0),
        garbles: seed % 3 == 1,
    });
    let clients = (0..3u64).map(|client| {
        let random = Random(random.below(u64::MAX) | (client + 1));
        tokio::spawn(self::client(Arc::clone(&fake), Arc::clone(&recorded), random))
    });
    let clients: Vec<_> = clients.collect();
    // To it everybody is dead, whatever they are about to send.
    fake.says_stored_at.store(true, Ordering::Relaxed);
    fake.seems_older.store(2 * 24 * 60 * 60, Ordering::Relaxed);
    let sweeping = seed.is_multiple_of(2).then(|| {
        let fake = Arc::clone(&fake);
        tokio::spawn(async move {
            let s3 = connect(&fake);
            loop {
                // One that lacks an answer is for the next to make up for.
                let _ = s3db::arbitration::sweep(&*s3).await;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
    });
    // Some of them land while the rest go on.
    let waits: Vec<u64> = held.iter().map(|_| random.below(2000)).collect();
    let land = held.into_iter().zip(waits).map(|(mut late, wait)| async move {
        if tokio::time::timeout(Duration::from_secs(4), late.arrived())
            .await
            .is_ok()
        {
            tokio::time::sleep(Duration::from_millis(wait)).await;
            late.release().await;
        }
    });
    let ((), clients) = tokio::join!(async { drop(join_all(land).await) }, join_all(clients));
    for client in clients {
        client.unwrap_or_else(|failed| panic!("seed {seed}: {failed}"));
    }
    if let Some(sweeping) = sweeping {
        sweeping.abort();
        let _ = sweeping.await;
    }
    fake.mishaps.lock().unwrap().clear();
    let id = recorded.begin(Call::Read);
    let found = read(&*connect(&fake), "k").await.map(|body| value(&body));
    recorded.end(id, Answer::Value(found));
    recorded.history.lock().unwrap().observe(found);
    assert!(recorded.history.lock().unwrap().is_explained(), "seed {seed}");

    let swept = s3db::arbitration::sweep(&*connect(&fake)).await.unwrap();
    assert!(swept.is_complete() && swept.too_recent == 0, "seed {seed}: {swept:?}");
    assert_eq!(
        read(&*connect(&fake), "k").await.map(|body| value(&body)),
        found,
        "seed {seed}"
    );
    // A claim above a value may stay.
    let values = ballots(&fake).iter().filter(|name| name.contains(".a")).count();
    assert_eq!(
        values,
        usize::from(found.is_some()),
        "seed {seed}: {:?}",
        ballots(&fake)
    );
    assert!(found.is_some() || ballots(&fake).is_empty(), "seed {seed}");
    assert_eq!(uploads(&fake), Vec::<String>::new(), "seed {seed}");
}

/// There has to be an order of all the calls that gives the answers that they got.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_everybody_is_told_can_be_explained() {
    deaths::each((1..=24).collect(), run).await;
}

/// The same for as long as it is left: `S3DB_BALLOT_RUNS` of them, or 2000.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "takes minutes"]
async fn what_everybody_is_told_can_be_explained_for_longer() {
    let runs = std::env::var("S3DB_BALLOT_RUNS").map_or(2000, |runs| runs.parse().unwrap());
    deaths::each((1000..1000 + runs).collect(), run).await;
}
