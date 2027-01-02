//! With `experimental_arbitration = "ballots"`, for a server that takes all the conditional writes of the same moment.
//! The protocol is in `docs/s3db-slot-arbitration.md`, and `arbitration_model` tries it in every order.

use super::*;

#[path = "ballots/buried.rs"]
mod buried;
#[path = "ballots/concurrent.rs"]
mod concurrent;
#[path = "ballots/contended.rs"]
mod contended;
#[path = "ballots/cut_short.rs"]
mod cut_short;
#[path = "ballots/damage.rs"]
mod damage;
#[path = "ballots/deaths.rs"]
mod deaths;
#[path = "ballots/deleting.rs"]
mod deleting;
#[path = "ballots/forgetting.rs"]
mod forgetting;
#[path = "ballots/late.rs"]
mod late;
#[path = "ballots/listing.rs"]
mod listing;
#[path = "ballots/mode.rs"]
mod mode;
#[path = "ballots/on_the_way.rs"]
mod on_the_way;
#[path = "ballots/opening.rs"]
mod opening;
#[path = "ballots/overtaken.rs"]
mod overtaken;
#[path = "ballots/queueing.rs"]
mod queueing;
#[path = "ballots/review.rs"]
mod review;
#[path = "ballots/second_review.rs"]
mod second_review;
#[path = "ballots/stored_times.rs"]
mod stored_times;
#[cfg(feature = "streaming")]
#[path = "ballots/streams.rs"]
mod streams;
#[path = "ballots/sweeping.rs"]
mod sweeping;

const MODE: &str = "experimental_arbitration = 'ballots'";
const ROOT: &str = ".s3db-ballots/";
/// Where files are until they are copied to their key.
const UPLOADS: &str = ".s3db-ballots-data/";
/// What is stored of a mark.
const MARKED: &[u8] = b"{\"protocol\":\"ballots\",\"version\":1}\n";

/// A store as MEGA S4 is, which answers every condition too late.
async fn start() -> Served {
    start_as(Endpoint::TakesOverlapping("if-none-match")).await
}

async fn start_as(endpoint: Endpoint) -> Served {
    let (fake, _) = Fake::start(endpoint).await;
    fake.gives_md5.store(true, Ordering::Relaxed);
    fake.page.store(1000, Ordering::Relaxed);
    fake
}

/// Another process.
fn connect(fake: &Fake) -> Arc<dyn Backend> {
    build_backend(&fake.config(MODE)).unwrap()
}

/// Another process, which has already found out whether it can write here, so that only what it is asked for is sent.
async fn ready(fake: &Fake) -> Arc<dyn Backend> {
    let backend = connect(fake);
    assert_eq!(backend.delete("nothing").await.unwrap().confirmed, 1);
    fake.seen.lock().unwrap().clear();
    backend
}

fn md5_of(body: &[u8]) -> String {
    let digest = md5::Md5::digest(body);
    let digits: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("\"{digits}\"")
}

/// The names of all the objects of ballots.
fn ballots(fake: &Fake) -> Vec<String> {
    let keys = fake.keys().into_iter();
    keys.filter(|key| key.starts_with(ROOT)).collect()
}

/// The names of all the files that were uploaded and not deleted since.
fn uploads(fake: &Fake) -> Vec<String> {
    let keys = fake.keys().into_iter();
    keys.filter(|key| key.starts_with(UPLOADS)).collect()
}

/// The ballot with this counter, as names have it.
fn ballot(counter: u64, random: u128) -> String {
    format!("{:016x}-{random:032x}", u64::MAX - counter)
}

/// What the name of the value `body` ends with, if the key had nothing before.
fn value_of(origin: u128, body: &[u8]) -> String {
    format!(".a{:09x}-{origin:032x}--", body.len())
}

/// The same of a deletion.
fn deletion_of(origin: u128) -> String {
    format!(".d{origin:032x}--")
}

/// How many of the writes before it a name tells of.
const REMEMBERED: usize = 3;

/// The same of what replaced another write or, if it did already, of what had that one before it.
fn over(end: &str, replaced: u128) -> String {
    let start = end
        .strip_suffix("--")
        .map_or(end.to_string(), |start| format!("{start}-"));
    start + &replacement(replaced)
}

/// What names have for a write that was replaced: its last nine bytes.
fn replacement(origin: u128) -> String {
    base64::Engine::encode(&base64::prelude::BASE64_URL_SAFE_NO_PAD, &origin.to_be_bytes()[7..])
}

/// Of an object of `key`, which has nothing that is escaped.
fn name(key: &str, ballot: &str, part: &str) -> String {
    format!("{ROOT}{key}!{ballot}{part}")
}

/// All that is stored now is from so long ago, and listings say so.
fn age(fake: &Fake, by: Duration) {
    fake.says_stored_at.store(true, Ordering::Relaxed);
    fake.stored_at.lock().unwrap().values_mut().for_each(|at| *at -= by);
}

async fn read(backend: &dyn Backend, key: &str) -> Option<Vec<u8>> {
    let (body, etag) = backend.get(key).await.unwrap();
    assert_eq!(etag.is_none(), body.is_empty(), "{key}: {etag:?}");
    etag.map(|etag| {
        assert_eq!(etag, md5_of(&body));
        body
    })
}

async fn create(backend: &dyn Backend, key: &str, body: &[u8]) {
    assert_eq!(backend.put_cas(key, body.to_vec(), None).await.unwrap(), Cas::Ok);
}

/// Of each kind of request since the last time.
fn requests(fake: &Fake) -> Requests {
    let seen = std::mem::take(&mut *fake.seen.lock().unwrap());
    let count = |is_it: &dyn Fn(&str) -> bool| seen.iter().filter(|request| is_it(request)).count();
    let counted = Requests {
        listings: count(&|request| request == "GET "),
        gets: count(&|request| request.starts_with("GET .")),
        puts: count(&|request| request.starts_with("PUT ")),
        batch_deletes: count(&|request| request.starts_with("POST ")),
    };
    let Requests {
        listings,
        gets,
        puts,
        batch_deletes,
    } = counted;
    assert_eq!(listings + gets + puts + batch_deletes, seen.len(), "{seen:?}");
    counted
}

#[derive(Debug, PartialEq)]
struct Requests {
    listings: usize,
    gets: usize,
    puts: usize,
    batch_deletes: usize,
}

fn sent(listings: usize, gets: usize, puts: usize, batch_deletes: usize) -> Requests {
    Requests {
        listings,
        gets,
        puts,
        batch_deletes,
    }
}

#[tokio::test]
async fn a_key_is_written_read_and_deleted_and_each_takes_what_it_says() {
    let fake = start().await;
    let s3 = ready(&fake).await;

    assert_eq!(read(&*s3, "k").await, None);
    assert_eq!(requests(&fake), sent(1, 0, 0, 0), "an absent key");
    create(&*s3, "k", b"one").await;
    assert_eq!(requests(&fake), sent(3, 0, 2, 0), "a creation");
    assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"one"[..]));
    assert_eq!(requests(&fake), sent(1, 1, 0, 0), "a read");

    let replaced = s3.put_cas("k", b"two".to_vec(), Some(&md5_of(b"one"))).await.unwrap();
    assert_eq!(replaced, Cas::Ok);
    assert_eq!(requests(&fake), sent(3, 0, 2, 1), "a replacement");
    assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"two"[..]));
    requests(&fake);

    for expected in [None, Some(md5_of(b"one"))] {
        let put = s3.put_cas("k", b"three".to_vec(), expected.as_deref()).await.unwrap();
        assert_eq!(put, Cas::Conflict);
        assert_eq!(requests(&fake), sent(1, 0, 0, 0), "a conflict");
    }
    assert_eq!(s3.delete_cas("k", &md5_of(b"one")).await.unwrap(), Cas::Conflict);
    assert_eq!(requests(&fake), sent(1, 0, 0, 0), "a conflict");

    assert_eq!(s3.delete_cas("k", &md5_of(b"two")).await.unwrap(), Cas::Ok);
    assert_eq!(requests(&fake), sent(3, 0, 2, 2), "a deletion");
    assert_eq!(ballots(&fake), Vec::<String>::new());
    assert_eq!(read(&*s3, "k").await, None);
    assert_eq!(s3.delete_cas("k", &md5_of(b"two")).await.unwrap(), Cas::Conflict);

    create(&*s3, "k", b"two").await;
    requests(&fake);
    let outcome = s3.delete("k").await.unwrap();
    assert_eq!((outcome.attempted, outcome.confirmed), (1, 1));
    assert_eq!(requests(&fake), sent(3, 0, 2, 2), "a deletion");
    assert_eq!(s3.delete("k").await.unwrap().confirmed, 1);
    assert_eq!(requests(&fake), sent(1, 0, 0, 0), "a deletion of nothing");
    assert_eq!(fake.keys(), [MARK]);
}

/// No condition is sent: the server would take it, and answer it wrong.
#[tokio::test]
async fn two_objects_are_left_of_a_key_and_their_names_are_as_designed() {
    let fake = start().await;
    let s3 = connect(&fake);
    create(&*s3, "a/b c", b"one").await;
    let first = ballots(&fake).remove(0);
    let (_, first) = first.split_once(".a000000003-").unwrap();
    let first = u128::from_str_radix(first.strip_suffix("--").unwrap(), 16).unwrap();
    let etag = md5_of(b"one");
    assert_eq!(
        s3.put_cas("a/b c", b"two".to_vec(), Some(&etag)).await.unwrap(),
        Cas::Ok
    );

    let names = ballots(&fake);
    let [value, claim] = &names[..] else {
        panic!("{names:?}")
    };
    // The counter is the second one, inverted.
    let start = format!("{ROOT}a/b\"Pc!fffffffffffffffd-");
    let (random, source) = value.strip_prefix(&start).unwrap().split_once(".a000000003-").unwrap();
    let (origin, replaced) = source.split_once('-').unwrap();
    assert_eq!(random, origin, "nobody else finished it");
    assert_eq!(replaced, replacement(first));
    let named = claim.strip_prefix(&format!("{start}{random}.p")).unwrap();
    assert!(named.starts_with("fffffffffffffffe-"), "{named}");
    let objects = fake.snapshot();
    assert_eq!(objects[value].0, b"two");
    assert_eq!(objects[claim].0, b"");
    assert_eq!(objects[MARK].0, MARKED);
    assert_eq!(objects.len(), 3, "nothing is left of the probe: {:?}", fake.keys());
}

#[tokio::test]
async fn an_empty_value_is_not_an_absent_key() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    create(&*s3, "k", b"").await;
    assert_eq!(s3.get("k").await.unwrap(), (Vec::new(), Some(md5_of(b""))));
    assert_eq!(s3.get_range("k", 0, 0).await.unwrap(), b"");
    assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Conflict);
}

#[tokio::test]
async fn a_range_is_read_or_fails_as_it_does_without_ballots() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    create(&*s3, "k", b"short").await;
    requests(&fake);
    assert_eq!(s3.get_range("k", 1, 4).await.unwrap(), b"hort");
    assert_eq!(requests(&fake), sent(1, 1, 0, 0));
    assert_eq!(s3.get_range("k", 5, 0).await.unwrap(), b"");
    for (key, offset, len, kind) in [
        ("missing", 0, 4, ErrorKind::NotFound),
        ("missing", 0, 0, ErrorKind::NotFound),
        ("k", 0, 6, ErrorKind::InvalidInput),
        ("k", 6, 0, ErrorKind::InvalidInput),
        ("k", u64::MAX, 1, ErrorKind::InvalidInput),
    ] {
        let error = s3.get_range(key, offset, len).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), kind, "{key} {offset} {len}: {error:#}");
    }
}

/// What the names have in place of some characters may not be taken for another key's, and one key that another begins
/// with isn't it either.
#[tokio::test]
async fn keys_of_any_characters_are_kept_apart() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    let mut keys: Vec<String> = "\t\n\r !\"".chars().map(|c| format!("k{c}")).collect();
    let others = [
        "k",
        "k!",
        "k/",
        "k/k",
        "k\"Q",
        "k\"",
        "k\"\"",
        "k%21",
        "k+ &<>",
        "ñ€\u{1f600}",
        "k#",
        "k\u{7f}",
        "K",
    ];
    keys.extend(others.map(str::to_string));
    keys.sort();
    keys.dedup();
    for key in &keys {
        create(&*s3, key, key.as_bytes()).await;
    }
    for key in &keys {
        assert_eq!(read(&*s3, key).await.as_deref(), Some(key.as_bytes()), "{key:?}");
    }
    let (gone, kept): (Vec<_>, Vec<_>) = keys.iter().enumerate().partition(|(at, _)| at % 2 == 0);
    for (_, key) in gone {
        assert_eq!(
            s3.delete_cas(key, &md5_of(key.as_bytes())).await.unwrap(),
            Cas::Ok,
            "{key:?}"
        );
        assert_eq!(read(&*s3, key).await, None, "{key:?}");
    }
    for (_, key) in kept {
        assert_eq!(read(&*s3, key).await.as_deref(), Some(key.as_bytes()), "{key:?}");
    }
}

/// A claim that fits and a value that doesn't would be found out too late.
#[tokio::test]
async fn a_key_whose_names_would_be_too_long_is_refused_before_anything_is_sent() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    // Each `!` takes two bytes.
    let longest = format!("{}!", "k".repeat(1024 - ROOT.len() - 1 - 130 - 2));
    create(&*s3, &longest, b"0").await;
    // Each name is longer than the one before, until it tells of as many as it can.
    for before in 0..=REMEMBERED {
        let (old, new) = (format!("{before}"), format!("{}", before + 1));
        let replaced = s3
            .put_cas(&longest, new.into_bytes(), Some(&md5_of(old.as_bytes())))
            .await;
        assert_eq!(replaced.unwrap(), Cas::Ok);
    }
    assert!(ballots(&fake).iter().any(|name| name.len() == 1024));
    requests(&fake);

    let key = format!("k{longest}");
    let mut errors = Vec::new();
    errors.push(s3.get(&key).await.unwrap_err());
    errors.push(s3.get_range(&key, 0, 1).await.unwrap_err());
    errors.push(s3.put_cas(&key, b"v".to_vec(), None).await.unwrap_err());
    errors.push(s3.delete_cas(&key, "\"v\"").await.unwrap_err());
    errors.push(s3.delete(&key).await.unwrap_err());
    errors.push(s3.delete_many(std::slice::from_ref(&key)).await.unwrap_err());
    for error in errors {
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    }
    assert_eq!(requests(&fake), sent(0, 0, 0, 0));
}

#[tokio::test]
async fn an_etag_that_names_several_versions_or_none_is_turned_down() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    create(&*s3, "k", b"v").await;
    let current = md5_of(b"v");
    for etag in ["*", "\"*\"", "", &format!("{current}, \"other\"")] {
        assert!(s3.put_cas("k", b"w".to_vec(), Some(etag)).await.is_err(), "{etag}");
        assert!(s3.delete_cas("k", etag).await.is_err(), "{etag}");
    }
    assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"v"[..]));
}

#[tokio::test]
async fn a_value_over_the_limit_of_reads_is_an_error_that_sends_no_read() {
    let fake = start().await;
    const LIMIT: usize = 32 << 20;
    let config = fake.config(&format!("{MODE}\nmax_get_bytes = {LIMIT}"));
    let s3 = build_backend(&config).unwrap();
    create(&*s3, "k", &vec![7; LIMIT + 1]).await;
    fake.seen.lock().unwrap().clear();
    let error = s3.get("k").await.unwrap_err();
    assert!(format!("{error:#}").contains(&LIMIT.to_string()), "{error:#}");
    assert_eq!(requests(&fake), sent(1, 0, 0, 0));
    assert_eq!(s3.get_range("k", LIMIT as u64, 1).await.unwrap(), [7]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_value_deleted_and_created_again_is_another_one() {
    let fake = start().await;
    let (one, other) = (ready(&fake).await, ready(&fake).await);
    for round in 0..3u8 {
        create(&*one, "k", &[round, 1]).await;
        let stale = md5_of(&[round, 1]);
        assert_eq!(other.delete("k").await.unwrap().confirmed, 1);
        assert_eq!(
            one.put_cas("k", b"late".to_vec(), Some(&stale)).await.unwrap(),
            Cas::Conflict
        );
        create(&*other, "k", &[round, 2]).await;
        assert_eq!(one.delete_cas("k", &stale).await.unwrap(), Cas::Conflict);
        assert_eq!(read(&*one, "k").await, Some(vec![round, 2]));
        assert_eq!(ballots(&fake).len(), 2);
        assert_eq!(one.delete_cas("k", &md5_of(&[round, 2])).await.unwrap(), Cas::Ok);
        assert_eq!(ballots(&fake).len(), 0);
    }
}
