//! `experimental_arbitration = "ballots"` against a real server, as `real_s3.rs` does for the rest of the driver: ignored,
//! and with the same `S3DB_REAL_S3_*` variables.
//!
//! It needs a bucket with nothing in it, which is what the mode asks for too. With anything there it fails before it
//! writes, and it removes all that is in the bucket when it ends.

mod real_s3_server;

use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::primitives::ByteStream;
use futures::StreamExt;
use futures::future::join_all;
use real_s3_server::params;
use s3db::arbitration::sweep;
use s3db::clock_skew::{RepairOptions, check};
use s3db::db::{Batch, Database, NewDatabase, Options};
use s3db::key_rotation::{forget_key, get_or_create_keyring, rotate};
use s3db::{Arbitration, Backend, Cas, Cipher, Collection, ErrorKind, RetryBackend, S3Backend, SpooledBackend};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::io::Write;
#[cfg(feature = "streaming")]
use std::os::unix::fs::FileExt;
#[cfg(feature = "streaming")]
use std::pin::Pin;
use std::sync::Arc;
#[cfg(feature = "streaming")]
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

/// One test at a time: each has the whole bucket.
static SERVER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Another process, with the retries that there are in any stack.
fn connect() -> RetryBackend {
    let mut params = params();
    params.experimental_arbitration = Some(Arbitration::Ballots);
    let driver = Arc::new(S3Backend::new(&params).unwrap());
    RetryBackend::new(driver, 3, Duration::from_millis(200))
}

/// The bucket as it is, with the objects that keys are made of.
async fn everything() -> Vec<String> {
    let listed = S3Backend::new(&params()).unwrap().list_prefix("").await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

/// With nothing of this crate's.
fn client() -> (aws_sdk_s3::Client, String) {
    let params = params();
    let credentials = Credentials::new(params.access_key_id, &*params.secret_access_key, None, None, "test");
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new(params.region.unwrap_or("us-east-1".to_string())))
        .credentials_provider(credentials)
        .force_path_style(params.path_style);
    let config = match params.endpoint_url {
        Some(url) => config.endpoint_url(url).build(),
        None => config.build(),
    };
    (aws_sdk_s3::Client::from_conf(config), params.bucket)
}

/// This crate doesn't delete anything of such a bucket without the mode, as long as the mark is there.
async fn remove_everything() {
    let (client, bucket) = client();
    let deletes = everything().await.into_iter().map(|key| {
        let delete = client.delete_object().bucket(&bucket).key(key);
        async move { delete.send().await.map(|_| ()) }
    });
    let deletes: Vec<_> = futures::stream::iter(deletes.collect::<Vec<_>>())
        .buffer_unordered(16)
        .collect()
        .await;
    for deleted in deletes {
        deleted.unwrap();
    }
}

async fn on_an_empty_bucket<F: Future<Output = ()> + Send + 'static>(test: F) {
    let _alone = SERVER.lock().await;
    let found = everything().await.len();
    assert_eq!(found, 0, "the bucket isn't empty, so nothing was tried, nor removed");
    let outcome = tokio::spawn(test).await;
    remove_everything().await;
    assert_eq!(everything().await, Vec::<String>::new());
    if let Err(failed) = outcome {
        std::panic::resume_unwind(failed.into_panic());
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_key_is_created_read_replaced_and_deleted() {
    on_an_empty_bucket(async {
        let s3 = connect();
        let mut took = Vec::new();
        let began = Instant::now();
        assert_eq!(s3.get("first").await.unwrap(), (Vec::new(), None));
        assert_eq!(s3.put_cas("first", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
        took.push(("first write", began.elapsed()));
        for key in ["a/b", "a b!\"#%+&<>ñ", &"k".repeat(800)] {
            let began = Instant::now();
            assert_eq!(s3.put_cas(key, b"one".to_vec(), None).await.unwrap(), Cas::Ok);
            took.push(("create", began.elapsed()));
            assert_eq!(s3.put_cas(key, b"other".to_vec(), None).await.unwrap(), Cas::Conflict);

            let began = Instant::now();
            let (body, etag) = s3.get(key).await.unwrap();
            took.push(("read", began.elapsed()));
            assert_eq!(body, b"one");
            let stale = etag.unwrap();
            let began = Instant::now();
            assert_eq!(s3.put_cas(key, b"two!".to_vec(), Some(&stale)).await.unwrap(), Cas::Ok);
            took.push(("replace", began.elapsed()));
            assert_eq!(s3.delete_cas(key, &stale).await.unwrap(), Cas::Conflict);
            assert_eq!(s3.get_range(key, 1, 3).await.unwrap(), b"wo!");
            let error = s3.get_range(key, 1, 4).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");

            let current = connect().get(key).await.unwrap().1.unwrap();
            let began = Instant::now();
            assert_eq!(s3.delete_cas(key, &current).await.unwrap(), Cas::Ok);
            took.push(("delete", began.elapsed()));
            assert_eq!(connect().get(key).await.unwrap(), (Vec::new(), None));
        }
        let large = vec![7; 6 * 1024 * 1024];
        assert_eq!(s3.put_cas("large", large.clone(), None).await.unwrap(), Cas::Ok);
        assert!(connect().get("large").await.unwrap().0 == large);
        assert_eq!(s3.delete("large").await.unwrap().confirmed, 1);
        assert_eq!(s3.delete("first").await.unwrap().confirmed, 1);
        assert_eq!(everything().await, [".conf/s3-arbitration.json"]);

        for (what, took) in took {
            println!("{what}: {} ms", took.as_millis());
        }
    })
    .await;
}

/// What a server that takes every conditional write of the same moment loses: see
/// `simultaneous_writes_have_one_winner_or_are_all_refused` in `real_s3.rs`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn nothing_that_several_write_at_once_is_lost() {
    const WRITERS: u8 = 4;
    const ADDED: u8 = 5;
    on_an_empty_bucket(async {
        let writers = (0..WRITERS).map(|writer| {
            tokio::spawn(async move {
                let s3 = connect();
                let mut said = BTreeMap::new();
                for n in 0..ADDED {
                    loop {
                        let (mut body, etag) = s3.get("k").await.unwrap();
                        body.push(writer * ADDED + n);
                        let kind = match s3.put_cas("k", body, etag.as_deref()).await {
                            Ok(Cas::Ok) => "written",
                            Ok(Cas::Conflict) => "conflict",
                            Err(error) if format!("{error:#}").contains("couldn't tell whether") => "in doubt",
                            Err(error) => {
                                println!("not written: {error:#}");
                                "not written"
                            }
                        };
                        *said.entry(kind).or_insert(0usize) += 1;
                        if matches!(kind, "written" | "in doubt") {
                            break;
                        }
                    }
                }
                said
            })
        });
        let began = Instant::now();
        let said: Vec<_> = join_all(writers).await.into_iter().map(Result::unwrap).collect();
        println!("{} ms: {said:?}", began.elapsed().as_millis());
        let found = connect().get("k").await.unwrap().0;
        let mut once = found.clone();
        once.sort_unstable();
        once.dedup();
        assert_eq!(once.len(), found.len(), "added twice: {found:?}");
        let written: usize = said.iter().filter_map(|said| said.get("written")).sum();
        let in_doubt: usize = said.iter().filter_map(|said| said.get("in doubt")).sum();
        assert!(found.len() >= written && found.len() <= written + in_doubt, "{found:?}");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn of_several_that_create_or_delete_one_key_at_most_one_does() {
    on_an_empty_bucket(async {
        let clients: Vec<_> = (0..4).map(|_| Arc::new(connect())).collect();
        // So that they begin at the same time, and not with the probe.
        join_all(clients.iter().map(|s3| s3.delete("nothing"))).await;
        for round in 0..6 {
            let creations = clients
                .iter()
                .zip(0u8..)
                .map(|(s3, body)| s3.put_cas("k", vec![body], None));
            let said = join_all(creations).await;
            let winners: Vec<_> = (0u8..)
                .zip(&said)
                .filter(|(_, said)| matches!(said, Ok(Cas::Ok)))
                .collect();
            assert!(winners.len() <= 1, "round {round}: {said:?}");
            let (body, etag) = connect().get("k").await.unwrap();
            if let [(winner, _)] = winners[..] {
                assert_eq!(body, [winner], "round {round}: {said:?}");
            }
            let Some(etag) = etag else {
                assert!(said.iter().all(Result::is_err), "round {round}: {said:?}");
                continue;
            };
            let said = join_all(clients.iter().map(|s3| s3.delete_cas("k", &etag))).await;
            let done = said.iter().filter(|said| matches!(said, Ok(Cas::Ok))).count();
            assert!(done <= 1, "round {round}: {said:?}");
            assert_eq!(clients[0].delete("k").await.unwrap().confirmed, 1);
            assert_eq!(connect().get("k").await.unwrap(), (Vec::new(), None));
        }
    })
    .await;
}

/// With more keys than a page has room for, so that one is cut by it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn keys_are_listed_in_order_by_pages_and_deleted_together() {
    const MANY: usize = 520;
    on_an_empty_bucket(async {
        let s3 = connect();
        let listed = |entries: &[(String, u64)]| entries.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>();
        assert_eq!(s3.list_prefix("").await.unwrap(), []);
        let mut odd: Vec<String> = "!\" #%+&<>/~ñ€".chars().map(|end| format!("k{end}")).collect();
        odd.extend(["k", "k!x", "k\"Q", "k/k", "K", "l"].map(str::to_string));
        odd.sort();
        for key in &odd {
            assert_eq!(s3.put_cas(key, key.clone().into_bytes(), None).await.unwrap(), Cas::Ok);
        }
        let expected: Vec<_> = odd.iter().map(|key| (key.clone(), key.len() as u64)).collect();
        assert_eq!(connect().list_prefix("").await.unwrap(), expected);
        for prefix in ["k", "k!", "k\"", "k ", "kñ", "K", "none"] {
            let expected = expected.iter().filter(|(key, _)| key.starts_with(prefix)).cloned();
            assert_eq!(
                s3.list_prefix(prefix).await.unwrap(),
                expected.collect::<Vec<_>>(),
                "{prefix}"
            );
        }
        for limit in [1, 2, 5] {
            let (mut found, mut after) = (Vec::new(), None::<String>);
            loop {
                let page = s3.list_page("", after.as_deref(), limit).await.unwrap();
                assert!(page.entries.len() <= limit);
                found.extend(page.entries);
                after = page.next_after;
                if after.is_none() {
                    break;
                }
            }
            assert_eq!(found, expected, "{limit}");
        }
        assert_eq!(s3.delete("k!").await.unwrap().confirmed, 1);
        odd.retain(|key| key != "k!");
        assert_eq!(listed(&connect().list_prefix("").await.unwrap()), odd);

        let many: Vec<String> = (0..MANY).map(|n| format!("many/{n:04}")).collect();
        let began = Instant::now();
        // Gathered first: borrowed lazily, they leave this one not `Send`.
        let writes: Vec<_> = many.iter().map(|key| s3.put_cas(key, b"v".to_vec(), None)).collect();
        let written: Vec<_> = futures::stream::iter(writes).buffer_unordered(32).collect().await;
        assert!(written.iter().all(|cas| matches!(cas, Ok(Cas::Ok))), "{written:?}");
        println!("create {MANY}, 32 at once: {} ms", began.elapsed().as_millis());
        let began = Instant::now();
        assert_eq!(listed(&s3.list_prefix("many/").await.unwrap()), many);
        println!("list {MANY}: {} ms", began.elapsed().as_millis());
        let began = Instant::now();
        let outcome = s3.delete_many(&many).await.unwrap();
        println!("delete {MANY}: {} ms", began.elapsed().as_millis());
        assert_eq!((outcome.attempted, outcome.confirmed), (MANY, MANY));
        assert_eq!(listed(&connect().list_prefix("").await.unwrap()), odd);
        let report = s3db::delete_prefix(&connect(), "k").await.unwrap();
        assert_eq!(report.remaining, 0, "{report:?}");
        assert_eq!(listed(&connect().list_prefix("").await.unwrap()), ["K", "l"]);
        // The mark, and two objects for each key.
        assert_eq!(everything().await.len(), 1 + 2 * 2);
    })
    .await;
}

/// Each listing is of a moment in which the keys have one value or another.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn keys_that_are_being_replaced_are_in_every_listing() {
    const KEYS: [&str; 4] = ["a", "a!", "b", "c"];
    const TRIES: u32 = 10;
    on_an_empty_bucket(async {
        let s3 = connect();
        for key in KEYS {
            assert_eq!(s3.put_cas(key, b"0".to_vec(), None).await.unwrap(), Cas::Ok);
        }
        let began = Instant::now();
        let writers = KEYS.map(|key| {
            tokio::spawn(async move {
                let s3 = connect();
                let mut written = 0u32;
                for n in 0..TRIES {
                    let etag = s3.get(key).await.unwrap().1;
                    // A listing may finish it, or take its turn.
                    if let Ok(Cas::Ok) = s3.put_cas(key, n.to_string().into_bytes(), etag.as_deref()).await {
                        written += 1;
                    }
                }
                written
            })
        });
        let mut listings = 0;
        while !writers.iter().all(|writer| writer.is_finished()) {
            let listed = s3.list_prefix("").await.unwrap();
            let listed: Vec<_> = listed.iter().map(|(key, _)| key.as_str()).collect();
            assert_eq!(listed, KEYS, "{listings}");
            listings += 1;
        }
        let took = began.elapsed().as_millis();
        let written = join_all(writers).await;
        println!("{listings} listings in {took} ms, written meanwhile of {TRIES} tries: {written:?}");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_keyring_and_a_database_are_created_and_opened() {
    const WAIT: Duration = Duration::from_secs(120);
    on_an_empty_bucket(async {
        let secrets = HashMap::new();
        let ring = get_or_create_keyring(&connect(), "passphrase", &secrets).await.unwrap();
        let cipher = Arc::new(ring.cipher().unwrap());
        let new = NewDatabase::new(100);
        let opened = Database::open_or_create(Arc::new(connect()), cipher, "app/main", new, Options::default());
        let db = opened.await.unwrap();
        db.create_table("t", WAIT).await.unwrap();
        for n in 0..3u8 {
            let began = Instant::now();
            let mut batch = Batch::new();
            batch.put("t", [n], [n; 100]);
            db.commit(batch, WAIT).await.unwrap();
            println!("commit: {} ms", began.elapsed().as_millis());
        }
        assert!(db.flush(WAIT).await.unwrap());
        db.checkpoint().await.unwrap();

        let ring = get_or_create_keyring(&connect(), "passphrase", &secrets).await.unwrap();
        let cipher = Arc::new(ring.cipher().unwrap());
        let other = Database::open(Arc::new(connect()), cipher, "app/main", Options::default());
        let snapshot = other.await.unwrap().snapshot();
        for n in 0..3u8 {
            assert!(snapshot.get("t", [n]).await.unwrap().is_some(), "{n}");
        }
    })
    .await;
}

/// Of an object of `key`, which has nothing that is escaped.
fn name(key: &str, counter: u64, random: u128, part: &str) -> String {
    format!(".s3db-ballots/{key}!{:016x}-{random:032x}{part}", u64::MAX - counter)
}

async fn store(names: impl IntoIterator<Item = String>, body: &'static [u8]) {
    let (client, bucket) = client();
    let puts = names.into_iter().map(|name| {
        let put = client.put_object().bucket(&bucket).key(name);
        async move { put.body(ByteStream::from_static(body)).send().await.map(|_| ()) }
    });
    let puts = futures::stream::iter(puts.collect::<Vec<_>>()).buffer_unordered(32);
    for stored in puts.collect::<Vec<_>>().await {
        stored.unwrap();
    }
}

/// Nothing here can be a day old, so what goes by age has to stay.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_sweep_removes_what_nobody_needs_and_nothing_of_who_is_writing() {
    on_an_empty_bucket(async {
        let s3 = connect();
        for key in ["replaced", "claimed", "whole"] {
            assert_eq!(s3.put_cas(key, b"old".to_vec(), None).await.unwrap(), Cas::Ok);
        }
        let claimed = [name("claimed", 50, 1, ".p-"), format!(".s3db-ballots-data/{:032x}", 1)];
        store(claimed.clone(), b"").await;
        // As if who replaced it had died before it removed what there was.
        store([name("replaced", 60, 2, ".p-")], b"").await;
        store([name("replaced", 60, 2, &format!(".a{:09x}-{:032x}--", 3, 2))], b"new").await;
        let stray = name("gone", 7, 3, &format!(".a{:09x}-{:032x}--", 4, 3));
        store([stray.clone()], b"late").await;

        let report = sweep(&s3).await.unwrap();
        println!("{report:?}");
        assert!(report.is_complete(), "{report:?}");
        // The claim and the value of `replaced`, and the value without a claim.
        assert_eq!((report.removed, report.settled), (3, 0), "{report:?}");
        assert_eq!((report.uploads_removed, report.too_recent), (0, 2), "{report:?}");
        let left = everything().await;
        assert!(
            claimed.iter().all(|name| left.contains(name)) && !left.contains(&stray),
            "{left:?}"
        );
        for (key, body) in [
            ("replaced", &b"new"[..]),
            ("claimed", b"old"),
            ("whole", b"old"),
            ("gone", b""),
        ] {
            assert_eq!(connect().get(key).await.unwrap().0, body, "{key}");
        }

        // With others at it all the time.
        let writers: Vec<_> = (0..3u8)
            .map(|writer| {
                tokio::spawn(async move {
                    let (s3, key) = (connect(), format!("w{writer}"));
                    for n in 0..8u8 {
                        let etag = s3.get(&key).await.unwrap().1;
                        assert_eq!(s3.put_cas(&key, vec![n], etag.as_deref()).await.unwrap(), Cas::Ok);
                        assert_eq!(s3.get(&key).await.unwrap().0, [n]);
                    }
                })
            })
            .collect();
        let mut sweeps = 0;
        while !writers.iter().all(|writer| writer.is_finished()) {
            assert!(sweep(&s3).await.unwrap().is_complete());
            sweeps += 1;
        }
        for written in join_all(writers).await {
            written.unwrap();
        }
        println!("{sweeps} sweeps meanwhile");
    })
    .await;
}

/// More claims than a page has room for, above the value.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_value_under_more_claims_than_a_page_has_is_read_replaced_and_deleted() {
    const CLAIMS: u64 = 1050;
    on_an_empty_bucket(async {
        let s3 = connect();
        for key in ["read", "replaced", "deleted"] {
            assert_eq!(s3.put_cas(key, b"old".to_vec(), None).await.unwrap(), Cas::Ok);
            store((0..CLAIMS).map(|n| name(key, 10 + n, 1, ".p-")), b"").await;
        }
        let began = Instant::now();
        let (body, etag) = connect().get("read").await.unwrap();
        println!("read: {} ms", began.elapsed().as_millis());
        assert_eq!(body, b"old");
        let began = Instant::now();
        let put = connect().put_cas("replaced", b"new".to_vec(), etag.as_deref()).await;
        println!("replace: {} ms", began.elapsed().as_millis());
        assert_eq!(put.unwrap(), Cas::Ok);
        let began = Instant::now();
        let deleted = connect().delete_cas("deleted", &etag.unwrap()).await;
        println!("delete: {} ms", began.elapsed().as_millis());
        assert_eq!(deleted.unwrap(), Cas::Ok);

        let listed = connect().list_prefix("").await.unwrap();
        assert_eq!(listed, [("read".to_string(), 3), ("replaced".to_string(), 3)]);
        assert_eq!(connect().get("replaced").await.unwrap().0, b"new");
        let report = sweep(&s3).await.unwrap();
        assert!(report.is_complete(), "{report:?}");
        let left = everything().await;
        let of = |key: &str| left.iter().filter(|name| name.contains(&format!("/{key}!"))).count();
        assert_eq!((of("read"), of("replaced")), (2, 2), "{report:?}: {left:#?}");
        // A server as slow to delete as MEGA S4 doesn't get to all of them in the time that a delete gives it. The rest
        // is under a deletion that only who wrote it may remove, and it may be at it.
        let is_left = u64::from(of("deleted") > 0);
        println!("{} left of the deleted one", of("deleted"));
        assert_eq!(report.too_recent, is_left, "{report:?}: {left:#?}");
        assert_eq!(connect().get("deleted").await.unwrap(), (Vec::new(), None));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn queued_writes_are_delivered_once_and_over_nothing_else() {
    on_an_empty_bucket(async {
        let dir = tempfile::tempdir().unwrap();
        let mut params = params();
        params.experimental_arbitration = Some(Arbitration::Ballots);
        let spool = SpooledBackend::new(Arc::new(S3Backend::new(&params).unwrap()), dir.path());
        spool.enqueue("created", b"one".to_vec(), None).await.unwrap();
        spool.enqueue("taken", b"queued".to_vec(), None).await.unwrap();
        let other = connect();
        assert_eq!(other.put_cas("taken", b"other".to_vec(), None).await.unwrap(), Cas::Ok);
        let report = spool.recover_pending().await.unwrap();
        assert_eq!(
            (report.resolved, report.set_aside, report.still_pending),
            (1, 1, 0),
            "{report:?}"
        );

        let (body, etag) = other.get("created").await.unwrap();
        assert_eq!(body, b"one");
        spool
            .enqueue("created", b"two".to_vec(), etag.as_deref())
            .await
            .unwrap();
        let report = spool.recover_pending().await.unwrap();
        assert_eq!((report.resolved, report.still_pending), (1, 0), "{report:?}");
        assert_eq!(other.get("created").await.unwrap().0, b"two");
        assert_eq!(other.get("taken").await.unwrap().0, b"other");
        assert_eq!(everything().await.len(), 1 + 2 * 2);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_data_key_is_forgotten_and_a_claim_from_before_stores_nothing_after() {
    on_an_empty_bucket(async {
        let (s3, secrets) = (connect(), HashMap::new());
        let mut ring = get_or_create_keyring(&s3, "one", &secrets).await.unwrap();
        let old = ring.active_key_id().to_string();
        rotate(&s3, &mut ring, "two").await.unwrap();
        // Of somebody who died before it sent the value.
        store([name("late", 5, 1, ".p-")], b"").await;
        let began = Instant::now();
        forget_key(&s3, &ring, &old).await.unwrap();
        println!("forget_key: {} ms", began.elapsed().as_millis());
        store(
            [name("late", 5, 1, &format!(".a{:09x}-{:032x}--", 23, 1))],
            b"sealed with the old one",
        )
        .await;
        assert_eq!(connect().get("late").await.unwrap(), (Vec::new(), None));
        get_or_create_keyring(&connect(), "two", &secrets).await.unwrap();
    })
    .await;
}

/// What it says of when things were stored is what this machine wrote in them, if its clock is right.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn listings_say_when_each_record_was_stored() {
    const WIDGETS: Collection = Collection::new("widgets");
    on_an_empty_bucket(async {
        let (s3, cipher) = (connect(), Cipher::from_key(&[7; 32], Default::default()));
        for name in ["a", "b"] {
            let put = WIDGETS.put(&s3, &cipher, name, &1u32, None).await;
            assert_eq!(put.unwrap(), Cas::Ok);
        }
        WIDGETS.delete(&s3, &cipher, "b").await.unwrap();
        // Its future isn't `Send`.
        let found = tokio::task::block_in_place(|| {
            let options = RepairOptions::default();
            tokio::runtime::Handle::current().block_on(check(&connect(), &cipher, &options))
        });
        let found = found.unwrap();
        println!("{found:?}");
        assert!(found.records >= 3, "{found:?}");
        assert!(
            found.skewed.is_empty() && found.left.is_empty() && found.unproven.is_empty(),
            "{found:?}"
        );
    })
    .await;
}

/// What an upload rests on: a `CopyObject` of any size stores all of it or nothing, also if nobody waits for it or its
/// source is deleted meanwhile, and nobody sees a part of it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_large_copy_is_seen_whole_or_not_at_all() {
    const PART: usize = 64 << 20;
    // With 80, the 5 GiB that one upload and one copy take at most.
    const PARTS: usize = 16;
    on_an_empty_bucket(async {
        let (client, bucket) = client();
        let bucket = &bucket;
        let mut file = tempfile::NamedTempFile::new().unwrap();
        for part in 0..PARTS {
            file.write_all(&pattern(PART, part)).unwrap();
        }
        let size = (PART * PARTS) as i64;
        let listed = async |key: &str| {
            let list = client.list_objects_v2().bucket(bucket).prefix(key);
            let object = list.send().await.unwrap().contents.unwrap_or_default().pop();
            object.map(|object| (object.size.unwrap(), object.e_tag.unwrap()))
        };
        let copy = |from: &str, to: &str| {
            let copy = client.copy_object().bucket(bucket).key(to);
            copy.copy_source(format!("{bucket}/{from}")).send()
        };
        let body = ByteStream::from_path(file.path()).await.unwrap();
        let put = client.put_object().bucket(bucket).key("source").body(body);
        put.send().await.unwrap();
        let (_, etag) = listed("source").await.unwrap();
        for meanwhile in ["nothing", "nobody waits", "source deleted"] {
            let (from, to) = (format!("from/{meanwhile}"), format!("to/{meanwhile}"));
            copy("source", &from).await.unwrap();
            let began = Instant::now();
            let copying = tokio::spawn(copy(&from, &to));
            tokio::time::sleep(Duration::from_millis(60)).await;
            match meanwhile {
                "nobody waits" => copying.abort(),
                "source deleted" => {
                    client.delete_object().bucket(bucket).key(&from).send().await.unwrap();
                }
                _ => {}
            }
            let mut seen = None;
            while seen.is_none() && began.elapsed() < Duration::from_secs(20) {
                seen = listed(&to).await;
            }
            println!("{meanwhile}: {seen:?} after {} ms", began.elapsed().as_millis());
            assert!(seen.is_none_or(|seen| seen == (size, etag.clone())), "{meanwhile}");
            if let Ok(copied) = copying.await {
                assert!(copied.is_err() || listed(&to).await.is_some(), "{meanwhile}");
            }
        }
    })
    .await;
}

/// The same only with the same `seed`.
fn pattern(len: usize, seed: usize) -> Vec<u8> {
    (0..len).map(|at| ((at ^ (at >> 11)) % 251 + seed) as u8).collect()
}

/// The most memory that this process has had since it was asked last.
#[cfg(feature = "streaming")]
fn peak_memory() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let peak = status.lines().find_map(|line| line.strip_prefix("VmHWM:")).unwrap();
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    peak.trim().trim_end_matches(" kB").parse::<usize>().unwrap() * 1024
}

/// Takes what it is given at the pace of a slow consumer.
#[cfg(feature = "streaming")]
struct Slow {
    taken: Vec<u8>,
    began: Option<tokio::sync::oneshot::Sender<()>>,
    until: tokio::sync::oneshot::Receiver<()>,
    is_held: bool,
}

#[cfg(feature = "streaming")]
impl tokio::io::AsyncWrite for Slow {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, part: &[u8]) -> Poll<std::io::Result<usize>> {
        if let Some(began) = self.began.take() {
            began.send(()).unwrap();
        }
        if self.is_held {
            let _ = std::task::ready!(Pin::new(&mut self.until).poll(cx));
            self.is_held = false;
        }
        self.taken.extend_from_slice(part);
        Poll::Ready(Ok(part.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[cfg(feature = "streaming")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_large_file_is_stored_replaced_and_read_without_taking_it_into_memory() {
    const LARGE: usize = 256 << 20;
    /// Of sockets, of the client and of the parts on their way.
    const MOST: usize = 48 << 20;
    on_an_empty_bucket(async {
        let s3 = Arc::new(connect());
        let dir = tempfile::tempdir().unwrap();
        let (large, other, copy) = (
            dir.path().join("large"),
            dir.path().join("other"),
            dir.path().join("copy"),
        );
        std::fs::File::create(&large).unwrap().set_len(LARGE as u64).unwrap();
        for part in 0..LARGE >> 20 {
            let file = std::fs::File::options().write(true).open(&large).unwrap();
            file.write_all_at(&pattern(1 << 20, part), (part << 20) as u64).unwrap();
        }
        std::fs::write(&other, b"other").unwrap();
        s3.put_stream("k", &other).await.unwrap();

        peak_memory();
        let before = peak_memory();
        let began = Instant::now();
        s3.put_stream("k", &large).await.unwrap();
        println!("put_stream of {} MiB: {} ms", LARGE >> 20, began.elapsed().as_millis());
        let uploaded = peak_memory();
        let began = Instant::now();
        connect().get_stream("k", &copy).await.unwrap();
        println!("get_stream of it: {} ms", began.elapsed().as_millis());
        let downloaded = peak_memory();
        println!("most memory: {before} bytes before, {uploaded} with the upload, {downloaded} with the download");
        assert!(uploaded.max(downloaded) - before < MOST);
        let same = std::process::Command::new("cmp")
            .arg(&large)
            .arg(&copy)
            .status()
            .unwrap();
        assert!(same.success());
        // The mark, and two objects of the key.
        assert_eq!(everything().await.len(), 3, "{:?}", everything().await);

        // Whoever uploads gives up halfway.
        let (uploading, path) = (Arc::clone(&s3), large.clone());
        let call = tokio::spawn(async move { uploading.put_stream("k", &path).await });
        tokio::time::sleep(Duration::from_secs(2)).await;
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(everything().await.len(), 3, "{:?}", everything().await);
        assert_eq!(s3.list_prefix("").await.unwrap(), [("k".to_string(), LARGE as u64)]);

        // The value is replaced, and its object deleted, while somebody is reading it.
        let (began, has_begun) = tokio::sync::oneshot::channel();
        let (go_on, until) = tokio::sync::oneshot::channel();
        let mut slow = Slow {
            taken: Vec::with_capacity(LARGE),
            began: Some(began),
            until,
            is_held: true,
        };
        let reading = tokio::spawn(async move {
            let done = connect().get_stream_to("k", &mut slow).await;
            (done, slow.taken)
        });
        has_begun.await.unwrap();
        s3.put_stream("k", &other).await.unwrap();
        assert_eq!(everything().await.len(), 3, "{:?}", everything().await);
        go_on.send(()).unwrap();
        let (done, taken) = reading.await.unwrap();
        println!("read while it was replaced: {} bytes, {done:?}", taken.len());
        let whole = std::fs::read(&large).unwrap();
        assert!(whole.starts_with(&taken), "of another version");
        assert_eq!(done.is_ok(), taken.len() == LARGE);
        let mut last = Vec::new();
        s3.get_stream_to("k", &mut last).await.unwrap();
        assert_eq!(last, b"other");
        assert_eq!(s3.delete("k").await.unwrap().confirmed, 1);
        let error = s3.get_stream_to("k", &mut last).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::NotFound, "{error:#}");
        assert_eq!(everything().await, [".conf/s3-arbitration.json"]);
    })
    .await;
}

/// Several that replace the same key with files of their own, and one that reads it all the time.
#[cfg(feature = "streaming")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real S3 server, see S3DB_REAL_S3_ENDPOINT"]
async fn a_file_that_several_replace_is_never_a_mix_of_two() {
    const LEN: usize = 2 << 20;
    on_an_empty_bucket(async {
        let store = |seed: usize| async move {
            let file = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(file.path(), vec![seed as u8; LEN]).unwrap();
            connect().put_stream("k", file.path()).await
        };
        store(0).await.unwrap();
        let writers: Vec<_> = (1..=3usize)
            .map(|writer| {
                tokio::spawn(async move {
                    let mut said = BTreeMap::new();
                    for n in 0..4 {
                        let kind = match store(writer * 4 + n).await {
                            Ok(()) => "stored",
                            Err(error) if format!("{error:#}").contains("couldn't tell whether") => "in doubt",
                            Err(error) => {
                                println!("not stored: {error:#}");
                                "not stored"
                            }
                        };
                        *said.entry(kind).or_insert(0usize) += 1;
                    }
                    said
                })
            })
            .collect();
        let (s3, mut reads, mut failed) = (connect(), 0, 0);
        while !writers.iter().all(|writer| writer.is_finished()) {
            let mut found = Vec::new();
            match s3.get_stream_to("k", &mut found).await {
                Ok(()) => assert!(found.len() == LEN && found.iter().all(|byte| *byte == found[0])),
                Err(error) => {
                    println!("read: {error:#}");
                    failed += 1;
                }
            }
            reads += 1;
        }
        println!("{reads} reads, {failed} failed; {:?}", join_all(writers).await);
        // One more, so that nothing of the others is left.
        store(99).await.unwrap();
        assert_eq!(everything().await.len(), 3, "{:?}", everything().await);
    })
    .await;
}
