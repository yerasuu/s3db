//! `experimental_arbitration = "ballots"` against a real server, as `real_s3.rs` does for the rest of the driver: ignored,
//! and with the same `S3DB_REAL_S3_*` variables.
//!
//! It needs a bucket with nothing in it, which is what the mode asks for too. With anything there it fails before it
//! writes, and it removes all that is in the bucket when it ends.

mod real_s3_server;

use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use futures::StreamExt;
use futures::future::join_all;
use real_s3_server::params;
use s3db::db::{Batch, Database, NewDatabase, Options};
use s3db::key_rotation::get_or_create_keyring;
use s3db::{Arbitration, Backend, Cas, ErrorKind, RetryBackend, S3Backend};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;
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

/// This crate doesn't delete anything of such a bucket without the mode, as long as the mark is there.
async fn remove_everything() {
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
    let client = aws_sdk_s3::Client::from_conf(config);
    let deletes = everything().await.into_iter().map(|key| {
        let delete = client.delete_object().bucket(&params.bucket).key(key);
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
