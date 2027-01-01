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
use s3db::{Arbitration, Backend, Cas, ErrorKind, RetryBackend, S3Backend};
use std::collections::BTreeMap;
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
