//! `delete_many` when a request fails after something may already have been deleted: only a
//! caller that is told so can tell it from a delete that did nothing.

use super::*;
use s3db::backend::is_permanent;

/// What the driver sends in one request.
const BATCH: usize = 1000;

fn names(count: usize) -> Vec<String> {
    (0..count).map(|n| format!("k{n:04}")).collect()
}

async fn stored(endpoint: Endpoint, count: usize) -> (Arc<Fake>, Arc<dyn Backend>, Vec<String>) {
    let (fake, s3) = Fake::start(endpoint).await;
    let keys = names(count);
    for key in &keys {
        fake.store(key, b"v");
    }
    (fake, s3, keys)
}

/// The driver used bare, where the SDK repeats the request.
#[tokio::test]
async fn a_batch_delete_refused_after_an_unanswered_attempt_is_unconfirmed() {
    let (fake, s3, keys) = stored(Endpoint::Aws, 2).await;
    fake.next("POST *", Mishap::LoseReply);
    fake.next("POST *", Mishap::Answer(403, "AccessDenied"));
    let err = s3.delete_many(&keys).await.unwrap_err();
    assert_eq!(fake.keys(), [""; 0]);
    assert_eq!(fake.count("POST"), 2);
    assert_eq!(ErrorKind::of(&err), ErrorKind::Unconfirmed, "{err:#}");
    assert!(!is_permanent(&err), "{err:#}");
    assert!(format!("{err:#}").contains("AccessDenied"), "{err:#}");
}

#[tokio::test]
async fn a_batch_delete_refused_at_once_is_still_refused() {
    let (fake, s3, keys) = stored(Endpoint::Aws, 2).await;
    fake.next("POST *", Mishap::Answer(403, "AccessDenied"));
    let err = s3.delete_many(&keys).await.unwrap_err();
    assert_eq!((fake.keys(), fake.count("POST")), (keys, 1));
    assert_eq!(ErrorKind::of(&err), ErrorKind::Refused, "{err:#}");
    assert!(is_permanent(&err), "{err:#}");
}

/// With the retries above the driver or without them. The keys of the requests that weren't
/// sent count as well.
#[tokio::test]
async fn a_later_batch_that_is_refused_leaves_the_earlier_ones_told() {
    for retried in [false, true] {
        let (fake, s3, keys) = stored(Endpoint::Aws, 2 * BATCH + 1).await;
        fake.next("POST *", Mishap::Nothing);
        fake.next("POST *", Mishap::Answer(403, "AccessDenied"));
        let outcome = match retried {
            true => retrying(s3).delete_many(&keys).await,
            false => s3.delete_many(&keys).await,
        };
        let outcome = outcome.unwrap();
        assert_eq!((outcome.attempted, outcome.confirmed), (keys.len(), BATCH));
        assert_eq!(fake.keys(), keys[BATCH..]);
        assert_eq!(fake.count("POST"), 2, "retried above: {retried}");
        let err = outcome.ensure_complete().unwrap_err();
        assert_eq!(ErrorKind::of(&err), ErrorKind::Unconfirmed);
    }
}

/// A key XML can't carry goes first, in a request of its own.
#[tokio::test]
async fn a_batch_refused_after_a_key_sent_on_its_own_leaves_that_one_told() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let keys = ["a\u{ffff}".to_string(), "b".to_string()];
    for key in &keys {
        fake.store(key, b"v");
    }
    fake.next("POST *", Mishap::Answer(403, "AccessDenied"));
    let outcome = s3.delete_many(&keys).await.unwrap();
    assert_eq!((outcome.attempted, outcome.confirmed), (2, 1));
    assert_eq!(fake.keys(), ["b"]);
}

/// Sent again, the first batch would take what somebody wrote at its keys since.
#[tokio::test]
async fn a_retry_does_not_repeat_the_batches_that_were_answered() {
    let (fake, s3, keys) = stored(Endpoint::Aws, 2 * BATCH + 1).await;
    fake.next("POST *", Mishap::Nothing);
    fake.next("POST *", Mishap::StoreAt("k0000".to_string(), b"newer".to_vec()));
    fake.next("POST *", Mishap::Fail);
    let outcome = retrying(s3).delete_many(&keys).await.unwrap();
    assert_eq!((outcome.attempted, outcome.confirmed), (keys.len(), keys.len()));
    assert_eq!(fake.keys(), ["k0000"]);
    assert_eq!(fake.count("POST"), 4);
}
