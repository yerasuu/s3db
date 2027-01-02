//! Calls that others keep from going on, under the circuit breaker: the store answers all of their requests.

use super::*;
use s3db::ThrottledBackend;

/// More than any call makes.
const LISTINGS: u64 = 100;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Call {
    Get,
    GetRange,
    List,
    Create,
    Replace,
    DeleteVersion,
    Delete,
    DeleteMany,
    #[cfg(feature = "streaming")]
    PutStream,
    #[cfg(feature = "streaming")]
    GetStream,
}

const READS: &[Call] = &[
    Call::Get,
    Call::GetRange,
    #[cfg(feature = "streaming")]
    Call::GetStream,
];

const WRITES: &[Call] = &[
    Call::Create,
    Call::Replace,
    Call::DeleteVersion,
    Call::Delete,
    Call::DeleteMany,
    #[cfg(feature = "streaming")]
    Call::PutStream,
];

impl Call {
    /// Whether all of it was done.
    async fn run(self, s3: &dyn Backend) -> anyhow::Result<bool> {
        let etag = md5_of(b"v");
        let keys = ["k".to_string(), "l".to_string()];
        Ok(match self {
            Call::Get => s3.get("k").await.map(|_| true)?,
            Call::GetRange => s3.get_range("k", 0, 1).await.map(|_| true)?,
            Call::List => s3.list_prefix("").await.map(|_| true)?,
            Call::Create => s3.put_cas("new", b"w".to_vec(), None).await? == Cas::Ok,
            Call::Replace => s3.put_cas("k", b"w".to_vec(), Some(&etag)).await? == Cas::Ok,
            Call::DeleteVersion => s3.delete_cas("k", &etag).await? == Cas::Ok,
            Call::Delete => s3.delete("k").await?.confirmed == 1,
            Call::DeleteMany => s3.delete_many(&keys).await?.confirmed == keys.len(),
            #[cfg(feature = "streaming")]
            Call::PutStream => {
                let source = tempfile::NamedTempFile::new().unwrap();
                std::fs::write(source.path(), b"a file").unwrap();
                s3.put_stream("k", source.path()).await.map(|()| true)?
            }
            #[cfg(feature = "streaming")]
            Call::GetStream => {
                let dir = tempfile::tempdir().unwrap();
                s3.get_stream("k", &dir.path().join("k")).await.map(|()| true)?
            }
        })
    }

    /// Another one of the same lane, of a key that nobody else has anything to do with.
    async fn run_apart(self, s3: &dyn Backend) -> anyhow::Result<()> {
        match self {
            Call::List => s3.list_prefix("apart").await.map(|_| ()),
            _ if READS.contains(&self) => s3.get("apart").await.map(|_| ()),
            _ => s3.put_cas("apart", b"v".to_vec(), None).await.map(|_| ()),
        }
    }
}

/// What is under `k` and `l`, and a lane that the first failure closes.
async fn prepared() -> (Served, ThrottledBackend) {
    let fake = start().await;
    let s3 = ready(&fake).await;
    create(&*s3, "k", b"v").await;
    create(&*s3, "l", b"v").await;
    let breaker = CircuitBreakerConfig::default()
        .with_failure_threshold(1)
        .with_open_duration(Duration::from_secs(600));
    let config = ResilienceConfig::default().with_circuit_breaker(breaker);
    (fake, ThrottledBackend::new(s3, &config))
}

/// Before each listing somebody takes a turn above all there are.
fn take_every_turn(fake: &Fake) {
    for listing in 1..=LISTINGS {
        let claim = ballot(1000 * listing, 1);
        let claims = ["k", "l", "new"].map(|key| (name(key, &claim, ".p-"), Vec::new()));
        fake.next("GET ", Mishap::StoreAll(claims.to_vec()));
    }
}

/// Runs `call`, which doesn't get anywhere, and then another one.
async fn is_lane_open_after(call: Call, spoil: impl Fn(&Fake)) -> bool {
    let (fake, s3) = prepared().await;
    spoil(&fake);
    match call.run(&s3).await {
        Ok(is_done) => assert!(!is_done, "{call:?} was done"),
        Err(error) => assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{call:?}: {error:#}"),
    }
    fake.mishaps.lock().unwrap().clear();
    match call.run_apart(&s3).await {
        Ok(()) => true,
        Err(error) => {
            assert!(format!("{error:#}").contains("circuit breaker open"), "{error:#}");
            false
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn losing_every_turn_does_not_open_the_breaker() {
    let calls = [READS, WRITES, &[Call::List]].concat();
    deaths::each(calls, |call| async move {
        assert!(is_lane_open_after(call, take_every_turn).await, "{call:?}");
    })
    .await;
}

/// Each value is gone by the time it is asked for, as there is another one.
#[tokio::test(flavor = "multi_thread")]
async fn reading_what_is_always_replaced_does_not_open_the_breaker() {
    let replace_always = |fake: &Fake| {
        for listing in 1..=LISTINGS {
            let taken = ballot(1000 * listing, 1);
            let value = name("k", &taken, &value_of(listing.into(), b"v"));
            let stored = vec![(name("k", &taken, ".p-"), Vec::new()), (value.clone(), b"v".to_vec())];
            fake.next("GET ", Mishap::StoreAll(stored));
            fake.next(&format!("GET {value}"), Mishap::Vanish);
        }
    };
    deaths::each(READS.to_vec(), |call| async move {
        assert!(is_lane_open_after(call, replace_always).await, "{call:?}");
    })
    .await;
}

/// With others about or not: a store that doesn't answer is what the breaker is for.
#[tokio::test(flavor = "multi_thread")]
async fn claims_without_an_answer_still_open_the_breaker() {
    let mut cases = Vec::new();
    for call in [
        Call::Create,
        Call::Replace,
        Call::DeleteVersion,
        Call::Delete,
        Call::DeleteMany,
    ] {
        cases.extend([(call, false), (call, true)]);
    }
    deaths::each(cases, |(call, with_others)| async move {
        let spoil = |fake: &Fake| {
            if with_others {
                take_every_turn(fake);
            }
            // At least one of each key.
            for _ in 0..if with_others { 2 } else { LISTINGS } {
                fake.next(&format!("PUT {ROOT}*"), Mishap::Fail);
            }
        };
        assert!(
            !is_lane_open_after(call, spoil).await,
            "{call:?}, others: {with_others}"
        );
    })
    .await;
}
