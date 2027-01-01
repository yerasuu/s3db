//! What the review before 0.9.0 (#845) found wrong. Each fails until that is fixed, and is ignored until then.

use super::*;
use s3db::cipher::{Cipher, SALT_LEN};
use s3db::collection::{Collection, Update};

const WIDGETS: Collection = Collection::new("widgets");
const NAME: &str = "counter";

/// Who added to it, each once.
type Added = Vec<String>;

fn cipher() -> Cipher {
    Cipher::derive("test passphrase", &[5u8; SALT_LEN]).unwrap()
}

async fn add(s3: &dyn Backend, who: &str) -> anyhow::Result<Added> {
    let change = |added: &mut Added| {
        added.push(who.to_string());
        Ok(Update::Write)
    };
    WIDGETS.update(s3, &cipher(), NAME, change).await
}

async fn added(fake: &Fake) -> Added {
    let (found, _) = WIDGETS.get(&*connect(fake), &cipher(), NAME).await.unwrap();
    found.unwrap()
}

enum Creates {
    Put,
    Update,
}

/// Three processes, and no request fails. `slow` creates an entry, and by the time it looks for its value there is that of
/// `other` above it, which isn't firm: a third one had seen the value of `slow` and is about to store it again, higher.
///
/// If `slow` were told by then that it was overtaken, it would look for its value in the history, where it isn't as nobody
/// has replaced it, and then the third one's copy lands: the value of `slow` is the last one, and firm.
///
/// Gives back what `slow` is told, and what there is by then.
async fn create_while_another_finishes_it(creates: Creates) -> (anyhow::Result<Cas>, Added) {
    write_while_another_finishes_it(start().await, creates, Mishap::Nothing).await
}

/// The same on `fake`, which may have the entry already. `turn` befalls the next ballot that `slow` takes, if it does.
async fn write_while_another_finishes_it(fake: Served, creates: Creates, turn: Mishap) -> (anyhow::Result<Cas>, Added) {
    let before = WIDGETS.get(&*connect(&fake), &cipher(), NAME).await.unwrap().0;
    let before: Added = before.unwrap_or_default();
    let (slow, other, third) = (ready(&fake).await, ready(&fake).await, ready(&fake).await);
    let key = WIDGETS.key(NAME).unwrap();
    let puts = format!("PUT {ROOT}{key}!*");
    let hold_value = || {
        fake.next(&puts, Mishap::Nothing);
        fake.hold(&puts)
    };

    let mut slow_value = hold_value();
    let creating = tokio::spawn(async move {
        match creates {
            Creates::Put => WIDGETS.put(&*slow, &cipher(), NAME, &vec!["slow"], None).await,
            Creates::Update => add(&*slow, "slow").await.map(|_| Cas::Ok),
        }
    });
    slow_value.arrived().await;
    let mut other_value = hold_value();
    let adding = tokio::spawn(async move { add(&*other, "other").await });
    other_value.arrived().await;
    let mut slow_looks = fake.hold("GET ");
    slow_value.release().await;
    slow_looks.arrived().await;

    let mut copy = hold_value();
    let reading = tokio::spawn(async move { third.get(&WIDGETS.key(NAME).unwrap()).await });
    copy.arrived().await;
    // `other` stops here, as any process can.
    let mut other_looks = fake.hold("GET ");
    other_value.release().await;
    other_looks.arrived().await;

    fake.next(&puts, turn);
    // The version in the history, and the copy that a transaction would have kept.
    fake.next("GET ", Mishap::Nothing);
    fake.next("GET ", Mishap::Nothing);
    let mut slow_reads = fake.hold("GET ");
    slow_looks.release().await;
    slow_reads.arrived().await;
    copy.release().await;
    reading.await.unwrap().unwrap();
    let by_slow: Added = before.into_iter().chain(["slow".to_string()]).collect();
    assert_eq!(added(&fake).await, by_slow, "its value is the last one");
    slow_reads.release().await;
    let said = creating.await.unwrap();

    adding.abort();
    (said, added(&fake).await)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_update_that_somebody_else_finishes_is_made_once() {
    let (said, found) = create_while_another_finishes_it(Creates::Update).await;
    assert_eq!(said.unwrap(), Cas::Ok);
    assert_eq!(found, ["slow"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_put_that_somebody_else_finishes_is_no_conflict() {
    let (said, found) = create_while_another_finishes_it(Creates::Put).await;
    assert_eq!(found, ["slow"]);
    if let Ok(said) = said {
        assert_eq!(said, Cas::Ok, "its value is there");
    }
}

/// Over a value, the one above says that it replaced the same as that of `slow` was to, which only holds once it is firm.
/// So nothing is known yet if the store turns down the ballot that would make it so.
#[tokio::test(flavor = "multi_thread")]
async fn an_update_that_cannot_make_firm_what_is_above_it_is_made_once() {
    let fake = start().await;
    add(&*ready(&fake).await, "first").await.unwrap();
    let turned_down = Mishap::Answer(403, "AccessDenied");
    let (said, found) = write_while_another_finishes_it(fake, Creates::Update, turned_down).await;
    assert_eq!(said.unwrap(), Cas::Ok);
    assert_eq!(found, ["first", "slow"]);
}

/// It is there, and the listing that would have said so fails. The driver can't tell then, but whoever looks for it in the
/// history looks at what the key has too.
#[tokio::test]
async fn a_put_whose_value_is_there_is_done_though_the_driver_cannot_tell() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    let puts = format!("PUT {ROOT}{}!*", WIDGETS.key(NAME).unwrap());
    fake.next(&puts, Mishap::Nothing);
    let failed = ("GET ".to_string(), Mishap::Answer(403, "AccessDenied"));
    fake.next(&puts, Mishap::Then(vec![failed]));
    let put = WIDGETS.put(&*s3, &cipher(), NAME, &vec!["slow"], None).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    assert_eq!(added(&fake).await, ["slow"]);
}

/// The listing that confirms a value also has its size. An upload of a file is checked like that, and its error is the one
/// that `a_copy_that_is_cut_short_is_an_error` has.
#[cfg(feature = "streaming")]
#[tokio::test]
#[ignore = "#845: a value that the store cut short is said to be stored, and what it replaced is deleted"]
async fn a_value_that_the_store_cuts_short_is_not_said_to_be_stored() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    create(&*s3, "k", b"one").await;
    fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
    fake.next(&format!("PUT {ROOT}*"), Mishap::StoreHalf);
    let put = s3.put_cas("k", b"second".to_vec(), Some(&md5_of(b"one"))).await;
    let is_left = fake.snapshot().values().any(|(body, _)| body == b"one");
    assert!(put.is_err(), "{put:?}, and what it replaced is left: {is_left}");
}

/// The one that it was copied from is whole, and is deleted for being below.
#[cfg(feature = "streaming")]
#[tokio::test]
#[ignore = "#845: finishing what a dead process wrote can replace a whole value by half of it"]
async fn a_read_that_finishes_a_value_keeps_the_whole_one_if_the_copy_is_cut_short() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    create(&*s3, "k", b"value").await;
    // Of a process that died, and so the value isn't known to be firm.
    fake.store(&name("k", &ballot(9, 9), ".p-"), b"");
    fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
    fake.next(&format!("PUT {ROOT}*"), Mishap::StoreHalf);
    let got = s3.get("k").await;
    let is_left = fake.snapshot().values().any(|(body, _)| body == b"value");
    assert!(
        is_left,
        "nothing has the whole value any more, and the read said {got:?}"
    );
}
