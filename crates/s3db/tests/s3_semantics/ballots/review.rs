//! What the review before 0.9.0 (#845) found wrong.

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

/// The next `times` values that are sent to a key are stored cut short, and not its claims.
fn cut_values(fake: &Fake, times: usize) {
    for _ in 0..times {
        fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
        fake.next(&format!("PUT {ROOT}*"), Mishap::StoreHalf);
    }
}

/// The listing that confirms a value also has its size. Left there, it would be the value of the key until the next write.
#[tokio::test]
async fn a_value_that_the_store_cuts_short_is_sent_again() {
    for times in 1..=3 {
        let fake = start().await;
        let s3 = ready(&fake).await;
        create(&*s3, "k", b"one").await;
        cut_values(&fake, times);
        let put = s3.put_cas("k", b"second".to_vec(), Some(&md5_of(b"one"))).await;
        assert_eq!(put.unwrap(), Cas::Ok);
        assert_eq!(read(&*connect(&fake), "k").await.as_deref(), Some(&b"second"[..]));
        assert_eq!(values(&fake), [b"second"], "cut short {times} times");
    }
}

/// It isn't said to be stored, and what it was to replace is still in the bucket.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_cuts_every_value_short_is_found_out() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    create(&*s3, "k", b"one").await;
    cut_values(&fake, 8);
    let put = s3.put_cas("k", b"second".to_vec(), Some(&md5_of(b"one"))).await;
    let error = put.unwrap_err();
    assert!(deaths::said_by(&error), "{error:#}");
    assert!(format!("{error:#}").contains("3 bytes of 6"), "{error:#}");
    assert!(values(&fake).contains(&b"one".to_vec()), "{:?}", values(&fake));
}

/// Somebody else has read what there was of it and written over that, before it is sent again. Nothing of it is there any
/// more then, and it isn't written over what came since.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_cut_short_that_somebody_replaces_is_not_said_to_be_stored() {
    let fake = start().await;
    let (slow, other) = (ready(&fake).await, ready(&fake).await);
    cut_values(&fake, 1);
    // Of the ballot that it takes once it has found out.
    let mut claim = fake.hold(&format!("PUT {ROOT}*"));
    let putting = tokio::spawn(async move { slow.put_cas("k", b"value".to_vec(), None).await });
    let sent_again = tokio::time::timeout(Duration::from_secs(20), claim.arrived()).await;
    sent_again.expect("it isn't sent again");
    let over = other.put_cas("k", b"other".to_vec(), Some(&md5_of(b"va"))).await;
    assert_eq!(over.unwrap(), Cas::Ok);
    claim.release().await;
    let error = putting.await.unwrap().unwrap_err();
    assert!(deaths::said_by(&error), "{error:#}");
    assert_eq!(read(&*other, "k").await.as_deref(), Some(&b"other"[..]));
}

/// Whoever was copying what there was of a value sees, once it is done, that the whole one has landed below.
#[tokio::test(flavor = "multi_thread")]
async fn a_whole_value_that_lands_under_a_copy_of_half_of_it_is_kept() {
    let fake = start().await;
    fake.store(MARK, MARKED);
    fake.store(&name("k", &ballot(1, 1), ".p-"), b"");
    fake.store(&name("k", &ballot(1, 1), &of('a', 1)), b"va");
    // Of who sent it, twice.
    fake.store(&name("k", &ballot(2, 1), ".p-"), b"");
    let s3 = ready(&fake).await;
    let puts = format!("PUT {ROOT}*");
    fake.next(&puts, Mishap::Nothing);
    let mut copy = fake.hold(&puts);
    let reading = tokio::spawn(async move { s3.get("k").await });
    copy.arrived().await;
    fake.store(&name("k", &ballot(2, 1), &of('a', 1)), b"value");
    copy.release().await;
    assert_eq!(reading.await.unwrap().unwrap().0, b"value");
    assert_eq!(values(&fake), [b"value"]);
}

/// The one that it was copied from is whole, and is deleted for being below.
#[tokio::test]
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

/// A value under ballot 1, and above it half of it, which whoever was finishing it left there before it died.
async fn with_half_a_copy() -> Served {
    let fake = start().await;
    fake.store(MARK, MARKED);
    for (counter, body) in [(1, &b"value"[..]), (2, b"va")] {
        fake.store(&name("k", &ballot(counter, counter.into()), ".p-"), b"");
        fake.store(&name("k", &ballot(counter, counter.into()), &of('a', 1)), body);
    }
    fake
}

/// All that is stored as a value of a key.
fn values(fake: &Fake) -> Vec<Vec<u8>> {
    let objects = fake.snapshot().into_iter();
    let values = objects.filter(|(name, _)| name.starts_with(ROOT) && name.contains(".a"));
    values.map(|(_, (body, _))| body).collect()
}

#[tokio::test]
async fn half_a_copy_that_a_dead_process_left_is_not_the_value() {
    let fake = with_half_a_copy().await;
    assert_eq!(read(&*connect(&fake), "k").await.as_deref(), Some(&b"value"[..]));
    assert_eq!(values(&fake), [b"value"]);

    let fake = with_half_a_copy().await;
    let listed = connect(&fake).list_prefix("").await.unwrap();
    assert_eq!(listed, [("k".to_string(), 5)]);
    assert_eq!(values(&fake), [b"value"]);

    let fake = with_half_a_copy().await;
    let s3 = connect(&fake);
    let halved = s3.put_cas("k", b"w".to_vec(), Some(&md5_of(b"va"))).await.unwrap();
    assert_eq!(halved, Cas::Conflict);
    let put = s3.put_cas("k", b"w".to_vec(), Some(&md5_of(b"value"))).await.unwrap();
    assert_eq!(put, Cas::Ok);
    assert_eq!(values(&fake), [b"w"]);

    let fake = with_half_a_copy().await;
    age(&fake, Duration::from_secs(2 * 24 * 60 * 60));
    let swept = s3db::arbitration::sweep(&*connect(&fake)).await.unwrap();
    assert!(swept.is_complete(), "{swept:?}");
    assert_eq!(values(&fake), [b"value"]);
}

/// It can't be finished then, and it is all still there for when it can.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_cuts_every_copy_short_takes_nothing_away() {
    let fake = with_half_a_copy().await;
    let s3 = ready(&fake).await;
    for _ in 0..8 {
        fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
        fake.next(&format!("PUT {ROOT}*"), Mishap::StoreHalf);
    }
    s3.get("k").await.unwrap_err();
    assert!(values(&fake).contains(&b"value".to_vec()), "{:?}", values(&fake));
    assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"value"[..]));
    assert_eq!(values(&fake), [b"value"]);
}

/// The whole one is further down than the page goes, so only who copied it knows that there is one.
#[tokio::test]
async fn half_a_copy_of_a_value_that_is_not_in_the_page_is_copied_again() {
    let fake = start().await;
    fake.page.store(10, Ordering::Relaxed);
    fake.store(MARK, MARKED);
    fake.store(&name("k", &ballot(1, 1), ".p-"), b"");
    fake.store(&name("k", &ballot(1, 1), &of('a', 1)), b"value");
    for counter in 2..27 {
        fake.store(&name("k", &ballot(counter, 1), ".p-"), b"");
    }
    let s3 = ready(&fake).await;
    fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
    fake.next(&format!("PUT {ROOT}*"), Mishap::StoreHalf);
    assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"value"[..]));
    assert_eq!(values(&fake), [b"value"]);
}

/// Its writer finds it there finished by somebody else, who copied what there was. It is firm by then, so it is written over
/// as the value of anybody else would be.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_cut_short_that_somebody_else_finishes_is_sent_again() {
    let fake = start().await;
    let (slow, other) = (ready(&fake).await, ready(&fake).await);
    let puts = format!("PUT {ROOT}*");
    fake.next(&puts, Mishap::Nothing);
    fake.next(&puts, Mishap::StoreHalf);
    fake.next("GET ", Mishap::Nothing);
    fake.next("GET ", Mishap::Nothing);
    let mut looks = fake.hold("GET ");
    let putting = tokio::spawn(async move { slow.put_cas("k", b"value".to_vec(), None).await });
    looks.arrived().await;
    fake.store(&name("k", &ballot(50, 1), ".p-"), b"");
    assert_eq!(other.list_prefix("").await.unwrap(), [("k".to_string(), 2)]);
    looks.release().await;
    assert_eq!(putting.await.unwrap().unwrap(), Cas::Ok);
    assert_eq!(read(&*connect(&fake), "k").await.as_deref(), Some(&b"value"[..]));
    assert_eq!(values(&fake), [b"value"]);
}
