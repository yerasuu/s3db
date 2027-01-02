//! Many deletes in one call, each among those of anybody else, and told one by one.

use super::*;
use s3db::DeleteOutcome;
use s3db::backend::is_permanent;

fn keys(count: usize) -> Vec<String> {
    (0..count).map(|n| format!("k{n:04}")).collect()
}

/// As many keys with a value, and somebody who can change them.
async fn stored(count: usize) -> (Served, Arc<dyn Backend>, Vec<String>) {
    let fake = start().await;
    fake.store(MARK, MARKED);
    let keys = keys(count);
    for key in &keys {
        fake.store(&name(key, &ballot(1, 1), ".p-"), b"");
        fake.store(&name(key, &ballot(1, 1), &value_of(1, b"v")), b"v");
    }
    let s3 = ready(&fake).await;
    (fake, s3, keys)
}

fn told(outcome: DeleteOutcome) -> (usize, usize) {
    (outcome.attempted, outcome.confirmed)
}

/// Those that a new process finds.
async fn left(fake: &Fake) -> Vec<String> {
    let listed = connect(fake).list_prefix("").await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

#[tokio::test]
async fn keys_deleted_together_share_the_requests_that_take_them_away() {
    let (fake, s3, keys) = stored(250).await;
    assert_eq!(told(s3.delete_many(&[]).await.unwrap()), (0, 0));
    assert_eq!(requests(&fake), sent(0, 0, 0, 0));
    assert_eq!(told(s3.delete_many(&keys).await.unwrap()), (250, 250));
    assert_eq!(requests(&fake), sent(3 * 250, 0, 2 * 250, 2 * 3));
    assert_eq!(fake.keys(), [MARK]);
    // What isn't there is deleted.
    assert_eq!(told(s3.delete_many(&keys[..3]).await.unwrap()), (3, 3));
    assert_eq!(requests(&fake), sent(3, 0, 0, 0));
    // The same key twice, and some that aren't there.
    create(&*s3, "k", b"v").await;
    let same = ["k", "none", "k", "k"].map(str::to_string);
    assert_eq!(told(s3.delete_many(&same).await.unwrap()), (4, 4));
    assert_eq!(fake.keys(), [MARK]);
}

/// More objects of one key than a page has, next to others.
#[tokio::test]
async fn a_key_with_very_many_ballots_goes_with_the_rest() {
    let (fake, s3, mut keys) = stored(3).await;
    fake.page.store(10, Ordering::Relaxed);
    for counter in 1..=40 {
        fake.store(&name("many", &ballot(counter, 1), ".p-"), b"");
        fake.store(
            &name("many", &ballot(counter, 1), &value_of(counter.into(), b"v")),
            b"v",
        );
    }
    keys.push("many".to_string());
    assert_eq!(told(s3.delete_many(&keys).await.unwrap()), (4, 4));
    assert_eq!(fake.keys(), [MARK]);
}

#[tokio::test]
async fn if_any_key_can_not_be_there_none_is_deleted() {
    let (fake, s3, mut keys) = stored(2).await;
    keys.push("k".repeat(1000));
    let error = s3.delete_many(&keys).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert_eq!(requests(&fake), sent(0, 0, 0, 0));
}

/// An error says that nothing was deleted, so once something was it can't be one.
#[tokio::test]
async fn a_damaged_key_does_not_keep_the_others_from_being_deleted() {
    for is_retried in [false, true] {
        let (fake, s3, keys) = stored(3).await;
        fake.store(&format!("{ROOT}{}!x", keys[1]), b"");
        let s3 = match is_retried {
            true => Arc::new(retrying(s3)),
            false => s3,
        };
        assert_eq!(told(s3.delete_many(&keys).await.unwrap()), (3, 2));
        assert_eq!(read(&*s3, &keys[0]).await, None);
        assert_eq!(ballots(&fake).len(), 3, "{:?}", ballots(&fake));
        let error = s3.delete_many(&keys[1..2]).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    }
}

#[tokio::test]
async fn credentials_that_can_not_write_delete_nothing_and_are_told() {
    for is_retried in [false, true] {
        let (fake, s3, keys) = stored(150).await;
        let before = fake.snapshot();
        for _ in 0..1000 {
            fake.next(&format!("PUT {ROOT}*"), Mishap::Answer(403, "AccessDenied"));
        }
        let s3 = match is_retried {
            true => Arc::new(retrying(s3)),
            false => s3,
        };
        let error = s3.delete_many(&keys).await.unwrap_err();
        assert!(is_permanent(&error), "{error:#}");
        assert!(fake.snapshot() == before);
        assert_eq!(fake.count("PUT "), 100, "the rest would fare no better");
    }
}

/// The store doesn't list for a while: nothing was sent, so the keys can be tried again, and only those left.
#[tokio::test]
async fn what_was_not_sent_is_tried_again() {
    let (fake, s3, keys) = stored(4).await;
    for _ in 0..6 {
        fake.next("GET ", Mishap::Answer(503, "SlowDown"));
    }
    assert_eq!(told(retrying(s3).delete_many(&keys).await.unwrap()), (4, 4));
    assert_eq!(fake.keys(), [MARK]);
}

/// Sent again, a delete that may have been carried out would take what somebody has written since.
/// The first attempt got no further than the listing that it begins with, so that the key isn't there is not its doing.
#[tokio::test]
async fn a_conditional_delete_that_sent_nothing_did_not_delete_what_is_gone() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    for _ in 0..20 {
        fake.next("GET ", Mishap::Fail);
    }
    s3.delete_cas("gone", &md5_of(b"v")).await.unwrap_err();
    let of_one_attempt = requests(&fake).listings;
    fake.mishaps.lock().unwrap().clear();

    for _ in 0..of_one_attempt {
        fake.next("GET ", Mishap::Fail);
    }
    let said = retrying(s3).delete_cas("gone", &md5_of(b"v")).await.unwrap();
    assert!(requests(&fake).listings > of_one_attempt, "it wasn't tried again");
    assert_eq!(said, Cas::Conflict);
}

#[tokio::test]
async fn a_delete_in_doubt_is_not_repeated() {
    let (fake, s3, keys) = stored(3).await;
    // The listing that would tell, and those after it, of one key at a time.
    let (hold, mut held) = unruly_store::hold();
    let only = keys[..1].to_vec();
    fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
    fake.next(&format!("PUT {ROOT}*"), Mishap::Hold(hold));
    let call = tokio::spawn(async move { retrying(s3).delete_many(&only).await });
    held.arrived().await;
    for _ in 0..50 {
        fake.next("GET ", Mishap::CutRequest);
    }
    let puts = fake.count("PUT ");
    assert_eq!(held.release().await, 200);
    assert_eq!(told(call.await.unwrap().unwrap()), (1, 0));
    assert_eq!(fake.count("PUT "), puts);
    fake.mishaps.lock().unwrap().clear();
    assert_eq!(read(&*connect(&fake), &keys[0]).await, None);
}

/// Cut at each of its requests, or with its answer missing: what is confirmed is gone, and what isn't is as it was or
/// gone, for good either way.
#[tokio::test]
async fn a_batch_that_is_cut_anywhere_can_be_told() {
    const KEYS: usize = 3;
    let (fake, s3, names) = stored(KEYS).await;
    assert_eq!(told(s3.delete_many(&names).await.unwrap()), (KEYS, KEYS));
    let total = fake.count("");
    let cases = (0..total).flat_map(|at| [(at, None), (at, Some(false)), (at, Some(true))]);
    deaths::each(cases.collect(), |(at, cut)| async move {
        let (fake, s3, keys) = stored(KEYS).await;
        for _ in 0..at {
            fake.next("*", Mishap::Nothing);
        }
        let confirmed = match cut {
            Some(is_carried_out) => {
                let mishap = match is_carried_out {
                    true => Mishap::CutReply,
                    false => Mishap::CutRequest,
                };
                fake.next("*", mishap);
                let outcome = s3.delete_many(&keys).await.unwrap();
                assert_eq!(told(outcome), (KEYS, KEYS), "request {at}, {cut:?}");
                KEYS
            }
            None => {
                let (hold, mut held) = unruly_store::hold();
                fake.next("*", Mishap::Hold(hold));
                let call = tokio::spawn(async move { s3.delete_many(&keys).await.map(|_| ()) });
                held.arrived().await;
                call.abort();
                assert!(call.await.unwrap_err().is_cancelled());
                held.release().await;
                0
            }
        };
        let found = left(&fake).await;
        assert!(found.len() + confirmed <= KEYS, "request {at}, {cut:?}: {found:?}");
        assert_eq!(left(&fake).await, found);
        let s3 = ready(&fake).await;
        for key in self::keys(KEYS) {
            let etag = found.contains(&key).then(|| md5_of(b"v"));
            let written = s3.put_cas(&key, b"next".to_vec(), etag.as_deref()).await.unwrap();
            assert_eq!(written, Cas::Ok, "request {at}, {cut:?}: {key}");
        }
        assert_eq!(told(s3.delete_many(&self::keys(KEYS)).await.unwrap()), (KEYS, KEYS));
        assert_eq!(fake.keys(), [MARK], "request {at}, {cut:?}");
    })
    .await;
}

/// B9: until the deletes below it are confirmed a deletion covers what they name, one of which may be of somebody who is
/// about to write, and the requests that several keys share change nothing of that.
#[tokio::test]
async fn no_deletion_goes_before_what_is_below_it_is_confirmed() {
    for mishap in [Mishap::KeepKeys, Mishap::Answer(403, "AccessDenied")] {
        let (fake, s3, keys) = stored(3).await;
        fake.next("POST *", mishap);
        assert_eq!(told(s3.delete_many(&keys).await.unwrap()), (3, 3));
        assert_eq!(fake.count("POST "), 1);
        let deletions = ballots(&fake).into_iter().filter(|name| name.contains(".d"));
        assert_eq!(deletions.count(), 3, "{:?}", ballots(&fake));
        assert_eq!(left(&fake).await, [""; 0]);
    }
}

/// MEGA S4 removes objects one by one, so many of them take longer than the few of a key do. What is left under a deletion
/// stays until a sweep a day later.
#[tokio::test]
async fn what_many_objects_leave_is_removed_from_a_store_that_takes_a_while_for_each() {
    const CLAIMS: u64 = 400;
    let together = async {
        let (fake, s3, keys) = stored(100).await;
        fake.removal_time.store(30, Ordering::Relaxed);
        assert_eq!(told(s3.delete_many(&keys).await.unwrap()), (100, 100));
        assert_eq!(fake.keys(), [MARK]);
    };
    let of_one_key = async {
        let (fake, s3, keys) = stored(1).await;
        for counter in 2..2 + CLAIMS {
            fake.store(&name(&keys[0], &ballot(counter, 1), ".p-"), b"");
        }
        fake.removal_time.store(30, Ordering::Relaxed);
        assert_eq!(s3.delete(&keys[0]).await.unwrap().confirmed, 1);
        assert_eq!(fake.keys(), [MARK]);
    };
    tokio::join!(together, of_one_key);
}

/// A store that is slow with one request, as MEGA S4 is for three seconds with one `PUT` in twenty, goes on with the rest
/// meanwhile: neither the claim of one key nor the cleaning of the first hundred holds the other keys.
#[tokio::test]
async fn one_slow_request_does_not_hold_the_other_keys() {
    for (slow, count, puts) in [("PUT ", 100, 2 * 99 + 1), ("POST ", 200, 2 * 200)] {
        let (fake, s3, keys) = stored(count).await;
        let (hold, mut held) = unruly_store::hold();
        fake.next(&format!("{slow}*"), Mishap::Hold(hold));
        let call = tokio::spawn(async move { s3.delete_many(&keys).await });
        held.arrived().await;
        let others = async {
            while fake.count("PUT ") < puts {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let done = tokio::time::timeout(Duration::from_secs(20), others).await;
        assert!(done.is_ok(), "{slow}: {} of {puts}", fake.count("PUT "));
        assert_eq!(held.release().await, 200);
        assert_eq!(told(call.await.unwrap().unwrap()), (count, count));
        assert_eq!(fake.keys(), [MARK]);
    }
}
