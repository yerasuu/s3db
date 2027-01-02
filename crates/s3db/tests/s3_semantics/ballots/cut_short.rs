//! A store that says that it stored a value, and didn't keep it as it was sent (B10). If it kept only part of it anybody can
//! tell, as the name of the object says how long it has to be. If it kept as many bytes and not the same ones, only who
//! sent it can.

use super::*;

const A_DAY_AND_MORE: Duration = Duration::from_secs(2 * 24 * 60 * 60);

/// The `mishap` of the next values that are sent to a key, and not of its claims.
fn damage_values(fake: &Fake, mishap: fn() -> Mishap, times: usize) {
    for _ in 0..times {
        fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
        fake.next(&format!("PUT {ROOT}*"), mishap());
    }
}

fn cut_values(fake: &Fake, times: usize) {
    damage_values(fake, || Mishap::StoreHalf, times);
}

fn garble_values(fake: &Fake, times: usize) {
    damage_values(fake, || Mishap::Garble, times);
}

const DAMAGES: [fn(&Fake, usize); 2] = [cut_values, garble_values];

/// All that is stored as a value of a key.
fn values(fake: &Fake) -> Vec<Vec<u8>> {
    let objects = fake.snapshot().into_iter();
    let values = objects.filter(|(name, _)| name.starts_with(ROOT) && name.contains(".a"));
    values.map(|(_, (body, _))| body).collect()
}

/// A claim that names the value under ballot `firm`.
fn claim(fake: &Fake, counter: u64, firm: Option<u64>) {
    let firm = firm.map_or("-".to_string(), |firm| ballot(firm, 1));
    fake.store(&name("k", &ballot(counter, 1), &format!(".p{firm}")), b"");
}

/// What the store has as the value of `origin`, which was `sent`.
fn value(fake: &Fake, counter: u64, origin: u128, sent: &[u8], stored: &[u8]) {
    fake.store(&name("k", &ballot(counter, 1), &value_of(origin, sent)), stored);
}

/// How many objects it removes as they are, and how many keys take a ballot.
async fn sweep(fake: &Fake) -> (u64, u64) {
    age(fake, A_DAY_AND_MORE);
    let swept = s3db::arbitration::sweep(&*connect(fake)).await.unwrap();
    assert!(swept.is_complete(), "{swept:?}");
    (swept.removed, swept.settled)
}

/// The listing that confirms a value tells. Left there, one that is garbled would be the value of the key until the next
/// write.
#[tokio::test]
async fn a_value_that_the_store_did_not_keep_is_sent_again() {
    for damage in DAMAGES {
        for times in 1..=3 {
            let fake = start().await;
            let s3 = ready(&fake).await;
            create(&*s3, "k", b"one").await;
            damage(&fake, times);
            let put = s3.put_cas("k", b"second".to_vec(), Some(&md5_of(b"one"))).await;
            assert_eq!(put.unwrap(), Cas::Ok);
            assert_eq!(read(&*connect(&fake), "k").await.as_deref(), Some(&b"second"[..]));
            assert_eq!(values(&fake), [b"second"], "{times} times");
        }
    }
}

/// Nobody can have read anything of it, so its caller is told that nothing was written, and it isn't sent once more. The key
/// has what it had.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_cuts_every_value_short_is_found_out() {
    for before in [None, Some(&b"one"[..])] {
        for is_retried in [false, true] {
            let fake = start().await;
            let mut s3 = ready(&fake).await;
            if let Some(before) = before {
                create(&*s3, "k", before).await;
            }
            if is_retried {
                s3 = Arc::new(retrying(s3));
            }
            cut_values(&fake, 8);
            let put = s3.put_cas("k", b"second".to_vec(), before.map(md5_of).as_deref()).await;
            let error = put.unwrap_err();
            assert!(!deaths::said_by(&error), "{error:#}");
            assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
            assert!(s3db::backend::is_permanent(&error), "{error:#}");
            assert!(format!("{error:#}").contains("3 bytes of 6"), "{error:#}");
            assert_eq!(read(&*connect(&fake), "k").await.as_deref(), before);
        }
    }
}

/// The first one may be on its way, or have been there and gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_sent_before_those_that_were_cut_may_have_been_written() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    create(&*s3, "k", b"one").await;
    fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
    fake.next(&format!("PUT {ROOT}*"), Mishap::CutRequest);
    cut_values(&fake, 7);
    let put = s3.put_cas("k", b"second".to_vec(), Some(&md5_of(b"one"))).await;
    let error = put.unwrap_err();
    assert!(deaths::said_by(&error), "{error:#}");
}

/// That of a creation is a conflict too: nothing tells two creations apart, but this one never was there.
#[tokio::test(flavor = "multi_thread")]
async fn a_creation_cut_short_that_somebody_gets_ahead_of_is_a_conflict() {
    let fake = start().await;
    let (slow, other) = (ready(&fake).await, ready(&fake).await);
    cut_values(&fake, 1);
    let mut claim = fake.hold(&format!("PUT {ROOT}*"));
    let putting = tokio::spawn(async move { slow.put_cas("k", b"value".to_vec(), None).await });
    let sent_again = tokio::time::timeout(Duration::from_secs(20), claim.arrived()).await;
    sent_again.expect("it isn't sent again");
    for (old, new) in [(None, "1"), (Some("1"), "2"), (Some("2"), "3")] {
        let etag = old.map(|old: &str| md5_of(old.as_bytes()));
        let put = other.put_cas("k", new.into(), etag.as_deref()).await.unwrap();
        assert_eq!(put, Cas::Ok);
    }
    claim.release().await;
    assert_eq!(putting.await.unwrap().unwrap(), Cas::Conflict);
    assert_eq!(read(&*other, "k").await.as_deref(), Some(&b"3"[..]));
}

/// What it was to replace is still in the bucket, though the key has what the store made of the new one.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_garbles_every_value_is_found_out() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    create(&*s3, "k", b"one").await;
    garble_values(&fake, 8);
    let put = s3.put_cas("k", b"second".to_vec(), Some(&md5_of(b"one"))).await;
    let error = put.unwrap_err();
    assert!(deaths::said_by(&error), "{error:#}");
    assert!(format!("{error:#}").contains("other bytes"), "{error:#}");
    assert!(values(&fake).contains(&b"one".to_vec()), "{:?}", values(&fake));
}

/// What there is under ballot 1, and above it what the store kept of `value`, whose writer died. Something on the way may
/// also have added to it.
async fn with_a_dead_write(before: Option<&[u8]>, stored: &[u8]) -> Served {
    let fake = start().await;
    fake.store(MARK, MARKED);
    let firm = before.map(|before| {
        claim(&fake, 1, None);
        value(&fake, 1, 1, before, before);
        1
    });
    claim(&fake, 2, firm);
    let replaced = firm.map(u128::from);
    let end = value_of(2, b"value");
    let end = replaced.map_or(end.clone(), |replaced| over(&end, replaced));
    fake.store(&name("k", &ballot(2, 1), &end), stored);
    fake
}

/// It was never written, and nobody is told otherwise.
#[tokio::test]
async fn what_is_left_of_a_value_is_never_the_value() {
    for before in [None, Some(&b"one"[..])] {
        for stored in [&b""[..], b"va", b"value and more"] {
            let case = format!("{before:?}, {stored:?}");
            let prepared = || with_a_dead_write(before, stored);

            let fake = prepared().await;
            let s3 = connect(&fake);
            assert_eq!(read(&*s3, "k").await.as_deref(), before, "{case}");
            let listed = s3.list_prefix("").await.unwrap();
            let expected = before.map(|before| ("k".to_string(), before.len() as u64));
            assert_eq!(listed, Vec::from_iter(expected), "{case}");
            let range = s3.get_range("k", 0, 1).await;
            match before {
                Some(before) => assert_eq!(range.unwrap(), before[..1], "{case}"),
                None => assert_eq!(ErrorKind::of(&range.unwrap_err()), ErrorKind::NotFound, "{case}"),
            }
            for etag in [md5_of(stored), md5_of(b"value")] {
                let put = s3.put_cas("k", b"w".to_vec(), Some(&etag)).await.unwrap();
                assert_eq!(put, Cas::Conflict, "{case}");
                assert_eq!(s3.delete_cas("k", &etag).await.unwrap(), Cas::Conflict, "{case}");
            }

            let put = s3.put_cas("k", b"w".to_vec(), before.map(md5_of).as_deref()).await;
            assert_eq!(put.unwrap(), Cas::Ok, "{case}");
            assert_eq!(values(&fake), [b"w"], "{case}");

            let fake = prepared().await;
            assert_eq!(connect(&fake).delete("k").await.unwrap().confirmed, 1, "{case}");
            assert_eq!(ballots(&fake), Vec::<String>::new(), "{case}");

            let fake = prepared().await;
            sweep(&fake).await;
            assert_eq!(values(&fake), Vec::from_iter(before), "{case}");
            assert_eq!(read(&*connect(&fake), "k").await.as_deref(), before, "{case}");
        }
    }
}

/// Others go on meanwhile as if it hadn't been sent, and so its writer knows that it wasn't there.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_cut_short_that_somebody_gets_ahead_of_is_a_conflict() {
    let fake = start().await;
    let (slow, other) = (ready(&fake).await, ready(&fake).await);
    create(&*other, "k", b"one").await;
    cut_values(&fake, 1);
    // Of the ballot that it takes once it has found out.
    let mut claim = fake.hold(&format!("PUT {ROOT}*"));
    let putting = tokio::spawn(async move { slow.put_cas("k", b"value".to_vec(), Some(&md5_of(b"one"))).await });
    let sent_again = tokio::time::timeout(Duration::from_secs(20), claim.arrived()).await;
    sent_again.expect("it isn't sent again");
    assert_eq!(read(&*other, "k").await.as_deref(), Some(&b"one"[..]));
    let over = other.put_cas("k", b"other".to_vec(), Some(&md5_of(b"one"))).await;
    assert_eq!(over.unwrap(), Cas::Ok);
    claim.release().await;
    assert_eq!(putting.await.unwrap().unwrap(), Cas::Conflict);
    assert_eq!(read(&*other, "k").await.as_deref(), Some(&b"other"[..]));
    assert_eq!(values(&fake), [b"other"]);
}

/// Somebody else has read what there was of it and written over that, before it is sent again. Nothing of it is there any
/// more then, and it isn't written over what came since.
#[tokio::test(flavor = "multi_thread")]
async fn a_garbled_value_that_somebody_replaces_is_not_said_to_be_stored() {
    let fake = start().await;
    let (slow, other) = (ready(&fake).await, ready(&fake).await);
    garble_values(&fake, 1);
    let mut claim = fake.hold(&format!("PUT {ROOT}*"));
    let putting = tokio::spawn(async move { slow.put_cas("k", b"value".to_vec(), None).await });
    let sent_again = tokio::time::timeout(Duration::from_secs(20), claim.arrived()).await;
    sent_again.expect("it isn't sent again");
    let over = other
        .put_cas("k", b"other".to_vec(), Some(&md5_of(&garbled(b"value"))))
        .await;
    assert_eq!(over.unwrap(), Cas::Ok);
    claim.release().await;
    let error = putting.await.unwrap().unwrap_err();
    assert!(deaths::said_by(&error), "{error:#}");
    assert_eq!(read(&*other, "k").await.as_deref(), Some(&b"other"[..]));
}

/// Its writer finds it there finished by somebody else, who copied what there was. It is firm by then, so it is written over
/// as the value of anybody else would be.
#[tokio::test(flavor = "multi_thread")]
async fn a_garbled_value_that_somebody_else_finishes_is_sent_again() {
    let fake = start().await;
    let (slow, other) = (ready(&fake).await, ready(&fake).await);
    garble_values(&fake, 1);
    fake.next("GET ", Mishap::Nothing);
    fake.next("GET ", Mishap::Nothing);
    let mut looks = fake.hold("GET ");
    let putting = tokio::spawn(async move { slow.put_cas("k", b"value".to_vec(), None).await });
    looks.arrived().await;
    claim(&fake, 50, None);
    assert_eq!(read(&*other, "k").await, Some(garbled(b"value")));
    looks.release().await;
    assert_eq!(putting.await.unwrap().unwrap(), Cas::Ok);
    assert_eq!(read(&*connect(&fake), "k").await.as_deref(), Some(&b"value"[..]));
    assert_eq!(values(&fake), [b"value"]);
}

/// The one that it was copied from is good, and is deleted for being below.
#[tokio::test]
async fn a_read_that_finishes_a_value_keeps_the_first_one_if_the_store_did_not_keep_the_copy() {
    for damage in DAMAGES {
        let fake = start().await;
        let s3 = ready(&fake).await;
        create(&*s3, "k", b"value").await;
        // Of a process that died, and so the value isn't known to be firm.
        claim(&fake, 9, None);
        damage(&fake, 1);
        assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"value"[..]));
        assert_eq!(values(&fake), [b"value"]);
    }
}

/// A value under ballot 1, and above it what the store kept of a copy, which whoever was finishing it left there before it
/// died.
async fn with_a_bad_copy(stored: &[u8]) -> Served {
    let fake = start().await;
    fake.store(MARK, MARKED);
    for (counter, stored) in [(1, &b"value"[..]), (2, stored)] {
        claim(&fake, counter, None);
        value(&fake, counter, 1, b"value", stored);
    }
    fake
}

#[tokio::test]
async fn a_bad_copy_that_a_dead_process_left_is_not_the_value() {
    for stored in [&b"va"[..], &garbled(b"value")] {
        let fake = with_a_bad_copy(stored).await;
        assert_eq!(read(&*connect(&fake), "k").await.as_deref(), Some(&b"value"[..]));
        assert_eq!(values(&fake), [b"value"]);

        let fake = with_a_bad_copy(stored).await;
        let listed = connect(&fake).list_prefix("").await.unwrap();
        assert_eq!(listed, [("k".to_string(), 5)]);
        assert_eq!(values(&fake), [b"value"]);

        let fake = with_a_bad_copy(stored).await;
        let s3 = connect(&fake);
        let bad = s3.put_cas("k", b"w".to_vec(), Some(&md5_of(stored))).await.unwrap();
        assert_eq!(bad, Cas::Conflict);
        let put = s3.put_cas("k", b"w".to_vec(), Some(&md5_of(b"value"))).await.unwrap();
        assert_eq!(put, Cas::Ok);
        assert_eq!(values(&fake), [b"w"]);

        let fake = with_a_bad_copy(stored).await;
        sweep(&fake).await;
        assert_eq!(values(&fake), [b"value"]);
    }
}

/// It can't be finished then, and it is all still there for when it can.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_keeps_no_copy_takes_nothing_away() {
    for damage in DAMAGES {
        let fake = with_a_bad_copy(b"va").await;
        let s3 = ready(&fake).await;
        damage(&fake, 8);
        s3.get("k").await.unwrap_err();
        assert!(values(&fake).contains(&b"value".to_vec()), "{:?}", values(&fake));
        assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"value"[..]));
        assert_eq!(values(&fake), [b"value"]);
    }
}

/// Of a value under ballot 1, with the claims of more dead processes above it than a page has room for.
async fn buried() -> Served {
    let fake = start().await;
    fake.page.store(10, Ordering::Relaxed);
    fake.store(MARK, MARKED);
    claim(&fake, 1, None);
    value(&fake, 1, 1, b"value", b"value");
    for counter in 2..27 {
        claim(&fake, counter, None);
    }
    fake
}

/// Whoever copied it knows that there is a good one further down than the page goes.
#[tokio::test]
async fn a_bad_copy_of_a_value_that_is_not_in_the_page_is_copied_again() {
    for damage in DAMAGES {
        let fake = buried().await;
        let s3 = ready(&fake).await;
        damage(&fake, 1);
        assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"value"[..]));
        assert_eq!(values(&fake), [b"value"]);
    }
}

/// Anybody else has to know too, if who copied it died.
#[tokio::test]
async fn part_of_a_copy_does_not_hide_a_value_that_is_not_in_the_page() {
    let prepared = || async {
        let fake = buried().await;
        claim(&fake, 27, None);
        value(&fake, 27, 1, b"value", b"va");
        fake
    };
    let fake = prepared().await;
    assert_eq!(read(&*connect(&fake), "k").await.as_deref(), Some(&b"value"[..]));
    assert_eq!(values(&fake), [b"value"]);

    let fake = prepared().await;
    let listed = connect(&fake).list_prefix("").await.unwrap();
    assert_eq!(listed, [("k".to_string(), 5)]);

    let fake = prepared().await;
    let put = connect(&fake)
        .put_cas("k", b"w".to_vec(), Some(&md5_of(b"value")))
        .await;
    assert_eq!(put.unwrap(), Cas::Ok);
    assert_eq!(values(&fake), [b"w"]);

    let fake = prepared().await;
    assert_eq!(connect(&fake).delete("k").await.unwrap().confirmed, 1);
    assert_eq!(ballots(&fake), Vec::<String>::new());

    let fake = prepared().await;
    sweep(&fake).await;
    assert_eq!(values(&fake), [b"value"]);
    assert_eq!(read(&*connect(&fake), "k").await.as_deref(), Some(&b"value"[..]));
}

/// Its claim names the value below as firm, so nothing else would ever take it away.
#[tokio::test]
async fn part_of_a_value_above_the_last_one_is_swept() {
    let fake = with_a_dead_write(Some(b"one"), b"va").await;
    assert_eq!(sweep(&fake).await, (1, 0));
    assert_eq!(values(&fake), [b"one"]);
    assert_eq!(ballots(&fake).len(), 3, "the claim may be of somebody");
}

/// Whoever named it had seen all of it and may have removed what was below, so it isn't one that never was there. Without
/// an error the key would go back to what it had before, or to nothing.
#[tokio::test]
async fn a_value_that_lost_bytes_once_it_was_firm_is_corrupt() {
    let damaged = |claims: std::ops::Range<u64>| async move {
        let fake = start().await;
        fake.page.store(10, Ordering::Relaxed);
        fake.store(MARK, MARKED);
        claim(&fake, 1, None);
        value(&fake, 1, 1, b"value", b"va");
        for counter in claims {
            claim(&fake, counter, Some(1));
        }
        fake
    };
    for claims in [2..3, 2..27] {
        let fake = damaged(claims).await;
        let s3 = ready(&fake).await;
        for error in [
            s3.get("k").await.unwrap_err(),
            s3.list_prefix("").await.unwrap_err(),
            s3.put_cas("k", b"w".to_vec(), None).await.unwrap_err(),
            s3.delete("k").await.unwrap_err(),
        ] {
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
        }
        assert_eq!(values(&fake), [b"va"]);
    }

    // It is of no use to anybody once there is another above it.
    let fake = damaged(2..3).await;
    value(&fake, 2, 2, b"w", b"w");
    assert_eq!(read(&*connect(&fake), "k").await.as_deref(), Some(&b"w"[..]));
}

/// Nobody copies a value under a name that says that it is longer, or shorter.
#[tokio::test]
async fn copies_of_different_sizes_are_corrupt() {
    for other in [&b"val"[..], b"value and more"] {
        let fake = with_a_bad_copy(b"value").await;
        claim(&fake, 3, None);
        value(&fake, 3, 1, other, other);
        let s3 = connect(&fake);
        for error in [s3.get("k").await.unwrap_err(), s3.list_prefix("").await.unwrap_err()] {
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
        }
    }
}
