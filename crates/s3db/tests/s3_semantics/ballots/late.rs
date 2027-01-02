//! Requests that land long after whoever sent them has gone, after any number of other changes.

use super::*;

const KEY: &str = "k";

/// A write that stops with its claim (`PUT` 0) or its value (`PUT` 1) on the way, and the request that is.
async fn stop_at(fake: &Fake, put: usize, expected: Option<&[u8]>, new: Option<&[u8]>) -> unruly_store::Held {
    let s3 = ready(fake).await;
    for _ in 0..put {
        fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
    }
    let (hold, mut held) = unruly_store::hold();
    fake.next(&format!("PUT {ROOT}*"), Mishap::Hold(hold));
    let (etag, new) = (expected.map(md5_of), new.map(<[u8]>::to_vec));
    let call = tokio::spawn(async move {
        match (new, etag) {
            (Some(new), etag) => s3.put_cas(KEY, new, etag.as_deref()).await,
            (None, etag) => s3.delete_cas(KEY, &etag.unwrap()).await,
        }
    });
    held.arrived().await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    held
}

async fn write(s3: &dyn Backend, expected: Option<&[u8]>, new: Option<&[u8]>) {
    let etag = expected.map(md5_of);
    let written = match new {
        Some(new) => s3.put_cas(KEY, new.to_vec(), etag.as_deref()).await,
        None => s3.delete_cas(KEY, &etag.unwrap()).await,
    };
    assert_eq!(written.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn a_late_claim_or_value_does_not_bring_anything_back() {
    let one = Some(&b"one"[..]);
    let two = Some(&b"two"[..]);
    // What others do before it lands.
    let meanwhile: [&[Option<&[u8]>]; 4] = [&[two], &[None], &[None, one], &[two, None, two]];
    let mut cases = Vec::new();
    for put in [0, 1] {
        for late in [Some(&b"late"[..]), None] {
            cases.extend(meanwhile.map(|changes| (put, late, changes)));
        }
    }
    deaths::each(cases, |(put, late, changes)| async move {
        let case = format!("PUT {put}, {late:?}, {changes:?}");
        let fake = start().await;
        let s3 = ready(&fake).await;
        create(&*s3, KEY, b"one").await;
        let held = stop_at(&fake, put, one, late).await;
        let mut last = one;
        for change in changes {
            write(&*s3, last, *change).await;
            last = *change;
        }
        assert_eq!(held.release().await, 200, "{case}");
        for reader in [s3, connect(&fake)] {
            assert_eq!(read(&*reader, KEY).await.as_deref(), last, "{case}");
            assert_eq!(read(&*reader, KEY).await.as_deref(), last, "{case}");
        }
        let s3 = ready(&fake).await;
        write(&*s3, last, Some(b"end")).await;
        assert_eq!(ballots(&fake).len(), 2, "{case}: {:?}", ballots(&fake));
        write(&*s3, Some(b"end"), None).await;
        assert_eq!(ballots(&fake), Vec::<String>::new(), "{case}");
    })
    .await;
}

/// Step 5 of the protocol: a value is only firm if nobody had taken a higher turn by the time it was stored.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_that_lost_its_turn_while_its_value_was_on_the_way_finds_it_out() {
    for does_other_finish in [false, true] {
        let fake = start().await;
        let (slow, other) = (ready(&fake).await, ready(&fake).await);
        create(&*slow, KEY, b"one").await;
        fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
        let (hold, mut held) = unruly_store::hold();
        fake.next(&format!("PUT {ROOT}*"), Mishap::Hold(hold));
        let etag = md5_of(b"one");
        let expected = etag.clone();
        let call = tokio::spawn(async move { slow.put_cas(KEY, b"slow".to_vec(), Some(&expected)).await });
        held.arrived().await;
        match does_other_finish {
            true => {
                assert_eq!(
                    other.put_cas(KEY, b"other".to_vec(), Some(&etag)).await.unwrap(),
                    Cas::Ok
                );
                assert_eq!(held.release().await, 200);
                // The other one replaced the same, so this one never was there.
                assert_eq!(call.await.unwrap().unwrap(), Cas::Conflict);
                assert_eq!(read(&*other, KEY).await.as_deref(), Some(&b"other"[..]));
            }
            false => {
                // Only its claim, which names what was firm before.
                fake.store(&name(KEY, &ballot(3, 0), &format!(".p{}", ballot(1, 1))), b"");
                assert_eq!(held.release().await, 200);
                assert_eq!(call.await.unwrap().unwrap(), Cas::Ok);
                assert_eq!(read(&*other, KEY).await.as_deref(), Some(&b"slow"[..]));
            }
        }
        // What landed without its claim stays until the next write.
        let last = other.get(KEY).await.unwrap().1.unwrap();
        assert_eq!(other.put_cas(KEY, b"end".to_vec(), Some(&last)).await.unwrap(), Cas::Ok);
        assert_eq!(ballots(&fake).len(), 2, "{:?}", ballots(&fake));
    }
}

/// A3, which rule R is for: the key is back at the version that the write expected, and written again it would be done
/// twice. The last value tells that it was there, unless there have been too many since.
#[tokio::test]
async fn a_write_that_was_replaced_before_it_knew_is_not_repeated() {
    for (is_retried, is_told) in [(false, true), (false, false), (true, true), (true, false)] {
        let fake = start().await;
        let (slow, other) = (ready(&fake).await, ready(&fake).await);
        create(&*other, KEY, b"one").await;
        // The listing after its value is stored.
        for _ in 0..2 {
            fake.next("GET ", Mishap::Nothing);
        }
        let (hold, mut held) = unruly_store::hold();
        fake.next("GET ", Mishap::Hold(hold));
        let call = tokio::spawn(async move {
            let slow: Arc<dyn Backend> = if is_retried { Arc::new(retrying(slow)) } else { slow };
            slow.put_cas(KEY, b"slow".to_vec(), Some(&md5_of(b"one"))).await
        });
        held.arrived().await;
        write(&*other, Some(b"slow"), Some(b"other")).await;
        for _ in 0..if is_told { 0 } else { REMEMBERED } {
            write(&*other, Some(b"other"), Some(b"other")).await;
        }
        write(&*other, Some(b"other"), Some(b"one")).await;
        held.release().await;
        match (call.await.unwrap(), is_told) {
            (Ok(Cas::Ok), true) => {}
            (Err(error), false) if deaths::said_by(&error) => {}
            (said, _) => panic!("{is_told}: {said:?}"),
        }
        assert_eq!(read(&*other, KEY).await.as_deref(), Some(&b"one"[..]));
    }
}

/// Its first value arrives late, and another writer goes over it with what there was before. Meanwhile a reader had finished
/// that one under a ballot between both, so the write finds it there again and sends its value once more, above the other one.
/// To store it over that too would be to do it twice, under a name that nobody takes, as it would be of a write over itself.
#[tokio::test]
async fn a_write_that_was_sent_twice_looks_at_what_went_over_the_first() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    let [created, finished, other] = [(1, 1), (10, 2), (11, 3)].map(|(counter, random)| ballot(counter, random));
    fake.store(&name(KEY, &created, ".p-"), b"");
    fake.store(&name(KEY, &created, &value_of(1, b"one")), b"one");

    let (value, mut late) = unruly_store::hold();
    let (again, mut sent_again) = unruly_store::hold();
    let puts = [
        Mishap::Nothing,
        Mishap::CutAndHold(value),
        Mishap::Nothing,
        Mishap::Hold(again),
    ];
    for mishap in puts {
        fake.next(&format!("PUT {ROOT}*"), mishap);
    }
    // The listing after its value.
    for _ in 0..2 {
        fake.next("GET ", Mishap::Nothing);
    }
    let (look, mut first_look) = unruly_store::hold();
    fake.next("GET ", Mishap::Hold(look));
    let call = tokio::spawn(async move { s3.put_cas(KEY, b"slow".to_vec(), Some(&md5_of(b"one"))).await });
    late.arrived().await;
    first_look.arrived().await;
    fake.store(&name(KEY, &finished, &format!(".p{created}")), b"");
    fake.store(&name(KEY, &finished, &value_of(1, b"one")), b"one");
    fake.store(&name(KEY, &other, ".p-"), b"");
    assert_eq!(late.release().await, 200);
    first_look.release().await;

    sent_again.arrived().await;
    let slow = ballots(&fake)
        .iter()
        .find_map(|name| {
            let (_, end) = name.split_once(&format!(".a{:09x}-", b"slow".len()))?;
            u128::from_str_radix(&end[..32], 16).ok()
        })
        .unwrap();
    let end = over(&over(&value_of(3, b"one"), slow), 1);
    fake.store(&name(KEY, &other, &end), b"one");
    // That one never gets there.
    drop(sent_again);

    assert_eq!(call.await.unwrap().unwrap(), Cas::Ok);
    let left = read(&*connect(&fake), KEY).await;
    assert_eq!(
        left.as_deref(),
        Some(&b"one"[..]),
        "it was written again over what replaced it"
    );
}

/// B9: two that deleted the same key and both clean. The claim of a third is hidden by the deletion of the second, which
/// the first may not take away.
#[tokio::test]
async fn only_who_wrote_a_deletion_takes_it_away() {
    let fake = start().await;
    fake.store(MARK, MARKED);
    let (first, second) = (ballot(1, 1), ballot(3, 3));
    fake.store(&name(KEY, &first, ".p-"), b"");
    fake.store(&name(KEY, &first, &value_of(1, b"v")), b"v");
    // Somebody halfway, whose value may still come.
    fake.store(&name(KEY, &ballot(2, 2), &format!(".p{first}")), b"");
    fake.store(&name(KEY, &second, &format!(".p{first}")), b"");
    fake.store(&name(KEY, &second, &deletion_of(3)), b"");
    let s3 = ready(&fake).await;
    let before = fake.snapshot();
    assert_eq!(read(&*s3, KEY).await, None);
    assert!(fake.snapshot() == before, "a read has nothing to clean");

    // A deletion of its own goes over it first.
    assert_eq!(s3.delete(KEY).await.unwrap().confirmed, 1);
    assert_eq!(fake.count(&format!("PUT {ROOT}")), 2);
    assert_eq!(ballots(&fake), Vec::<String>::new());
    fake.store(&name(KEY, &ballot(2, 2), &value_of(2, b"late")), b"late");
    assert_eq!(read(&*s3, KEY).await, None);
}

/// Until the store has said that all that is below a deletion is gone, it stays.
#[tokio::test]
async fn a_deletion_stays_while_what_is_below_it_may_be_there() {
    for mishap in [Mishap::Answer(403, "AccessDenied"), Mishap::KeepKeys] {
        let fake = start().await;
        let s3 = ready(&fake).await;
        create(&*s3, KEY, b"v").await;
        fake.next("POST *", mishap);
        assert_eq!(s3.delete(KEY).await.unwrap().confirmed, 1);
        assert_eq!(fake.count("POST "), 1);
        assert_eq!(ballots(&fake).len(), 4, "{:?}", ballots(&fake));
        assert_eq!(read(&*connect(&fake), KEY).await, None);
        create(&*s3, KEY, b"w").await;
        assert_eq!(ballots(&fake).len(), 2);
    }
}

/// Limit B1: it is what the whole protocol rests on, and nobody can notice it. This says what it costs, for whoever
/// considers a store whose listings aren't consistent.
#[tokio::test]
async fn listings_that_are_late_for_one_writer_lose_a_confirmed_write() {
    let fake = start().await;
    let (one, other) = (ready(&fake).await, ready(&fake).await);
    create(&*one, KEY, b"v").await;
    let etag = md5_of(b"v");
    let before = ballots(&fake);
    fake.next("POST *", Mishap::Answer(403, "AccessDenied"));
    assert_eq!(one.put_cas(KEY, b"one".to_vec(), Some(&etag)).await.unwrap(), Cas::Ok);
    let missing: Vec<String> = ballots(&fake)
        .into_iter()
        .filter(|name| !before.contains(name))
        .collect();
    for _ in 0..3 {
        fake.next("GET ", Mishap::ListWithout(missing.clone()));
    }
    let written = other.put_cas(KEY, b"other".to_vec(), Some(&etag)).await.unwrap();
    assert_eq!(written, Cas::Ok, "both replaced the same version");
}
