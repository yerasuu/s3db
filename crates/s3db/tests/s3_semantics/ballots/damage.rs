//! What somebody else left under the names of a key, or broke. The key can't be used then, and says why; none of it is
//! passed over, as it may be of a later version and hold the value.

use super::*;

/// The mark, a value of `k` under ballot 2 and the object `extra`.
async fn with(extra: &str, body: &[u8]) -> (Arc<Fake>, Arc<dyn Backend>) {
    let fake = start().await;
    fake.store(MARK, MARKED);
    fake.store(&name("k", &ballot(2, 2), ".p-"), b"");
    fake.store(&name("k", &ballot(2, 2), &of('a', 2)), b"v");
    let s3 = ready(&fake).await;
    fake.store(extra, body);
    fake.seen.lock().unwrap().clear();
    (fake, s3)
}

/// Every call for the key is `Corrupt` after one listing, and nothing is changed.
async fn is_corrupt(extra: &str, body: &[u8]) {
    let (fake, s3) = with(extra, body).await;
    let before = fake.snapshot();
    let current = md5_of(b"v");
    let retried = retrying(Arc::clone(&s3));
    for backend in [&*s3, &retried] {
        let errors = [
            backend.get("k").await.unwrap_err(),
            backend.get_range("k", 0, 1).await.unwrap_err(),
            backend.put_cas("k", b"w".to_vec(), Some(&current)).await.unwrap_err(),
            backend.put_cas("k", b"w".to_vec(), None).await.unwrap_err(),
            backend.delete_cas("k", &current).await.unwrap_err(),
            backend.delete("k").await.unwrap_err(),
        ];
        for error in errors {
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{extra}: {error:#}");
        }
        assert_eq!(requests(&fake), sent(6, 0, 0, 0), "{extra}");
    }
    assert!(fake.snapshot() == before, "{extra}");
    // It says nothing of the other keys.
    create(&*s3, "other", b"v").await;
    assert_eq!(read(&*s3, "other").await.as_deref(), Some(&b"v"[..]));
}

#[tokio::test]
async fn a_name_that_is_not_one_makes_its_key_corrupt() {
    let good = ballot(3, 3);
    let (inverted, random) = good.split_once('-').unwrap();
    let origin = of('a', 3);
    let ends = [
        // Nothing, or not all of it.
        String::new(),
        good.clone(),
        format!("{good}."),
        format!("{good}.p"),
        format!("{good}.a"),
        format!("{good}.a{}", &origin[3..]),
        format!("{inverted}{random}{origin}"),
        format!("{inverted}-{}{origin}", &random[1..]),
        format!("{}-{random}{origin}", &inverted[1..]),
        format!("-{origin}"),
        // More than it.
        format!("{good}{origin}0"),
        format!("{good}{origin}/"),
        format!("{good}{origin}.p-"),
        format!("{good}.p--"),
        format!("{good}.p-.p-"),
        format!("0{good}{origin}"),
        format!(" {good}{origin}"),
        // Other ways of writing the same number, and things that aren't one.
        format!("{good}{}", origin.replace(".a0", ".a+")),
        format!("{}{origin}", good.replace("-0", "-+")),
        format!("{}{origin}", good.to_uppercase()),
        format!("{good}.a{}", "G".repeat(32)),
        format!("{good}.a{}A", &origin[3..]),
        format!("{good}.a{}ñ", &origin[4..]),
        // Parts that there aren't in this version.
        format!("{good}.b{}", &origin[2..]),
        format!("{good}.A{}", &origin[2..]),
        format!("{good}.ñ{}", &origin[2..]),
        format!("{good}.d-"),
        // A counter of none, and those that nobody can get past.
        format!("{}{origin}", ballot(0, 3)),
        format!("{}{origin}", ballot((1 << 48) + 1, 3)),
        format!("{}{origin}", ballot(u64::MAX, 3)),
        // A claim can't have seen its own ballot firm, nor a higher one.
        format!("{good}.p{good}"),
        format!("{good}.p{}", ballot(4, 1)),
        format!("{good}.p{}", ballot(3, 1)),
        format!("{good}.p{}", ballot(0, 1)),
        format!("{good}.p{}", &ballot(1, 1)[1..]),
    ];
    deaths::each(ends.to_vec(), |end| async move {
        is_corrupt(&format!("{ROOT}k!{end}"), b"").await;
    })
    .await;
}

#[tokio::test]
async fn objects_that_do_not_go_together_make_their_key_corrupt() {
    let of_two = |part: &str| name("k", &ballot(2, 2), part);
    let (a_claim, a_deletion) = (name("k", &ballot(3, 3), ".p-"), name("k", &ballot(3, 3), &of('d', 3)));
    let extras = [
        // One ballot used twice.
        (of_two(&of('a', 3)), &b"w"[..]),
        (of_two(&of('d', 2)), b""),
        (of_two(&format!(".p{}", ballot(1, 1))), b""),
        // What has to be empty.
        (a_claim, b"x"),
        (a_deletion, b"x"),
    ];
    deaths::each(extras.to_vec(), |(extra, body)| async move {
        is_corrupt(&extra, body).await
    })
    .await;
}

/// Names of other keys, which aren't for this one to read.
#[tokio::test]
async fn the_objects_of_a_key_with_a_longer_name_are_not_its_own() {
    for other in ["k!", "k\"", "kk!x", "k/!x", "K!x"] {
        let (_, s3) = with(&format!("{ROOT}{}", other.replacen("k!", "k \"!", 1)), b"x").await;
        assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"v"[..]), "{other}");
    }
}

/// The last counter there is can still be read, and deleted only by whoever has a higher one.
#[tokio::test]
async fn a_key_out_of_ballots_says_so() {
    let fake = start().await;
    fake.store(MARK, MARKED);
    fake.store(&name("k", &ballot(1 << 48, 2), ".p-"), b"");
    fake.store(&name("k", &ballot(1 << 48, 2), &of('a', 2)), b"v");
    let s3 = ready(&fake).await;
    assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"v"[..]));
    let error = s3.put_cas("k", b"w".to_vec(), Some(&md5_of(b"v"))).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"v"[..]));
}

/// Section 10: it was cleaned since.
#[tokio::test]
async fn a_claim_can_name_a_ballot_that_is_gone() {
    let (fake, s3) = with(&name("k", &ballot(3, 3), &format!(".p{}", ballot(1, 1))), b"").await;
    // Nobody knows whether the value under ballot 2 was seen by the claim above it, so it is written again.
    assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"v"[..]));
    assert_eq!(ballots(&fake).len(), 2);
}

/// Rule V: it landed after its claim was removed, so it was never the value, whatever its ballot.
#[tokio::test]
async fn a_value_without_its_claim_does_not_count_and_goes_with_the_next_write() {
    for (counter, kind) in [(1, 'a'), (3, 'a'), (1 << 40, 'a'), (3, 'd'), (1 << 40, 'd')] {
        let (fake, s3) = with(
            &name("k", &ballot(counter, 7), &of(kind, 7)),
            if kind == 'a' { b"x" } else { b"" },
        )
        .await;
        assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"v"[..]), "{counter} {kind}");
        assert_eq!(requests(&fake), sent(1, 1, 0, 0));
        let put = s3.put_cas("k", b"w".to_vec(), Some(&md5_of(b"v"))).await.unwrap();
        assert_eq!(put, Cas::Ok);
        assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"w"[..]), "{counter} {kind}");
        assert_eq!(ballots(&fake).len(), 2, "{counter} {kind}: {:?}", ballots(&fake));
    }
}

/// With nothing else there, the key is absent, and its deletion leaves nothing of it.
#[tokio::test]
async fn a_value_without_its_claim_is_deleted_with_an_absent_key() {
    let fake = start().await;
    fake.store(MARK, MARKED);
    fake.store(&name("k", &ballot(5, 5), &of('a', 5)), b"personal");
    let s3 = ready(&fake).await;
    assert_eq!(read(&*s3, "k").await, None);
    assert_eq!(s3.delete("k").await.unwrap().confirmed, 1);
    assert_eq!(ballots(&fake), Vec::<String>::new());
}

/// Each claim that was given up takes room in the page that a key has to fit in.
#[tokio::test]
async fn a_key_with_abandoned_claims_works_until_its_value_is_out_of_the_page() {
    let fake = start().await;
    fake.page.store(10, Ordering::Relaxed);
    fake.store(MARK, MARKED);
    fake.store(&name("k", &ballot(1, 1), ".p-"), b"");
    fake.store(&name("k", &ballot(1, 1), &of('a', 1)), b"v");
    let abandon = |counter: u64| fake.store(&name("k", &ballot(counter, 1), &format!(".p{}", ballot(1, 1))), b"");
    for counter in 2..=7 {
        abandon(counter);
    }
    let s3 = ready(&fake).await;
    assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"v"[..]));
    assert_eq!(
        s3.put_cas("k", b"w".to_vec(), Some(&md5_of(b"v"))).await.unwrap(),
        Cas::Ok
    );
    assert_eq!(ballots(&fake).len(), 2, "{:?}", ballots(&fake));

    for counter in 9..=20 {
        fake.store(&name("k", &ballot(counter, 1), ".p-"), b"");
    }
    let before = fake.snapshot();
    let error = s3.get("k").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(format!("{error:#}").contains("abandoned"), "{error:#}");
    assert!(s3.put_cas("k", b"x".to_vec(), None).await.is_err());
    assert!(s3.delete_cas("k", &md5_of(b"w")).await.is_err());
    assert!(fake.snapshot() == before, "what can't be seen isn't taken for absent");
}

/// More than a page below a deletion: if it went before all of them, an older value would be back.
#[tokio::test]
async fn a_deletion_goes_last_however_many_there_are_below_it() {
    let prepared = || async {
        let fake = start().await;
        fake.page.store(10, Ordering::Relaxed);
        fake.store(MARK, MARKED);
        for counter in 1..=40 {
            fake.store(&name("k", &ballot(counter, 1), ".p-"), b"");
            fake.store(&name("k", &ballot(counter, 1), &of('a', counter.into())), b"v");
        }
        let s3 = ready(&fake).await;
        (fake, s3)
    };
    let (fake, s3) = prepared().await;
    assert_eq!(s3.delete("k").await.unwrap().confirmed, 1);
    assert_eq!(ballots(&fake), Vec::<String>::new());
    // Its process dies at each batch.
    for at in 0..fake.count("POST ") {
        let (fake, s3) = prepared().await;
        for _ in 0..at {
            fake.next("POST *", Mishap::Nothing);
        }
        let (hold, mut held) = unruly_store::hold();
        fake.next("POST *", Mishap::Hold(hold));
        let call = tokio::spawn(async move { s3.delete("k").await.map(|_| ()) });
        held.arrived().await;
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
        drop(held);
        assert_eq!(read(&*connect(&fake), "k").await, None, "{at}");
    }
}

/// Somebody replaced the value with another under the same name, which this crate never does.
#[tokio::test]
async fn a_body_that_is_not_the_one_listed_is_corrupt() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    create(&*s3, "k", b"one").await;
    let listed = fake.snapshot();
    let value = ballots(&fake).remove(0);
    for body in [&b"two"[..], b"longer"] {
        fake.store(&value, body);
        fake.next("GET ", Mishap::ListAsOf(listed.clone()));
        let error = s3.get("k").await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    }
}

/// Errors go to logs, and a key can be personal data.
#[tokio::test]
async fn no_error_quotes_a_key() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    let key = "users/ana@example.com";
    let mut errors = vec![s3.get_range(key, 0, 1).await.unwrap_err()];
    create(&*s3, key, b"v").await;
    errors.push(s3.get_range(key, 0, 5).await.unwrap_err());
    for mishap in [
        Mishap::Answer(403, "AccessDenied"),
        Mishap::Answer(400, "InvalidArgument"),
    ] {
        fake.next("PUT *", mishap);
        errors.push(s3.put_cas(key, b"w".to_vec(), Some(&md5_of(b"v"))).await.unwrap_err());
    }
    for request in ["GET ", "GET .*"] {
        fake.next(request, Mishap::Answer(403, "AccessDenied"));
        errors.push(s3.get(key).await.unwrap_err());
    }
    fake.store(&format!("{ROOT}{key}!x"), b"");
    errors.push(s3.get(key).await.unwrap_err());
    for error in errors {
        assert!(!format!("{error:#} {error:?}").contains("ana@example.com"), "{error:#}");
    }
}
