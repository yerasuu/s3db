//! What is damaged on its way to the store, which compares it with the `Content-MD5` that it comes with and stores nothing
//! then, as MEGA S4 was seen to do (`docs/measurements-s3.md`).

use super::*;

/// The next values that are sent to a key, and not its claims, which have nothing that could be damaged.
fn damage_values(fake: &Fake, times: usize) {
    for _ in 0..times {
        fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
        fake.next(&format!("PUT {ROOT}*"), Mishap::Damage);
    }
}

/// R2 has been seen to refuse a request with two checksums, and MEGA S4 takes no notice of a CRC32 in a header.
#[tokio::test]
async fn all_that_is_stored_goes_with_its_md5_and_no_other_checksum() {
    let fake = start().await;
    let s3 = connect(&fake);
    create(&*s3, "k", b"value").await;
    assert_eq!(s3.delete("k").await.unwrap().confirmed, 1);
    #[cfg(feature = "streaming")]
    {
        let source = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(source.path(), vec![b'v'; 600_000]).unwrap();
        s3.put_stream("k", source.path()).await.unwrap();
    }
    let puts = std::mem::take(&mut *fake.puts.lock().unwrap());
    let is_copy = |headers: &BTreeMap<String, String>| headers.contains_key("x-amz-copy-source");
    let stored: Vec<_> = puts.iter().filter(|(_, headers)| !is_copy(headers)).collect();
    for kind in [".conf/s3-delete-probe/", MARK, ROOT] {
        assert!(stored.iter().any(|(key, _)| key.starts_with(kind)), "{kind}");
    }
    #[cfg(feature = "streaming")]
    assert!(stored.iter().any(|(key, _)| key.starts_with(UPLOADS)));
    for (key, headers) in stored {
        // That it is the right one the fake has seen to.
        assert!(headers.contains_key("content-md5"), "{key}: {headers:?}");
        let other = |name: &&String| {
            name.starts_with("x-amz-checksum-") || ["x-amz-sdk-checksum-algorithm", "x-amz-trailer"].contains(&&***name)
        };
        assert_eq!(headers.keys().find(other), None, "{key}");
    }
}

#[tokio::test]
async fn a_value_that_arrives_damaged_is_sent_again() {
    for before in [None, Some(&b"one"[..])] {
        for times in 1..=3 {
            let fake = start().await;
            let s3 = ready(&fake).await;
            if let Some(before) = before {
                create(&*s3, "k", before).await;
            }
            damage_values(&fake, times);
            let put = s3.put_cas("k", b"second".to_vec(), before.map(md5_of).as_deref()).await;
            assert_eq!(put.unwrap(), Cas::Ok);
            assert_eq!(read(&*connect(&fake), "k").await.as_deref(), Some(&b"second"[..]));
            assert_eq!(ballots(&fake).len(), 2, "{times} times");
        }
    }
}

/// Nothing of it was ever stored, so there is no doubt of that either.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_that_always_arrives_damaged_was_not_written() {
    for before in [None, Some(&b"one"[..])] {
        let fake = start().await;
        let s3 = ready(&fake).await;
        if let Some(before) = before {
            create(&*s3, "k", before).await;
        }
        damage_values(&fake, 8);
        let put = s3.put_cas("k", b"second".to_vec(), before.map(md5_of).as_deref()).await;
        let error = put.unwrap_err();
        assert!(!deaths::said_by(&error), "{error:#}");
        assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
        assert!(format!("{error:#}").contains("damaged on its way"), "{error:#}");
        assert_eq!(read(&*connect(&fake), "k").await.as_deref(), before);
    }
}

/// Of two that create a key nothing in the bucket tells whether the one that isn't there ever was. Its writer knows.
#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_value_that_somebody_gets_ahead_of_is_a_conflict() {
    let fake = start().await;
    let (slow, other) = (ready(&fake).await, ready(&fake).await);
    damage_values(&fake, 1);
    // Of the ballot that it takes once it has been told.
    let mut claim = fake.hold(&format!("PUT {ROOT}*"));
    let putting = tokio::spawn(async move { slow.put_cas("k", b"value".to_vec(), None).await });
    let sent_again = tokio::time::timeout(Duration::from_secs(20), claim.arrived()).await;
    sent_again.expect("it isn't sent again");
    create(&*other, "k", b"other").await;
    claim.release().await;
    assert_eq!(putting.await.unwrap().unwrap(), Cas::Conflict);
    assert_eq!(read(&*other, "k").await.as_deref(), Some(&b"other"[..]));
}

/// What the store had garbled stays what the call has there, also if what is to replace it arrives damaged.
#[tokio::test]
async fn a_damaged_value_does_not_hide_that_an_earlier_one_was_stored() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
    fake.next(&format!("PUT {ROOT}*"), Mishap::Garble);
    damage_values(&fake, 1);
    create(&*s3, "k", b"value").await;
    assert_eq!(read(&*connect(&fake), "k").await.as_deref(), Some(&b"value"[..]));
    assert_eq!(ballots(&fake).len(), 2);

    fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
    fake.next(&format!("PUT {ROOT}*"), Mishap::Garble);
    damage_values(&fake, 7);
    let put = s3.put_cas("k", b"second".to_vec(), Some(&md5_of(b"value"))).await;
    let error = put.unwrap_err();
    assert!(deaths::said_by(&error), "{error:#}");
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_file_that_arrives_damaged_is_uploaded_again() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), b"value").unwrap();
    for _ in 0..2 {
        fake.next(&format!("PUT {UPLOADS}*"), Mishap::Damage);
    }
    s3.put_stream("k", source.path()).await.unwrap();
    assert_eq!(read(&*connect(&fake), "k").await.as_deref(), Some(&b"value"[..]));
    assert_eq!(uploads(&fake), Vec::<String>::new());
}

const WRONG_SIGNATURE: Mishap = Mishap::Answer(403, "SignatureDoesNotMatch");

/// A server that looks at the signature first says so of a damaged body, as MEGA S4 does without a `Content-MD5`. The same
/// ballot still counts, as nothing of it was stored.
#[tokio::test]
async fn what_is_refused_for_its_signature_is_sent_once_more() {
    // The claim, or the value.
    for earlier in 0..2 {
        let fake = start().await;
        let s3 = ready(&fake).await;
        for _ in 0..earlier {
            fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
        }
        fake.next(&format!("PUT {ROOT}*"), WRONG_SIGNATURE);
        create(&*s3, "k", b"value").await;
        assert_eq!(requests(&fake), sent(3, 0, 3, 0), "{earlier}");
        assert_eq!(read(&*connect(&fake), "k").await.as_deref(), Some(&b"value"[..]));
    }
}

/// The first writes of a backend, and the batch deletes that take away what is of no more use.
#[tokio::test]
async fn what_a_backend_begins_and_ends_with_is_sent_once_more_too() {
    for request in ["PUT .conf/s3-delete-probe/*", &format!("PUT {MARK}"), "POST *"] {
        let fake = start().await;
        fake.next(request, WRONG_SIGNATURE);
        let s3 = connect(&fake);
        create(&*s3, "k", b"value").await;
        assert_eq!(read(&*s3, "k").await.as_deref(), Some(&b"value"[..]), "{request}");
        let objects = fake.keys();
        assert_eq!(objects.len(), 3, "{request}: {objects:?}");
    }
}

/// It is a permanent error and not one of a store that others keep busy, after which nothing was written.
#[tokio::test]
async fn a_credential_that_stops_being_right_is_a_permanent_error_after_two_requests() {
    // The claim, or the value.
    for earlier in 0..2 {
        let fake = start().await;
        let s3 = retrying(ready(&fake).await);
        for _ in 0..earlier {
            fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
        }
        for _ in 0..2 {
            fake.next(&format!("PUT {ROOT}*"), WRONG_SIGNATURE);
        }
        let error = s3.put_cas("k", b"value".to_vec(), None).await.unwrap_err();
        assert!(s3db::backend::is_permanent(&error), "{error:#}");
        assert!(!deaths::said_by(&error), "{error:#}");
        assert_eq!(fake.count(&format!("PUT {ROOT}")), earlier + 2);
        assert_eq!(read(&*connect(&fake), "k").await, None);
    }
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_file_refused_for_its_signature_is_uploaded_once_more() {
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), vec![b'v'; 600_000]).unwrap();
    for (times, is_stored) in [(1, true), (2, false)] {
        let fake = start().await;
        let s3 = ready(&fake).await;
        for _ in 0..times {
            fake.next(&format!("PUT {UPLOADS}*"), WRONG_SIGNATURE);
        }
        let uploaded = s3.put_stream("k", source.path()).await;
        assert_eq!(uploaded.is_ok(), is_stored, "{uploaded:?}");
        assert_eq!(fake.count(&format!("PUT {UPLOADS}")), 2);
        assert_eq!(read(&*connect(&fake), "k").await.is_some(), is_stored);
        assert_eq!(uploads(&fake), Vec::<String>::new());
    }
}
