//! Uploads that a server is sent damaged, and says so as if the credential were wrong.

use super::*;
use s3db::backend::is_permanent;

/// More than goes in one part.
#[cfg(feature = "streaming")]
const LARGE: usize = 3_000_001;

#[cfg(feature = "streaming")]
fn large() -> Vec<u8> {
    (0..LARGE).map(|at| (at / 251) as u8).collect()
}

fn body_of(fake: &Fake, key: &str) -> Vec<u8> {
    fake.objects.lock().unwrap()[key].0.clone()
}

fn current_etag(fake: &Fake, key: &str) -> String {
    etag(fake.objects.lock().unwrap()[key].1)
}

/// By the driver itself, as nobody above goes on after a permanent error.
#[tokio::test]
async fn an_upload_refused_for_its_signature_is_sent_once_more() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    fake.next("PUT k", Mishap::Damage);
    assert_eq!(s3.put_cas("k", b"one".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!((body_of(&fake, "k"), fake.count("PUT k")), (b"one".to_vec(), 2));

    fake.next("PUT k", Mishap::Damage);
    let replaced = s3.put_cas("k", b"two".to_vec(), Some(&current_etag(&fake, "k"))).await;
    assert_eq!(replaced.unwrap(), Cas::Ok);
    assert_eq!((body_of(&fake, "k"), fake.count("PUT k")), (b"two".to_vec(), 4));
}

/// The first writes of a backend are those that try out what the endpoint does.
#[tokio::test]
async fn a_probe_refused_for_its_signature_is_sent_once_more() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    fake.next(&format!("PUT {PUT_PROBE}*"), Mishap::Damage);
    assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
}

/// The condition still goes with the second one: somebody else may have been faster.
#[tokio::test]
async fn an_upload_sent_once_more_replaces_nothing_of_others() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    fake.next("PUT k", Mishap::Damage);
    fake.next("PUT k", Mishap::Write(b"other".to_vec()));
    assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Conflict);
    assert_eq!(body_of(&fake, "k"), b"other");
}

/// What a wrong credential gets is the same, and it must neither be asked for ever nor be taken for a write in doubt.
#[tokio::test]
async fn a_wrong_credential_is_a_permanent_error_after_two_requests() {
    let (fake, s3) = Fake::start(Endpoint::Fails(403, "SignatureDoesNotMatch")).await;
    let error = retrying(s3).put_cas("k", b"v".to_vec(), None).await.unwrap_err();
    assert!(is_permanent(&error), "{error:#}");
    assert_eq!((fake.count("PUT"), fake.count("PUT k")), (2, 0));

    // One that stops being right.
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let s3 = retrying(s3);
    assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    for request in ["PUT k2", "PUT k2", "POST *", "POST *"] {
        fake.next(request, Mishap::Answer(403, "SignatureDoesNotMatch"));
    }
    let error = s3.put_cas("k2", b"v".to_vec(), None).await.unwrap_err();
    assert!(is_permanent(&error), "{error:#}");
    assert_eq!(fake.count("PUT k2"), 2);
    let error = s3.delete_many(&["k".to_string()]).await.unwrap_err();
    assert!(is_permanent(&error), "{error:#}");
    assert_eq!((fake.count("POST"), fake.keys()), (2, vec!["k".to_string()]));
}

#[tokio::test]
async fn a_batch_delete_refused_for_its_signature_is_sent_once_more() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    fake.store("k", b"v");
    fake.next("POST *", Mishap::Damage);
    let deleted = s3.delete_many(&["k".to_string()]).await.unwrap();
    assert_eq!((deleted.confirmed, fake.count("POST")), (1, 2));
    assert!(fake.keys().is_empty());
}

/// The earlier attempt may have deleted them, whatever the last one is refused for.
#[tokio::test]
async fn a_batch_delete_refused_for_its_signature_after_an_unanswered_one_is_in_doubt() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    fake.store("k", b"v");
    fake.next("POST *", Mishap::LoseReply);
    for _ in 0..2 {
        fake.next("POST *", Mishap::Answer(403, "SignatureDoesNotMatch"));
    }
    let error = s3.delete_many(&["k".to_string()]).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(!is_permanent(&error), "{error:#}");
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_streamed_upload_refused_for_its_signature_is_sent_once_more() {
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), large()).unwrap();
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    fake.next("PUT k", Mishap::Damage);
    s3.put_stream("k", source.path()).await.unwrap();
    assert!(fake.objects.lock().unwrap().contains_key("k"));
    assert_eq!(fake.count("PUT k"), 2);

    for _ in 0..3 {
        fake.next("PUT k", Mishap::Answer(403, "SignatureDoesNotMatch"));
    }
    let error = s3.put_stream("k", source.path()).await.unwrap_err();
    assert!(format!("{error:#}").contains("SignatureDoesNotMatch"), "{error:#}");
    assert_eq!(fake.count("PUT k"), 4);
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_streamed_upload_that_another_checksum_turns_down_is_sent_again() {
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), b"value").unwrap();
    for code in ["XAmzContentSHA256Mismatch", "XAmzContentChecksumMismatch"] {
        let (fake, s3) = Fake::start(Endpoint::Aws).await;
        fake.next("PUT k", Mishap::Answer(400, code));
        s3.put_stream("k", source.path()).await.unwrap();
        assert_eq!(fake.count("PUT k"), 2, "{code}");
    }
}
