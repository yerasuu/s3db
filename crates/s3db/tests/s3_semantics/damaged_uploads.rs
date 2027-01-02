//! Uploads that a server is sent damaged, and says so as if the credential were wrong, and those that it stores as
//! something else than it was sent, and says that all went well.

use super::*;
use s3db::backend::is_permanent;

/// More than is digested on the thread of the caller, and than goes in one part.
const LARGE: usize = 3_000_001;

/// In ASCII, for [`garbled`] to make something else of it.
fn large() -> Vec<u8> {
    (0..LARGE).map(|at| (at / 251 % 128) as u8).collect()
}

fn body_of(fake: &Fake, key: &str) -> Vec<u8> {
    fake.objects.lock().unwrap()[key].0.clone()
}

fn current_etag(fake: &Fake, key: &str) -> String {
    etag(fake.objects.lock().unwrap()[key].1)
}

/// A server whose etags are the MD5 of the body, as those of S3 are if nothing is set up.
async fn with_md5() -> (Served, Arc<dyn Backend>) {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    fake.gives_md5.store(true, Ordering::Relaxed);
    (fake, s3)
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

/// Nor is it a conflict: the key has nothing of anybody else, and who derives its change again would do so from the
/// damaged value.
#[track_caller]
fn assert_not_kept(error: &anyhow::Error) {
    assert_eq!(ErrorKind::of(error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(!is_permanent(error), "{error:#}");
    assert!(format!("{error:#}").contains("other bytes"), "{error:#}");
}

/// The condition of the last `PUT` of `key`.
fn last_if_match(fake: &Fake, key: &str) -> Option<String> {
    let puts = fake.puts.lock().unwrap();
    let (_, headers) = puts.iter().rfind(|(put, _)| put == key).unwrap();
    headers.get("if-match").cloned()
}

fn has_damaged(body: &[u8]) -> Option<String> {
    let digest = md5::Md5::digest(garbled(body));
    let digits: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    Some(format!("\"{digits}\""))
}

#[tokio::test]
async fn a_value_that_the_store_did_not_keep_is_stored_again_over_it() {
    for body in [b"value".to_vec(), large()] {
        let (fake, s3) = with_md5().await;
        fake.next("PUT k", Mishap::Garble);
        assert_eq!(s3.put_cas("k", body.clone(), None).await.unwrap(), Cas::Ok);
        assert!(body_of(&fake, "k") == body);
        assert_eq!(last_if_match(&fake, "k"), has_damaged(&body));

        let other = [&body[..], b"more"].concat();
        let etag = s3.get("k").await.unwrap().1;
        fake.next("PUT k", Mishap::Garble);
        assert_eq!(s3.put_cas("k", other.clone(), etag.as_deref()).await.unwrap(), Cas::Ok);
        assert!(body_of(&fake, "k") == other);
        assert_eq!(last_if_match(&fake, "k"), has_damaged(&other));
        assert_eq!((fake.count("PUT k"), fake.count("GET k")), (4, 1));
    }
}

/// Nobody above sends it again once the store has something of it.
#[tokio::test]
async fn what_replaces_a_damaged_object_is_sent_again_if_it_is_damaged_on_its_way() {
    for refused in [Mishap::Damage, Mishap::Answer(400, "BadDigest")] {
        let (fake, s3) = with_md5().await;
        fake.next("PUT k", Mishap::Garble);
        fake.next("PUT k", refused);
        assert_eq!(s3.put_cas("k", b"value".to_vec(), None).await.unwrap(), Cas::Ok);
        assert_eq!((body_of(&fake, "k"), fake.count("PUT k")), (b"value".to_vec(), 3));
    }
}

/// Between the damaged object and what is to replace it.
#[tokio::test]
async fn a_damaged_object_that_others_have_replaced_or_deleted_is_left_to_them() {
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), b"value").unwrap();
    for is_streamed in [false, cfg!(feature = "streaming")] {
        for (meanwhile, left) in [
            (Mishap::Write(b"other".to_vec()), Some(b"other".to_vec())),
            (Mishap::Vanish, None),
        ] {
            let (fake, s3) = with_md5().await;
            fake.next("PUT k", Mishap::Garble);
            fake.next("PUT k", meanwhile);
            let s3 = retrying(s3);
            let error = match is_streamed {
                true => s3.put_stream("k", source.path()).await.unwrap_err(),
                false => s3.put_cas("k", b"value".to_vec(), None).await.unwrap_err(),
            };
            assert_not_kept(&error);
            let found = fake.objects.lock().unwrap().get("k").map(|(body, _)| body.clone());
            assert_eq!((found, fake.count("PUT k")), (left, 2));
        }
    }
}

/// Whatever the second one fails with, the key had the damaged object.
#[tokio::test]
async fn a_damaged_object_that_cannot_be_replaced_leaves_the_write_in_doubt() {
    for (failure, requests) in [
        (Mishap::Fail, 2),
        (Mishap::LoseReply, 2),
        (Mishap::Answer(403, "AccessDenied"), 2),
    ] {
        let (fake, s3) = with_md5().await;
        fake.next("PUT k", Mishap::Garble);
        fake.next("PUT k", failure);
        assert_not_kept(&retrying(s3).put_cas("k", b"value".to_vec(), None).await.unwrap_err());
        assert_eq!(fake.count("PUT k"), requests);
    }
}

#[tokio::test]
async fn a_value_that_the_store_does_not_keep_twice_is_an_error() {
    for encryption in [None, Some("AES256")] {
        for spoil in [|| Mishap::Garble, || Mishap::StoreHalf] {
            for body in [b"value".to_vec(), large()] {
                let (fake, s3) = with_md5().await;
                *fake.encryption.lock().unwrap() = encryption;
                let s3 = retrying(s3);
                for _ in 0..2 {
                    fake.next("PUT k", spoil());
                }
                assert_not_kept(&s3.put_cas("k", body.clone(), None).await.unwrap_err());
                assert_eq!(fake.count("PUT k"), 2, "it is sent again only once");

                for _ in 0..2 {
                    fake.next("PUT k", spoil());
                }
                let etag = current_etag(&fake, "k");
                let other = [&body[..], b"more"].concat();
                assert_not_kept(&s3.put_cas("k", other.clone(), Some(&etag)).await.unwrap_err());

                let etag = current_etag(&fake, "k");
                assert_eq!(s3.put_cas("k", other.clone(), Some(&etag)).await.unwrap(), Cas::Ok);
                assert!(body_of(&fake, "k") == other);
                assert_eq!(
                    (fake.count("PUT k"), fake.count("GET k"), fake.count("HEAD k")),
                    (5, 0, 0)
                );
            }
        }
    }
}

/// Those of S3 are as long with a KMS, and it says so. A server that doesn't is found out by what it gave the objects that
/// the driver tried it out with.
#[tokio::test]
async fn an_etag_that_is_not_the_md5_says_nothing() {
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), b"value").unwrap();
    for (encryption, since_the_first) in [(None, true), (Some("aws:kms"), true), (Some("aws:kms:dsse"), false)] {
        let (fake, s3) = with_md5().await;
        if !since_the_first {
            assert_eq!(s3.put_cas("first", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
        }
        fake.gives_other_digests.store(true, Ordering::Relaxed);
        *fake.encryption.lock().unwrap() = encryption;
        assert_eq!(s3.put_cas("k", b"value".to_vec(), None).await.unwrap(), Cas::Ok);
        assert_eq!(s3.put_cas("large", large(), None).await.unwrap(), Cas::Ok);
        #[cfg(feature = "streaming")]
        s3.put_stream("streamed", source.path()).await.unwrap();
    }
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_streamed_upload_that_the_store_did_not_keep_is_stored_again_over_it() {
    for body in [b"value".to_vec(), large()] {
        let source = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(source.path(), &body).unwrap();
        let (fake, s3) = with_md5().await;
        fake.next("PUT k", Mishap::Garble);
        s3.put_stream("k", source.path()).await.unwrap();
        assert!(body_of(&fake, "k") == body);
        assert_eq!(
            (fake.count("PUT k"), last_if_match(&fake, "k")),
            (2, has_damaged(&body))
        );

        for _ in 0..2 {
            fake.next("PUT k", Mishap::Garble);
        }
        assert_not_kept(&s3.put_stream("k", source.path()).await.unwrap_err());
        assert_eq!(fake.count("PUT k"), 4);

        // The digest is of the attempt that was stored, and not of those before it.
        fake.next("PUT k", Mishap::Fail);
        s3.put_stream("k", source.path()).await.unwrap();
        assert_eq!(fake.count("PUT k"), 6);
    }
    let empty = tempfile::NamedTempFile::new().unwrap();
    let (_fake, s3) = with_md5().await;
    s3.put_stream("k", empty.path()).await.unwrap();
}

/// The ETags of the server aren't an MD5 here, so only the length tells.
#[cfg(feature = "streaming")]
mod cut_short {
    use super::*;

    fn file(body: &[u8]) -> tempfile::NamedTempFile {
        let source = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(source.path(), body).unwrap();
        source
    }

    #[track_caller]
    fn assert_incomplete(error: &anyhow::Error) {
        assert_eq!(ErrorKind::of(error), ErrorKind::Unconfirmed, "{error:#}");
        assert!(!is_permanent(error), "{error:#}");
        assert!(format!("{error:#}").contains("incomplete upload"), "{error:#}");
    }

    #[tokio::test]
    async fn it_is_stored_again_over_what_was_left_of_it() {
        for body in [b"value".to_vec(), large()] {
            let source = file(&body);
            let (fake, s3) = Fake::start(Endpoint::Aws).await;
            for is_there_before in [false, true] {
                let sent_before = fake.count("PUT k");
                fake.next("PUT k", Mishap::StoreHalf);
                s3.put_stream("k", source.path()).await.unwrap();
                assert!(body_of(&fake, "k") == body, "{is_there_before}");
                assert_eq!(fake.count("PUT k"), sent_before + 2, "{is_there_before}");
            }
        }
    }

    #[tokio::test]
    async fn it_is_sent_again_only_once() {
        let source = file(b"value");
        let (fake, s3) = Fake::start(Endpoint::Aws).await;
        for _ in 0..2 {
            fake.next("PUT k", Mishap::StoreHalf);
        }
        assert_incomplete(&retrying(s3).put_stream("k", source.path()).await.unwrap_err());
        assert_eq!(fake.count("PUT k"), 2);
    }

    /// Before it is looked at, and between that and what is to replace it.
    #[tokio::test]
    async fn what_others_have_written_or_deleted_since_is_left_to_them() {
        let source = file(b"value");
        for (request, meanwhile, left, puts) in [
            (
                "HEAD k",
                Mishap::Write(b"other one".to_vec()),
                Some(b"other one".to_vec()),
                1,
            ),
            (
                "PUT k",
                Mishap::Write(b"other one".to_vec()),
                Some(b"other one".to_vec()),
                2,
            ),
            ("PUT k", Mishap::Vanish, None, 2),
        ] {
            let (fake, s3) = Fake::start(Endpoint::Aws).await;
            fake.next("PUT k", Mishap::StoreHalf);
            if request == "HEAD k" {
                // That of the version to replace.
                fake.next(request, Mishap::Nothing);
            }
            fake.next(request, meanwhile);
            assert_incomplete(&retrying(s3).put_stream("k", source.path()).await.unwrap_err());
            let found = fake.objects.lock().unwrap().get("k").map(|(body, _)| body.clone());
            assert_eq!((found, fake.count("PUT k")), (left, puts));
        }
    }

    /// Nothing says whose it is, or the condition would be ignored.
    #[tokio::test]
    async fn it_is_not_replaced_blindly() {
        let source = file(b"value");
        for (endpoint, has_etag) in [(Endpoint::Aws, false), (Endpoint::IgnoresIfMatch, true)] {
            let (fake, s3) = Fake::start(endpoint).await;
            fake.next("PUT k", Mishap::StoreHalf);
            if !has_etag {
                fake.next("HEAD k", Mishap::Nothing);
                fake.next("HEAD k", Mishap::SayEtag(None));
            }
            assert_incomplete(&retrying(s3).put_stream("k", source.path()).await.unwrap_err());
            assert_eq!(fake.count("PUT k"), 1, "{has_etag}");
        }
    }
}
