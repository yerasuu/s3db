//! Writes that some MinIO versions turn down because of how keys lie over one another: to a key
//! that the store has a directory at, with `409` or `400 XMinioObjectExistsAsDirectory`, and to one below
//! an object, with `400 XMinioParentIsObject`.

use super::*;

const BELOW: &str = "data/par/kid";
const KEY: &str = "data/par";
/// Older versions answer the first, newer ones the second.
const STATUSES: [u16; 2] = [409, 400];

/// A 409 is otherwise retried, and this one would be for as long as the other object is there.
#[tokio::test]
async fn a_write_where_the_store_has_a_directory_is_refused_at_once() {
    for status in STATUSES {
        for expected_etag in [None, Some("\"v1\"")] {
            let (fake, s3) = Fake::start(Endpoint::KeepsDirectories(status)).await;
            fake.store(BELOW, b"below");
            // Or the update would be turned down for the object that isn't there.
            if expected_etag.is_some() {
                fake.store(KEY, b"v");
            }
            let current = expected_etag.map(|_| etag(2));

            let put = retrying(s3).put_cas(KEY, b"w".to_vec(), current.as_deref()).await;

            let error = put.unwrap_err();
            assert!(s3db::backend::is_permanent(&error), "{error:#}");
            assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
            assert_eq!(fake.count(&format!("PUT {KEY}")), 1);
        }
    }
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn an_upload_where_the_store_has_a_directory_is_refused() {
    for status in STATUSES {
        let (fake, s3) = Fake::start(Endpoint::KeepsDirectories(status)).await;
        fake.store(BELOW, b"below");
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::write(&source, b"w").unwrap();

        let error = retrying(s3).put_stream(KEY, &source).await.unwrap_err();

        assert!(s3db::backend::is_permanent(&error), "{error:#}");
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    }
}

/// The directory goes with what is in it, so the write is still owed.
#[tokio::test]
async fn a_queued_write_where_the_store_has_a_directory_lands_once_that_is_gone() {
    for status in STATUSES {
        let (fake, s3) = Fake::start(Endpoint::KeepsDirectories(status)).await;
        fake.store(BELOW, b"below");
        let dir = tempfile::tempdir().unwrap();
        let stack = spooling(Arc::clone(&s3), dir.path());
        let spool = stack.spool.unwrap();
        spool.enqueue(KEY, b"w".to_vec(), None).await.unwrap();

        let report = spool.recover_pending().await.unwrap();
        assert_eq!((report.still_pending, report.set_aside), (1, 0));

        assert_eq!(s3.delete(BELOW).await.unwrap().confirmed, 1);
        let report = spool.recover_pending().await.unwrap();
        assert_eq!((report.resolved, report.still_pending), (1, 0));
        assert_eq!(fake.keys(), [KEY]);
    }
}

/// Nothing can name the parts of a manifest that the store has turned down.
#[tokio::test]
async fn a_refused_blob_leaves_no_parts_behind() {
    for status in STATUSES {
        const FILES: Blob = Blob::new("files");
        let (fake, s3) = Fake::start(Endpoint::KeepsDirectories(status)).await;
        // Where the manifest of `a` goes.
        let manifest = "files/a.json";
        fake.store(&format!("{manifest}/kid"), b"below");

        let put = FILES.put(&*s3, &cipher(), "a", b"body", None).await;

        let error = put.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        assert_eq!(fake.count(&format!("PUT {manifest}")), 1);
        let parts: Vec<String> = fake.keys().into_iter().filter(|key| key.contains("/.parts/")).collect();
        assert_eq!(parts, Vec::<String>::new());
    }
}

const ABOVE: &str = "data/par";
const UNDER: &str = "data/par/sub/kid";

#[tokio::test]
async fn a_write_below_an_object_is_refused_as_a_clash() {
    for expected_etag in [None, Some("\"v1\"")] {
        let (fake, s3) = Fake::start(Endpoint::KeepsParents).await;
        fake.store(ABOVE, b"above");

        let put = retrying(s3).put_cas(UNDER, b"w".to_vec(), expected_etag).await;

        let error = put.unwrap_err();
        assert!(s3db::backend::is_permanent(&error), "{error:#}");
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        assert_eq!(fake.count(&format!("PUT {UNDER}")), 1);
    }
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn an_upload_below_an_object_is_refused() {
    let (fake, s3) = Fake::start(Endpoint::KeepsParents).await;
    fake.store(ABOVE, b"above");
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    std::fs::write(&source, b"w").unwrap();

    let error = retrying(s3).put_stream(UNDER, &source).await.unwrap_err();

    assert!(s3db::backend::is_permanent(&error), "{error:#}");
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
}

/// The object can be deleted, so the write is still owed rather than set aside.
#[tokio::test]
async fn a_queued_write_below_an_object_lands_once_that_is_gone() {
    let (fake, s3) = Fake::start(Endpoint::KeepsParents).await;
    fake.store(ABOVE, b"above");
    let dir = tempfile::tempdir().unwrap();
    let stack = spooling(Arc::clone(&s3), dir.path());
    let spool = stack.spool.unwrap();
    spool.enqueue(UNDER, b"w".to_vec(), None).await.unwrap();

    let report = spool.recover_pending().await.unwrap();
    assert_eq!((report.still_pending, report.set_aside), (1, 0));

    assert_eq!(s3.delete(ABOVE).await.unwrap().confirmed, 1);
    let report = spool.recover_pending().await.unwrap();
    assert_eq!((report.resolved, report.still_pending), (1, 0));
    assert_eq!(fake.keys(), [UNDER]);
}

/// The parts of `a/b` don't lie below the object, so they land before the manifest is turned down.
#[tokio::test]
async fn a_blob_refused_below_an_object_leaves_no_parts_behind() {
    const FILES: Blob = Blob::new("files");
    let (fake, s3) = Fake::start(Endpoint::KeepsParents).await;
    fake.store("files/a", b"above");

    let put = FILES.put(&*s3, &cipher(), "a/b", b"body", None).await;

    let error = put.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert_eq!(fake.count("PUT files/a/b.json"), 1);
    let parts: Vec<String> = fake.keys().into_iter().filter(|key| key.contains("/.parts/")).collect();
    assert_eq!(parts, Vec::<String>::new());
}
