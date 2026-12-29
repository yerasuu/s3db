//! An expected etag that `If-Match` takes for any version, or for several, against a server
//! that goes by what the header says.

use super::*;
use s3db::backend::is_permanent;
use s3db::{LocalBackend, SpooledBackend, delete_object_cas};

/// None names one version. The object they are tried on is at `"v1"`.
const NOT_ONE_VERSION: [&str; 15] = [
    "*",
    " * ",
    "\"*\"",
    "W/*",
    "W/\"*\"",
    "\"v0\", *",
    "\"v0,*\"",
    "\"v0\", \"v1\"",
    "\"v0\",\"v1\"",
    "v0,v1",
    "",
    " ",
    "\"\"",
    "\"v1\"\r\nx-injected: 1",
    "\"v1",
];

fn assert_refused(outcome: anyhow::Result<Cas>, case: &str) {
    let error = outcome.expect_err(case);
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{case}: {error:#}");
    assert!(is_permanent(&error), "{case}: {error:#}");
}

#[tokio::test]
async fn an_etag_that_is_not_of_one_version_changes_nothing() {
    for endpoint in [Endpoint::Aws, Endpoint::DeletesAnyway] {
        let (fake, s3) = Fake::start(endpoint).await;
        fake.objects
            .lock()
            .unwrap()
            .insert("k".to_string(), (b"kept".to_vec(), 1));
        let retried = RetryBackend::new(Arc::clone(&s3), 2, Duration::from_millis(1));
        for expected in NOT_ONE_VERSION {
            for backend in [&*s3, &retried] {
                assert_refused(backend.put_cas("k", b"lost".to_vec(), Some(expected)).await, expected);
                assert_refused(backend.delete_cas("k", expected).await, expected);
                assert_refused(delete_object_cas(backend, "k", expected).await, expected);
            }
        }
        assert_eq!(fake.count(""), 0, "nothing is sent, not even a probe");
        assert_eq!(s3.get("k").await.unwrap().0, b"kept");
    }
}

/// Refused only if it can't be one: a server decides what its etags look like.
#[tokio::test]
async fn an_etag_in_any_shape_servers_use_is_sent() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    for expected in [
        "\"d41d8cd98f00b204e9800998ecf8427e\"",
        "d41d8cd98f00b204e9800998ecf8427e",
        "\"d41d8cd98f00b204e9800998ecf8427e-12\"",
        "W/\"d41d8cd98f00b204e9800998ecf8427e\"",
        "W/d41d8cd98f00b204e9800998ecf8427e",
        "\"CKih16GjycICEAE=\"",
        "\"0x8D4BCC2E4835CD0\"",
        "\"a,b\"",
        "\"a b\"",
        "7",
    ] {
        fake.store("k", b"other");
        let sent = fake.count("PUT k");
        let put = s3.put_cas("k", b"v".to_vec(), Some(expected)).await.unwrap();
        assert_eq!(put, Cas::Conflict, "{expected}");
        assert_eq!(fake.count("PUT k"), sent + 1, "{expected}");
        assert_eq!(s3.delete_cas("k", expected).await.unwrap(), Cas::Conflict, "{expected}");
    }
}

#[tokio::test]
async fn a_spool_does_not_keep_a_write_with_a_wildcard() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    fake.store("k", b"kept");
    let dir = tempfile::tempdir().unwrap();
    let spooled = SpooledBackend::new(s3, dir.path());
    assert_refused(spooled.put_cas("k", b"lost".to_vec(), Some("*")).await, "*");
    assert_eq!(spooled.recover_pending().await.unwrap(), RecoveryReport::default());
    assert_eq!(spooled.get("k").await.unwrap().0, b"kept");
}

/// As an earlier version left it. A local backend that refuses to work, since its directory
/// is of the other engine, queues the write without looking at the etag.
#[tokio::test]
#[allow(deprecated)]
async fn a_queued_write_with_a_wildcard_is_set_aside() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let params = |engine| LocalParams::new(dir.path().join("data").to_string_lossy().into_owned(), engine);
    let redb = LocalBackend::new(&params(LocalEngine::Redb));
    assert_eq!(redb.put_cas("seed", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    drop(redb);
    let dead = SpooledBackend::new(Arc::new(LocalBackend::new(&params(LocalEngine::Files))), &root);
    assert!(dead.put_cas("k", b"lost".to_vec(), Some("*")).await.is_err());
    drop(dead);
    let queued = std::fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_file())
        .expect("the write was queued");
    // Old enough for another instance to take it over.
    let file = std::fs::File::options().write(true).open(&queued).unwrap();
    file.set_modified(SystemTime::now() - Duration::from_secs(120)).unwrap();
    drop(file);

    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    fake.store("k", b"kept");
    let spooled = SpooledBackend::new(s3, &root);
    let report = spooled.recover_pending().await.unwrap();
    assert_eq!((report.resolved, report.still_pending, report.set_aside), (0, 0, 1));
    assert_eq!(spooled.get("k").await.unwrap().0, b"kept");
}
