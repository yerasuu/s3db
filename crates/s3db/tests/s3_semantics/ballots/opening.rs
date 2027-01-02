//! Opening a database where ballots can't be used, or can't be told to: it says why, and leaves nothing behind.

use super::*;
use s3db::db::{Database, NewDatabase, Options};

const ROOT_OF_DATABASE: &str = "app/main";

async fn open(s3: Arc<dyn Backend>) -> anyhow::Result<Database> {
    Database::open(s3, cipher().into(), ROOT_OF_DATABASE, Options::default()).await
}

async fn open_or_create(s3: Arc<dyn Backend>) -> anyhow::Result<Database> {
    let new = NewDatabase::new(10).with_retention(10);
    Database::open_or_create(s3, cipher().into(), ROOT_OF_DATABASE, new, Options::default()).await
}

fn error_of(opened: anyhow::Result<Database>) -> anyhow::Error {
    opened.map(|_| ()).unwrap_err()
}

fn fails(opened: anyhow::Result<Database>, kind: ErrorKind, says: &str, case: &str) {
    let error = error_of(opened);
    assert_eq!(ErrorKind::of(&error), kind, "{case}: {error:#}");
    assert!(format!("{error:#}").contains(says), "{case}: {error:#}");
}

/// A bare driver, and one in the stack that applications have.
fn backends(fake: &Fake, dir: &Path) -> [Arc<dyn Backend>; 2] {
    [connect(fake), spooling(connect(fake), dir).backend]
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bucket_that_is_not_of_ballots_is_neither_opened_nor_given_a_database() {
    let newer = b"{\"protocol\":\"ballots\",\"version\":2}\n";
    let cases: [(&str, &[u8], ErrorKind, &str); 4] = [
        ("data/1", b"v", ErrorKind::Refused, "empty to begin with"),
        ("app/main/FORMAT", b"v", ErrorKind::Refused, "empty to begin with"),
        (MARK, b"{", ErrorKind::Corrupt, MARK),
        (MARK, newer, ErrorKind::Refused, "doesn't know"),
    ];
    for (key, body, kind, says) in cases {
        let fake = start().await;
        fake.store(key, body);
        let before = fake.snapshot();
        let dir = tempfile::tempdir().unwrap();
        for s3 in backends(&fake, dir.path()) {
            fails(open(Arc::clone(&s3)).await, kind, says, key);
            fails(open_or_create(s3).await, kind, says, key);
        }
        assert!(fake.snapshot() == before, "{key}");
        assert_eq!(fake.count("PUT ") + fake.count("POST "), 0, "{key}");
    }
}

const UNFIT: [(Endpoint, &str); 5] = [
    (Endpoint::ListsNothing, "don't always show what was stored"),
    (Endpoint::ListsLate, "show"),
    (Endpoint::ListsDeleted, "after an object was deleted"),
    (Endpoint::IgnoresStartAfter, "begin where they are asked"),
    (Endpoint::ListsUnordered, "in the order of its bytes"),
];

#[tokio::test(flavor = "multi_thread")]
async fn no_database_is_created_on_an_endpoint_that_is_not_fit() {
    for (endpoint, says) in UNFIT {
        let fake = start_as(endpoint).await;
        let dir = tempfile::tempdir().unwrap();
        for s3 in backends(&fake, dir.path()) {
            fails(open(Arc::clone(&s3)).await, ErrorKind::NotFound, "no database", says);
            fails(open_or_create(Arc::clone(&s3)).await, ErrorKind::Refused, says, says);
            fails(open_or_create(s3).await, ErrorKind::Refused, says, says);
        }
        assert_eq!(fake.keys(), Vec::<String>::new(), "{says}");
    }
}

/// One that was fit when the database was made, as behind another proxy.
#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_committed_to_a_database_on_an_endpoint_that_is_no_longer_fit() {
    let fit = start().await;
    let made = open_or_create(connect(&fit)).await.unwrap();
    made.create_table("t", Duration::from_secs(60)).await.unwrap();
    drop(made);
    for (endpoint, says) in UNFIT {
        let fake = start_as(endpoint).await;
        *fake.objects.lock().unwrap() = fit.snapshot();
        *fake.before.lock().unwrap() = fit.snapshot();
        let changed = match open(connect(&fake)).await {
            Ok(database) => database.create_table("u", Duration::from_secs(60)).await.map(|_| ()),
            Err(error) => Err(error),
        };
        let error = changed.unwrap_err();
        // Reads don't try the endpoint out, so they go by what it lists.
        let kind = match endpoint == Endpoint::ListsNothing {
            true => ErrorKind::NotFound,
            false => ErrorKind::Refused,
        };
        assert_eq!(ErrorKind::of(&error), kind, "{says}: {error:#}");
        assert!(fake.snapshot() == fit.snapshot(), "{says}");
    }
}

/// It says nothing of the endpoint, so the next call tries again.
#[tokio::test(flavor = "multi_thread")]
async fn a_probe_that_fails_leaves_no_database_and_the_next_call_makes_it() {
    let fake = start().await;
    let s3 = connect(&fake);
    fake.next(&format!("PUT {PROBE}*"), Mishap::Answer(403, "AccessDenied"));
    let error = error_of(open_or_create(Arc::clone(&s3)).await);
    assert!(
        format!("{error:#}").contains("couldn't check that this S3 endpoint"),
        "{error:#}"
    );
    assert!(ballots(&fake).is_empty());
    let made = open_or_create(s3).await.unwrap();
    drop(made);
    open(connect(&fake)).await.unwrap();
}
