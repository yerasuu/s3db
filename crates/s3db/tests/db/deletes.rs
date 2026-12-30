//! What deletes everything under a prefix leaves a database whole.

use crate::store::{Store, cipher, objects, put, redb};
use s3db::db::{Database, NewDatabase, Options};
use s3db::{
    Backend, Cas, Cipher, Collection, CompressionStrategy, ErrorKind, MultiIndex, Segment, SweepReport, delete_object,
    delete_prefix,
};
use std::sync::Arc;

const BARE: Collection = Collection::new_with_suffix("app", "");
const BY_TAG: MultiIndex = MultiIndex::new("app", "tag", Segment::Raw);
const RECORD: &str = "log/0000000000000000/0001";
const UNIQUE: &str = "00000000000000000007-0123456789abcdef0123456789abcdef";

async fn create_database(db: &Arc<dyn Backend>, cipher: Arc<Cipher>, root: &str) -> Database {
    let new = NewDatabase::new(10).with_retention(10);
    Database::open_or_create(Arc::clone(db), cipher, root, new, Options::default())
        .await
        .unwrap()
}

#[track_caller]
fn assert_refused(result: anyhow::Result<SweepReport>, root: &str) {
    let error = result.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(format!("{error:#}").contains(&format!("{root:?}")), "{error:#}");
}

#[tokio::test]
async fn no_prefix_that_reaches_a_database_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let db = redb(dir.path());
    let database = create_database(&db, cipher(), "app/main").await;
    database
        .create_table("notes", std::time::Duration::from_secs(30))
        .await
        .unwrap();
    put(db.as_ref(), "app/a", b"of the application").await;
    let before = objects(db.as_ref()).await;

    for prefix in [
        "a",
        "app/",
        "app/main",
        "app/main/",
        "app/main/F",
        "app/main/FORMAT",
        "app/main/log/",
        "app/main/log/0000000000000000/",
        "app/main/log/0000000000000000/0001",
    ] {
        assert_refused(delete_prefix(db.as_ref(), prefix).await, "app/main");
        assert_eq!(objects(db.as_ref()).await, before, "{prefix}");
    }
    assert!(delete_prefix(db.as_ref(), "app/a").await.unwrap().is_complete());
    Database::open(db, cipher(), "app/main", Options::default())
        .await
        .unwrap();
}

/// Without a record, only its `FORMAT` tells of it.
#[tokio::test]
async fn nor_is_one_with_an_empty_database_or_what_is_left_of_one() {
    for cipher in [cipher(), Arc::new(Cipher::disabled())] {
        let dir = tempfile::tempdir().unwrap();
        let db = redb(dir.path());
        create_database(&db, cipher, "app/main").await;
        let before = objects(db.as_ref()).await;
        assert_refused(delete_prefix(db.as_ref(), "app/").await, "app/main");
        assert_eq!(objects(db.as_ref()).await, before);
    }
    for left in [
        RECORD.to_string(),
        "ckpt/00000000000000000007".to_string(),
        format!("sst/{UNIQUE}.sst"),
        format!("blob/{UNIQUE}"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let db = redb(dir.path());
        put(db.as_ref(), &format!("app/main/{left}"), b"s3db remnant 1\n\0").await;
        assert_refused(delete_prefix(db.as_ref(), "app/").await, "app/main");
        assert_eq!(objects(db.as_ref()).await.len(), 1);
    }
}

#[tokio::test]
async fn an_index_is_not_cleared_over_a_database() {
    let dir = tempfile::tempdir().unwrap();
    let db = redb(dir.path());
    for value in ["red", "blue"] {
        BY_TAG.add_member(db.as_ref(), &cipher(), value, "one").await.unwrap();
    }
    create_database(&db, cipher(), "app/tag/red").await;
    let before = objects(db.as_ref()).await;

    assert_refused(BY_TAG.clear(db.as_ref(), "red").await, "app/tag/red");
    assert_eq!(objects(db.as_ref()).await, before);
    assert!(BY_TAG.clear(db.as_ref(), "blue").await.unwrap().is_complete());
}

/// More than a page before it: by the time a listing gets there, they would be gone.
#[tokio::test]
async fn nothing_is_deleted_before_a_database_is_found() {
    let dir = tempfile::tempdir().unwrap();
    let db = redb(dir.path());
    for n in 0..1001 {
        put(db.as_ref(), &format!("app/a/{n:04}"), b"x").await;
    }
    put(db.as_ref(), &format!("app/main/{RECORD}"), b"a record").await;

    assert_refused(delete_prefix(db.as_ref(), "app/").await, "app/main");
    assert_eq!(db.list_prefix("app/").await.unwrap().len(), 1002);
    let report = delete_prefix(db.as_ref(), "app/a/").await.unwrap();
    assert_eq!((report.is_complete(), report.confirmed), (true, 1001));
}

#[tokio::test]
async fn what_only_looks_like_a_database_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let db = redb(dir.path());
    let plain = Cipher::disabled();
    // Which would leave records of its own there.
    let bare = BARE.without_history();
    let entry = bare.put(db.as_ref(), &plain, "FORMAT", &"an entry", None).await;
    assert_eq!(entry.unwrap(), Cas::Ok);
    for key in [
        "app/log/2026/0001",
        "app/ckpt/7",
        "app/x.y/log/0000000000000000/0001",
        "app/log/0000000000000000/0001.json",
        "app/sst/1760000000000-0123456789abcdef.sst",
    ] {
        put(db.as_ref(), key, b"something else").await;
    }
    let report = delete_prefix(db.as_ref(), "app/").await.unwrap();
    assert_eq!((report.is_complete(), report.confirmed), (true, 6));

    // Encrypted, it can't be told from one without the key. By its own key it can go.
    let sealed = cipher().seal("app/FORMAT", b"\xa8an entry", CompressionStrategy::None);
    put(db.as_ref(), "app/FORMAT", &sealed.unwrap()).await;
    assert_refused(delete_prefix(db.as_ref(), "app/").await, "app");
    delete_object(db.as_ref(), "app/FORMAT")
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    assert!(delete_prefix(db.as_ref(), "app/").await.unwrap().is_complete());
}

#[tokio::test]
async fn looking_for_a_database_takes_no_request_more() {
    let mut requests = Vec::new();
    // None can be below the second one.
    for prefix in ["app/", "a.b/"] {
        let dir = tempfile::tempdir().unwrap();
        let db = redb(dir.path());
        for n in 0..5 {
            put(db.as_ref(), &format!("{prefix}{n}"), b"x").await;
        }
        let store = Store::over(&db);
        assert!(delete_prefix(store.as_ref(), prefix).await.unwrap().is_complete());
        requests.push(store.requests());
    }
    // Two listings and the delete.
    assert_eq!(requests, [3, 3]);
}
