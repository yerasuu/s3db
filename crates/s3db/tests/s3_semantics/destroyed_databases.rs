//! Destroying a database of `s3db::db` where listings leave objects out, and where nothing can be deleted
//! on a condition.

use super::*;
use s3db::db::{Batch, Database, NewDatabase, Options, Remains};
use s3db::delete_object;
use std::time::Duration;

const ROOT: &str = "app/main";
/// The only one that stays: this endpoint has no conditional deletes either, as MinIO.
const MARKER: [&str; 1] = ["app/main/FORMAT"];
const WAIT: Duration = Duration::from_secs(60);

async fn create(s3: &Arc<dyn Backend>) -> Database {
    let new = NewDatabase::new(10, 10);
    let database = Database::open_or_create(Arc::clone(s3), cipher().into(), ROOT, new, Options::default());
    database.await.unwrap()
}

/// With an object in each directory that has any.
async fn with_rows(s3: &Arc<dyn Backend>) -> Database {
    let database = create(s3).await;
    database.create_table("t", WAIT).await.unwrap();
    let mut batch = Batch::new();
    batch.put("t", "k", "v");
    database.commit(batch, WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(database.checkpoint().await.unwrap(), 3);
    database
}

fn of_the_database(fake: &Fake) -> Vec<String> {
    let keys = fake.keys().into_iter();
    keys.filter(|key| key.starts_with("app/main/")).collect()
}

/// The rows would be left behind, and nobody told.
#[tokio::test]
async fn a_database_with_hidden_objects_is_not_destroyed_by_halves() {
    for above in ["app/main/sst", "app/main/ckpt", "app/main/log"] {
        for is_deleted in [false, true] {
            let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
            let database = with_rows(&s3).await;
            let etag = fake.store(above, b"of the application");
            if is_deleted {
                // What stays hides as much, and reads as absent.
                fake.store(above, b"s3db deleted object\n");
                assert_eq!(s3.get(above).await.unwrap().1, None);
            } else {
                assert_eq!(s3.get(above).await.unwrap().1, Some(etag));
            }
            let before = of_the_database(&fake);
            for remains in [Remains::Fence, Remains::Nothing] {
                let refused = Database::destroy(Arc::clone(&s3), cipher().into(), ROOT, database.id(), remains);
                let error = refused.await.unwrap_err();
                assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
                assert!(format!("{error:#}").contains(&format!("{above:?}")), "{error:#}");
            }
            assert_eq!(of_the_database(&fake), before);
            database.create_table("still", WAIT).await.unwrap();

            delete_object(s3.as_ref(), above)
                .await
                .unwrap()
                .ensure_complete()
                .unwrap();
            Database::destroy(Arc::clone(&s3), cipher().into(), ROOT, database.id(), Remains::Nothing)
                .await
                .unwrap();
            assert_eq!(of_the_database(&fake), MARKER);
        }
    }
}

/// One at the root hides everything from whoever lists the bucket.
#[tokio::test]
async fn a_database_below_an_object_is_destroyed() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let database = with_rows(&s3).await;
    fake.store("app/main", b"of the application");
    assert_eq!(s3.list_prefix("app").await.unwrap().len(), 1);
    Database::destroy(Arc::clone(&s3), cipher().into(), ROOT, database.id(), Remains::Nothing)
        .await
        .unwrap();
    assert_eq!(of_the_database(&fake), MARKER);
}

/// Only `FORMAT` is deleted on a condition, and the marker in its place stands in nobody's way. One in the log
/// would leave its position free.
#[tokio::test]
async fn only_a_marker_stays_without_conditional_deletes() {
    for endpoint in [Endpoint::DeletesAnyway, Endpoint::RefusesConditionalDelete] {
        let (fake, s3) = Fake::start(endpoint).await;
        let id = with_rows(&s3).await.id();
        Database::destroy(Arc::clone(&s3), cipher().into(), ROOT, id, Remains::Nothing)
            .await
            .unwrap();
        assert_eq!(of_the_database(&fake), MARKER);
        assert_eq!(s3.list_prefix("app/").await.unwrap(), []);
        let opened = Database::open(Arc::clone(&s3), cipher().into(), ROOT, Options::default()).await;
        assert_eq!(ErrorKind::of(&opened.unwrap_err()), ErrorKind::NotFound);
        let again = with_rows(&s3).await;
        assert_ne!(again.id(), id);
    }
}
