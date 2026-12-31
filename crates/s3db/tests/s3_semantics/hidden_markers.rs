//! What is left of a deleted object on a store that hides what is below it, while all under a prefix is removed.

use super::*;
use s3db::{delete_object, delete_prefix};

const MARKER: &[u8] = b"s3db deleted object\n";

/// The marker isn't listed, and nor is what it hides, so the removal seemed to be whole.
#[tokio::test]
async fn what_an_old_marker_hides_is_removed_with_its_prefix() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    fake.store("docs/z", b"v");
    fake.store_long_ago("docs/a", MARKER);
    fake.store_long_ago("docs/a/b", MARKER);
    fake.store("docs/a/b/c", b"v");
    fake.store("docs/a/d", b"v");
    fake.store("docs2/a", b"v");

    assert!(delete_prefix(&*s3, "docs/").await.unwrap().is_complete());
    assert_eq!(fake.keys(), ["docs2/a"]);
}

/// It isn't under the prefix, and somebody may be creating an object over it.
#[tokio::test]
async fn a_prefix_is_not_removed_while_a_marker_hides_all_of_it() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    fake.store_long_ago("app/docs", MARKER);
    fake.store("app/docs/a", b"v");
    for prefix in ["app/docs/", "app/docs/a"] {
        let error = delete_prefix(&*s3, prefix).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        assert!(format!("{error:#}").contains("\"app/docs\""), "{error:#}");
    }
    assert_eq!(fake.keys(), ["app/docs", "app/docs/a"]);

    delete_object(&*s3, "app/docs")
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    assert!(delete_prefix(&*s3, "app/docs/").await.unwrap().is_complete());
    assert_eq!(fake.keys(), [""; 0]);
}

/// Where nothing is hidden it is in nobody's way.
#[tokio::test]
async fn a_marker_above_a_prefix_does_not_matter_elsewhere() {
    let (fake, s3) = Fake::start(Endpoint::DeletesAnyway).await;
    fake.store("docs", MARKER);
    fake.store("docs/a", b"v");
    assert!(delete_prefix(&*s3, "docs/").await.unwrap().is_complete());
    assert_eq!(fake.keys(), ["docs"]);
}
