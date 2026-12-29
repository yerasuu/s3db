//! `object_exists`, and what rests on it, where the store leaves objects out of its listings.

use super::*;
use s3db::{delete_object_cas, object_exists};

const NOTES: Collection = Collection::new("notes");

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

/// Requests that aren't reads.
fn writes(fake: &Fake) -> usize {
    fake.count("") - fake.count("GET ") - fake.count("HEAD ")
}

async fn overwrite(s3: &dyn Backend, name: &str, value: u32) {
    let (_, etag) = NOTES.get::<u32>(s3, &cipher(), name).await.unwrap();
    let put = NOTES.put(s3, &cipher(), name, &value, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn an_object_left_out_of_listings_exists() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let etag = fake.store("raw/par/kid", b"v");
    fake.store("raw/par", b"v");
    fake.store("raw/empty/kid", b"");
    fake.store("raw/empty", b"");
    assert_eq!(names(&s3.list_prefix("raw/").await.unwrap()), ["raw/empty", "raw/par"]);
    let dir = tempfile::tempdir().unwrap();
    let stack = spooling(Arc::clone(&s3), dir.path());

    let before = writes(&fake);
    for backend in [s3.as_ref(), stack.backend.as_ref()] {
        for key in ["raw/par/kid", "raw/par", "raw/empty/kid"] {
            assert!(object_exists(backend, key).await.unwrap(), "{key}");
        }
        for key in ["raw/par/none", "raw/par/ki", "raw/none", "none", ""] {
            assert!(!object_exists(backend, key).await.unwrap(), "{key}");
        }
    }
    assert_eq!(writes(&fake), before, "it only reads");

    // Which leaves a marker there, and that is no object.
    let deleted = delete_object_cas(s3.as_ref(), "raw/par/kid", &etag).await;
    assert_eq!(deleted.unwrap(), Cas::Ok);
    assert!(fake.keys().contains(&"raw/par/kid".to_string()));
    assert!(!object_exists(s3.as_ref(), "raw/par/kid").await.unwrap());
}

#[tokio::test]
async fn what_the_listing_leaves_open_and_a_read_can_not_tell_is_an_error() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    fake.store("raw/par/kid", b"v");
    fake.store("raw/par", b"v");
    fake.next("GET raw/par/kid", Mishap::Answer(403, "AccessDenied"));
    assert!(object_exists(s3.as_ref(), "raw/par/kid").await.is_err());
}

#[tokio::test]
async fn a_listing_that_settles_it_is_all_that_is_asked_for() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    fake.store("raw/one", b"v");
    assert!(object_exists(s3.as_ref(), "raw/one").await.unwrap());
    // Nothing can be above it.
    assert!(!object_exists(s3.as_ref(), "none").await.unwrap());
    assert_eq!(fake.count(""), 2);
    assert!(!object_exists(s3.as_ref(), "raw/none").await.unwrap());
    assert_eq!(fake.count(""), 4);
}

/// No store holds an object there, so it is an answer and not a failure.
#[tokio::test]
async fn nothing_exists_at_a_key_the_store_rejects() {
    let (_fake, s3) = Fake::start(Endpoint::RejectsKeys(400, "XMinioInvalidObjectName")).await;
    assert!(!object_exists(s3.as_ref(), "raw/rejected").await.unwrap());
}

/// Taken for deleted, an entry that is there would lose every version it has.
#[tokio::test]
async fn forgetting_deleted_history_spares_a_hidden_entry() {
    let (_fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    // As a version that didn't refuse such names stored it.
    let key = NOTES.key("par.json/kid").unwrap();
    assert_eq!(put_json(s3, &key, &1u32, None, &cipher()).await.unwrap(), Cas::Ok);
    overwrite(s3, "par.json/kid", 2).await;
    overwrite(s3, "par", 1).await;
    for value in [1, 2] {
        overwrite(s3, "gone", value).await;
    }
    NOTES.delete(s3, &cipher(), "gone").await.unwrap();
    assert_eq!(NOTES.list_names(s3).await.unwrap(), ["par"]);
    let kept = NOTES.list_versions(s3, "par.json/kid").await.unwrap();
    assert!(!kept.is_empty());
    let of_gone = NOTES.list_versions(s3, "gone").await.unwrap().len();

    assert_eq!(NOTES.forget_deleted_history(s3).await.unwrap(), of_gone);
    assert_eq!(NOTES.list_versions(s3, "par.json/kid").await.unwrap(), kept);
    assert!(NOTES.list_versions(s3, "gone").await.unwrap().is_empty());
}

/// Whoever forgets the history of what this gives would lose that of a live entry.
#[tokio::test]
async fn a_hidden_entry_is_not_among_the_deleted_names() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    let key = NOTES.key("par.json/kid").unwrap();
    assert_eq!(put_json(s3, &key, &1u32, None, &cipher()).await.unwrap(), Cas::Ok);
    for name in ["par.json/kid", "par", "flat", "gone"] {
        overwrite(s3, name, 2).await;
        overwrite(s3, name, 3).await;
    }
    NOTES.delete(s3, &cipher(), "gone").await.unwrap();
    assert_eq!(NOTES.list_names(s3).await.unwrap(), ["flat", "par"]);

    let before = writes(&fake);
    assert_eq!(NOTES.list_deleted_names(s3).await.unwrap(), ["gone"]);

    // What hides it now is the marker of the deleted entry, which isn't listed.
    NOTES.delete(s3, &cipher(), "par").await.unwrap();
    assert_eq!(NOTES.list_names(s3).await.unwrap(), ["flat"]);
    assert!(writes(&fake) > before);
    let before = writes(&fake);
    assert_eq!(NOTES.list_deleted_names(s3).await.unwrap(), ["gone", "par"]);

    // At the prefix itself, it hides names without a `/` too.
    fake.store("notes", b"of somebody else");
    assert!(NOTES.list_names(s3).await.unwrap().is_empty());
    assert_eq!(NOTES.list_deleted_names(s3).await.unwrap(), ["gone", "par"]);
    assert_eq!(writes(&fake), before, "it only reads");
}

#[tokio::test]
async fn deleted_names_are_an_error_if_an_entry_can_not_be_looked_for() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    let key = NOTES.key("par.json/kid").unwrap();
    assert_eq!(put_json(s3, &key, &1u32, None, &cipher()).await.unwrap(), Cas::Ok);
    overwrite(s3, "par.json/kid", 2).await;
    overwrite(s3, "par", 1).await;

    fake.next(&format!("GET {key}"), Mishap::Answer(403, "AccessDenied"));
    assert!(NOTES.list_deleted_names(s3).await.is_err());
    assert!(NOTES.list_deleted_names(s3).await.unwrap().is_empty());
}

/// Servers spawn it, which looking for several names at once can easily rule out.
fn sendable<F: Future + Send>(future: F) -> F {
    future
}

#[tokio::test]
async fn only_names_that_are_not_listed_are_looked_for() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let s3 = s3.as_ref();
    for name in ["live", "gone"] {
        overwrite(s3, name, 1).await;
        overwrite(s3, name, 2).await;
    }
    NOTES.delete(s3, &cipher(), "gone").await.unwrap();

    let reads = || (fake.count("GET notes/live.json"), fake.count("GET notes/gone.json"));
    let (live, gone) = reads();
    let all = fake.count("GET notes/");
    assert_eq!(sendable(NOTES.list_deleted_names(s3)).await.unwrap(), ["gone"]);
    assert_eq!(reads(), (live, gone + 1));
    assert_eq!(fake.count("GET notes/"), all + 1, "no version is read");
}

#[tokio::test]
async fn forgetting_a_hidden_version_says_that_it_was_there() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    overwrite(s3, "a", 1).await;
    overwrite(s3, "a", 2).await;
    let version = NOTES.list_versions(s3, "a").await.unwrap().remove(0);
    fake.store("notes/.history/a", b"of somebody else");
    assert!(NOTES.list_versions(s3, "a").await.unwrap().is_empty());

    assert!(NOTES.forget_history_version(s3, "a", &version).await.unwrap());
    assert!(!NOTES.forget_history_version(s3, "a", &version).await.unwrap());
}
