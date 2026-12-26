//! `Collection::forget_deleted_history` leaves nothing of the entries that are gone and
//! touches nothing of those that are there.

use crate::faulty::{Fault, Faulty, Op};
use s3db::{Backend, Cas, Cipher, Collection, list_all_keys};
use std::sync::Arc;

const TOKENS: Collection = Collection::new("tokens");

async fn put(collection: &Collection, backend: &dyn Backend, cipher: &Cipher, name: &str, value: u32) {
    let (_, etag) = collection.get::<u32>(backend, cipher, name).await.unwrap();
    let put = collection.put(backend, cipher, name, &value, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

async fn history(collection: &Collection, backend: &dyn Backend) -> Vec<String> {
    let prefix = format!("{}/.history/", collection.prefix);
    list_all_keys(backend, &prefix).await.unwrap()
}

#[tokio::test]
async fn only_the_versions_of_deleted_entries_go() {
    for collection in [
        Collection::new("tokens"),
        Collection::new("tokens").without_history(),
        Collection::new("tokens").with_hash_prefix(16),
        Collection::new_with_suffix("tokens", "/.conf/config.json"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let store = backend.as_ref();
        // `a/b` is nested under a name that stays.
        for name in ["a", "a/b", "gone", "again"] {
            put(&collection, store, &cipher, name, 1).await;
            put(&collection, store, &cipher, name, 2).await;
        }
        for name in ["a/b", "gone", "again"] {
            collection.delete(store, &cipher, name).await.unwrap();
        }
        put(&collection, store, &cipher, "again", 3).await;
        let kept_a = collection.list_versions(store, "a").await.unwrap();
        let kept_again = collection.list_versions(store, "again").await.unwrap();
        assert!(!kept_again.is_empty());

        assert_eq!(collection.list_deleted_names(store).await.unwrap(), ["a/b", "gone"]);
        let mut expected = 0;
        for name in ["a/b", "gone"] {
            expected += collection.list_versions(store, name).await.unwrap().len();
        }
        assert_eq!(collection.forget_deleted_history(store).await.unwrap(), expected);

        assert!(collection.list_deleted_names(store).await.unwrap().is_empty());
        let left = history(&collection, store).await;
        assert!(
            left.iter().all(|key| !key.contains("/gone/") && !key.contains("/a/b/")),
            "{left:?}"
        );
        assert_eq!(collection.list_versions(store, "a").await.unwrap(), kept_a);
        assert_eq!(collection.list_versions(store, "again").await.unwrap(), kept_again);
        let live = collection.get::<u32>(store, &cipher, "a").await.unwrap().0;
        assert_eq!(live, Some(2));
        assert!(collection.restore::<u32>(store, &cipher, "gone").await.is_err());
        assert_eq!(collection.forget_deleted_history(store).await.unwrap(), 0);
    }
}

#[tokio::test]
async fn an_unconfirmed_delete_is_an_error_and_another_call_finishes() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = backend.as_ref();
    put(&TOKENS, store, &cipher, "a", 1).await;
    TOKENS.delete(store, &cipher, "a").await.unwrap();
    backend.next(Op::Delete, "tokens/.history/a/*", Fault::Fail);

    assert!(TOKENS.forget_deleted_history(store).await.is_err());
    assert_eq!(TOKENS.list_deleted_names(store).await.unwrap(), ["a"]);

    assert_eq!(TOKENS.forget_deleted_history(store).await.unwrap(), 1);
    assert!(history(&TOKENS, store).await.is_empty());
    assert!(!backend.has_faults());
}

/// Deletes `a` and creates it again with a new history, as another process.
async fn recreate(other: Arc<Faulty>, cipher: Arc<Cipher>) {
    put(&TOKENS, other.as_ref(), &cipher, "a", 10).await;
    put(&TOKENS, other.as_ref(), &cipher, "a", 11).await;
}

/// The name is created again and overwritten between any two requests of the sweep.
#[tokio::test]
async fn nothing_archived_by_a_new_entry_is_removed() {
    // The listings: of the history, of the names, of this name's versions, and the one
    // that looks for the entry.
    for listing in ["tokens/.history/", "tokens/", "tokens/.history/a/", "tokens/a.json"] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let store = backend.as_ref();
        put(&TOKENS, store, &cipher, "a", 1).await;
        TOKENS.delete(store, &cipher, "a").await.unwrap();
        let created = recreate(backend.sibling(), cipher.clone());
        backend.next(Op::List, listing, Fault::After(Box::pin(created)));

        TOKENS.forget_deleted_history(store).await.unwrap();

        assert!(!backend.has_faults(), "{listing}");
        let versions = TOKENS.list_versions(store, "a").await.unwrap();
        let mut values = Vec::new();
        for version in versions {
            let value = TOKENS.get_version::<u32>(store, &cipher, "a", &version).await.unwrap();
            values.extend(value);
        }
        assert!(values.contains(&10), "{listing}: {values:?}");
        assert_eq!(TOKENS.get::<u32>(store, &cipher, "a").await.unwrap().0, Some(11));
    }
}

#[tokio::test]
async fn an_entry_that_can_not_be_looked_for_keeps_its_versions() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = backend.as_ref();
    put(&TOKENS, store, &cipher, "a", 1).await;
    TOKENS.delete(store, &cipher, "a").await.unwrap();
    backend.next(Op::List, "tokens/a.json", Fault::Fail);

    assert!(TOKENS.forget_deleted_history(store).await.is_err());
    TOKENS.restore::<u32>(store, &cipher, "a").await.unwrap();
    assert_eq!(TOKENS.get::<u32>(store, &cipher, "a").await.unwrap().0, Some(1));
}
