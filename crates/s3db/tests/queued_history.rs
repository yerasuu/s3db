//! `Collection::forget_deleted_history` with an entry that is only queued: it isn't there, and it isn't deleted either.

use s3db::{Backend, Cas, Cipher, Collection, CompressionStrategy, LocalBackend};

mod queue_owner;

use queue_owner::{QUEUES, spooled, store};

static DOCS: Collection = Collection::new("docs");

const ENTRY: &str = "docs/a.json";

async fn delete_once_stored(store: &LocalBackend, name: &str) {
    let cipher = &Cipher::disabled();
    assert_eq!(DOCS.put(store, cipher, name, &1, None).await.unwrap(), Cas::Ok);
    DOCS.delete(store, cipher, name).await.unwrap();
}

async fn versions(store: &LocalBackend, name: &str) -> usize {
    DOCS.list_versions(store, name).await.unwrap().len()
}

#[tokio::test]
async fn the_history_of_an_entry_queued_again_is_not_that_of_a_deleted_one() {
    let cipher = &Cipher::disabled();
    let body = cipher.seal(ENTRY, &[2], CompressionStrategy::None).unwrap();
    for queue in QUEUES {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path());
        for name in ["a", "b"] {
            delete_once_stored(&store, name).await;
        }
        let [backend, other] = queue.with(&store, dir.path(), (ENTRY, body.clone(), None)).await;
        assert_eq!(
            DOCS.forget_deleted_history(backend.as_ref()).await.unwrap(),
            1,
            "{queue:?}"
        );
        assert_eq!(
            (versions(&store, "a").await, versions(&store, "b").await),
            (1, 0),
            "{queue:?}"
        );

        // As that of any other that is there.
        assert_eq!(other.recover_pending().await.unwrap().resolved, 1, "{queue:?}");
        assert_eq!(
            DOCS.forget_deleted_history(backend.as_ref()).await.unwrap(),
            0,
            "{queue:?}"
        );
        assert_eq!(versions(&store, "a").await, 1, "{queue:?}");
    }
}

/// Whoever deletes a secret and then its copies has none left, also if it was queued.
#[tokio::test]
async fn deleting_what_is_queued_lets_its_history_go() {
    let cipher = &Cipher::disabled();
    let body = cipher.seal(ENTRY, &[2], CompressionStrategy::None).unwrap();
    for queue in QUEUES {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path());
        delete_once_stored(&store, "a").await;
        let [backend, other] = queue.with(&store, dir.path(), (ENTRY, body.clone(), None)).await;
        DOCS.delete(backend.as_ref(), cipher, "a").await.unwrap();
        assert_eq!(
            DOCS.forget_deleted_history(backend.as_ref()).await.unwrap(),
            1,
            "{queue:?}"
        );
        assert_eq!(versions(&store, "a").await, 0, "{queue:?}");
        let _ = other.recover_pending().await.unwrap();
        assert_eq!(store.get(ENTRY).await.unwrap().1, None, "{queue:?}");
    }
}

/// Of an update nothing is ever created.
#[tokio::test]
async fn a_queued_update_keeps_no_history() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let backend = spooled(&store, dir.path());
    delete_once_stored(&store, "a").await;
    backend.enqueue(ENTRY, vec![1], Some("1")).await.unwrap();
    assert_eq!(DOCS.forget_deleted_history(backend.as_ref()).await.unwrap(), 1);
}
