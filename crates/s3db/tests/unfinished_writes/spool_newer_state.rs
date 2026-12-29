//! A write that stayed queued, on a key that has moved on since: it is older than what is
//! there, so it must not land.

use crate::store::Store;
use s3db::{Backend, Blob, Cas, Cipher, SpooledBackend};
use std::sync::Arc;

const KEY: &str = "files/a.json";

struct Setup {
    _dir: tempfile::TempDir,
    store: Arc<Store>,
    /// Has a creation of `KEY` queued.
    behind: SpooledBackend,
    /// Of another process that shares the directory.
    other: SpooledBackend,
}

/// The creation that is queued reached the store if `has_landed`.
async fn setup(has_landed: bool) -> Setup {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::default());
    let process = || SpooledBackend::new(store.clone(), dir.path().join("spool"));
    let (behind, other) = (process(), process());
    behind.enqueue(KEY, b"old".to_vec(), None).await.unwrap();
    if has_landed {
        store.deliver_unheard(&behind, KEY).await;
    }
    Setup {
        _dir: dir,
        store,
        behind,
        other,
    }
}

impl Setup {
    async fn etag(&self) -> Option<String> {
        self.store.get(KEY).await.unwrap().1
    }

    /// Somebody that knows nothing of the spool deletes the key.
    async fn delete_elsewhere(&self) {
        self.store.delete(KEY).await.unwrap().ensure_complete().unwrap();
    }

    async fn assert_stays_deleted(&self, when: &str) {
        for process in [&self.other, &self.behind] {
            assert_eq!(process.recover_pending().await.unwrap().still_pending, 0, "{when}");
        }
        assert_eq!(self.etag().await, None, "{when}: the old value came back");
    }
}

#[tokio::test]
async fn a_key_deleted_by_a_process_that_shares_the_spool_stays_deleted() {
    for has_landed in [false, true] {
        let when = format!("landed: {has_landed}");
        let s = setup(has_landed).await;
        s.other.delete(KEY).await.unwrap().ensure_complete().unwrap();
        s.assert_stays_deleted(&when).await;

        let s = setup(has_landed).await;
        let keys = ["b".to_string(), KEY.to_string()];
        s.other.delete_many(&keys).await.unwrap().ensure_complete().unwrap();
        s.assert_stays_deleted(&when).await;
    }
    let s = setup(true).await;
    let etag = s.etag().await.unwrap();
    assert_eq!(s.other.delete_cas(KEY, &etag).await.unwrap(), Cas::Ok);
    s.assert_stays_deleted("conditional").await;
}

/// It was written again without the queue, and that is what was deleted.
#[tokio::test]
async fn a_key_written_again_and_deleted_elsewhere_stays_deleted() {
    for is_other in [false, true] {
        for has_landed in [false, true] {
            let s = setup(has_landed).await;
            let etag = s.etag().await;
            let process = if is_other { &s.other } else { &s.behind };
            let again = process.put_cas(KEY, b"again".to_vec(), etag.as_deref()).await;
            assert_eq!(again.unwrap(), Cas::Ok);
            s.delete_elsewhere().await;
            s.assert_stays_deleted(&format!("{is_other} {has_landed}")).await;
        }
    }
}

/// So is what the spool doesn't queue.
#[tokio::test]
async fn a_blob_stored_and_deleted_elsewhere_stays_deleted() {
    let s = setup(false).await;
    let stored = Blob::new("files")
        .put(&s.other, &Cipher::disabled(), "a", b"again", None)
        .await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    s.delete_elsewhere().await;
    s.assert_stays_deleted("a blob").await;
}

/// Deleting nothing says nothing about what is owed.
#[tokio::test]
async fn a_conditional_delete_that_conflicts_leaves_the_write_owed() {
    let s = setup(false).await;
    assert_eq!(s.other.delete_cas(KEY, "9").await.unwrap(), Cas::Conflict);
    assert_eq!(s.behind.recover_pending().await.unwrap().resolved, 1);
    assert_eq!(s.store.get(KEY).await.unwrap().0, b"old");
}
