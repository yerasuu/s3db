//! What `gc::sweep` counts when the store refuses a request, or somebody else
//! changes the tombstone first.

use crate::faulty::{Fault, Faulty, Op};
use s3db::gc::sweep;
use s3db::{Cipher, Collection, GcConfig, GcReport};
use std::sync::Arc;
use std::time::Duration;

const WIDGETS: Collection = Collection::new("widgets");
const ENTRY: &str = "widgets/a.json";
const TOMBSTONE: &str = "widgets/.deleted/a.json";

async fn create(backend: &Faulty, cipher: &Cipher, value: u32) {
    WIDGETS.put(backend, cipher, "a", &value, None).await.unwrap();
}

/// Sweeps with every tombstone past both of its ages.
async fn sweep_now(backend: &Arc<Faulty>, cipher: &Cipher) -> GcReport {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = GcConfig {
        tombstone_retry_age: Duration::ZERO,
        tombstone_purge_age: Duration::ZERO,
        ..GcConfig::default()
    };
    let report = sweep(backend.as_ref(), cipher, &WIDGETS, &config).await.unwrap();
    assert!(!backend.has_faults(), "the sweep never got to the injected fault");
    report
}

#[tokio::test]
async fn a_tombstone_the_store_refuses_to_delete_is_not_counted_as_forgotten() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    create(&backend, &cipher, 1).await;
    WIDGETS.delete(backend.as_ref(), &cipher, "a").await.unwrap();

    backend.next(Op::DeleteCas, TOMBSTONE, Fault::Fail);
    let refused = sweep_now(&backend, &cipher).await;

    assert_eq!((refused.tombstones_forgotten, refused.tombstones_forget_failed), (0, 1));
    assert_eq!(
        WIDGETS.list_tombstones(backend.as_ref(), &cipher).await.unwrap().len(),
        1
    );
    assert_eq!(sweep_now(&backend, &cipher).await.tombstones_forgotten, 1);
}

#[tokio::test]
async fn a_tombstone_replaced_by_a_later_delete_is_not_counted_as_forgotten() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    create(&backend, &cipher, 1).await;
    WIDGETS.delete(backend.as_ref(), &cipher, "a").await.unwrap();

    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let delete_again = async move {
        create(&other, &other_cipher, 2).await;
        WIDGETS.delete(other.as_ref(), &other_cipher, "a").await.unwrap();
    };
    backend.next(Op::DeleteCas, TOMBSTONE, Fault::After(Box::pin(delete_again)));
    let report = sweep_now(&backend, &cipher).await;

    assert_eq!(report, GcReport::default());
    WIDGETS.restore::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
    let restored = WIDGETS.get::<u32>(backend.as_ref(), &cipher, "a").await.unwrap().0;
    assert_eq!(restored, Some(2));
}

#[tokio::test]
async fn forgetting_a_tombstone_says_whether_it_was_removed() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    owe_a_delete(b, &cipher).await;
    assert!(!WIDGETS.forget_tombstone(b, &cipher, "a").await.unwrap(), "still owed");
    WIDGETS.delete(b, &cipher, "a").await.unwrap();

    backend.next(Op::DeleteCas, TOMBSTONE, Fault::Fail);
    assert!(WIDGETS.forget_tombstone(b, &cipher, "a").await.is_err());
    assert!(WIDGETS.forget_tombstone(b, &cipher, "a").await.unwrap());
    assert!(
        !WIDGETS.forget_tombstone(b, &cipher, "a").await.unwrap(),
        "already gone"
    );
}

/// Leaves the delete of `a` owed, its entry still there.
async fn owe_a_delete(backend: &Faulty, cipher: &Cipher) {
    create(backend, cipher, 1).await;
    backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
    assert!(WIDGETS.delete(backend, cipher, "a").await.is_err());
}
