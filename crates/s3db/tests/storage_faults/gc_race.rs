use crate::faulty::{Fault, Faulty, Op};
use s3db::gc::sweep;
use s3db::{Backend, Cas, Collection, GcConfig};
use std::time::Duration;

const WIDGETS: Collection = Collection::new("widgets");
const ENTRY: &str = "widgets/a.json";

/// An overwrite that failed left the live value archived. The sweep finds that
/// archive old and unclaimed, and the entry is deleted, counting on it, just
/// before the sweep removes it.
#[tokio::test]
async fn a_delete_during_the_history_sweep_stays_restorable() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let _ = WIDGETS.put(backend.as_ref(), &cipher, "a", &1u32, None).await.unwrap();
    let etag = backend.get(ENTRY).await.unwrap().1.unwrap();
    backend.next(Op::Put, ENTRY, Fault::Fail);
    let overwrite = WIDGETS.put(backend.as_ref(), &cipher, "a", &2u32, Some(&etag)).await;
    assert!(overwrite.is_err());
    tokio::time::sleep(Duration::from_millis(5)).await;

    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let delete = async move {
        WIDGETS.delete(other.as_ref(), &other_cipher, "a").await.unwrap();
    };
    let archive = format!("widgets/.history/a/{etag}.json");
    backend.next(Op::Delete, &archive, Fault::After(Box::pin(delete)));
    let config = {
        let mut built = GcConfig::default();
        built.history_max_age = Some(Duration::ZERO);
        built
    };
    let _ = sweep(backend.as_ref(), &cipher, &WIDGETS, &config).await.unwrap();
    // Not reached if the sweep leaves the archive alone.
    if backend.has_faults() {
        WIDGETS.delete(backend.as_ref(), &cipher, "a").await.unwrap();
    }

    assert_eq!(backend.get(ENTRY).await.unwrap().1, None);
    WIDGETS.restore::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(
        WIDGETS.get::<u32>(backend.as_ref(), &cipher, "a").await.unwrap().0,
        Some(1)
    );

    // Once the entry moves on, the archive is as prunable as any other, and as
    // that of the restored value.
    let etag = backend.get(ENTRY).await.unwrap().1;
    let cas = WIDGETS
        .put(backend.as_ref(), &cipher, "a", &3u32, etag.as_deref())
        .await
        .unwrap();
    assert_eq!(cas, Cas::Ok);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let report = sweep(backend.as_ref(), &cipher, &WIDGETS, &config).await.unwrap();
    assert_eq!(report.history_versions_pruned, 2);
}
