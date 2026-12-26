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
    assert_eq!(
        WIDGETS.put(backend.as_ref(), &cipher, "a", &1u32, None).await.unwrap(),
        Cas::Ok
    );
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
    assert!(
        sweep(backend.as_ref(), &cipher, &WIDGETS, &config)
            .await
            .unwrap()
            .is_complete()
    );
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

/// One is about to delete an archived version, which it has seen there, when the other
/// prunes it. Both counted it.
#[tokio::test]
async fn a_version_that_two_sweeps_prune_at_once_counts_once() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    assert_eq!(
        WIDGETS.put(backend.as_ref(), &cipher, "a", &1u32, None).await.unwrap(),
        Cas::Ok
    );
    let etag = backend.get(ENTRY).await.unwrap().1.unwrap();
    let cas = WIDGETS.put(backend.as_ref(), &cipher, "a", &2u32, Some(&etag)).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = GcConfig::default().with_history_max_age(Some(Duration::ZERO));

    let (other, other_cipher, other_config) = (backend.sibling(), cipher.clone(), config);
    let (tell, told) = tokio::sync::oneshot::channel();
    let whole_sweep = async move {
        let report = sweep(other.as_ref(), &other_cipher, &WIDGETS, &other_config).await;
        tell.send(report.unwrap()).unwrap();
    };
    let archive = format!("widgets/.history/a/{etag}.json");
    backend.next(Op::Delete, &archive, Fault::After(Box::pin(whole_sweep)));

    let ours = sweep(backend.as_ref(), &cipher, &WIDGETS, &config).await.unwrap();
    assert!(!backend.has_faults());
    let theirs = told.await.unwrap();
    assert_eq!((ours.history_versions_pruned, theirs.history_versions_pruned), (0, 1));
    assert!(ours.is_complete() && theirs.is_complete(), "{ours:?} {theirs:?}");
    assert!(WIDGETS.list_versions(backend.as_ref(), "a").await.unwrap().is_empty());
}
