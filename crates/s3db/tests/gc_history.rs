//! History retention reaches deleted entries, without taking away what
//! `Collection::restore` still needs.
#![allow(deprecated)]

use s3db::cipher::SALT_LEN;
use s3db::gc::sweep;
use s3db::{Cipher, Collection, GcConfig, LocalBackend, LocalEngine, LocalParams};
use std::time::Duration;

#[tokio::test]
async fn sweep_prunes_a_deleted_entrys_history_but_keeps_it_restorable() {
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams {
        bucket: dir.path().to_string_lossy().into_owned(),
        engine: LocalEngine::Files,
    });
    let cipher = Cipher::derive("test passphrase", &[9u8; SALT_LEN]).unwrap();
    let coll = Collection::new("widgets");
    coll.put_versioned(&backend, &cipher, "a", &1u32, None).await.unwrap();
    let (_, etag) = coll.get::<u32>(&backend, &cipher, "a").await.unwrap();
    coll.put_versioned(&backend, &cipher, "a", &2u32, etag.as_deref())
        .await
        .unwrap();
    coll.delete(&backend, &cipher, "a").await.unwrap();
    assert_eq!(coll.list_versions(&backend, "a").await.unwrap().len(), 2);
    tokio::time::sleep(Duration::from_millis(5)).await;

    let keep_tombstone = GcConfig {
        history_max_age: Some(Duration::ZERO),
        ..GcConfig::default()
    };
    let report = sweep(&backend, &cipher, &coll, &keep_tombstone).await.unwrap();
    assert_eq!(
        report.history_versions_pruned, 1,
        "the overwritten version is past its age"
    );
    coll.restore::<u32>(&backend, &cipher, "a").await.unwrap();
    assert_eq!(coll.get::<u32>(&backend, &cipher, "a").await.unwrap().0, Some(2));

    coll.delete(&backend, &cipher, "a").await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let forget_tombstone = GcConfig {
        tombstone_purge_age: Duration::ZERO,
        ..keep_tombstone
    };
    sweep(&backend, &cipher, &coll, &forget_tombstone).await.unwrap();
    assert!(coll.list_versions(&backend, "a").await.unwrap().is_empty());
}
