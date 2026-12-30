//! History retention reaches deleted entries, without taking away what
//! `Collection::restore` still needs.
#![allow(deprecated)]

use s3db::cipher::SALT_LEN;
use s3db::gc::sweep;
use s3db::{Backend, Cas, Cipher, Collection, ErrorKind, GcConfig, LocalBackend, LocalEngine, LocalParams};
use std::time::Duration;

#[tokio::test]
async fn sweep_prunes_a_deleted_entrys_history_but_keeps_it_restorable() {
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::derive("test passphrase", &[9u8; SALT_LEN]).unwrap();
    let coll = Collection::new("widgets");
    assert_eq!(coll.put(&backend, &cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
    let (_, etag) = coll.get::<u32>(&backend, &cipher, "a").await.unwrap();
    assert_eq!(
        coll.put(&backend, &cipher, "a", &2u32, etag.as_deref()).await.unwrap(),
        Cas::Ok
    );
    coll.delete(&backend, &cipher, "a").await.unwrap();
    assert_eq!(coll.list_versions(&backend, "a").await.unwrap().len(), 2);
    tokio::time::sleep(Duration::from_millis(5)).await;

    let keep_tombstone = {
        let mut built = GcConfig::default();
        built.history_max_age = Some(Duration::ZERO);
        built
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
    let forget_tombstone = {
        let mut built = keep_tombstone;
        built.tombstone_purge_age = Duration::ZERO;
        built
    };
    assert!(
        sweep(&backend, &cipher, &coll, &forget_tombstone)
            .await
            .unwrap()
            .is_complete()
    );
    assert!(coll.list_versions(&backend, "a").await.unwrap().is_empty());
}

/// `created_at` answers for the first time ever, so nothing else may stay, but
/// that record has to.
#[tokio::test]
async fn only_the_creation_time_of_a_deleted_entry_outlives_the_sweeps() {
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::derive("test passphrase", &[9u8; SALT_LEN]).unwrap();
    let coll = Collection::new("widgets");
    assert_eq!(coll.put(&backend, &cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
    let created_at = coll.created_at(&backend, &cipher, "a").await.unwrap();
    assert!(created_at.is_some());
    coll.delete(&backend, &cipher, "a").await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;

    let everything = GcConfig::default()
        .with_tombstone_purge_age(Duration::ZERO)
        .with_history_max_age(Some(Duration::ZERO));
    for _ in 0..2 {
        assert!(
            sweep(&backend, &cipher, &coll, &everything)
                .await
                .unwrap()
                .is_complete()
        );
    }
    let left = backend.list_prefix("widgets/").await.unwrap();
    let left: Vec<&str> = left.iter().map(|(key, _)| key.as_str()).collect();
    assert_eq!(left, ["widgets/.created/a.json"]);

    assert_eq!(coll.put(&backend, &cipher, "a", &2u32, None).await.unwrap(), Cas::Ok);
    assert_eq!(coll.created_at(&backend, &cipher, "a").await.unwrap(), created_at);
}

/// Which version `restore` needs is only in the tombstone, so a bad one keeps
/// that entry's whole history and nothing else's.
#[tokio::test]
async fn an_unreadable_tombstone_does_not_stop_history_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::derive("test passphrase", &[9u8; SALT_LEN]).unwrap();
    let coll = Collection::new("widgets");
    // "0" is listed, and so swept, before "a".
    for name in ["0", "a"] {
        assert_eq!(coll.put(&backend, &cipher, name, &1u32, None).await.unwrap(), Cas::Ok);
        let (_, etag) = coll.get::<u32>(&backend, &cipher, name).await.unwrap();
        assert_eq!(
            coll.put(&backend, &cipher, name, &2u32, etag.as_deref()).await.unwrap(),
            Cas::Ok
        );
    }
    coll.delete(&backend, &cipher, "0").await.unwrap();
    let (tombstone, _) = backend.list_prefix("widgets/.deleted/").await.unwrap().remove(0);
    let (_, etag) = backend.get(&tombstone).await.unwrap();
    assert_eq!(
        backend
            .put_cas(&tombstone, b"damaged".to_vec(), etag.as_deref())
            .await
            .unwrap(),
        Cas::Ok
    );
    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = {
        let mut built = GcConfig::default();
        built.history_max_age = Some(Duration::ZERO);
        built
    };

    let report = sweep(&backend, &cipher, &coll, &config).await.unwrap();
    assert!(!report.is_complete());
    assert_eq!(report.history_versions_pruned, 1);
    // Once, although both of its versions ask for it.
    let [unreadable] = report.unreadable.kept() else {
        panic!("{report:?}");
    };
    assert_eq!((&unreadable.key, unreadable.kind), (&tombstone, ErrorKind::Corrupt));

    assert!(coll.list_versions(&backend, "a").await.unwrap().is_empty());
    assert_eq!(coll.list_versions(&backend, "0").await.unwrap().len(), 2);
}
