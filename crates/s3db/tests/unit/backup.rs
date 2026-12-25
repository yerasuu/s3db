use super::*;
use crate::backup::BackupOptions;
use crate::local::LocalBackend;

fn test_backend_and_cipher(root: &std::path::Path, salt: u8) -> (LocalBackend, Cipher) {
    let backend = crate::local::test_support::files_backend(root);
    let cipher = Cipher::derive("test passphrase", &[salt; crate::cipher::SALT_LEN]).unwrap();
    (backend, cipher)
}

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
struct Widget {
    count: u32,
}

#[tokio::test]
async fn restore_cleans_up_its_progress_marker_once_complete() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path(), 51);
    let coll = Collection::new("widgets");
    let _ = coll
        .put(&backend, &cipher, "a", &Widget { count: 1 }, None)
        .await
        .unwrap();
    backup_collection(
        Source::new(&backend, &cipher),
        Destination::new(&backend, &cipher),
        &coll,
        "backup1",
        BackupOptions::default(),
    )
    .await
    .unwrap();
    let _ = backend.delete(&coll.key("a").unwrap()).await.unwrap();

    restore_collection(
        Source::new(&backend, &cipher),
        Destination::new(&backend, &cipher),
        &coll,
        "backup1",
        RestoreOptions::default(),
    )
    .await
    .unwrap();

    let (_, etag) = crate::payload::get_json::<RestoreProgress>(&backend, &restore_progress_key(&coll), &cipher)
        .await
        .unwrap();
    assert!(
        etag.is_none(),
        "a completed, verified restore must not leave its progress marker behind"
    );
}

#[tokio::test]
async fn restore_one_tombstone_refuses_a_name_that_would_escape_the_deleted_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path(), 53);
    let coll = Collection::new("widgets");

    // A well-formed key holding the tombstone content -- what matters here
    // is the `name` argument below, which in the real restore loop comes
    // straight from stripping a *listed* backup key with no validation of
    // its own. A tampered or untrusted backup source can list anything.
    let key = ".conf/backups/backup1/widgets/.deleted/evil.json";
    let tombstone = Tombstone {
        format: crate::RecordFormat::CURRENT,
        deleted_at_ms: 1,
        purge_state: crate::collection::PurgeState::Purged,
        ..Tombstone::default()
    };
    let _ = put_json(&backend, key, &tombstone, None, &cipher).await.unwrap();

    let ctx = RestoreCtx {
        backup_backend: &backend,
        backup_cipher: &cipher,
        dest_backend: &backend,
        dest_cipher: &cipher,
        collection: &coll,
        backup_id: "backup1",
        backup_view: &Collection::new(".conf/backups/backup1/widgets"),
        includes_history: true,
        includes_times: true,
        started_at_ms: 0,
    };
    let err = restore_one_tombstone(&ctx, key, "../../evil").await.unwrap_err();
    assert!(err.to_string().contains("entity name"), "unexpected error: {err}");
    assert!(
        crate::payload::get_json::<Tombstone>(&backend, "evil.json", &cipher)
            .await
            .unwrap()
            .1
            .is_none(),
        "the crafted name must never have been written anywhere"
    );
}
