//! What `bootstrap` makes of a bucket it did not set up itself.

use s3db::bootstrap::{change_passphrase, get_or_create_cipher, migrate_unwrapped_meta, open_cipher};
use s3db::key_rotation::get_or_create_keyring;
use s3db::{Backend, CipherAlgorithm, LocalBackend, LocalEngine, LocalParams};
use std::collections::HashMap;
use std::path::Path;

const CONFIG_KEY: &str = ".conf/encryption.json";

fn backend(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams {
        bucket: root.to_string_lossy().into_owned(),
        engine: LocalEngine::Redb,
    })
}

/// It used to be reported as a bucket in an old format that needs every object
/// re-encrypted, which sends the operator off to do needless damage.
#[tokio::test]
async fn a_keyring_bucket_is_named_as_one() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    get_or_create_keyring(&backend, "pw", &HashMap::new()).await.unwrap();
    let before = backend.get(CONFIG_KEY).await.unwrap();

    for err in [
        open_cipher(&backend, "pw").await.unwrap_err(),
        get_or_create_cipher(&backend, "pw").await.unwrap_err(),
        change_passphrase(&backend, "pw", "new").await.unwrap_err(),
        migrate_unwrapped_meta(&backend, "pw", CipherAlgorithm::default())
            .await
            .unwrap_err(),
    ] {
        let msg = format!("{err:#}");
        assert!(msg.contains("get_or_create_keyring"), "{msg}");
        assert!(!msg.contains("migrat"), "{msg}");
    }
    assert_eq!(backend.get(CONFIG_KEY).await.unwrap(), before);
}
