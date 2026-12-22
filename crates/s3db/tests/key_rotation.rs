//! `rotate` and `forget_key` rewrite and re-sign `.conf/encryption.json`, so
//! they may only do it from a `KeyRing` that matches what is stored there.

use s3db::key_rotation::{KeyRing, forget_key, get_or_create_keyring, rotate};
use s3db::{Backend, LocalBackend, LocalEngine, LocalParams};
use std::collections::HashMap;
use std::path::Path;

const CONFIG_KEY: &str = ".conf/encryption.json";

fn backend(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams {
        bucket: root.to_string_lossy().into_owned(),
        engine: LocalEngine::Redb,
    })
}

fn passphrases(retired: &[(&str, &str)]) -> HashMap<String, String> {
    retired.iter().map(|(id, p)| (id.to_string(), p.to_string())).collect()
}

/// A bucket on its third key generation: the ring that did the rotations,
/// one loaded before the last of them, and the key ids in order.
async fn three_generations(backend: &dyn Backend) -> (KeyRing, KeyRing, [String; 3]) {
    let mut current = get_or_create_keyring(backend, "p1", &HashMap::new()).await.unwrap();
    let k1 = current.active_key_id().to_string();
    let k2 = rotate(backend, &mut current, "p2").await.unwrap();
    let stale = get_or_create_keyring(backend, "p2", &passphrases(&[(&k1, "p1")]))
        .await
        .unwrap();
    let k3 = rotate(backend, &mut current, "p3").await.unwrap();
    (current, stale, [k1, k2, k3])
}

#[tokio::test]
async fn forget_key_refuses_a_ring_from_before_another_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let (current, stale, [k1, k2, _]) = three_generations(&backend).await;
    let before = backend.get(CONFIG_KEY).await.unwrap();

    let err = forget_key(&backend, &stale, &k1).await.unwrap_err();
    assert!(format!("{err:#}").contains("stale KeyRing"), "{err:#}");
    assert_eq!(backend.get(CONFIG_KEY).await.unwrap(), before);

    // The bucket still opens, and an up-to-date ring can do the cleanup.
    let retired = passphrases(&[(&k1, "p1"), (&k2, "p2")]);
    get_or_create_keyring(&backend, "p3", &retired).await.unwrap();
    forget_key(&backend, &current, &k1).await.unwrap();
    get_or_create_keyring(&backend, "p3", &passphrases(&[(&k2, "p2")]))
        .await
        .unwrap();
}

#[tokio::test]
async fn rotate_refuses_a_ring_from_before_another_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let (_, mut stale, [_, k2, _]) = three_generations(&backend).await;
    let before = backend.get(CONFIG_KEY).await.unwrap();

    let err = rotate(&backend, &mut stale, "p4").await.unwrap_err();
    assert!(format!("{err:#}").contains("stale KeyRing"), "{err:#}");
    assert_eq!(backend.get(CONFIG_KEY).await.unwrap(), before);
    assert_eq!(
        stale.active_key_id(),
        k2,
        "a refused rotation leaves the ring as it was"
    );
}
