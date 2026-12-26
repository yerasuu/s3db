//! A bucket's encryption config that is damaged, absent or short of a
//! passphrase, told apart by `ErrorKind`.

use s3db::bootstrap::{change_passphrase, get_or_create_cipher, migrate_unwrapped_meta, open_cipher};
use s3db::key_rotation::{get_or_create_keyring, rotate};
use s3db::{Backend, Cas, CipherAlgorithm, ErrorKind, LocalBackend, LocalEngine, LocalParams};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::Path;

const CONFIG: &str = ".conf/encryption.json";

fn backend(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

#[track_caller]
fn assert_kind(error: &anyhow::Error, kind: ErrorKind) {
    assert_eq!(ErrorKind::of(error), kind, "{error:#}");
}

async fn config(backend: &LocalBackend) -> Value {
    serde_json::from_slice(&backend.get(CONFIG).await.unwrap().0).unwrap()
}

async fn store(backend: &LocalBackend, config: &Value) {
    let etag = backend.get(CONFIG).await.unwrap().1;
    let body = serde_json::to_vec(config).unwrap();
    let written = backend.put_cas(CONFIG, body, etag.as_deref()).await;
    assert_eq!(written.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn what_needs_a_bootstrapped_bucket_is_a_configuration_error_without_one() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let error = change_passphrase(&backend, "a", "b").await.unwrap_err();
    assert_kind(&error, ErrorKind::Config);
    let error = migrate_unwrapped_meta(&backend, "a", CipherAlgorithm::default())
        .await
        .unwrap_err();
    assert_kind(&error, ErrorKind::Config);

    let mut ring = get_or_create_keyring(&backend, "a", &HashMap::new()).await.unwrap();
    backend.delete(CONFIG).await.unwrap().ensure_complete().unwrap();
    let error = rotate(&backend, &mut ring, "b").await.unwrap_err();
    assert_kind(&error, ErrorKind::Config);
}

#[tokio::test]
async fn a_damaged_single_key_config_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    get_or_create_cipher(&backend, "a").await.unwrap();
    let good = config(&backend).await;
    for (field, value) in [("salt", "!"), ("salt", "AAAA"), ("mac", "!")] {
        let mut damaged = good.clone();
        damaged[field] = json!(value);
        store(&backend, &damaged).await;
        let error = open_cipher(&backend, "a").await.unwrap_err();
        assert_kind(&error, ErrorKind::Corrupt);
    }

    // As the versions before key wrapping stored it.
    let salt = good["salt"].as_str().unwrap();
    for (salt, verifier) in [("!", ""), ("AAAA", ""), (salt, "!")] {
        let verifier = if verifier.is_empty() { "AAAA" } else { verifier };
        store(&backend, &json!({"salt": salt, "verifier": verifier})).await;
        let error = migrate_unwrapped_meta(&backend, "a", CipherAlgorithm::default())
            .await
            .unwrap_err();
        assert_kind(&error, ErrorKind::Corrupt);
    }
}

#[tokio::test]
async fn a_key_ring_config_tells_damage_from_a_missing_passphrase() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let none = HashMap::new();
    let mut ring = get_or_create_keyring(&backend, "a", &none).await.unwrap();
    rotate(&backend, &mut ring, "b").await.unwrap();
    let error = get_or_create_keyring(&backend, "b", &none).await.unwrap_err();
    assert_kind(&error, ErrorKind::Config);

    let good = config(&backend).await;
    let mut unknown_active = good.clone();
    unknown_active["active_key_id"] = json!("nobody");
    let mut bad_salt = good.clone();
    bad_salt["keys"][1]["salt"] = json!("!");
    let mut short_salt = good.clone();
    short_salt["keys"][1]["salt"] = json!("AAAA");
    let mut wrong_shape = good.clone();
    wrong_shape["keys"] = json!(3);
    for damaged in [unknown_active, bad_salt, short_salt, wrong_shape] {
        store(&backend, &damaged).await;
        let error = get_or_create_keyring(&backend, "b", &none).await.unwrap_err();
        assert_kind(&error, ErrorKind::Corrupt);
    }
}
