//! An existing object with no bytes is damage or tampering, never a default
//! value: nothing this crate seals is empty.

use s3db::ErrorKind;
use s3db::bootstrap::get_or_create_cipher;
use s3db::key_rotation::get_or_create_keyring;
use s3db::{Backend, Cas, Cipher, Collection, LocalBackend, LocalEngine, LocalParams, get_json, put_json};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
struct User {
    name: String,
    admin: bool,
}

fn backend(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

#[tokio::test]
async fn an_emptied_object_is_an_error_not_a_default_value() {
    let modes = [
        ("sealed", Cipher::from_key(&[7; 32], Default::default())),
        ("plaintext", Cipher::disabled()),
    ];
    for (mode, cipher) in modes {
        let dir = tempfile::tempdir().unwrap();
        let backend = backend(dir.path());
        let users = Collection::new("users");
        let alice = User {
            name: "alice".into(),
            admin: false,
        };
        assert_eq!(
            users.put(&backend, &cipher, "alice", &alice, None).await.unwrap(),
            Cas::Ok
        );

        let key = users.key("alice").unwrap();
        let (_, etag) = backend.get(&key).await.unwrap();
        assert_eq!(
            backend.put_cas(&key, Vec::new(), etag.as_deref()).await.unwrap(),
            Cas::Ok
        );

        let read = users.get::<User>(&backend, &cipher, "alice").await;
        assert!(read.is_err(), "{mode}: {read:?}");
        let read = get_json::<User>(&backend, &key, &cipher).await;
        assert!(read.is_err(), "{mode}: {read:?}");
    }
}

#[tokio::test]
async fn a_missing_object_still_reads_as_the_default_with_no_etag() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let cipher = Cipher::from_key(&[7; 32], Default::default());

    let (value, etag) = get_json::<User>(&backend, "users/nobody.json", &cipher).await.unwrap();
    assert_eq!((value, etag), (User::default(), None));
}

#[tokio::test]
async fn an_object_that_does_not_open_is_named_in_the_error() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let written = Cipher::from_key(&[7; 32], Default::default());
    assert_eq!(
        put_json(&backend, "users/alice", &User::default(), None, &written)
            .await
            .unwrap(),
        Cas::Ok
    );

    let other = Cipher::from_key(&[8; 32], Default::default());
    let err = get_json::<User>(&backend, "users/alice", &other).await.unwrap_err();
    assert!(format!("{err:#}").contains("users/alice"), "{err:#}");
}

#[tokio::test]
async fn an_emptied_encryption_config_is_reported_as_empty() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let key = ".conf/encryption.json";
    assert_eq!(backend.put_cas(key, Vec::new(), None).await.unwrap(), Cas::Ok);

    let cipher = get_or_create_cipher(&backend, "pw").await.unwrap_err();
    let ring = get_or_create_keyring(&backend, "pw", &HashMap::new())
        .await
        .unwrap_err();
    for err in [cipher, ring] {
        assert_eq!(ErrorKind::of(&err), ErrorKind::Corrupt, "{err:#}");
        let err = format!("{err:#}");
        assert!(err.contains(key) && err.contains("exists but is empty"), "{err}");
    }
    assert_eq!(backend.get(key).await.unwrap().0, b"", "nothing is written over it");
}
