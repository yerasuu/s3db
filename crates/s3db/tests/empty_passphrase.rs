//! An empty passphrase protects nothing, so no new key may be created under
//! one. Buckets that already were still have to open.

use s3db::ErrorKind;
use s3db::bootstrap::{change_passphrase, get_or_create_cipher, get_or_create_cipher_for, open_cipher};
use s3db::key_rotation::{get_or_create_keyring, rotate};
use s3db::{Backend, Cas, EncryptionMode, LocalBackend, LocalEngine, LocalParams};
use std::collections::HashMap;
use std::path::Path;

const CONFIG_KEY: &str = ".conf/encryption.json";

/// Written by 0.6.3 with the passphrase `""`, along with an object it sealed
/// as `k`. Stored rather than generated because creating one is now refused.
const SINGLE_KEY_CONFIG: &str = r#"{
  "kdf_version": 1,
  "salt": "Xkbng6BCt3FW9+uTlCf1BA==",
  "wrapped_key": "HEGReKmR1btHbUJGmfwcchVLJQ/F4ymxADZYxV2VRWlu3/LNHVAjISQxga9PdZt704LJ+94RibuPqzUalPp9zWVHWsc/llX5/Q==",
  "verifier": "0Iqhxlgox3pAcdRPXgFCpzW97zmmkEU+ANBMp83Zg0adtCDv3hGDlSF4VUYk8nTMju/uTvyAbISwtuWBpeA7vQ==",
  "mac": "zVfWrIOmzhnQqls5csW7VSAuforfrLWiAPOFFNcwr4upk/xTi4blCvk="
}"#;
const SINGLE_KEY_SEALED: [u8; 49] = [
    51, 109, 191, 113, 10, 235, 157, 194, 139, 232, 154, 225, 148, 20, 119, 73, 92, 20, 76, 35, 229, 198, 104, 93, 0,
    29, 120, 253, 17, 35, 2, 100, 191, 56, 86, 238, 182, 177, 79, 36, 131, 3, 211, 193, 72, 250, 223, 20, 10,
];

const KEYRING_CONFIG: &str = r#"{
  "active_key_id": "4e2ff8834eea19c37887832fec492a91",
  "keys": [
    {
      "key_id": "4e2ff8834eea19c37887832fec492a91",
      "kdf_version": 1,
      "salt": "6GBFjxGJcPV0JfCK8ENmtA==",
      "wrapped_key": "liGikHMiBW9ZZYLiobBKQmadw1y/wcrQAIcMvhedXcV3x++7blxxsIPc2ZchJxaWF/j7jggWOHW9pAyeOvL/O4a+eGiyPS/U2w==",
      "verifier": "gBbPI1g2O8K3bfsvejIiaKKYVIsX6vA6AElVNX5UtJNxNaxZAXKBzJ6VuPyEbd5pWsGNlsVa1VZdK8bzHLZ1fA==",
      "retired_at_ms": null
    }
  ],
  "mac": "5VR4saWJ8XyU2bfT/o1AvJCzYZ/zrvAlAKdsKvw0Dd4UgdDnArG4KVE="
}"#;
const KEYRING_SEALED: [u8; 49] = [
    2, 105, 39, 168, 193, 196, 160, 197, 195, 198, 58, 68, 199, 66, 110, 13, 175, 149, 81, 151, 14, 180, 151, 229, 0,
    223, 14, 243, 93, 140, 29, 225, 155, 41, 189, 26, 157, 249, 3, 252, 233, 136, 20, 188, 226, 87, 126, 209, 248,
];

fn backend(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

async fn store_config(backend: &dyn Backend, config: &str) {
    let stored = backend.put_cas(CONFIG_KEY, config.into(), None).await.unwrap();
    assert_eq!(stored, Cas::Ok);
}

#[tokio::test]
async fn creating_a_bucket_with_an_empty_passphrase_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());

    let err = get_or_create_cipher(&backend, "").await.unwrap_err();
    assert!(format!("{err:#}").contains("empty passphrase"), "{err:#}");
    assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{:#}", err);
    let err = get_or_create_keyring(&backend, "", &HashMap::new()).await.unwrap_err();
    assert!(format!("{err:#}").contains("empty passphrase"), "{err:#}");
    assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{:#}", err);

    assert_eq!(backend.get(CONFIG_KEY).await.unwrap(), (Vec::new(), None));
}

#[tokio::test]
async fn rotating_to_an_empty_passphrase_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let mut ring = get_or_create_keyring(&backend, "p1", &HashMap::new()).await.unwrap();
    let active = ring.active_key_id().to_string();
    let before = backend.get(CONFIG_KEY).await.unwrap();

    let err = rotate(&backend, &mut ring, "").await.unwrap_err();
    assert!(format!("{err:#}").contains("empty passphrase"), "{err:#}");
    assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{:#}", err);
    assert_eq!(backend.get(CONFIG_KEY).await.unwrap(), before);
    assert_eq!(ring.active_key_id(), active);
}

#[tokio::test]
async fn an_existing_bucket_with_an_empty_passphrase_still_opens() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    store_config(&backend, SINGLE_KEY_CONFIG).await;

    for cipher in [
        get_or_create_cipher(&backend, "").await.unwrap(),
        open_cipher(&backend, "").await.unwrap(),
    ] {
        assert_eq!(cipher.open("k", &SINGLE_KEY_SEALED).unwrap(), b"old data");
    }
}

#[tokio::test]
async fn an_existing_keyring_with_an_empty_passphrase_opens_and_can_rotate_away_from_it() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    store_config(&backend, KEYRING_CONFIG).await;

    let mut ring = get_or_create_keyring(&backend, "", &HashMap::new()).await.unwrap();
    assert_eq!(ring.open("k", &KEYRING_SEALED).unwrap(), b"old data");

    let retired = HashMap::from([(ring.active_key_id().to_string(), String::new())]);
    rotate(&backend, &mut ring, "p2").await.unwrap();
    let ring = get_or_create_keyring(&backend, "p2", &retired).await.unwrap();
    assert_eq!(ring.open("k", &KEYRING_SEALED).unwrap(), b"old data");
}

#[tokio::test]
async fn changing_to_an_empty_passphrase_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    get_or_create_cipher(&backend, "p1").await.unwrap();
    let before = backend.get(CONFIG_KEY).await.unwrap();

    let err = change_passphrase(&backend, "p1", "").await.unwrap_err();
    assert!(format!("{err:#}").contains("empty passphrase"), "{err:#}");
    assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{:#}", err);
    assert_eq!(backend.get(CONFIG_KEY).await.unwrap(), before);
}

#[tokio::test]
async fn an_existing_bucket_can_change_away_from_an_empty_passphrase() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    store_config(&backend, SINGLE_KEY_CONFIG).await;

    change_passphrase(&backend, "", "p2").await.unwrap();

    let cipher = open_cipher(&backend, "p2").await.unwrap();
    assert_eq!(cipher.open("k", &SINGLE_KEY_SEALED).unwrap(), b"old data");
    assert!(open_cipher(&backend, "").await.is_err());
}

/// With encryption off there is no key for the passphrase to protect.
#[tokio::test]
async fn disabled_encryption_needs_no_passphrase() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    get_or_create_cipher_for(&backend, EncryptionMode::Disabled, "")
        .await
        .unwrap();
}
