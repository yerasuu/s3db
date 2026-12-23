//! `.conf/encryption.json` says which bucket it belongs to, and an application
//! can pin that: without it, a store holding two buckets under one passphrase
//! can serve either as the other.

use s3db::bootstrap::{
    ENCRYPTION_META_KEY, MigrationOutcome, change_passphrase, get_or_create_cipher, migrate_unwrapped_meta, open_cipher,
};
use s3db::key_rotation::{forget_key, get_or_create_keyring, rotate};
use s3db::{Backend, Cas, Cipher, CipherAlgorithm, CompressionStrategy, LocalBackend, LocalEngine, LocalParams};
use serde_json::{Value, json};
use std::collections::HashMap;

/// Both written by v0.6.3 with the passphrase `pw`.
const V063_SINGLE: &str = r#"{
  "kdf_version": 1,
  "salt": "b4JaKkdvMNu91XZ99BY3Yg==",
  "wrapped_key": "cZ5LncwyRxe5ewRnb8ma1+jff5TGz28BACCfeRl8eKBK/jaSuhwnGXF2CTjbjqGGmXHsE009aWD1omjn44v+uLB9oLbke3hVzw==",
  "verifier": "20PvN1/46f/755AL0m+BkAzBcjxCQ+5FAJzzqkeQ/0ku4u9MnLnszuclL5HF5dLkh8QtgvCLnxL0D8nE3Ig4jA==",
  "mac": "0Z02x5y3fkciWj2T8Xrw0NPkD6fbVPZTAKiKXjJeg3W/eHH8zYC+auY="
}"#;
const V063_RING: &str = r#"{
  "active_key_id": "41584438815038c52f416546f6c866cc",
  "keys": [
    {
      "key_id": "41584438815038c52f416546f6c866cc",
      "kdf_version": 1,
      "salt": "FCaBGyYRWYIjearSretOTQ==",
      "wrapped_key": "IKUmo0Yn4Zy8MUAQPeLMCzb2T517fE2AABV4EpSpCTcQ1IvhmAoeyFx4WXfvF1fm9NsUX5EDy+PZenTJRKGuh6lVgfYpLqv12w==",
      "verifier": "kthRDdG3v3dcY+rKFD/Q/pGUAfsV8/3BAJ3/07sIFFv28J1G/PyOyvADLk8/nvmkD/7NZDBIPtCdaXWwwgTZPw==",
      "retired_at_ms": null
    }
  ],
  "mac": "AxSAcCDivFINSveYOA0fSxDFATjEXmkcAD9DHKj6UAPRdGTLZr8QNw8="
}"#;

fn bucket() -> (tempfile::TempDir, LocalBackend) {
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams {
        bucket: dir.path().to_string_lossy().into_owned(),
        engine: LocalEngine::Redb,
    });
    (dir, backend)
}

async fn raw_config(backend: &dyn Backend) -> Vec<u8> {
    backend.get(ENCRYPTION_META_KEY).await.unwrap().0
}

async fn config(backend: &dyn Backend) -> Value {
    serde_json::from_slice(&raw_config(backend).await).unwrap()
}

async fn store_config(backend: &dyn Backend, bytes: &[u8]) {
    let (_, etag) = backend.get(ENCRYPTION_META_KEY).await.unwrap();
    let stored = backend
        .put_cas(ENCRYPTION_META_KEY, bytes.to_vec(), etag.as_deref())
        .await
        .unwrap();
    assert_eq!(stored, Cas::Ok);
}

fn no_retired() -> HashMap<String, String> {
    HashMap::new()
}

#[tokio::test]
async fn every_new_bucket_gets_its_own_id_in_both_shapes() {
    let mut ids = Vec::new();
    for _ in 0..2 {
        let (_dir, single) = bucket();
        get_or_create_cipher(&single, "pw").await.unwrap();
        let (_dir, ring) = bucket();
        get_or_create_keyring(&ring, "pw", &no_retired()).await.unwrap();
        for config in [config(&single).await, config(&ring).await] {
            assert_eq!(config["format"], 1, "{config}");
            ids.push(config["bucket_id"].as_str().unwrap().to_string());
        }
    }
    assert!(ids.iter().all(|id| id.len() == 32), "{ids:?}");
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 4, "{ids:?}");
}

/// The tag has to cover the new fields. Dropping one is also what v0.6.3 does
/// on reading, since it ignores fields it doesn't know: that this fails is why
/// it refuses such a config instead of rewriting it without them.
#[tokio::test]
async fn a_changed_or_missing_identity_fails_authentication() {
    let (_dir, single) = bucket();
    get_or_create_cipher(&single, "pw").await.unwrap();
    let (_dir, ring) = bucket();
    get_or_create_keyring(&ring, "pw", &no_retired()).await.unwrap();

    let edits: [fn(&mut Value); 4] = [
        |c| c["bucket_id"] = json!("00000000000000000000000000000000"),
        |c| drop(c.as_object_mut().unwrap().remove("bucket_id")),
        |c| drop(c.as_object_mut().unwrap().remove("format")),
        |c| {
            c.as_object_mut().unwrap().remove("bucket_id");
            c.as_object_mut().unwrap().remove("format");
        },
    ];
    for backend in [&single, &ring] {
        let original = config(backend).await;
        for edit in edits {
            let mut edited = original.clone();
            edit(&mut edited);
            assert_ne!(edited, original);
            store_config(backend, &serde_json::to_vec(&edited).unwrap()).await;
            let err = if std::ptr::eq(backend, &single) {
                open_cipher(backend, "pw").await.map(drop).unwrap_err()
            } else {
                get_or_create_keyring(backend, "pw", &no_retired())
                    .await
                    .map(drop)
                    .unwrap_err()
            };
            assert!(format!("{err:#}").contains("doesn't match the passphrase"), "{err:#}");
        }
    }
}

/// Otherwise a later version's config reads as a wrong passphrase, and an
/// operator goes looking for the wrong problem.
#[tokio::test]
async fn a_newer_format_is_refused_by_name_and_left_alone() {
    let (_dir, single) = bucket();
    get_or_create_cipher(&single, "pw").await.unwrap();
    let (_dir, ring) = bucket();
    let mut loaded = get_or_create_keyring(&ring, "pw", &no_retired()).await.unwrap();
    for backend in [&single, &ring] {
        let mut newer = config(backend).await;
        newer["format"] = json!(99);
        store_config(backend, &serde_json::to_vec(&newer).unwrap()).await;
    }
    let before = (raw_config(&single).await, raw_config(&ring).await);

    for err in [
        open_cipher(&single, "pw").await.map(drop).unwrap_err(),
        get_or_create_cipher(&single, "pw").await.map(drop).unwrap_err(),
        change_passphrase(&single, "pw", "new").await.unwrap_err(),
        migrate_unwrapped_meta(&single, "pw", CipherAlgorithm::default())
            .await
            .map(drop)
            .unwrap_err(),
        get_or_create_keyring(&ring, "pw", &no_retired())
            .await
            .map(drop)
            .unwrap_err(),
        rotate(&ring, &mut loaded, "new").await.map(drop).unwrap_err(),
        forget_key(&ring, &loaded, "any").await.unwrap_err(),
    ] {
        let msg = format!("{err:#}");
        assert!(msg.contains("format 99") && msg.contains("newer version"), "{msg}");
    }
    assert_eq!((raw_config(&single).await, raw_config(&ring).await), before);
}

/// Neither gains an id: a v0.6.3 process that loaded its `KeyRing` before the
/// upgrade rewrites the config without checking it first, and would drop one
/// silently.
#[tokio::test]
async fn configs_written_by_v0_6_3_open_and_are_rewritten_in_their_own_format() {
    let (_dir, single) = bucket();
    store_config(&single, V063_SINGLE.as_bytes()).await;
    open_cipher(&single, "pw").await.unwrap();
    change_passphrase(&single, "pw", "new").await.unwrap();
    open_cipher(&single, "new").await.unwrap();

    let (_dir, ring) = bucket();
    store_config(&ring, V063_RING.as_bytes()).await;
    let mut loaded = get_or_create_keyring(&ring, "pw", &no_retired()).await.unwrap();
    let old = loaded.active_key_id().to_string();
    rotate(&ring, &mut loaded, "new").await.unwrap();
    forget_key(&ring, &loaded, &old).await.unwrap();
    get_or_create_keyring(&ring, "new", &no_retired()).await.unwrap();

    for config in [config(&single).await, config(&ring).await] {
        assert!(
            config.get("bucket_id").is_none() && config.get("format").is_none(),
            "{config}"
        );
    }
}

#[tokio::test]
async fn rewriting_a_config_keeps_its_identity() {
    let (_dir, single) = bucket();
    get_or_create_cipher(&single, "pw").await.unwrap();
    let before = config(&single).await;
    change_passphrase(&single, "pw", "new").await.unwrap();
    let after = config(&single).await;
    assert_eq!(after["bucket_id"], before["bucket_id"]);
    assert_eq!(after["format"], 1);
    assert!(after["bucket_id"].is_string());

    let (_dir, ring) = bucket();
    let mut loaded = get_or_create_keyring(&ring, "pw", &no_retired()).await.unwrap();
    let before = config(&ring).await;
    let old = loaded.active_key_id().to_string();
    rotate(&ring, &mut loaded, "new").await.unwrap();
    forget_key(&ring, &loaded, &old).await.unwrap();
    let after = config(&ring).await;
    assert_eq!(after["bucket_id"], before["bucket_id"]);
    assert_eq!(after["format"], 1);
    assert!(after["bucket_id"].is_string());
}

/// A bucket from before data keys were wrapped: only a salt, and a verifier
/// sealed under the key derived from the passphrase.
#[tokio::test]
async fn migrating_an_unwrapped_config_gives_it_an_identity() {
    let (_dir, backend) = bucket();
    // The salt of `V063_SINGLE`, only because it is one already at hand.
    let single: Value = serde_json::from_str(V063_SINGLE).unwrap();
    let salt_b64 = single["salt"].as_str().unwrap();
    use base64::Engine;
    let base64 = base64::engine::general_purpose::STANDARD;
    let salt = base64.decode(salt_b64).unwrap().try_into().unwrap();
    let key = Cipher::legacy_key_v0("pw", &salt).unwrap();
    let verifier = Cipher::from_key(&key, CipherAlgorithm::default())
        .seal(
            ".conf/encryption.json#verifier",
            b"gits3bridge-verifier-v1",
            CompressionStrategy::None,
        )
        .unwrap();
    let old = json!({ "salt": salt_b64, "verifier": base64.encode(verifier) });
    store_config(&backend, &serde_json::to_vec(&old).unwrap()).await;

    let outcome = migrate_unwrapped_meta(&backend, "pw", CipherAlgorithm::default())
        .await
        .unwrap();

    assert_eq!(outcome, MigrationOutcome::Migrated);
    let migrated = config(&backend).await;
    assert_eq!(migrated["format"], 1);
    assert_eq!(migrated["bucket_id"].as_str().unwrap().len(), 32);
    open_cipher(&backend, "pw").await.unwrap();
}
