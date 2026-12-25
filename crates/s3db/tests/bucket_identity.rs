//! `.conf/encryption.json` says which bucket it belongs to, and an application
//! can pin that: without it, a store holding two buckets under one passphrase
//! can serve either as the other.

use s3db::ErrorKind;
use s3db::bootstrap::{
    ENCRYPTION_META_KEY, MigrationOutcome, bucket_fingerprint, change_passphrase, get_or_create_cipher,
    migrate_unwrapped_meta, open_cipher, open_pinned_cipher,
};
use s3db::key_rotation::{forget_key, get_or_create_keyring, open_pinned_keyring, rotate};
use s3db::{
    Backend, BucketFingerprint, Cas, Cipher, CipherAlgorithm, CompressionStrategy, LocalBackend, LocalEngine,
    LocalParams,
};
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

/// The same, in format 1.
const FORMAT_1_SINGLE: &str = r#"{
  "format": 1,
  "bucket_id": "3a4b6a82e040afeecf73fdb5ab045b30",
  "kdf_version": 1,
  "salt": "3+sZCp4Ix4afuuFLO+dTOQ==",
  "wrapped_key": "TrZxtLSbAfhPvC+U8aXCiYVmdlBgxbjVAOW78AIZebWCrFZIlB+7s5baXAQUzi70OR/KJboWwTlgHOPPsZSoNwVL+yoqftPfrQ==",
  "verifier": "kIBmHMpfML89YBWTYzunyipB9JVVNf/pAGJVYBg8ZXVAgmLnj4M4BuP19cTxclMrfkbGny6I1tX57D/CSlVAVw==",
  "mac": "CPppY5kMk5EJSl8EknDcJGmZv7fxK1Q2AOtymJQnbFxriLGpcUy7JyY="
}"#;

fn bucket() -> (tempfile::TempDir, LocalBackend) {
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ));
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
        assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{:#}", err);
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

/// Puts a whole other bucket in place of this one, config included, as whoever
/// hosts both can.
async fn serve_instead(served: &dyn Backend, original: &dyn Backend) {
    store_config(original, &raw_config(served).await).await;
}

#[tokio::test]
async fn a_pinned_bucket_cannot_be_swapped_for_another_under_the_same_passphrase() {
    let (_dir, ours) = bucket();
    get_or_create_cipher(&ours, "pw").await.unwrap();
    let pin = bucket_fingerprint(&ours, "pw").await.unwrap();
    let algorithm = CipherAlgorithm::default();
    open_pinned_cipher(&ours, algorithm, "pw", &pin).await.unwrap();

    let (_dir, other) = bucket();
    get_or_create_cipher(&other, "pw").await.unwrap();
    serve_instead(&other, &ours).await;

    let err = open_pinned_cipher(&ours, algorithm, "pw", &pin).await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("not the pinned bucket"), "{msg}");
    assert!(msg.contains(&pin.to_string()), "{msg}");
    assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{:#}", err);
    // Undetected without the pin, which is what the documentation says.
    open_cipher(&ours, "pw").await.unwrap();
}

#[tokio::test]
async fn a_pinned_keyring_bucket_cannot_be_swapped_either() {
    let (_dir, ours) = bucket();
    let ring = get_or_create_keyring(&ours, "pw", &no_retired()).await.unwrap();
    let pin = *ring.fingerprint();
    let reopened = open_pinned_keyring(&ours, "pw", &no_retired(), &pin).await.unwrap();
    assert_eq!(*reopened.fingerprint(), pin);

    let (_dir, other) = bucket();
    get_or_create_keyring(&other, "pw", &no_retired()).await.unwrap();
    serve_instead(&other, &ours).await;
    let err = open_pinned_keyring(&ours, "pw", &no_retired(), &pin).await.unwrap_err();
    assert!(format!("{err:#}").contains("not the pinned bucket"), "{err:#}");

    let (_dir, single) = bucket();
    get_or_create_cipher(&single, "pw").await.unwrap();
    serve_instead(&single, &ours).await;
    assert!(open_pinned_keyring(&ours, "pw", &no_retired(), &pin).await.is_err());
}

/// An empty bucket in place of the pinned one would otherwise be initialized
/// and written to as if it were new.
#[tokio::test]
async fn opening_a_pinned_bucket_never_creates_one() {
    let (_dir, ours) = bucket();
    get_or_create_cipher(&ours, "pw").await.unwrap();
    let pin = bucket_fingerprint(&ours, "pw").await.unwrap();

    let (_dir, empty) = bucket();
    for err in [
        open_pinned_cipher(&empty, CipherAlgorithm::default(), "pw", &pin)
            .await
            .map(drop)
            .unwrap_err(),
        open_pinned_keyring(&empty, "pw", &no_retired(), &pin)
            .await
            .map(drop)
            .unwrap_err(),
        bucket_fingerprint(&empty, "pw").await.map(drop).unwrap_err(),
    ] {
        assert!(format!("{err:#}").contains("Refusing to create one"), "{err:#}");
        assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{:#}", err);
    }
    assert!(empty.list_prefix("").await.unwrap().is_empty());
}

#[tokio::test]
async fn a_fingerprint_survives_a_passphrase_change_but_not_a_rotation() {
    let (_dir, single) = bucket();
    get_or_create_cipher(&single, "pw").await.unwrap();
    let pin = bucket_fingerprint(&single, "pw").await.unwrap();
    change_passphrase(&single, "pw", "new").await.unwrap();
    open_pinned_cipher(&single, CipherAlgorithm::default(), "new", &pin)
        .await
        .unwrap();

    let (_dir, ring) = bucket();
    let mut loaded = get_or_create_keyring(&ring, "p1", &no_retired()).await.unwrap();
    let (before, old) = (*loaded.fingerprint(), loaded.active_key_id().to_string());
    let old_config = raw_config(&ring).await;
    rotate(&ring, &mut loaded, "p2").await.unwrap();
    let after = *loaded.fingerprint();
    assert_ne!(after, before);
    let retired = HashMap::from([(old.clone(), "p1".to_string())]);
    open_pinned_keyring(&ring, "p2", &retired, &after).await.unwrap();
    assert!(open_pinned_keyring(&ring, "p2", &retired, &before).await.is_err());

    // Forgetting a retired key leaves the active one, and so the pin, alone.
    forget_key(&ring, &loaded, &old).await.unwrap();
    open_pinned_keyring(&ring, "p2", &no_retired(), &after).await.unwrap();

    // The config from before the rotation still authenticates under its own
    // passphrase; the new pin is what tells it is an old one.
    store_config(&ring, &old_config).await;
    get_or_create_keyring(&ring, "p1", &no_retired()).await.unwrap();
    assert!(open_pinned_keyring(&ring, "p1", &no_retired(), &after).await.is_err());
}

/// The values are fixed because applications store them: computing them any
/// other way would lock every pinned bucket out.
#[tokio::test]
async fn buckets_written_by_v0_6_3_can_be_pinned() {
    let (_dir, single) = bucket();
    store_config(&single, V063_SINGLE.as_bytes()).await;
    let pin = bucket_fingerprint(&single, "pw").await.unwrap();
    assert_eq!(
        pin.to_string(),
        "c73c76b4b89b74a839d9ce4e7c44a08add13133e4fb60328717702cad9ef5861"
    );
    change_passphrase(&single, "pw", "new").await.unwrap();
    open_pinned_cipher(&single, CipherAlgorithm::default(), "new", &pin)
        .await
        .unwrap();

    let (_dir, ring) = bucket();
    store_config(&ring, V063_RING.as_bytes()).await;
    let loaded = get_or_create_keyring(&ring, "pw", &no_retired()).await.unwrap();
    assert_eq!(
        loaded.fingerprint().to_string(),
        "ba9717249b944297e62c45c59e3695fcabb0cedfc2a4646986b77e5ceb6fafac"
    );
}

/// Fixed for the same reason, and because the id has to count towards it.
#[tokio::test]
async fn a_format_1_config_keeps_its_fingerprint() {
    let (_dir, single) = bucket();
    store_config(&single, FORMAT_1_SINGLE.as_bytes()).await;
    let pin = bucket_fingerprint(&single, "pw").await.unwrap();
    assert_eq!(
        pin.to_string(),
        "3238264ddafdeba2302f712c5383d3aeb6ba3c20952ae84f74e02d5c499ed9ff"
    );
}

#[tokio::test]
async fn a_fingerprint_is_stored_as_text_and_a_damaged_one_is_refused() {
    let (_dir, backend) = bucket();
    get_or_create_cipher(&backend, "pw").await.unwrap();
    let pin = bucket_fingerprint(&backend, "pw").await.unwrap();
    let text = pin.to_string();
    assert_eq!(text.len(), 64);
    assert_eq!(text.parse::<BucketFingerprint>().unwrap(), pin);
    let stored = serde_json::to_string(&pin).unwrap();
    assert_eq!(stored, format!("\"{text}\""));
    assert_eq!(serde_json::from_str::<BucketFingerprint>(&stored).unwrap(), pin);

    let signed = format!("+{}", &text[1..]);
    let wide = "é".repeat(32);
    for damaged in ["", &text[1..], &format!("{text}0"), &signed, &wide] {
        let error = damaged.parse::<BucketFingerprint>().err().unwrap();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
        assert!(serde_json::from_value::<BucketFingerprint>(json!(damaged)).is_err());
    }
}
