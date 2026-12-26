use crate::common;
use s3db::Cas;
use s3db::ErrorKind;
use s3db::LocalBackend;
use s3db::backend::Backend;
use s3db::bootstrap::*;
use s3db::cipher::{CipherAlgorithm, CompressionStrategy, EncryptionMode};
use s3db::encryption_conf::BootstrapPolicy;

fn temp_backend() -> (tempfile::TempDir, LocalBackend) {
    let dir = tempfile::tempdir().unwrap();
    let backend = common::files_backend(dir.path());
    (dir, backend)
}

#[tokio::test]
async fn a_new_bucket_is_bootstrapped_with_the_configured_algorithm() {
    for algorithm in [CipherAlgorithm::XChaCha20Poly1305, CipherAlgorithm::Aes256Gcm] {
        let (_dir, backend) = temp_backend();
        let mode = EncryptionMode::Enabled { algorithm };
        let created = get_or_create_cipher_for(&backend, mode, "pw").await.unwrap();
        assert_eq!(created.mode(), mode);
        // Second call reads the salt back instead of creating a new one.
        let reopened = get_or_create_cipher_for(&backend, mode, "pw").await.unwrap();
        let sealed = created.seal("k", b"content", CompressionStrategy::None).unwrap();
        assert_eq!(reopened.open("k", &sealed).unwrap(), b"content");
    }
}

/// The guard that matters: flipping encryption off on a bucket that already
/// holds sealed objects must fail at startup, not start writing plaintext
/// next to data nothing can read anymore.
#[tokio::test]
async fn disabled_refuses_a_bucket_that_was_bootstrapped_encrypted() {
    let (_dir, backend) = temp_backend();
    get_or_create_cipher_for(&backend, EncryptionMode::default(), "pw")
        .await
        .unwrap();
    let err = get_or_create_cipher_for(&backend, EncryptionMode::Disabled, "pw")
        .await
        .unwrap_err();
    assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{:#}", err);
    let err = err.to_string();
    assert!(err.contains("encryption enabled"), "got: {err}");
}

/// The deleted-config attack, end to end: with the config gone, bootstrap
/// must refuse rather than mint a new salt and leave everything already
/// sealed permanently unreadable.
#[tokio::test]
async fn deleting_the_config_of_a_populated_bucket_refuses_to_re_key() {
    let (_dir, backend) = temp_backend();
    let cipher = get_or_create_cipher(&backend, "pw").await.unwrap();
    let sealed = cipher
        .seal("users/alice.json", b"secret", CompressionStrategy::None)
        .unwrap();
    assert_eq!(
        backend.put_cas("users/alice.json", sealed, None).await.unwrap(),
        Cas::Ok
    );

    backend
        .delete(ENCRYPTION_META_KEY)
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();

    let err = get_or_create_cipher(&backend, "pw").await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("refusing to initialize"), "{msg}");
    assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{:#}", err);
}

#[tokio::test]
async fn adopting_a_populated_bucket_works_when_asked_for_explicitly() {
    let (_dir, backend) = temp_backend();
    assert_eq!(
        backend
            .put_cas("preexisting.bin", b"not ours".to_vec(), None)
            .await
            .unwrap(),
        Cas::Ok
    );
    assert!(
        get_or_create_cipher_with_policy(
            &backend,
            EncryptionMode::default(),
            "pw",
            BootstrapPolicy::AllowNonEmptyBucket,
        )
        .await
        .is_ok()
    );
}

/// The point of wrapping: a new passphrase re-seals 32 bytes, and everything
/// already in the bucket stays readable without being touched.
#[tokio::test]
async fn changing_the_passphrase_keeps_existing_objects_readable() {
    let (_dir, backend) = temp_backend();
    let before = get_or_create_cipher(&backend, "old pw").await.unwrap();
    let sealed = before
        .seal("users/alice.json", b"secret", CompressionStrategy::None)
        .unwrap();

    change_passphrase(&backend, "old pw", "new pw").await.unwrap();

    let after = get_or_create_cipher(&backend, "new pw").await.unwrap();
    assert_eq!(after.open("users/alice.json", &sealed).unwrap(), b"secret");
    // And the old passphrase stops working.
    assert!(get_or_create_cipher(&backend, "old pw").await.is_err());
}

#[tokio::test]
async fn changing_the_passphrase_needs_the_current_one() {
    let (_dir, backend) = temp_backend();
    get_or_create_cipher(&backend, "old pw").await.unwrap();
    assert!(change_passphrase(&backend, "wrong pw", "new pw").await.is_err());
    // Nothing was written: the original passphrase still opens the bucket.
    assert!(get_or_create_cipher(&backend, "old pw").await.is_ok());
}

/// `get_or_create_cipher` is right for a server; it is wrong for anything
/// pointed at a bucket by hand, where a mistyped path would silently become a
/// newly initialized bucket.
#[tokio::test]
async fn open_cipher_refuses_an_unbootstrapped_bucket_without_writing() {
    let (_dir, backend) = temp_backend();

    let err = s3db::bootstrap::open_cipher(&backend, "pass").await.unwrap_err();

    assert!(err.to_string().contains("never bootstrapped"), "{err:#}");
    assert_eq!(
        s3db::payload::list_all_keys(&backend, "").await.unwrap(),
        Vec::<String>::new(),
        "it must not have created the encryption config it refused to find"
    );
}

#[tokio::test]
async fn open_cipher_opens_a_bootstrapped_bucket_and_rejects_a_wrong_passphrase() {
    let (_dir, backend) = temp_backend();
    let created = s3db::bootstrap::get_or_create_cipher(&backend, "right").await.unwrap();
    let sealed = created
        .seal("k", b"payload", s3db::cipher::CompressionStrategy::None)
        .unwrap();

    let opened = s3db::bootstrap::open_cipher(&backend, "right").await.unwrap();
    assert_eq!(opened.open("k", &sealed).unwrap(), b"payload");

    assert!(
        s3db::bootstrap::open_cipher(&backend, "wrong").await.is_err(),
        "a wrong passphrase must fail here, not deeper in the app"
    );
}
