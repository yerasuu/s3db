//! `Cipher::sealed_format` names the format of what each way of sealing
//! writes, and of what older releases wrote.

use s3db_crypto::{Cipher, CipherAlgorithm, CompressionStrategy, SealedFormat, SealedLayout, SealedWith};

const KEY: [u8; 32] = [1; 32];
/// Where the header of a `seal` object is: after the 24 bytes kept for the nonce.
const HEADER: usize = 24;
/// The last byte of a stream's magic says who sealed it and how.
const MAGIC_KIND: usize = 7;

fn ciphers() -> [(Cipher, SealedWith); 3] {
    [
        (
            Cipher::from_key(&KEY, CipherAlgorithm::XChaCha20Poly1305),
            SealedWith::XChaCha20Poly1305,
        ),
        (
            Cipher::from_key(&KEY, CipherAlgorithm::Aes256Gcm),
            SealedWith::Aes256Gcm,
        ),
        (Cipher::disabled(), SealedWith::Nothing),
    ]
}

async fn seal_stream(cipher: &Cipher) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let (plain, sealed) = (dir.path().join("plain"), dir.path().join("sealed"));
    tokio::fs::write(&plain, b"some bytes").await.unwrap();
    cipher.seal_stream("k", &plain, &sealed).await.unwrap();
    tokio::fs::read(&sealed).await.unwrap()
}

fn format(sealed: &[u8]) -> SealedFormat {
    Cipher::sealed_format(sealed).expect("a format some release wrote")
}

/// A store whose etag is a hash of the content then never uses one twice, which
/// `s3db::gc` relies on.
#[test]
fn the_same_value_sealed_twice_differs_also_without_encryption() {
    for (cipher, sealed_with) in ciphers() {
        let seal = || cipher.seal("k", b"value", CompressionStrategy::None).unwrap();
        let sealed = seal();
        assert_ne!(sealed, seal(), "{sealed_with:?}");
        assert_ne!(sealed, cipher.reseal("k", &sealed).unwrap(), "{sealed_with:?}");
    }
}

#[test]
fn what_seal_writes_is_current() {
    for (cipher, sealed_with) in ciphers() {
        let sealed = cipher.seal("k", b"value", CompressionStrategy::None).unwrap();
        let format = format(&sealed);
        assert_eq!((format.sealed_with, format.layout), (sealed_with, SealedLayout::Object));
        assert!(format.is_current());
    }
}

#[tokio::test]
async fn what_seal_stream_writes_is_current() {
    for (cipher, sealed_with) in ciphers() {
        let format = format(&seal_stream(&cipher).await);
        assert_eq!(
            (format.sealed_with, format.layout),
            (sealed_with, SealedLayout::BoundStream)
        );
        assert!(format.is_current());
    }
}

#[test]
fn the_aes_header_of_v0_7_is_read_and_not_current() {
    let mut sealed = Cipher::from_key(&KEY, CipherAlgorithm::Aes256Gcm)
        .seal("k", b"value", CompressionStrategy::None)
        .unwrap();
    // What v0.7.1 and older stored there for AES-256-GCM.
    sealed[HEADER] = 0x10;
    let format = format(&sealed);
    assert_eq!(format.sealed_with, SealedWith::Aes256GcmLooseNonce);
    assert!(!format.is_current());
}

#[tokio::test]
async fn the_stream_magics_of_older_releases_are_read_and_not_current() {
    let mut sealed = seal_stream(&Cipher::from_key(&KEY, CipherAlgorithm::XChaCha20Poly1305)).await;
    for (kind, sealed_with, layout) in [
        (b'0', SealedWith::Nothing, SealedLayout::UnboundStream),
        (b'1', SealedWith::XChaCha20Poly1305, SealedLayout::UnboundStream),
        (b'2', SealedWith::Aes256GcmLooseNonce, SealedLayout::UnboundStream),
        (b'c', SealedWith::Aes256GcmLooseNonce, SealedLayout::BoundStream),
    ] {
        sealed[MAGIC_KIND] = kind;
        let format = format(&sealed);
        assert_eq!((format.sealed_with, format.layout), (sealed_with, layout));
        assert!(!format.is_current());
    }
}

#[test]
fn what_no_release_wrote_has_no_format() {
    assert_eq!(Cipher::sealed_format(&[0; 24]), None);
    let mut sealed = Cipher::from_key(&KEY, CipherAlgorithm::XChaCha20Poly1305)
        .seal("k", b"value", CompressionStrategy::None)
        .unwrap();
    sealed[HEADER] = 0x70;
    assert_eq!(Cipher::sealed_format(&sealed), None);
    assert_eq!(Cipher::sealed_format(b"GQCSTRMz and the rest"), None);
}
