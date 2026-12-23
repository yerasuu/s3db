//! The derived keys against another Argon2id implementation (OpenSSL's): every
//! stored bucket depends on them never changing.

use s3db_crypto::{Cipher, CipherAlgorithm, CompressionStrategy, SALT_LEN};

const PASSPHRASE: &str = "correct horse";
const SALT: [u8; SALT_LEN] = [7; SALT_LEN];

/// 64 MiB, 3 passes, 1 lane.
const CURRENT: [u8; 32] = [
    0x7b, 0x98, 0x5d, 0x8f, 0xa0, 0x0c, 0x9e, 0xcc, 0xcc, 0xf9, 0x18, 0xc8, 0xcb, 0x9f, 0xea, 0xa8, 0x03, 0x6a, 0xf3,
    0x81, 0xca, 0xf6, 0xf4, 0x98, 0xe0, 0x99, 0xb5, 0xb8, 0x49, 0xb8, 0xc1, 0x8a,
];

/// 19 MiB, 2 passes, 1 lane.
const BEFORE_VERSIONS: [u8; 32] = [
    0x71, 0x32, 0xe6, 0xa6, 0x02, 0x8b, 0x7a, 0xbb, 0x94, 0xeb, 0x36, 0xbe, 0xb7, 0x67, 0x14, 0x67, 0x77, 0xcd, 0x7c,
    0x75, 0x42, 0x62, 0x11, 0xa8, 0x27, 0xc8, 0xa7, 0xa5, 0xc5, 0x0d, 0x73, 0x07,
];

#[test]
fn a_passphrase_derives_the_standard_argon2id_key() {
    let derived = Cipher::derive(PASSPHRASE, &SALT).unwrap();
    let sealed = derived.seal("k", b"v", CompressionStrategy::None).unwrap();
    let expected = Cipher::from_key(&CURRENT, CipherAlgorithm::default());
    assert_eq!(expected.open("k", &sealed).unwrap(), b"v");
}

#[test]
fn a_passphrase_derives_the_key_of_the_oldest_buckets() {
    let derived = Cipher::legacy_key_v0(PASSPHRASE, &SALT).unwrap();
    assert_eq!(*derived, BEFORE_VERSIONS);
}
