//! Both formats store a nonce field of 24 bytes, of which AES-256-GCM only
//! needs 12. None of them can be changed unnoticed, except in what was written
//! up to v0.7.1, which still opens.

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use s3db_crypto::{Cipher, CipherAlgorithm, CompressionStrategy};

const KEY: [u8; 32] = [1; 32];
const ALGORITHMS: [CipherAlgorithm; 2] = [CipherAlgorithm::XChaCha20Poly1305, CipherAlgorithm::Aes256Gcm];
const PACKED: CompressionStrategy = CompressionStrategy::Auto { threshold_bytes: 0 };
const NONCE: usize = 12;
const NONCE_FIELD: usize = 24;
/// Where a stream's magic says how it was sealed.
const KIND: usize = 7;
const CHUNK: usize = 4 * 1024 * 1024;

/// Written by v0.7.1 itself under [`KEY`] and the AAD `k`: a value as it is,
/// 5000 sevens compressed, and a stream.
const OLD_VALUE: &str = "3de7a1417d541ce60534e3fce0419d7c41c466b69db5ad7d1085daafb1215de4832914f8a51504f3c64cd23da48ffd3f4863d6b29058851ed0";
const OLD_PACKED: &str = "6c613a605f69b90944d27b14395139854676ff36a83a2f53118101c1143bf2bc538003d3c7443a939a81df3610f18c900011a65eef3561d6dcf26bb5";
const OLD_STREAM: &str = "4751435354524d631000000000000000fef52475ea39a46a6e4076a7560a3152a69cfef7f9d5a5a72000000097f8170b518cd7b1786e7bcbf37200b99b7dfeb8010d75a2f6f93d8119331be27a6d71422a6af8182610dd67ac744b4ff4613d8c045d8b9a";
/// `Cipher::reseal_version` of [`OLD_VALUE`] as the version `etag`, from when
/// it wrote that same format.
const OLD_RESEALED: &str = "2e204ca7eddbfa6b3267a18c986435765de2f4c3948a1ca61044b93db8ec965d8d3ee236a868da19fa56d15cbaa2cd4884b1962d68da5b2d70";
const CONTENTS: &[u8] = b"sealed by v0.7.1";

fn bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
        .collect()
}

fn aes() -> Cipher {
    Cipher::from_key(&KEY, CipherAlgorithm::Aes256Gcm)
}

async fn seal_stream(cipher: &Cipher, plain: &[u8]) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let (plain_path, sealed_path) = (dir.path().join("plain"), dir.path().join("sealed"));
    tokio::fs::write(&plain_path, plain).await.unwrap();
    cipher.seal_stream("k", &plain_path, &sealed_path).await.unwrap();
    tokio::fs::read(&sealed_path).await.unwrap()
}

async fn open_stream(cipher: &Cipher, mut sealed: &[u8]) -> Option<Vec<u8>> {
    let mut opened = Vec::new();
    let result = cipher.open_stream_to("k", &mut sealed, &mut opened).await;
    result.ok().map(|_| opened)
}

async fn reseal_stream(cipher: &Cipher, mut sealed: &[u8]) -> Vec<u8> {
    let mut resealed = Vec::new();
    cipher.reseal_stream("k", &mut sealed, &mut resealed).await.unwrap();
    resealed
}

/// `sealed` with each of its bits flipped, one at a time.
fn damaged(sealed: &[u8]) -> impl Iterator<Item = (usize, Vec<u8>)> {
    (0..sealed.len() * 8).map(|bit| {
        let mut damaged = sealed.to_vec();
        damaged[bit / 8] ^= 1 << (bit % 8);
        (bit, damaged)
    })
}

#[test]
fn no_bit_of_a_sealed_value_can_change() {
    for algorithm in ALGORITHMS {
        let cipher = Cipher::from_key(&KEY, algorithm);
        let raw = cipher.seal("k", b"value", CompressionStrategy::None).unwrap();
        let packed = cipher.seal("k", &[7; 5000], PACKED).unwrap();
        let reversioned = cipher.reseal_version("k", &raw, "etag").unwrap();
        for sealed in [raw, packed, reversioned] {
            assert!(cipher.authenticates("k", &sealed));
            for (bit, damaged) in damaged(&sealed) {
                assert!(cipher.open("k", &damaged).is_err(), "{algorithm:?}, bit {bit}");
                assert!(!cipher.authenticates("k", &damaged), "{algorithm:?}, bit {bit}");
                assert!(cipher.is_reseal_of_version("k", &damaged, "etag").is_err());
            }
        }
    }
}

#[tokio::test]
async fn no_bit_of_a_sealed_stream_can_change() {
    for algorithm in ALGORITHMS {
        let cipher = Cipher::from_key(&KEY, algorithm);
        let sealed = seal_stream(&cipher, b"value").await;
        assert_eq!(open_stream(&cipher, &sealed).await.unwrap(), b"value");
        for (bit, damaged) in damaged(&sealed) {
            assert!(
                open_stream(&cipher, &damaged).await.is_none(),
                "{algorithm:?}, bit {bit}"
            );
        }
    }
}

/// Every chunk has a nonce field of its own.
#[tokio::test]
async fn the_nonce_field_of_a_later_chunk_cant_change() {
    let sealed = seal_stream(&aes(), &[1; CHUNK + 5]).await;
    let last_field = sealed.len() - (16 + 5 + NONCE_FIELD);
    for at in last_field..last_field + NONCE_FIELD {
        let mut damaged = sealed.clone();
        damaged[at] ^= 1;
        assert!(open_stream(&aes(), &damaged).await.is_none(), "byte {at}");
    }
}

#[tokio::test]
async fn what_v0_7_1_wrote_still_opens() {
    // Whatever the reader seals with.
    for algorithm in ALGORITHMS {
        let cipher = Cipher::from_key(&KEY, algorithm);
        assert_eq!(cipher.open("k", &bytes(OLD_VALUE)).unwrap(), CONTENTS);
        assert_eq!(cipher.open("k", &bytes(OLD_PACKED)).unwrap(), [7; 5000]);
        assert_eq!(cipher.open("k", &bytes(OLD_RESEALED)).unwrap(), CONTENTS);
        assert_eq!(open_stream(&cipher, &bytes(OLD_STREAM)).await.unwrap(), CONTENTS);
        assert!(cipher.opens_stream_start("k", &bytes(OLD_STREAM)).await);
        assert!(cipher.open("elsewhere", &bytes(OLD_VALUE)).is_err());
    }
    let newer = Cipher::from_key(&[2; 32], CipherAlgorithm::Aes256Gcm);
    assert!(newer.open("k", &bytes(OLD_VALUE)).is_err());
    let both = newer.with_retired_keys([&aes()]).unwrap();
    assert_eq!(both.open("k", &bytes(OLD_VALUE)).unwrap(), CONTENTS);
    assert_eq!(open_stream(&both, &bytes(OLD_STREAM)).await.unwrap(), CONTENTS);
}

/// The half that was never authenticated is still not checked there, and the
/// rest is.
#[test]
fn an_older_value_is_checked_as_far_as_it_can_be() {
    for hex in [OLD_VALUE, OLD_PACKED, OLD_RESEALED] {
        for (bit, damaged) in damaged(&bytes(hex)) {
            let unchecked = (NONCE..NONCE_FIELD).contains(&(bit / 8));
            assert_eq!(aes().open("k", &damaged).is_ok(), unchecked, "bit {bit}");
        }
    }
}

#[tokio::test]
async fn sealing_an_older_object_again_protects_it() {
    let cipher = aes();
    for old in [bytes(OLD_VALUE), bytes(OLD_PACKED)] {
        for resealed in [
            cipher.reseal("k", &old).unwrap(),
            cipher.reseal_version("k", &old, "etag").unwrap(),
        ] {
            assert_eq!(resealed.len(), old.len());
            assert_eq!(cipher.open("k", &resealed).unwrap(), cipher.open("k", &old).unwrap());
            for (bit, damaged) in damaged(&resealed) {
                assert!(cipher.open("k", &damaged).is_err(), "bit {bit}");
            }
        }
    }
    let resealed = reseal_stream(&cipher, &bytes(OLD_STREAM)).await;
    assert_eq!(open_stream(&cipher, &resealed).await.unwrap(), CONTENTS);
    for (bit, damaged) in damaged(&resealed) {
        assert!(open_stream(&cipher, &damaged).await.is_none(), "bit {bit}");
    }
}

#[test]
fn an_older_reseal_is_still_recognised() {
    let (old, mut changed) = (bytes(OLD_RESEALED), bytes(OLD_RESEALED));
    // The storage could change these to hide where the object came from.
    changed[NONCE..NONCE_FIELD].fill(0);
    let both = Cipher::from_key(&[2; 32], CipherAlgorithm::Aes256Gcm)
        .with_retired_keys([&aes()])
        .unwrap();
    for cipher in [aes(), both] {
        for sealed in [&old, &changed] {
            assert!(cipher.is_reseal_of_version("k", sealed, "etag").unwrap());
            assert!(!cipher.is_reseal_of_version("k", sealed, "other").unwrap());
        }
        assert!(!cipher.is_reseal_of_version("k", &bytes(OLD_VALUE), "etag").unwrap());
    }
}

/// Naming the older format must not get rid of the check, nor may what it
/// wrote pass for new.
#[tokio::test]
async fn an_object_cant_be_passed_off_as_the_other_format() {
    let cipher = aes();
    for (mut sealed, header) in [
        (cipher.seal("k", b"value", CompressionStrategy::None).unwrap(), 0x10),
        (cipher.seal("k", &[7; 5000], PACKED).unwrap(), 0x11),
        (bytes(OLD_VALUE), 0x20),
        (bytes(OLD_PACKED), 0x21),
    ] {
        assert!(cipher.open("k", &sealed).is_ok());
        sealed[NONCE_FIELD] = header;
        assert!(cipher.open("k", &sealed).is_err(), "header {header:#x}");
    }
    for (mut sealed, kind) in [(seal_stream(&cipher, b"value").await, b'c'), (bytes(OLD_STREAM), b'd')] {
        assert!(open_stream(&cipher, &sealed).await.is_some());
        sealed[KIND] = kind;
        assert!(open_stream(&cipher, &sealed).await.is_none(), "kind {kind:#x}");
    }
}

/// Encrypts as [`Cipher`] does with AES-256-GCM: `aad`, then the half of the
/// field that isn't the nonce, then the format's code.
fn encrypt(field: &[u8; NONCE_FIELD], msg: &[u8], aad: &[u8]) -> Vec<u8> {
    let nonce = Nonce::try_from(&field[..NONCE]).unwrap();
    let aad = [aad, &field[NONCE..], &[2]].concat();
    let payload = Payload { msg, aad: &aad };
    Aes256Gcm::new(&KEY.into()).encrypt(&nonce, payload).unwrap()
}

/// The stored format, made here without this crate: a later release that
/// couldn't open these would have changed it.
#[tokio::test]
async fn the_format_stays_as_it_is() {
    let field: [u8; NONCE_FIELD] = std::array::from_fn(|at| at as u8);
    let ciphertext = encrypt(&field, b"value", b"k\0\x20");
    let sealed = [&field[..], &[0x20], &ciphertext].concat();
    assert_eq!(aes().open("k", &sealed).unwrap(), b"value");

    let id = [0xAB; 24];
    let total = CHUNK + 5;
    let plain: Vec<u8> = (0..total).map(|at| (at % 251) as u8).collect();
    let mut stream = [&b"GQCSTRMd"[..], &(total as u64).to_le_bytes(), &id].concat();
    for (idx, chunk) in plain.chunks(CHUNK).enumerate() {
        let aad = format!("k\0bound-stream\0{}\0{total}\0{idx}", "ab".repeat(24));
        let field = [idx as u8; NONCE_FIELD];
        let ciphertext = encrypt(&field, chunk, aad.as_bytes());
        stream.extend((ciphertext.len() as u32).to_le_bytes());
        stream.extend(field);
        stream.extend(ciphertext);
    }
    assert!(open_stream(&aes(), &stream).await.unwrap() == plain);
}

/// Codes that v0.7.1 doesn't know, so it refuses these objects by name.
#[tokio::test]
async fn older_releases_dont_recognise_the_format() {
    let raw = aes().seal("k", b"value", CompressionStrategy::None).unwrap();
    let packed = aes().seal("k", &[7; 5000], PACKED).unwrap();
    assert_eq!([raw[NONCE_FIELD], packed[NONCE_FIELD]], [0x20, 0x21]);
    assert_eq!(seal_stream(&aes(), b"value").await[KIND], b'd');

    // The default algorithm's haven't changed.
    let xchacha = Cipher::from_key(&KEY, CipherAlgorithm::default());
    let raw = xchacha.seal("k", b"value", CompressionStrategy::None).unwrap();
    assert_eq!(raw[NONCE_FIELD], 0);
    assert_eq!(seal_stream(&xchacha, b"value").await[KIND], b'b');
}
