//! Objects that can be told later from any other with the same contents: by the
//! nonce, which says what they replaced.

use s3db_crypto::{Cipher, CipherAlgorithm, CompressionStrategy};
use std::collections::HashSet;

const ALGORITHMS: [CipherAlgorithm; 2] = [CipherAlgorithm::XChaCha20Poly1305, CipherAlgorithm::Aes256Gcm];
const NONCE_FIELD: usize = 24;
const PACKED: CompressionStrategy = CompressionStrategy::Auto { threshold_bytes: 0 };

fn cipher(key: u8, algorithm: CipherAlgorithm) -> Cipher {
    Cipher::from_key(&[key; 32], algorithm)
}

fn seal(cipher: &Cipher, aad: &str, plain: &[u8]) -> Vec<u8> {
    cipher.seal(aad, plain, CompressionStrategy::None).unwrap()
}

#[test]
fn only_what_replaced_that_version_is_recognised() {
    for algorithm in ALGORITHMS {
        let (old, new) = (cipher(1, CipherAlgorithm::default()), cipher(2, algorithm));
        let both = new.with_retired_keys([&old]).unwrap();
        for compression in [CompressionStrategy::None, PACKED] {
            let sealed = old.seal("k", &[7; 5000], compression).unwrap();
            let resealed = both.reseal_version("k", &sealed, "etag").unwrap();
            assert_eq!(resealed.len(), sealed.len());
            assert_eq!(new.open("k", &resealed).unwrap(), [7; 5000]);
            assert!(!old.authenticates("k", &resealed));

            assert!(new.is_reseal_of_version("k", &resealed, "etag").unwrap());
            assert!(!new.is_reseal_of_version("k", &resealed, "etag2").unwrap());
            assert!(!new.is_reseal_of_version("k", &resealed, "").unwrap());
            assert!(!both.is_reseal_of_version("k", &sealed, "etag").unwrap());
            for same_contents in [
                new.seal("k", &[7; 5000], compression).unwrap(),
                both.reseal("k", &sealed).unwrap(),
                new.reseal("k", &resealed).unwrap(),
            ] {
                assert!(!new.is_reseal_of_version("k", &same_contents, "etag").unwrap());
            }
        }
    }
}

#[test]
fn it_is_recognised_as_long_as_its_key_is_there() {
    let [first, second, third] = [1, 2, 3].map(|key| cipher(key, CipherAlgorithm::default()));
    let resealed = second
        .with_retired_keys([&first])
        .unwrap()
        .reseal_version("k", &seal(&first, "k", b"v"), "etag")
        .unwrap();
    let all = third.with_retired_keys([&second, &first]).unwrap();
    assert!(all.is_reseal_of_version("k", &resealed, "etag").unwrap());
    assert!(!all.is_reseal_of_version("k", &resealed, "other").unwrap());
    assert!(third.is_reseal_of_version("k", &resealed, "etag").is_err());
    assert!(all.is_reseal_of_version("elsewhere", &resealed, "etag").is_err());
}

/// One nonce for two messages under one key gives both away, so whatever makes
/// two of them differ has to reach the nonce. Bytes that move from one part to
/// the next count as a difference too.
#[test]
fn a_nonce_is_only_repeated_for_the_very_same_object() {
    for algorithm in ALGORITHMS {
        let cipher = cipher(1, algorithm);
        let reseal = |aad: &str, sealed: &[u8], version: &str| cipher.reseal_version(aad, sealed, version).unwrap();
        let mut nonces = HashSet::new();
        for (aad, version, plain) in [
            ("k", "ab", &b"cd"[..]),
            ("k", "abc", b"d"),
            ("k", "a", b"bcd"),
            ("k", "abcd", b""),
            ("k", "", b"abcd"),
            ("ka", "b", b"cd"),
            ("k", "ab", b"ce"),
        ] {
            let once = reseal(aad, &seal(&cipher, aad, plain), version);
            let again = reseal(aad, &seal(&cipher, aad, plain), version);
            assert!(once == again);
            assert!(
                nonces.insert(once[..algorithm_nonce_len(algorithm)].to_vec()),
                "{aad} {version}"
            );
        }

        // The same contents, compressed or not, are two messages.
        let plain = [7; 5000];
        let raw = reseal("k", &seal(&cipher, "k", &plain), "e");
        let packed = reseal("k", &cipher.seal("k", &plain, PACKED).unwrap(), "e");
        assert_ne!(raw[..12], packed[..12]);
        // And so are the same ones for each algorithm and key.
        let sealed = seal(&cipher, "k", b"v");
        let mut nonces = HashSet::new();
        for key in [1, 2] {
            for other in ALGORITHMS {
                let to = self::cipher(key, other).with_retired_keys([&cipher]).unwrap();
                nonces.insert(to.reseal_version("k", &sealed, "e").unwrap()[..12].to_vec());
            }
        }
        assert_eq!(nonces.len(), 4);
    }
}

const fn algorithm_nonce_len(algorithm: CipherAlgorithm) -> usize {
    match algorithm {
        CipherAlgorithm::XChaCha20Poly1305 => NONCE_FIELD,
        CipherAlgorithm::Aes256Gcm => 12,
    }
}

/// AES-256-GCM uses half of the nonce field and doesn't authenticate the rest,
/// so the storage could change it to hide where an object came from.
#[test]
fn unused_nonce_bytes_decide_nothing() {
    let aes = cipher(1, CipherAlgorithm::Aes256Gcm);
    let mut resealed = aes.reseal_version("k", &seal(&aes, "k", b"v"), "etag").unwrap();
    resealed[12..NONCE_FIELD].fill(0);
    assert!(aes.is_reseal_of_version("k", &resealed, "etag").unwrap());
    resealed[0] ^= 1;
    assert!(aes.is_reseal_of_version("k", &resealed, "etag").is_err());

    let xchacha = cipher(1, CipherAlgorithm::default());
    let mut resealed = xchacha.reseal_version("k", &seal(&xchacha, "k", b"v"), "etag").unwrap();
    resealed[NONCE_FIELD - 1] ^= 1;
    assert!(xchacha.is_reseal_of_version("k", &resealed, "etag").is_err());
}

#[test]
fn it_takes_from_the_nonce_budget() {
    let aes = cipher(1, CipherAlgorithm::Aes256Gcm);
    let sealed = seal(&aes, "k", b"v");
    aes.reseal_version("k", &sealed, "etag").unwrap();
    assert_eq!(aes.nonces_issued(), 2);
    aes.seed_nonces_issued(1 << 32);
    assert!(aes.reseal_version("k", &sealed, "etag").is_err());
}

#[test]
fn without_encryption_nothing_is_recognised() {
    let disabled = Cipher::disabled();
    let resealed = disabled
        .reseal_version("k", &seal(&disabled, "k", b"v"), "etag")
        .unwrap();
    assert_eq!(disabled.open("k", &resealed).unwrap(), b"v");
    assert!(!disabled.is_reseal_of_version("k", &resealed, "etag").unwrap());
}

/// Computed apart, with Python's `hmac`. A release that changed the derivation
/// would stop recognising what this one wrote.
#[test]
fn the_derivation_stays_as_it_is() {
    for (algorithm, expected) in [
        (
            CipherAlgorithm::XChaCha20Poly1305,
            "ca0ab0733f0a0167d1b9a9bd16d634c78120be4379887680",
        ),
        (
            CipherAlgorithm::Aes256Gcm,
            "8437ce635ef31f95f76dbc58da8b934d29f07eb8f20ab3eb",
        ),
    ] {
        let cipher = cipher(7, algorithm);
        let sealed = seal(&cipher, "notes/a.json", b"value");
        let resealed = cipher.reseal_version("notes/a.json", &sealed, "etag-1").unwrap();
        let nonce: String = resealed[..NONCE_FIELD]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(nonce, expected);
    }
}
