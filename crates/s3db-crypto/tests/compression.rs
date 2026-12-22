//! Whatever `seal` writes under `CompressionStrategy::Auto`, `open` reads
//! back: the bound `open` puts on decompression decides what gets compressed.

use s3db_crypto::{Cipher, CompressionStrategy};

const MIB: usize = 1024 * 1024;
const AUTO: CompressionStrategy = CompressionStrategy::Auto { threshold_bytes: 1024 };

/// Compressible at a ratio well under `open`'s, so only its absolute cap
/// can be what stops it from being compressed.
fn moderately_compressible(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8 ^ (i / 7919) as u8).collect()
}

/// Round-trips `plain` and says whether it was stored compressed.
fn round_trip(plain: &[u8]) -> bool {
    for cipher in [Cipher::from_key(&[7; 32], Default::default()), Cipher::disabled()] {
        let sealed = cipher.seal("k", plain, AUTO).unwrap();
        let opened = cipher
            .open("k", &sealed)
            .unwrap_or_else(|err| panic!("{} bytes sealed to {}: {err:#}", plain.len(), sealed.len()));
        assert!(opened == plain, "{} bytes came back different", plain.len());
    }
    let sealed = Cipher::disabled().seal("k", plain, AUTO).unwrap();
    sealed.len() < plain.len()
}

#[test]
fn a_payload_too_repetitive_for_the_ratio_is_stored_raw() {
    assert!(round_trip(&vec![0; MIB]), "exactly at the floor still compresses");
    assert!(!round_trip(&vec![0; MIB + 1]));
    assert!(!round_trip(&vec![0; 3 * MIB]));
}

#[test]
fn a_payload_over_the_absolute_cap_is_stored_raw() {
    assert!(
        round_trip(&moderately_compressible(16 * MIB)),
        "exactly at the cap still compresses"
    );
    assert!(!round_trip(&moderately_compressible(16 * MIB + 1)));
    assert!(!round_trip(&moderately_compressible(17 * MIB)));
}

#[test]
fn a_payload_between_the_floor_and_the_cap_still_compresses() {
    assert!(round_trip(&moderately_compressible(3 * MIB)));
}
