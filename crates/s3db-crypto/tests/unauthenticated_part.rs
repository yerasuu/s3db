//! What `Cipher::unauthenticated_part` reads of a sealed object is what `seal` put there.

use s3db_crypto::{Cipher, CipherAlgorithm, CompressionStrategy};

/// Where the ciphertext starts, after the nonce and the header.
const BODY_AT: usize = 25;

#[test]
fn a_part_is_that_of_the_plaintext_under_one_of_the_keys() {
    // Over 256 blocks of either stream, so that more than one byte of its counter matters.
    let plain: Vec<u8> = (0..70_000_u32).map(|n| (n * 7 / 3) as u8).collect();
    let old = Cipher::from_key(&[1; 32], CipherAlgorithm::Aes256Gcm);
    let xchacha = Cipher::from_key(&[2; 32], CipherAlgorithm::XChaCha20Poly1305);
    let both = xchacha.with_retired_keys([&old]).unwrap();
    // And which of the reader's keys it is.
    for (sealer, reader, key) in [
        (&old, &old, 0),
        (&xchacha, &xchacha, 0),
        (&old, &both, 1),
        (&xchacha, &both, 0),
    ] {
        let sealed = sealer.seal("k", &plain, CompressionStrategy::None).unwrap();
        let (start, body) = sealed.split_at(BODY_AT);
        for (at, len) in [(0, 0), (0, 1), (0, 200), (15, 2), (63, 66), (16_384, 16), (69_996, 4)] {
            let parts = reader.unauthenticated_part(start, at as u64, &body[at..at + len]);
            assert_eq!(parts[key], plain[at..at + len], "{len} at {at}");
        }
        // Past anything that can be sealed: nothing, and no panic.
        assert!(reader.unauthenticated_part(start, u64::MAX, &[0; 4]).is_empty());
    }
    let clear = Cipher::disabled();
    let sealed = clear.seal("k", &plain, CompressionStrategy::None).unwrap();
    let (start, body) = sealed.split_at(BODY_AT);
    assert_eq!(
        clear.unauthenticated_part(start, 9, &body[9..99]),
        [plain[9..99].to_vec()]
    );
    // What `open` refuses by its header.
    assert!(xchacha.unauthenticated_part(start, 0, body).is_empty());
    assert!(clear.unauthenticated_part(&start[..24], 0, body).is_empty());
}
