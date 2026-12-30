//! What `Cipher::unauthenticated_start` reads of a sealed object is what `seal` put there.

use s3db_crypto::{Cipher, CipherAlgorithm, CompressionStrategy};

const PLAIN: &[u8] = b"a record of a log, longer than one block of either stream: 0123456789abcdefghijklmnopqrstuvwxyz";

#[test]
fn the_start_is_that_of_the_plaintext_under_one_of_the_keys() {
    let old = Cipher::from_key(&[1; 32], CipherAlgorithm::Aes256Gcm);
    let xchacha = Cipher::from_key(&[2; 32], CipherAlgorithm::XChaCha20Poly1305);
    let both = xchacha.with_retired_keys([&old]).unwrap();
    for (sealer, reader) in [(&old, &old), (&xchacha, &xchacha), (&old, &both), (&xchacha, &both)] {
        let sealed = sealer.seal("k", PLAIN, CompressionStrategy::None).unwrap();
        for len in [25, 26, 40, 25 + PLAIN.len()] {
            let starts = reader.unauthenticated_start(&sealed[..len]);
            assert!(starts.iter().any(|start| start == &PLAIN[..len - 25]), "{len}");
        }
    }
    let clear = Cipher::disabled();
    let sealed = clear.seal("k", PLAIN, CompressionStrategy::None).unwrap();
    assert_eq!(clear.unauthenticated_start(&sealed), [PLAIN.to_vec()]);
    // What `open` refuses by its header.
    assert!(xchacha.unauthenticated_start(&sealed).is_empty());
    assert!(clear.unauthenticated_start(&sealed[..24]).is_empty());
}
