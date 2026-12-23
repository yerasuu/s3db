//! Objects that releases up to v0.6.3 compressed further than `open` agrees to
//! undo: `open_oversized` reads them, up to the size its caller names, while
//! `open` keeps refusing them.

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use s3db_crypto::{Cipher, CipherAlgorithm, CompressionStrategy};

const MIB: usize = 1024 * 1024;
const KEY: [u8; 32] = [1; 32];

fn cipher() -> Cipher {
    Cipher::from_key(&KEY, CipherAlgorithm::XChaCha20Poly1305)
}

/// What v0.6.3 stored for `plain`: compressed however much that saved.
fn seal_oversized(plain: &[u8]) -> Vec<u8> {
    // XChaCha20-Poly1305 over zstd.
    const HEADER: u8 = 0x01;
    let nonce = [9; 24];
    let msg = &zstd::encode_all(plain, 0).unwrap();
    let aad = &[b'k', 0, HEADER];
    let ciphertext = XChaCha20Poly1305::new(&KEY.into())
        .encrypt(&XNonce::from(nonce), Payload { msg, aad })
        .unwrap();
    [nonce.as_slice(), &[HEADER], &ciphertext].concat()
}

/// Written by the v0.6.3 release itself: 1.5 MiB of zeros under [`KEY`] and the
/// AAD `k`.
#[test]
fn objects_v0_6_3_could_not_read_back_are_recovered() {
    let written = [
        (
            cipher(),
            "06331e29dd1793eb58add3df36c3aec0f689a43fe5e0119d019642eb7d22b3759fa27e03f02898170658f3496af19bcf44fa41bb98b5d66bcf638b1012b49009f8063f6720946bb5a40d4b6d442525b3df2fe5bc3e5d0dd11bd69741b76f75dcdd9a9711301ed34b8e8049",
        ),
        (
            Cipher::from_key(&KEY, CipherAlgorithm::Aes256Gcm),
            "b90160412fdda498264cb6e6fd946fa92efabe1dfb1fe7111143aa1dc2f78a716cab35aa5fd6caf68d3d917a67e204f33af0121a05e4cae6800769ee007de01e2df6799b139d11f0f5d63ffbd0630b7073f7afa18fba70dcfe5e431d4d47926ebbda7c609dcebe2d9e18e3",
        ),
        (
            Cipher::disabled(),
            "6d1795b6472dd6323cd4671f61ab8a13f03b6df3d6a4415ef128b52ffd00585400001000000100fbff39c0020200100002001000020010000200100002001000020010000200100002001000020010000200100002001000010000",
        ),
    ];
    let len = 3 * MIB / 2;
    for (cipher, hex) in written {
        let sealed: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
            .collect();
        assert!(cipher.open("k", &sealed).is_err(), "{cipher:?}: `open` stays as strict");
        let recovered = cipher.open_oversized("k", &sealed, len).unwrap();
        assert!(recovered == vec![0; len], "{cipher:?}");
    }
}

/// `open` never goes past 16 MiB, however little the data was compressed.
#[test]
fn an_object_over_the_absolute_cap_is_recovered() {
    let plain: Vec<u8> = (0..17 * MIB).map(|i| (i % 251) as u8 ^ (i / 7919) as u8).collect();
    let sealed = seal_oversized(&plain);
    assert!(cipher().open("k", &sealed).is_err());
    assert!(cipher().open_oversized("k", &sealed, 32 * MIB).unwrap() == plain);
}

/// Its key is still needed, whatever `open` says, and changing it doesn't take
/// decompressing anything.
#[test]
fn an_object_over_the_limit_can_change_keys() {
    let plain = vec![7; 3 * MIB];
    let sealed = seal_oversized(&plain);
    let new = Cipher::from_key(&[2; 32], CipherAlgorithm::default());
    assert!(cipher().authenticates("k", &sealed));
    assert!(!new.authenticates("k", &sealed));

    let resealed = new
        .with_retired_keys([&cipher()])
        .unwrap()
        .reseal("k", &sealed)
        .unwrap();
    assert!(!cipher().authenticates("k", &resealed));
    assert!(new.open("k", &resealed).is_err(), "`open` stays as strict");
    assert!(new.open_oversized("k", &resealed, plain.len()).unwrap() == plain);
}

#[test]
fn the_limit_is_exactly_the_one_given() {
    let sealed = seal_oversized(&vec![7; 3 * MIB]);
    for refused in [0, 1, MIB, 3 * MIB - 1] {
        let err = cipher().open_oversized("k", &sealed, refused).unwrap_err();
        assert!(format!("{err:#}").contains(&format!("{refused}-byte")), "{err:#}");
    }
    for enough in [3 * MIB, 3 * MIB + 1, usize::MAX] {
        assert!(cipher().open_oversized("k", &sealed, enough).unwrap() == vec![7; 3 * MIB]);
    }
}

/// A higher limit is the only thing it relaxes.
#[test]
fn nothing_unauthenticated_is_recovered() {
    let sealed = seal_oversized(&vec![7; 3 * MIB]);
    let refused = |cipher: &Cipher, aad: &str, sealed: &[u8]| cipher.open_oversized(aad, sealed, usize::MAX).is_err();

    for at in 0..sealed.len() {
        let mut damaged = sealed.clone();
        damaged[at] ^= 1;
        assert!(refused(&cipher(), "k", &damaged), "byte {at}");
        assert!(refused(&cipher(), "k", &sealed[..at]), "cut to {at}");
    }
    assert!(refused(&cipher(), "other", &sealed));
    assert!(refused(&Cipher::from_key(&[2; 32], Default::default()), "k", &sealed));
    assert!(refused(&Cipher::disabled(), "k", &sealed));
    let unencrypted = Cipher::disabled()
        .seal("k", b"plain", CompressionStrategy::None)
        .unwrap();
    assert!(refused(&cipher(), "k", &unencrypted));
}

/// A sweep over a bucket needn't tell the affected objects from the rest.
#[test]
fn an_object_open_can_read_is_read_too() {
    for compression in [
        CompressionStrategy::None,
        CompressionStrategy::Auto { threshold_bytes: 0 },
    ] {
        let sealed = cipher().seal("k", &[7; 5000], compression).unwrap();
        assert_eq!(cipher().open_oversized("k", &sealed, 5000).unwrap(), [7; 5000]);
    }
}
