//! Chunks belong to one stream: those of another version of the same object,
//! sealed with the same key, AAD and length, are refused. Streams from before
//! that was so still open.

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use s3db_crypto::{Cipher, CipherAlgorithm};
use std::ops::Range;

const CHUNK: usize = 4 * 1024 * 1024;
/// Two full chunks and a short one.
const LEN: usize = 2 * CHUNK + 10;
const MAGIC: usize = 8;
const KEY: [u8; 32] = [1; 32];

/// Every way of sealing, with the bytes of tag each adds to a chunk.
fn ciphers() -> [(Cipher, usize); 3] {
    [
        (Cipher::from_key(&KEY, CipherAlgorithm::XChaCha20Poly1305), 16),
        (Cipher::from_key(&KEY, CipherAlgorithm::Aes256Gcm), 16),
        (Cipher::disabled(), 0),
    ]
}

async fn seal(cipher: &Cipher, plain: &[u8]) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let (plain_path, sealed_path) = (dir.path().join("plain"), dir.path().join("sealed"));
    tokio::fs::write(&plain_path, plain).await.unwrap();
    cipher.seal_stream("k", &plain_path, &sealed_path).await.unwrap();
    tokio::fs::read(&sealed_path).await.unwrap()
}

async fn open(cipher: &Cipher, mut sealed: &[u8]) -> Result<Vec<u8>, String> {
    let mut opened = Vec::new();
    match cipher.open_stream_to("k", &mut sealed, &mut opened).await {
        Ok(_) => Ok(opened),
        Err(err) => Err(format!("{err:#}")),
    }
}

/// Where the header and each of the three chunks of a [`LEN`]-byte stream are.
/// The header is whatever the chunks leave over, so that this doesn't assume
/// how long it is.
fn parts(sealed: &[u8], tag: usize) -> [Range<usize>; 4] {
    let frame = 4 + 24 + CHUNK + tag;
    let last = sealed.len() - (4 + 24 + 10 + tag);
    let (first, second) = (last - 2 * frame, last - frame);
    [0..first, first..second, second..last, last..sealed.len()]
}

/// A download made of several reads can get each from a different version if
/// the object is overwritten meanwhile, and whoever controls the storage can
/// do the same on purpose.
#[tokio::test]
async fn chunks_of_two_versions_never_open_as_one_stream() {
    for (cipher, tag) in ciphers() {
        let (old, new) = (seal(&cipher, &[1; LEN]).await, seal(&cipher, &[2; LEN]).await);
        assert_eq!(old.len(), new.len());
        for version in [&old, &new] {
            open(&cipher, version).await.unwrap();
        }
        // Bit by bit, which version the header and each chunk come from.
        for mix in 1u8..15 {
            let mut mixed = old.clone();
            for (part, range) in parts(&old, tag).into_iter().enumerate() {
                if mix >> part & 1 == 1 {
                    mixed[range.clone()].copy_from_slice(&new[range]);
                }
            }
            assert!(open(&cipher, &mixed).await.is_err(), "{cipher:?}, mix {mix:04b}");
        }
    }
}

/// Two streams of the same content are still two streams.
#[tokio::test]
async fn sealing_the_same_content_again_makes_another_stream() {
    for (cipher, tag) in ciphers() {
        let (one, mut other) = (seal(&cipher, &[1; LEN]).await, seal(&cipher, &[1; LEN]).await);
        let [_, _, second, _] = parts(&one, tag);
        other[second.clone()].copy_from_slice(&one[second]);
        assert!(open(&cipher, &other).await.is_err(), "{cipher:?}");
    }
}

#[tokio::test]
async fn reordered_repeated_and_missing_chunks_are_refused() {
    for (cipher, tag) in ciphers() {
        let sealed = seal(&cipher, &[1; LEN]).await;
        let [header, first, second, last] = parts(&sealed, tag).map(|range| &sealed[range]);
        assert!(open(&cipher, &sealed).await.unwrap() == vec![1; LEN]);
        for (case, chunks) in [
            ("reordered", vec![second, first, last]),
            ("first repeated", vec![first, first, last]),
            ("last repeated", vec![first, second, last, last]),
            ("last missing", vec![first, second]),
            ("middle missing", vec![first, last]),
            ("none", vec![]),
        ] {
            // Without a key nothing vouches for a position, and these two
            // leave every length right.
            if tag == 0 && ["reordered", "first repeated"].contains(&case) {
                continue;
            }
            let damaged = [header, &chunks.concat()].concat();
            assert!(open(&cipher, &damaged).await.is_err(), "{cipher:?}, {case}");
        }
    }
}

/// The header is stored in the clear, so changing it must not go unnoticed.
#[tokio::test]
async fn no_header_byte_can_be_changed() {
    let cipher = &ciphers()[0].0;
    let sealed = seal(cipher, b"short").await;
    let header = sealed.len() - (4 + 24 + 5 + 16);
    for at in 0..header {
        for bit in 0..8 {
            let mut damaged = sealed.clone();
            damaged[at] ^= 1 << bit;
            assert!(open(cipher, &damaged).await.is_err(), "header byte {at}, bit {bit}");
        }
    }
}

/// `Cipher::seal_stream` as v0.6.3 had it, with XChaCha20-Poly1305.
fn seal_unbound(plain: &[u8]) -> Vec<u8> {
    let aead = XChaCha20Poly1305::new(&KEY.into());
    let total = plain.len();
    let mut sealed = [b"GQCSTRM1".as_slice(), &(total as u64).to_le_bytes()].concat();
    for (idx, msg) in plain.chunks(CHUNK).enumerate() {
        let nonce = [idx as u8; 24];
        let aad = format!("k\0stream\0{total}\0{idx}");
        let aad = aad.as_bytes();
        let ciphertext = aead.encrypt(&XNonce::from(nonce), Payload { msg, aad }).unwrap();
        sealed.extend((ciphertext.len() as u32).to_le_bytes());
        sealed.extend(nonce);
        sealed.extend(ciphertext);
    }
    sealed
}

#[tokio::test]
async fn an_older_stream_of_several_chunks_still_opens() {
    let cipher = &ciphers()[0].0;
    let plain: Vec<u8> = (0..LEN).map(|i| (i % 251) as u8).collect();
    let sealed = seal_unbound(&plain);
    assert!(open(cipher, &sealed).await.unwrap() == plain);
    assert!(cipher.opens_stream_start("k", &sealed).await);
    assert!(Cipher::is_stream_sealed(&sealed));
}

/// Written by the v0.6.3 release itself, under [`KEY`] and the AAD `k`.
#[tokio::test]
async fn streams_written_by_v0_6_3_still_open() {
    let written = [
        "4751435354524d3110000000000000002000000094eee99832cde82f6afec16b5aab7a079adf3e6144d7d3d1cd00a41b0bfddc2db5a9910b4b1eeb443435f58fe66d657b5ed2483840a68930",
        "4751435354524d321000000000000000200000004001328c5ff9ca83bcd04dd00251b1addbddc461da1829299a0a419b37100d9be4a6c1da4d585446faecbe6711ddf0c0ff71a8e1511f0f2e",
        "4751435354524d30100000000000000010000000438945c7f653d6b516bcbd377d6de6c403061c9faedc6c927365616c65642062792076302e362e33",
    ];
    for ((cipher, _), hex) in ciphers().into_iter().zip(written) {
        let sealed: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
            .collect();
        assert_eq!(open(&cipher, &sealed).await.unwrap(), b"sealed by v0.6.3", "{cipher:?}");
    }
}

/// Relabelling a stream as the older format, with or without its id, must not
/// get rid of the check; nor may an older chunk pass for one of a new stream.
#[tokio::test]
async fn a_stream_cant_be_passed_off_as_the_other_format() {
    let cipher = &ciphers()[0].0;
    let (new, old) = (seal(cipher, &[1; LEN]).await, seal_unbound(&[2; LEN]));
    let [new_header, new_first, ..] = parts(&new, 16);
    let [old_header, old_first, ..] = parts(&old, 16);

    let relabelled = [&old[..MAGIC], &new[MAGIC..]].concat();
    assert!(open(cipher, &relabelled).await.is_err(), "older magic");
    let stripped = [&old[old_header], &new[new_first.start..]].concat();
    assert!(open(cipher, &stripped).await.is_err(), "older header");

    let mut patched = new.clone();
    patched[new_first].copy_from_slice(&old[old_first.clone()]);
    assert!(open(cipher, &patched).await.is_err(), "one older chunk");
    let upgraded = [&new[new_header], &old[old_first.start..]].concat();
    assert!(open(cipher, &upgraded).await.is_err(), "every chunk older");
}

/// Releases from before the format look the eighth byte up in a table of these
/// three, and refuse the stream when it isn't there instead of reading on.
#[tokio::test]
async fn older_releases_dont_recognise_the_format() {
    for (cipher, _) in ciphers() {
        let sealed = seal(&cipher, b"x").await;
        assert_eq!(&sealed[..MAGIC - 1], b"GQCSTRM");
        assert!(!b"012".contains(&sealed[MAGIC - 1]), "{cipher:?}");
    }
}
