//! A zstd frame says how much memory its decoder has to set aside, up to 128 MiB, however little it holds. `open`
//! takes no more than what this crate's encoder asks for.
//!
//! Without encryption, where writing to the storage is enough to craft a frame. What a release stored is in
//! `oversized.rs`, written by v0.6.3 itself.

use s3db_crypto::{Cipher, CompressionStrategy};
use std::io::Write;

const MIB: usize = 1024 * 1024;
/// Nonce field, then the header, whose low nibble says zstd.
const HEADER_AT: usize = 24;
/// Of the window descriptor in a frame without a content size: after the magic number and its own header.
const WINDOW_AT: usize = 5;
/// 2 MiB.
const WINDOW: u8 = (21 - 10) << 3;

/// `frame` as the payload of a sealed object.
fn stored(frame: &[u8]) -> Vec<u8> {
    let mut sealed = Cipher::disabled().seal("k", b"", CompressionStrategy::None).unwrap();
    sealed[HEADER_AT] |= 1;
    sealed.truncate(HEADER_AT + 1);
    sealed.extend_from_slice(frame);
    sealed
}

/// Numbered lines, which compress but not too much.
fn lines(len: usize) -> Vec<u8> {
    let mut lines = Vec::with_capacity(len + 16);
    for number in 0.. {
        writeln!(lines, "line {number}").unwrap();
        if lines.len() >= len {
            break;
        }
    }
    lines.truncate(len);
    lines
}

#[test]
fn a_frame_that_asks_for_a_larger_window_is_refused() {
    let cipher = Cipher::disabled();
    for window_log in [22, 27] {
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 0).unwrap();
        encoder.window_log(window_log).unwrap();
        encoder.write_all(b"a few bytes").unwrap();
        let sealed = stored(&encoder.finish().unwrap());
        assert!(cipher.open("k", &sealed).is_err(), "2^{window_log}");
        assert!(cipher.open_oversized("k", &sealed, 64 * MIB).is_err(), "2^{window_log}");
    }
}

/// Releases up to 0.8.1 compressed with `encode_all` at the default level.
#[test]
fn what_earlier_releases_compressed_still_opens() {
    let cipher = Cipher::disabled();
    for len in [1, 100 * 1024, 2 * MIB, 2 * MIB + 1, 16 * MIB] {
        let plain = lines(len);
        let sealed = stored(&zstd::encode_all(&plain[..], 0).unwrap());
        assert!(cipher.open("k", &sealed).unwrap() == plain, "{len}");
    }
    // Over 16 MiB, as releases up to v0.6.3 stored too.
    let plain = lines(40 * MIB);
    let sealed = stored(&zstd::encode_all(&plain[..], 0).unwrap());
    assert!(cipher.open_oversized("k", &sealed, plain.len()).unwrap() == plain);
}

#[test]
fn what_seal_compresses_stays_within_the_window() {
    let cipher = Cipher::disabled();
    let plain = lines(16 * MIB);
    let sealed = cipher.seal("k", &plain, CompressionStrategy::auto(0)).unwrap();
    assert!(sealed.len() < plain.len() / 2, "it was compressed");
    assert_eq!(sealed[HEADER_AT + 1 + WINDOW_AT], WINDOW);
    assert!(cipher.open("k", &sealed).unwrap() == plain);
}
