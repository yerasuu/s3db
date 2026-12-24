use super::*;
use crate::{CipherAlgorithm, SALT_LEN};

fn test_cipher() -> Cipher {
    Cipher::derive("correct horse battery staple", &[7u8; SALT_LEN]).unwrap()
}

const HEADER_LEN: usize = STREAM_MAGIC_LEN + 8 + NONCE_LEN;

/// Splits a `seal_stream`-produced file into `(header, chunk_frames)`
/// — each frame is the raw `[len][nonce][ciphertext]` bytes, kept whole
/// so the reorder/truncate/duplicate tests below can shuffle them
/// without needing to understand anything past the frame boundary.
async fn read_stream_chunks(path: &std::path::Path) -> ([u8; HEADER_LEN], Vec<Vec<u8>>) {
    let bytes = tokio::fs::read(path).await.unwrap();
    let header: [u8; HEADER_LEN] = bytes[..HEADER_LEN].try_into().unwrap();
    assert_eq!(&header[..STREAM_MAGIC_PREFIX.len()], STREAM_MAGIC_PREFIX.as_slice());
    let mut chunks = Vec::new();
    let mut pos = HEADER_LEN;
    while pos < bytes.len() {
        let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        let frame_len = 4 + NONCE_LEN + len;
        chunks.push(bytes[pos..pos + frame_len].to_vec());
        pos += frame_len;
    }
    (header, chunks)
}

async fn write_stream_file(path: &std::path::Path, header: &[u8; HEADER_LEN], chunks: &[Vec<u8>]) {
    let mut out = Vec::new();
    out.extend_from_slice(header);
    for c in chunks {
        out.extend_from_slice(c);
    }
    tokio::fs::write(path, out).await.unwrap();
}

#[tokio::test]
async fn stream_roundtrips_various_sizes() {
    let c = test_cipher();
    for &len in &[
        0usize,
        1,
        STREAM_CHUNK_LEN,
        STREAM_CHUNK_LEN + 1,
        STREAM_CHUNK_LEN * 2 + 100,
    ] {
        let plain: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        let dir = tempfile::tempdir().unwrap();
        let plain_path = dir.path().join("plain");
        let sealed_path = dir.path().join("sealed");
        let opened_path = dir.path().join("opened");
        tokio::fs::write(&plain_path, &plain).await.unwrap();
        c.seal_stream("repo/pack", &plain_path, &sealed_path).await.unwrap();
        c.open_stream("repo/pack", &sealed_path, &opened_path).await.unwrap();
        let opened = tokio::fs::read(&opened_path).await.unwrap();
        assert_eq!(opened, plain, "size {len}");
    }
}

fn test_cipher_with(algorithm: CipherAlgorithm) -> Cipher {
    Cipher::derive_with("correct horse battery staple", &[7u8; SALT_LEN], algorithm).unwrap()
}

/// Same guarantee the small-object format gives: the magic records which
/// algorithm sealed a stream, so a reader that seals with a different one
/// still opens it. Without this, changing the default would strand every
/// large blob already in the bucket.
#[tokio::test]
async fn every_algorithm_roundtrips_and_any_cipher_opens_it() {
    for sealer_algorithm in CipherAlgorithm::ALL {
        let dir = tempfile::tempdir().unwrap();
        let plain_path = dir.path().join("plain");
        let sealed_path = dir.path().join("sealed");
        let plain = vec![0x5Au8; STREAM_CHUNK_LEN + 10]; // 2 chunks
        tokio::fs::write(&plain_path, &plain).await.unwrap();
        test_cipher_with(sealer_algorithm)
            .seal_stream("repo/pack", &plain_path, &sealed_path)
            .await
            .unwrap();

        let (header, _) = read_stream_chunks(&sealed_path).await;
        assert_eq!(
            header[STREAM_MAGIC_PREFIX.len()],
            magic_suffix(Sealer::Aead(Scheme::of(sealer_algorithm)))
        );

        for reader_algorithm in CipherAlgorithm::ALL {
            let opened_path = dir.path().join(format!("opened-{reader_algorithm:?}"));
            test_cipher_with(reader_algorithm)
                .open_stream("repo/pack", &sealed_path, &opened_path)
                .await
                .unwrap();
            assert_eq!(tokio::fs::read(&opened_path).await.unwrap(), plain);
        }
    }
}

#[tokio::test]
async fn a_disabled_cipher_streams_plaintext_and_refuses_encrypted_streams() {
    let dir = tempfile::tempdir().unwrap();
    let plain_path = dir.path().join("plain");
    let sealed_path = dir.path().join("sealed");
    let opened_path = dir.path().join("opened");
    let plain = vec![0x7Bu8; STREAM_CHUNK_LEN + 10]; // 2 chunks
    tokio::fs::write(&plain_path, &plain).await.unwrap();

    let disabled = Cipher::disabled();
    disabled
        .seal_stream("repo/pack", &plain_path, &sealed_path)
        .await
        .unwrap();
    disabled
        .open_stream("repo/pack", &sealed_path, &opened_path)
        .await
        .unwrap();
    assert_eq!(tokio::fs::read(&opened_path).await.unwrap(), plain);

    // Both directions of the downgrade guard, on the stream format too.
    let err = test_cipher()
        .open_stream("repo/pack", &sealed_path, &opened_path)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("encryption enabled"), "got: {err}");

    let encrypted_path = dir.path().join("encrypted");
    test_cipher()
        .seal_stream("repo/pack", &plain_path, &encrypted_path)
        .await
        .unwrap();
    let err = disabled
        .open_stream("repo/pack", &encrypted_path, &opened_path)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("encryption disabled"), "got: {err}");
}

#[tokio::test]
async fn stream_rejects_an_unknown_algorithm_in_the_magic() {
    let c = test_cipher();
    let dir = tempfile::tempdir().unwrap();
    let plain_path = dir.path().join("plain");
    let sealed_path = dir.path().join("sealed");
    let opened_path = dir.path().join("opened");
    tokio::fs::write(&plain_path, b"test content").await.unwrap();
    c.seal_stream("repo/pack", &plain_path, &sealed_path).await.unwrap();

    let (mut header, chunks) = read_stream_chunks(&sealed_path).await;
    header[STREAM_MAGIC_PREFIX.len()] = b'9'; // sealed by a version this build doesn't have
    write_stream_file(&sealed_path, &header, &chunks).await;

    let err = c
        .open_stream("repo/pack", &sealed_path, &opened_path)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("unknown cipher algorithm"), "got: {err}");
}

#[tokio::test]
async fn stream_rejects_reordered_chunks() {
    let c = test_cipher();
    let dir = tempfile::tempdir().unwrap();
    let plain_path = dir.path().join("plain");
    let sealed_path = dir.path().join("sealed");
    let opened_path = dir.path().join("opened");
    let plain = vec![0xABu8; STREAM_CHUNK_LEN * 2 + 10]; // 3 chunks
    tokio::fs::write(&plain_path, &plain).await.unwrap();
    c.seal_stream("repo/pack", &plain_path, &sealed_path).await.unwrap();

    let (header, mut chunks) = read_stream_chunks(&sealed_path).await;
    assert_eq!(chunks.len(), 3);
    chunks.swap(0, 1);
    write_stream_file(&sealed_path, &header, &chunks).await;

    assert!(c.open_stream("repo/pack", &sealed_path, &opened_path).await.is_err());
}

#[tokio::test]
async fn stream_rejects_truncated_stream() {
    let c = test_cipher();
    let dir = tempfile::tempdir().unwrap();
    let plain_path = dir.path().join("plain");
    let sealed_path = dir.path().join("sealed");
    let opened_path = dir.path().join("opened");
    let plain = vec![0xCDu8; STREAM_CHUNK_LEN * 2 + 10]; // 3 chunks
    tokio::fs::write(&plain_path, &plain).await.unwrap();
    c.seal_stream("repo/pack", &plain_path, &sealed_path).await.unwrap();

    let (header, mut chunks) = read_stream_chunks(&sealed_path).await;
    chunks.pop(); // drop the real last chunk
    write_stream_file(&sealed_path, &header, &chunks).await;

    assert!(c.open_stream("repo/pack", &sealed_path, &opened_path).await.is_err());
}

#[tokio::test]
async fn stream_rejects_duplicated_trailing_chunk() {
    let c = test_cipher();
    let dir = tempfile::tempdir().unwrap();
    let plain_path = dir.path().join("plain");
    let sealed_path = dir.path().join("sealed");
    let opened_path = dir.path().join("opened");
    let plain = vec![0xEFu8; STREAM_CHUNK_LEN + 10]; // 2 chunks
    tokio::fs::write(&plain_path, &plain).await.unwrap();
    c.seal_stream("repo/pack", &plain_path, &sealed_path).await.unwrap();

    let (header, mut chunks) = read_stream_chunks(&sealed_path).await;
    let last = chunks.last().unwrap().clone();
    chunks.push(last); // append a duplicate of the legitimate last chunk
    write_stream_file(&sealed_path, &header, &chunks).await;

    assert!(c.open_stream("repo/pack", &sealed_path, &opened_path).await.is_err());
}
