//! The stream format as a caller sees it: files in, files out.

use s3db_crypto::{Cipher, CompressionStrategy};

/// Enough for a second chunk, whatever is in it.
const TWO_CHUNKS: usize = 4 * 1024 * 1024 + 1;

fn cipher(key: u8) -> Cipher {
    Cipher::from_key(&[key; 32], Default::default())
}

async fn sealed_stream(dir: &std::path::Path, plain: &[u8]) -> Vec<u8> {
    let (plain_path, sealed_path) = (dir.join("plain"), dir.join("sealed"));
    tokio::fs::write(&plain_path, plain).await.unwrap();
    cipher(1).seal_stream("k", &plain_path, &sealed_path).await.unwrap();
    tokio::fs::read(&sealed_path).await.unwrap()
}

#[tokio::test]
async fn the_first_chunk_tells_which_key_sealed_a_stream() {
    let dir = tempfile::tempdir().unwrap();
    for plain in [vec![], vec![7; 10], vec![7; TWO_CHUNKS]] {
        let sealed = sealed_stream(dir.path(), &plain).await;
        assert!(cipher(1).opens_stream_start("k", &sealed).await);
        assert!(!cipher(2).opens_stream_start("k", &sealed).await);
        assert!(!cipher(1).opens_stream_start("other", &sealed).await);
        assert!(!cipher(1).opens_stream_start("k", &sealed[..20]).await);
    }

    // The second chunk is not needed; a whole first one is.
    let sealed = sealed_stream(dir.path(), &vec![7; TWO_CHUNKS]).await;
    assert!(cipher(1).opens_stream_start("k", &sealed[..sealed.len() - 1]).await);
    assert!(!cipher(1).opens_stream_start("k", &sealed[..1000]).await);

    let not_a_stream = cipher(1).seal("k", b"small", CompressionStrategy::None).unwrap();
    assert!(!cipher(1).opens_stream_start("k", &not_a_stream).await);
}
