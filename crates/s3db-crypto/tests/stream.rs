//! The stream format as a caller sees it: files in, files out, or any reader
//! and writer.

use s3db_crypto::{Cipher, CompressionStrategy};
use std::io::Cursor;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

/// Enough for a second chunk, whatever is in it.
const TWO_CHUNKS: usize = CHUNK + 1;
const CHUNK: usize = 4 * 1024 * 1024;
/// Magic, total length and stream id, then what each chunk adds to its plaintext.
const HEADER: usize = 8 + 8 + 24;
const CHUNK_OVERHEAD: usize = 4 + 24 + 16;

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

/// Every chunk before the bad one was already decrypted and written.
#[tokio::test]
async fn a_failed_open_leaves_no_plaintext_behind() {
    let dir = tempfile::tempdir().unwrap();
    let (sealed_path, opened_path) = (dir.path().join("sealed"), dir.path().join("opened"));
    let intact = sealed_stream(dir.path(), &vec![7; TWO_CHUNKS]).await;

    let mut tampered = intact.clone();
    *tampered.last_mut().unwrap() ^= 1;
    let truncated = intact[..intact.len() - 1].to_vec();
    let extended = [intact.as_slice(), b"x"].concat();
    for damaged in [tampered, truncated, extended] {
        tokio::fs::write(&sealed_path, damaged).await.unwrap();
        assert!(cipher(1).open_stream("k", &sealed_path, &opened_path).await.is_err());
        assert!(!opened_path.exists());
    }

    tokio::fs::write(&sealed_path, intact).await.unwrap();
    cipher(1).open_stream("k", &sealed_path, &opened_path).await.unwrap();
    assert_eq!(tokio::fs::read(&opened_path).await.unwrap(), vec![7; TWO_CHUNKS]);
}

#[tokio::test]
async fn a_cancelled_open_leaves_no_plaintext_behind() {
    let dir = tempfile::tempdir().unwrap();
    let (sealed_path, opened_path) = (dir.path().join("sealed"), dir.path().join("opened"));
    sealed_stream(dir.path(), &vec![7; 4 * TWO_CHUNKS]).await;

    let cipher = cipher(1);
    tokio::select! {
        biased;
        _ = cipher.open_stream("k", &sealed_path, &opened_path) => panic!("finished before it was cancelled"),
        _ = async {
            while !is_writing(dir.path()) {
                tokio::task::yield_now().await;
            }
        } => {}
    }
    assert!(!opened_path.exists());
    assert!(!is_writing(dir.path()), "the plaintext was left behind");
}

/// Whether there is a file in `dir` with part of a result in it.
fn is_writing(dir: &std::path::Path) -> bool {
    std::fs::read_dir(dir).unwrap().any(|entry| {
        let entry = entry.unwrap();
        entry.file_name().to_string_lossy().starts_with(".s3db-download-")
            && entry.metadata().is_ok_and(|found| found.len() > 0)
    })
}

/// The caller may have handed over a link to the file it wants written.
#[tokio::test]
async fn a_failed_open_through_a_symlink_leaves_the_file_as_it_was() {
    let dir = tempfile::tempdir().unwrap();
    let (sealed_path, target, link) = (
        dir.path().join("sealed"),
        dir.path().join("target"),
        dir.path().join("link"),
    );
    let mut sealed = sealed_stream(dir.path(), &vec![7; TWO_CHUNKS]).await;
    *sealed.last_mut().unwrap() ^= 1;
    tokio::fs::write(&sealed_path, sealed).await.unwrap();
    tokio::fs::write(&target, b"kept").await.unwrap();
    std::os::unix::fs::symlink(&target, &link).unwrap();

    assert!(cipher(1).open_stream("k", &sealed_path, &link).await.is_err());
    assert_eq!(tokio::fs::read(&target).await.unwrap(), b"kept");
}

/// Differs everywhere, so that a chunk out of place can't go unnoticed.
fn numbered(len: usize) -> Vec<u8> {
    (0u32..).flat_map(u32::to_le_bytes).take(len).collect()
}

#[tokio::test]
async fn a_stream_opens_from_any_reader_into_any_writer() {
    let dir = tempfile::tempdir().unwrap();
    for len in [0, 10, CHUNK, TWO_CHUNKS, 2 * CHUNK] {
        let plain = numbered(len);
        let sealed = sealed_stream(dir.path(), &plain).await;

        let mut opened = Vec::new();
        let written = cipher(1).open_stream_to("k", &mut sealed.as_slice(), &mut opened).await;
        assert_eq!(written.unwrap(), len as u64);
        assert!(opened == plain, "{len} bytes");

        // From wherever the source stands, not from its beginning.
        let mut source = Cursor::new([b"skipped", sealed.as_slice()].concat());
        source.seek(std::io::SeekFrom::Start(7)).await.unwrap();
        let mut opened = Vec::new();
        let written = cipher(1).open_stream_verified("k", &mut source, &mut opened).await;
        assert_eq!(written.unwrap(), len as u64);
        assert!(opened == plain, "{len} bytes, verified");
    }
}

/// Every damage to the second and last chunk or to what follows it, plus one
/// to the first: the chunk-by-chunk variant hands out intact chunks only and
/// never the full length, the verified one hands out nothing at all.
#[tokio::test]
async fn a_damaged_stream_never_reaches_the_writer_whole() {
    let dir = tempfile::tempdir().unwrap();
    let plain = numbered(2 * CHUNK);
    let intact = sealed_stream(dir.path(), &plain).await;
    let second = HEADER + CHUNK + CHUNK_OVERHEAD;
    let flipped = |at: usize| {
        let mut damaged = intact.clone();
        damaged[at] ^= 1;
        damaged
    };
    let cases = [
        ("tampered first chunk", flipped(HEADER + 100), 0),
        ("tampered total length", flipped(8), 0),
        ("tampered stream id", flipped(16), 0),
        ("tampered last chunk", flipped(intact.len() - 1), CHUNK),
        ("cut inside the last chunk", intact[..intact.len() - 1].to_vec(), CHUNK),
        ("cut between chunks", intact[..second].to_vec(), CHUNK),
        (
            "swapped chunks",
            [&intact[..HEADER], &intact[second..], &intact[HEADER..second]].concat(),
            0,
        ),
        (
            "repeated last chunk",
            [intact.as_slice(), &intact[second..]].concat(),
            CHUNK,
        ),
        ("cut header", intact[..HEADER - 1].to_vec(), 0),
        ("empty", Vec::new(), 0),
    ];
    for (case, damaged, handed_out) in cases {
        let mut opened = Vec::new();
        let result = cipher(1)
            .open_stream_to("k", &mut damaged.as_slice(), &mut opened)
            .await;
        assert!(result.is_err(), "{case}");
        assert!(opened == plain[..handed_out], "{case}: {} bytes out", opened.len());

        let mut opened = Vec::new();
        let result = cipher(1)
            .open_stream_verified("k", &mut Cursor::new(damaged), &mut opened)
            .await;
        assert!(result.is_err(), "{case}");
        assert!(opened.is_empty(), "{case}: verified let {} bytes out", opened.len());
    }

    for (key, aad) in [(2, "k"), (1, "other")] {
        let mut opened = Vec::new();
        let result = cipher(key)
            .open_stream_to(aad, &mut intact.as_slice(), &mut opened)
            .await;
        assert!(result.is_err() && opened.is_empty(), "key {key}, aad {aad}");
    }
}

/// The consumer gets the first chunk while the rest is still on its way.
#[tokio::test]
async fn a_stream_opens_chunk_by_chunk_as_it_arrives() {
    let dir = tempfile::tempdir().unwrap();
    let plain = numbered(TWO_CHUNKS);
    let sealed = sealed_stream(dir.path(), &plain).await;
    let (mut upstream, mut source) = tokio::io::duplex(64 * 1024);
    let (mut sink, mut consumer) = tokio::io::duplex(64 * 1024);
    let opening = tokio::spawn(async move { cipher(1).open_stream_to("k", &mut source, &mut sink).await });

    let (first, rest) = sealed.split_at(HEADER + CHUNK + CHUNK_OVERHEAD);
    let mut received = vec![0; CHUNK];
    let (sent, read) = tokio::join!(upstream.write_all(first), consumer.read_exact(&mut received));
    sent.unwrap();
    read.unwrap();
    upstream.write_all(rest).await.unwrap();
    drop(upstream);
    consumer.read_to_end(&mut received).await.unwrap();
    assert_eq!(opening.await.unwrap().unwrap(), TWO_CHUNKS as u64);
    assert!(received == plain);
}
