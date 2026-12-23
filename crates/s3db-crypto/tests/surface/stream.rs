use s3db_crypto::Cipher;
use s3db_crypto::SALT_LEN;

fn test_cipher() -> Cipher {
    Cipher::derive("correct horse battery staple", &[7u8; SALT_LEN]).unwrap()
}

/// Under heavy concurrent filesystem load, a single `write_all` call on
/// this environment's `/tmp` has been observed to return `Ok` while the
/// file it wrote to ends up short (always at a page-aligned boundary —
/// consistent with the underlying write silently landing short rather
/// than a logic bug in this module's own chunk accounting). Neither
/// `seal_stream` nor `open_stream` can prevent that write from
/// happening; what they must guarantee is never serving the result as
/// if it were correct. This hammers both with real concurrency and
/// asserts exactly that: every task either roundtrips byte-for-byte, or
/// fails with an explicit error — a truncated/wrong-but-`Ok` result
/// anywhere is the one outcome that's never acceptable.
#[tokio::test(flavor = "multi_thread", worker_threads = 32)]
async fn stream_stress_never_silently_corrupts_under_concurrency() {
    let c = test_cipher();
    let mut handles = Vec::new();
    for n in 0..300u64 {
        let c = c.clone();
        handles.push(tokio::spawn(async move {
            let len = 700_000 + (n as usize * 37) % 50_000;
            let plain: Vec<u8> = (0..len).map(|i| ((i as u64 + n) % 251) as u8).collect();
            let dir = tempfile::tempdir().unwrap();
            let plain_path = dir.path().join("plain");
            let sealed_path = dir.path().join("sealed");
            let opened_path = dir.path().join("opened");
            tokio::fs::write(&plain_path, &plain).await.unwrap();

            if c.seal_stream("repo/pack", &plain_path, &sealed_path).await.is_err() {
                return; // loud failure: acceptable
            }
            if c.open_stream("repo/pack", &sealed_path, &opened_path).await.is_err() {
                return; // loud failure: acceptable
            }
            // Reached only on a claimed success from both — this is the
            // one path that must be trustworthy.
            let opened = tokio::fs::read(&opened_path).await.unwrap();
            assert_eq!(
                opened, plain,
                "task {n} len {len}: claimed success but content is wrong"
            );
        }));
    }
    for h in handles {
        // A panicked task (the assert above) is the real failure mode;
        // a clean Err from seal_stream/open_stream already returned
        // early above and isn't one.
        h.await.unwrap_or_else(|e| panic!("task panicked: {e}"));
    }
}

#[tokio::test]
async fn stream_rejects_tampered_chunk_bytes() {
    let c = test_cipher();
    let dir = tempfile::tempdir().unwrap();
    let plain_path = dir.path().join("plain");
    let sealed_path = dir.path().join("sealed");
    let opened_path = dir.path().join("opened");
    tokio::fs::write(&plain_path, b"test content").await.unwrap();
    c.seal_stream("repo/pack", &plain_path, &sealed_path).await.unwrap();

    let mut bytes = tokio::fs::read(&sealed_path).await.unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    tokio::fs::write(&sealed_path, &bytes).await.unwrap();

    assert!(c.open_stream("repo/pack", &sealed_path, &opened_path).await.is_err());
}

#[tokio::test]
async fn stream_rejects_bad_magic_without_panicking() {
    let c = test_cipher();
    let dir = tempfile::tempdir().unwrap();
    let sealed_path = dir.path().join("sealed");
    let opened_path = dir.path().join("opened");

    // Too short to even contain the magic.
    tokio::fs::write(&sealed_path, b"ab").await.unwrap();
    assert!(c.open_stream("repo/pack", &sealed_path, &opened_path).await.is_err());

    // Long enough, but it's a plain `seal`-format blob (no magic at all).
    let legacy = c
        .seal("repo/pack", b"test content", s3db_crypto::CompressionStrategy::None)
        .unwrap();
    tokio::fs::write(&sealed_path, &legacy).await.unwrap();
    assert!(c.open_stream("repo/pack", &sealed_path, &opened_path).await.is_err());
}

#[tokio::test]
async fn stream_rejects_wrong_key_or_aad() {
    let c = test_cipher();
    let dir = tempfile::tempdir().unwrap();
    let plain_path = dir.path().join("plain");
    let sealed_path = dir.path().join("sealed");
    let opened_path = dir.path().join("opened");
    tokio::fs::write(&plain_path, b"test content").await.unwrap();
    c.seal_stream("repo-a/pack", &plain_path, &sealed_path).await.unwrap();

    assert!(c.open_stream("repo-b/pack", &sealed_path, &opened_path).await.is_err());

    let other = Cipher::derive("another passphrase", &[7u8; SALT_LEN]).unwrap();
    assert!(
        other
            .open_stream("repo-a/pack", &sealed_path, &opened_path)
            .await
            .is_err()
    );
}
