//! A cipher that opens with older keys besides its own, and what moves an
//! object from one of those to the current one.

use s3db_crypto::{Cipher, CipherAlgorithm, CompressionStrategy};

fn cipher(key: u8) -> Cipher {
    Cipher::from_key(&[key; 32], CipherAlgorithm::default())
}

async fn stream(cipher: &Cipher, plain: &[u8]) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let (from, to) = (dir.path().join("plain"), dir.path().join("sealed"));
    tokio::fs::write(&from, plain).await.unwrap();
    cipher.seal_stream("k", &from, &to).await.unwrap();
    tokio::fs::read(&to).await.unwrap()
}

async fn open_stream(cipher: &Cipher, mut sealed: &[u8]) -> anyhow::Result<Vec<u8>> {
    let mut plain = Vec::new();
    cipher.open_stream_to("k", &mut sealed, &mut plain).await?;
    Ok(plain)
}

#[tokio::test]
async fn it_opens_with_every_key_and_seals_with_its_own() {
    let (oldest, old, new) = (cipher(1), cipher(2), cipher(3));
    let all = new
        .with_retired_keys([&old.with_retired_keys([&oldest]).unwrap()])
        .unwrap();

    for sealer in [&oldest, &old, &new] {
        let sealed = sealer.seal("k", b"v", CompressionStrategy::None).unwrap();
        assert_eq!(all.open("k", &sealed).unwrap(), b"v");
        assert!(all.open("elsewhere", &sealed).is_err());
        assert_eq!(open_stream(&all, &stream(sealer, b"v").await).await.unwrap(), b"v");
    }

    let sealed = all.seal("k", b"v", CompressionStrategy::None).unwrap();
    assert_eq!(new.open("k", &sealed).unwrap(), b"v");
    assert!(old.open("k", &sealed).is_err());
    assert_eq!(open_stream(&new, &stream(&all, b"v").await).await.unwrap(), b"v");

    // The original is left as it was.
    let sealed = old.seal("k", b"v", CompressionStrategy::None).unwrap();
    assert!(new.open("k", &sealed).is_err());
}

/// Accepting unencrypted objects next to encrypted ones would undo the guard
/// against replacing one with the other.
#[test]
fn encryption_disabled_does_not_combine_with_keys() {
    let (disabled, enabled) = (Cipher::disabled(), cipher(1));
    assert!(enabled.with_retired_keys([&disabled]).is_err());
    assert!(disabled.with_retired_keys([&enabled]).is_err());
    assert!(disabled.with_retired_keys([]).is_ok());
}

#[test]
fn reseal_moves_an_object_to_the_current_key() {
    let (old, new) = (cipher(1), cipher(2));
    let both = new.with_retired_keys([&old]).unwrap();
    for compression in [
        CompressionStrategy::None,
        CompressionStrategy::Auto { threshold_bytes: 0 },
    ] {
        let sealed = old.seal("k", &[7; 5000], compression).unwrap();
        let resealed = both.reseal("k", &sealed).unwrap();
        assert_eq!(resealed.len(), sealed.len());
        assert_eq!(new.open("k", &resealed).unwrap(), [7; 5000]);
        assert!(!old.authenticates("k", &resealed));
        assert!(both.reseal("elsewhere", &sealed).is_err());
        assert!(new.reseal("k", &sealed).is_err());
    }
}

#[tokio::test]
async fn reseal_stream_moves_a_stream_to_the_current_key() {
    const CHUNK: usize = 4 * 1024 * 1024;
    let (old, new) = (cipher(1), cipher(2));
    let both = new.with_retired_keys([&old]).unwrap();
    for len in [0, 10, CHUNK, CHUNK + 1] {
        let plain = vec![7; len];
        let sealed = stream(&old, &plain).await;
        let mut resealed = Vec::new();
        let written = both
            .reseal_stream("k", &mut sealed.as_slice(), &mut resealed)
            .await
            .unwrap();
        assert_eq!(written, len as u64);
        assert_eq!(resealed.len(), sealed.len());
        assert!(open_stream(&new, &resealed).await.unwrap() == plain);
        assert!(!old.opens_stream_start("k", &resealed).await);

        // Neither a cut nor an addition gets through as a valid stream.
        let cut = &sealed[..sealed.len() - 1];
        assert!(both.reseal_stream("k", &mut &*cut, &mut Vec::new()).await.is_err());
        let longer = [sealed.as_slice(), b"x"].concat();
        assert!(
            both.reseal_stream("k", &mut longer.as_slice(), &mut Vec::new())
                .await
                .is_err()
        );
    }
}
