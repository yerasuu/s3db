//! `is_undecodable` tells a damaged value from everything else a read can fail with.

use s3db::error::is_undecodable;
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, CompressionStrategy, ErrorKind, IndexHasher, LocalBackend,
    LocalEngine, LocalParams, SecondaryIndex, Segment, Tombstone, get_json, put_json,
};

fn cipher(key: u8) -> Cipher {
    Cipher::from_key(&[key; 32], CipherAlgorithm::default())
}

fn store(root: &std::path::Path) -> LocalBackend {
    let root = root.to_string_lossy().into_owned();
    LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb))
}

#[tokio::test]
async fn a_value_that_opens_and_is_no_t_is_undecodable() {
    let dir = tempfile::tempdir().unwrap();
    let backend = store(dir.path());
    // Another type, nothing, half a value, more nesting than is safe to decode, and an
    // index entry without the value it says it has.
    let nested = [vec![0x91; 300], vec![0xc0]].concat();
    let plains: [&[u8]; 5] = [b"\xa4text", b"", b"\xda", &nested, &[0xc1, 0xff]];
    for (n, plain) in plains.into_iter().enumerate() {
        let key = format!("values/{n}.json");
        let sealed = cipher(1).seal(&key, plain, CompressionStrategy::None).unwrap();
        assert_eq!(backend.put_cas(&key, sealed, None).await.unwrap(), Cas::Ok);

        let error = get_json::<u32>(&backend, &key, &cipher(1)).await.unwrap_err();
        assert!(is_undecodable(&error), "{n}: {error:#}");
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{n}: {error:#}");
        // Whatever a caller puts on top.
        let wrapped = ErrorKind::InvalidInput.tag(error.context("listing")).context("page");
        assert!(is_undecodable(&wrapped), "{n}");
    }
}

#[tokio::test]
async fn collections_and_indexes_say_it_too() {
    let dir = tempfile::tempdir().unwrap();
    let backend = store(dir.path());
    let cipher = cipher(1);
    let notes = Collection::new("notes");
    assert_eq!(notes.put(&backend, &cipher, "a", &"text", None).await.unwrap(), Cas::Ok);
    let error = notes.get::<u32>(&backend, &cipher, "a").await.unwrap_err();
    assert!(is_undecodable(&error));

    let hasher = IndexHasher::get_or_create(&backend, &cipher).await.unwrap();
    for segment in [Segment::Raw, Segment::Hashed(hasher)] {
        let index = SecondaryIndex::new("idx", "slug", segment);
        assert!(index.claim_once(&backend, &cipher, "a", &"text").await.unwrap());
        let error = index.resolve::<u32>(&backend, &cipher, "a").await.unwrap_err();
        assert!(is_undecodable(&error), "{index:?}");
    }
}

/// Under the wrong key every object looks like this.
#[tokio::test]
async fn an_object_that_does_not_open_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let backend = store(dir.path());
    assert_eq!(
        put_json(&backend, "a.json", &1u32, None, &cipher(1)).await.unwrap(),
        Cas::Ok
    );
    assert_eq!(backend.put_cas("cut.json", vec![7; 9], None).await.unwrap(), Cas::Ok);
    for (key, with) in [("a.json", cipher(2)), ("cut.json", cipher(1))] {
        let error = get_json::<u32>(&backend, key, &with).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{key}");
        assert!(!is_undecodable(&error), "{key}: {error:#}");
    }
}

/// Nothing is wrong with it.
#[tokio::test]
async fn a_record_of_a_newer_version_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let backend = store(dir.path());
    let newer = serde_json::json!({ "format": 9999, "purge_state": "Unheard" });
    assert_eq!(
        put_json(&backend, "a.json", &newer, None, &cipher(1)).await.unwrap(),
        Cas::Ok
    );
    let error = get_json::<Tombstone>(&backend, "a.json", &cipher(1)).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
    assert!(!is_undecodable(&error));

    assert!(!is_undecodable(&anyhow::anyhow!("the store is down")));
}
