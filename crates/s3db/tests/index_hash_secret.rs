//! The secret that hashed index segments are made with: where it is kept, who
//! may create it, and what a passphrase change or a key rotation does to it.

use s3db::bootstrap::{change_passphrase, get_or_create_cipher, open_cipher};
use s3db::key_rotation::{forget_key, get_or_create_keyring, reencrypt, rotate, scan_key_usage};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, ErrorKind, INDEX_HASH_KEY, IndexHasher, LocalBackend, LocalEngine,
    LocalParams, SecondaryIndex, Segment, list_all_keys,
};
use std::collections::HashMap;
use std::path::Path;

fn local(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[9; 32], CipherAlgorithm::default())
}

async fn stored(backend: &dyn Backend) -> (Vec<u8>, Option<String>) {
    backend.get_uncached(INDEX_HASH_KEY).await.unwrap()
}

#[tokio::test]
async fn the_secret_is_created_once_and_sealed_for_its_place() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();

    let first = IndexHasher::get_or_create(&b, &c).await.unwrap();
    let (sealed, etag) = stored(&b).await;
    assert!(etag.is_some());
    c.open(INDEX_HASH_KEY, &sealed).unwrap();
    assert!(c.open(".conf/other.json", &sealed).is_err());
    assert_eq!(first.generation(), 1);

    IndexHasher::get_or_create(&b, &c).await.unwrap();
    IndexHasher::open(&b, &c).await.unwrap();
    assert_eq!(stored(&b).await.1, etag, "an existing secret is never written again");
}

#[tokio::test]
async fn opening_never_creates_a_secret() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());

    let error = IndexHasher::open(&b, &cipher()).await.unwrap_err();
    assert!(format!("{error:#}").contains(INDEX_HASH_KEY), "{error:#}");
    assert_eq!(stored(&b).await.1, None);
}

/// A new secret would find none of the entries there are, and each unique value
/// could be claimed a second time.
#[tokio::test]
async fn a_lost_secret_is_not_replaced_while_there_are_entries_made_with_one() {
    let c = cipher();
    for rehashed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let b = local(dir.path());
        let emails =
            |hasher: &IndexHasher| SecondaryIndex::new("users.index", "email", Segment::Hashed(hasher.clone()));
        let mut hasher = IndexHasher::get_or_create(&b, &c).await.unwrap();
        if rehashed {
            // Its entries are the only ones, in `.h1-2/`.
            let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
            hasher = IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
        }
        assert!(emails(&hasher).claim_once(&b, &c, "ana", &1u32).await.unwrap());
        let secret = stored(&b).await.0;
        assert_eq!(b.delete(INDEX_HASH_KEY).await.unwrap().confirmed, 1);

        let error = IndexHasher::get_or_create(&b, &c).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::NotFound, "{error:#}");
        assert!(format!("{error:#}").contains(INDEX_HASH_KEY), "{error:#}");
        assert_eq!(stored(&b).await.1, None);

        // Put back, the entries answer again.
        assert_eq!(b.put_cas(INDEX_HASH_KEY, secret, None).await.unwrap(), Cas::Ok);
        let back = IndexHasher::get_or_create(&b, &c).await.unwrap();
        assert!(!emails(&back).claim_once(&b, &c, "ana", &2u32).await.unwrap());

        // With no copy of it, once its entries are gone there is nothing to lose.
        for key in list_all_keys(&b, "").await.unwrap() {
            assert_eq!(b.delete(&key).await.unwrap().confirmed, 1);
        }
        let new = IndexHasher::get_or_create(&b, &c).await.unwrap();
        assert_eq!(new.generation(), 1);
    }
}

/// An index that isn't hashed yet doesn't keep a bucket from getting its secret.
#[tokio::test]
async fn entries_in_the_clear_do_not_need_a_secret() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let emails = SecondaryIndex::new("users.index", "email", Segment::Raw);
    assert!(emails.claim_once(&b, &c, "ana", &1u32).await.unwrap());
    IndexHasher::get_or_create(&b, &c).await.unwrap();
}

#[tokio::test]
async fn a_bucket_without_encryption_gets_no_secret() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());

    assert!(IndexHasher::get_or_create(&b, &Cipher::disabled()).await.is_err());
    assert!(IndexHasher::open(&b, &Cipher::disabled()).await.is_err());
    assert_eq!(stored(&b).await.1, None);
}

#[tokio::test]
async fn a_secret_nobody_with_the_key_wrote_is_refused() {
    let c = cipher();
    let other = Cipher::from_key(&[1; 32], CipherAlgorithm::default());
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    IndexHasher::get_or_create(&b, &other).await.unwrap();
    let (foreign, _) = stored(&b).await;

    // Bytes with no seal, a secret of another bucket, one moved from another
    // key, an emptied object, and a sealed value that isn't a secret.
    let elsewhere = c
        .seal(".conf/elsewhere.json", b"\x80", s3db::CompressionStrategy::None)
        .unwrap();
    let not_a_secret = c
        .seal(INDEX_HASH_KEY, b"\x80", s3db::CompressionStrategy::None)
        .unwrap();
    for hostile in [b"garbage".to_vec(), foreign, elsewhere, Vec::new(), not_a_secret] {
        let dir = tempfile::tempdir().unwrap();
        let b = local(dir.path());
        assert_eq!(b.put_cas(INDEX_HASH_KEY, hostile.clone(), None).await.unwrap(), Cas::Ok);
        let before = stored(&b).await;

        assert!(IndexHasher::open(&b, &c).await.is_err(), "{hostile:?}");
        assert!(IndexHasher::get_or_create(&b, &c).await.is_err(), "{hostile:?}");
        assert_eq!(stored(&b).await, before, "a secret that doesn't open is left as it is");
    }
}

#[tokio::test]
async fn the_debug_form_shows_no_key_material() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let hasher = IndexHasher::get_or_create(&b, &cipher()).await.unwrap();

    assert_eq!(format!("{hasher:?}"), "IndexHasher { generation: 1, .. }");
}

#[tokio::test]
async fn a_passphrase_change_leaves_the_secret_alone() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = get_or_create_cipher(&b, "first passphrase").await.unwrap();
    IndexHasher::get_or_create(&b, &c).await.unwrap();
    let before = stored(&b).await;

    change_passphrase(&b, "first passphrase", "second passphrase")
        .await
        .unwrap();

    let c = open_cipher(&b, "second passphrase").await.unwrap();
    IndexHasher::open(&b, &c).await.unwrap();
    assert_eq!(stored(&b).await, before);
}

#[tokio::test]
async fn a_rotated_key_is_only_forgotten_once_the_secret_is_under_the_new_one() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let mut ring = get_or_create_keyring(&b, "first passphrase", &HashMap::new())
        .await
        .unwrap();
    let old_key = ring.active_key_id().to_string();
    IndexHasher::get_or_create(&b, &ring.cipher().unwrap()).await.unwrap();

    rotate(&b, &mut ring, "second passphrase").await.unwrap();
    IndexHasher::open(&b, &ring.cipher().unwrap()).await.unwrap();
    assert!(IndexHasher::open(&b, ring.active_only()).await.is_err());
    let usage = scan_key_usage(&b, &ring, &old_key, "").await.unwrap();
    assert_eq!(usage.still_encrypted_under_this_key, 1);
    assert!(forget_key(&b, &ring, &old_key).await.is_err());

    let report = reencrypt(&b, &ring, u64::MAX).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    IndexHasher::open(&b, ring.active_only()).await.unwrap();
    forget_key(&b, &ring, &old_key).await.unwrap();
}

/// A later version may keep more in the record than this one knows how to
/// carry over: it is refused, not read as far as it goes.
#[tokio::test]
async fn a_secret_in_a_later_format_is_refused_and_left() {
    #[derive(serde::Serialize)]
    struct Later {
        format: u32,
        generation: u32,
        key: Vec<u8>,
        issued: u32,
    }
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let later = Later {
        format: 2,
        generation: 1,
        key: vec![7; 32],
        issued: 1,
    };
    assert_eq!(
        s3db::put_json(&b, INDEX_HASH_KEY, &later, None, &c).await.unwrap(),
        Cas::Ok
    );
    let before = stored(&b).await;

    let error = IndexHasher::open(&b, &c).await.unwrap_err();
    assert!(format!("{error:#}").contains("newer version"), "{error:#}");
    assert!(IndexHasher::get_or_create(&b, &c).await.is_err());
    assert_eq!(stored(&b).await, before);
}
