//! `Segment::Hashed`: index entries named by a keyed hash, so that a listing of
//! the bucket doesn't show the indexed values.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use s3db::ErrorKind;
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, IndexHasher, LocalBackend, LocalEngine, LocalParams, MultiIndex,
    SecondaryIndex, Segment, list_all_keys,
};
use std::path::Path;

/// `crate::not_over_ballots!(why, test)`: a test that `s3_semantics`, which mounts this file over ballots, ignores. By
/// the path it is the one of that binary there, and this one where this file is the binary.
#[allow(unused_macros)]
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}
#[allow(unused_imports)]
pub(crate) use not_over_ballots;

const EMAIL: &str = "ana@example.org";

fn local(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[3; 32], CipherAlgorithm::default())
}

async fn hashed(backend: &dyn Backend) -> Segment {
    Segment::Hashed(IndexHasher::get_or_create(backend, &cipher()).await.unwrap())
}

/// The part of `key` between `prefix` and `suffix`, which has to be a hash.
fn digest_of<'a>(key: &'a str, prefix: &str, suffix: &str) -> &'a str {
    let digest = key
        .strip_prefix(prefix)
        .and_then(|rest| rest.strip_suffix(suffix))
        .unwrap_or_else(|| panic!("{key} isn't {prefix}<hash>{suffix}"));
    assert_eq!(digest.len(), 43, "{key}");
    assert_eq!(URL_SAFE_NO_PAD.decode(digest).unwrap().len(), 32, "{key}");
    digest
}

async fn assert_no_key_shows(backend: &dyn Backend, value: &str) {
    let encoded = URL_SAFE_NO_PAD.encode(value);
    for key in list_all_keys(backend, "").await.unwrap() {
        assert!(!key.contains(value) && !key.contains(&encoded), "{key} shows {value}");
    }
}

#[tokio::test]
async fn a_hashed_key_is_a_fixed_length_name_in_a_directory_of_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let index = SecondaryIndex::new("users.index", "email", hashed(&b).await);

    let key = index.key(EMAIL).unwrap();
    let digest = digest_of(&key, "users.index/email/.h1/", ".json");
    assert_ne!(digest, URL_SAFE_NO_PAD.encode(EMAIL));
    assert_eq!(index.key_typed(EMAIL), key, "a string and its bytes are one value");
    assert_eq!(index.key(&"x".repeat(4000)).unwrap().len(), key.len());
    assert_ne!(index.key("ana@example.orh").unwrap(), key);
    let error = index.key("").err().unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);

    // The same secret read again names the value the same way.
    let again = SecondaryIndex::new("users.index", "email", hashed(&b).await);
    assert_eq!(again.key(EMAIL).unwrap(), key);
    let opened = IndexHasher::open(&b, &cipher()).await.unwrap();
    let opened = SecondaryIndex::new("users.index", "email", Segment::Hashed(opened));
    assert_eq!(opened.key(EMAIL).unwrap(), key);
}

#[tokio::test]
async fn the_hash_depends_on_the_bucket_and_on_the_index() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let segment = hashed(&b).await;
    let key = SecondaryIndex::new("users.index", "email", segment.clone())
        .key(EMAIL)
        .unwrap();
    let digest = digest_of(&key, "users.index/email/.h1/", ".json");

    let other_kind = SecondaryIndex::new("users.index", "contact", segment.clone())
        .key(EMAIL)
        .unwrap();
    assert_ne!(digest_of(&other_kind, "users.index/contact/.h1/", ".json"), digest);
    let other_root = SecondaryIndex::new("staff.index", "email", segment.clone())
        .key(EMAIL)
        .unwrap();
    assert_ne!(digest_of(&other_root, "staff.index/email/.h1/", ".json"), digest);
    // Where one name ends and the next begins is part of the input.
    let a = MultiIndex::new_owned("a".into(), "bc".into(), segment.clone());
    let b_index = MultiIndex::new_owned("ab".into(), "c".into(), segment);
    assert_ne!(
        digest_of(&a.members_prefix(EMAIL).unwrap(), "a/bc/.h1/", "/"),
        digest_of(&b_index.members_prefix(EMAIL).unwrap(), "ab/c/.h1/", "/")
    );

    let elsewhere = tempfile::tempdir().unwrap();
    let other_bucket = local(elsewhere.path());
    let other = SecondaryIndex::new("users.index", "email", hashed(&other_bucket).await);
    assert_ne!(other.key(EMAIL).unwrap(), key);
}

#[tokio::test]
async fn a_unique_index_works_without_its_values_in_any_key() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let index = SecondaryIndex::new("users.index", "email", hashed(&b).await);
    let ana = "u1".to_string();
    let eve = "u2".to_string();

    assert!(index.claim_once(&b, &c, EMAIL, &ana).await.unwrap());
    assert!(!index.claim_once(&b, &c, EMAIL, &eve).await.unwrap());
    assert!(
        index
            .claim_inline(&b, &c, "inline@example.org", &ana, &7u32)
            .await
            .unwrap()
    );
    assert!(index.claim_once_typed(&b, &c, &42u64, &ana).await.unwrap());
    assert_no_key_shows(&b, EMAIL).await;
    assert_no_key_shows(&b, "inline@example.org").await;
    assert_no_key_shows(&b, std::str::from_utf8(&[0, 0, 0, 0, 0, 0, 0, 42]).unwrap()).await;

    assert_eq!(
        index.resolve::<String>(&b, &c, EMAIL).await.unwrap().0,
        Some(ana.clone())
    );
    assert_eq!(
        index.resolve::<String>(&b, &c, "eve@example.org").await.unwrap().0,
        None
    );
    assert_eq!(
        index
            .resolve_inline::<String, u32>(&b, &c, "inline@example.org")
            .await
            .unwrap(),
        Some(7)
    );
    assert_eq!(
        index.resolve_typed::<String>(&b, &c, &42u64).await.unwrap().0,
        Some(ana.clone())
    );

    assert!(!index.release_if_held_by(&b, &c, EMAIL, &eve).await.unwrap());
    assert!(index.release_if_held_by(&b, &c, EMAIL, &ana).await.unwrap());
    assert_eq!(index.resolve::<String>(&b, &c, EMAIL).await.unwrap().0, None);
    index.release_typed(&b, &42u64).await.unwrap();
    index.release(&b, "inline@example.org").await.unwrap();
    let left = list_all_keys(&b, "users.index/").await.unwrap();
    assert!(left.is_empty(), "{left:?}");
}

#[tokio::test]
async fn a_hashed_index_has_no_order_to_range_over() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let index = SecondaryIndex::new("events", "day", hashed(&b).await);
    assert!(index.claim_once(&b, &c, "2024-01", &1u32).await.unwrap());

    let error = index.resolve_range::<u32>(&b, &c, "2024", "2025").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
    assert!(format!("{error:#}").contains("Segment::Hashed"), "{error:#}");
}

#[tokio::test]
async fn a_multi_index_hides_the_value_and_keeps_its_members() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let index = MultiIndex::new("users.index", "role", hashed(&b).await);

    index.add_member(&b, &c, "administrators", "ana").await.unwrap();
    index.add(&b, &c, "administrators", "team/eve", &5u32).await.unwrap();
    index.add_member(&b, &c, "guests", "joe").await.unwrap();
    assert_no_key_shows(&b, "administrators").await;
    assert_no_key_shows(&b, "guests").await;

    let prefix = index.members_prefix("administrators").unwrap();
    digest_of(&prefix, "users.index/role/.h1/", "/");
    assert_eq!(
        index.entry_key("administrators", "team/eve").unwrap(),
        format!("{prefix}team/eve.json")
    );
    assert_eq!(
        index.members(&b, &c, "administrators").await.unwrap(),
        ["ana", "team/eve"]
    );
    assert_eq!(
        index.members_unverified(&b, "administrators").await.unwrap(),
        ["ana", "team/eve"]
    );
    assert_eq!(index.count(&b, &c, "administrators").await.unwrap(), 2);
    assert_eq!(index.count_unverified(&b, "guests").await.unwrap(), 1);
    assert!(index.contains(&b, &c, "administrators", "ana").await.unwrap());
    assert!(!index.contains(&b, &c, "guests", "ana").await.unwrap());
    assert_eq!(
        index
            .payload::<u32>(&b, &c, "administrators", "team/eve")
            .await
            .unwrap(),
        Some(5)
    );
    assert!(index.members(&b, &c, "").await.is_err());

    index.remove(&b, "administrators", "ana").await.unwrap();
    assert_eq!(index.members(&b, &c, "administrators").await.unwrap(), ["team/eve"]);
    assert!(index.clear(&b, "administrators").await.unwrap().is_complete());
    assert!(index.members(&b, &c, "administrators").await.unwrap().is_empty());
    assert_eq!(index.members(&b, &c, "guests").await.unwrap(), ["joe"]);
}

/// An entry is sealed for its key, so one copied to another value's hash, which
/// takes no key to do, doesn't make its member one of that value's.
#[tokio::test]
async fn an_entry_moved_to_another_hash_is_not_a_member() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let index = MultiIndex::new("users.index", "role", hashed(&b).await);
    index.add_member(&b, &c, "guests", "joe").await.unwrap();
    index.add_member(&b, &c, "administrators", "ana").await.unwrap();

    let (sealed, _) = b.get(&index.entry_key("guests", "joe").unwrap()).await.unwrap();
    let moved = index.entry_key("administrators", "joe").unwrap();
    assert_eq!(b.put_cas(&moved, sealed, None).await.unwrap(), Cas::Ok);

    assert!(index.contains(&b, &c, "administrators", "joe").await.is_err());
    assert!(index.members(&b, &c, "administrators").await.is_err());
}

#[tokio::test]
async fn hashed_and_plain_entries_of_one_index_do_not_see_each_other() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let segment = hashed(&b).await;
    for plain in [Segment::Raw, Segment::Base64] {
        let old = SecondaryIndex::new("users.index", "nick", plain.clone());
        let new = SecondaryIndex::new("users.index", "nick", segment.clone());
        assert!(old.claim_once(&b, &c, "ana", &1u32).await.unwrap());
        assert_eq!(new.resolve::<u32>(&b, &c, "ana").await.unwrap().0, None);
        assert!(new.claim_once(&b, &c, "ana", &2u32).await.unwrap());
        assert_eq!(old.resolve::<u32>(&b, &c, "ana").await.unwrap().0, Some(1));
        new.release(&b, "ana").await.unwrap();
        assert_eq!(old.resolve::<u32>(&b, &c, "ana").await.unwrap().0, Some(1));
        old.release(&b, "ana").await.unwrap();

        let old = MultiIndex::new("users.index", "team", plain);
        let new = MultiIndex::new("users.index", "team", segment.clone());
        old.add_member(&b, &c, "red", "ana").await.unwrap();
        new.add_member(&b, &c, "red", "eve").await.unwrap();
        assert_eq!(old.members(&b, &c, "red").await.unwrap(), ["ana"]);
        assert_eq!(new.members(&b, &c, "red").await.unwrap(), ["eve"]);
        assert!(old.clear(&b, "red").await.unwrap().is_complete());
        assert_eq!(new.members(&b, &c, "red").await.unwrap(), ["eve"]);
        assert!(new.clear(&b, "red").await.unwrap().is_complete());
    }
}

crate::not_over_ballots! {
    "S3 has no native range",
/// While an index is being moved to hashed names both layouts share its prefix,
/// and a range that starts below `.` covers the hashed directory.
#[tokio::test]
async fn a_range_over_the_plain_entries_leaves_the_hashed_ones_out() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let old = SecondaryIndex::new("events", "day", Segment::Raw);
    let new = SecondaryIndex::new("events", "day", hashed(&b).await);
    for day in ["2024-01", "2024-02"] {
        assert!(old.claim_once(&b, &c, day, &1u32).await.unwrap());
        assert!(new.claim_once(&b, &c, day, &1u32).await.unwrap());
    }

    let found = old.resolve_range::<u32>(&b, &c, "!", "z").await.unwrap();
    let days: Vec<&str> = found.iter().map(|(day, _)| day.as_str()).collect();
    assert_eq!(days, ["2024-01", "2024-02"]);
}
}
