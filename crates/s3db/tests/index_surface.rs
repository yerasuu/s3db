//! The index types through their public surface, for the values a caller can
//! pass that the key layout has to survive.
#![allow(deprecated)]

use s3db::ErrorKind;
use s3db::{Cas, Cipher, LocalBackend, LocalEngine, LocalParams, MultiIndex, SecondaryIndex, Segment, put_json};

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

fn backend(root: &std::path::Path, engine: LocalEngine) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(root.to_string_lossy().to_string(), engine))
}

fn cipher() -> Cipher {
    Cipher::derive("index surface test", &[4u8; 16]).unwrap()
}

/// An empty value used to encode to an empty segment, whose prefix the
/// `files` engine reads as the whole index.
#[tokio::test]
async fn an_empty_value_is_refused_instead_of_naming_the_whole_index() {
    for engine in [LocalEngine::Files, LocalEngine::Redb] {
        for segment in [Segment::Base64, Segment::Raw] {
            let dir = tempfile::tempdir().unwrap();
            let b = backend(dir.path(), engine);
            let c = cipher();
            let index = MultiIndex::new("works", "genre", segment.clone());
            index.add_member(&b, &c, "fantasy", "w1").await.unwrap();

            assert!(index.members(&b, &c, "").await.is_err(), "{engine:?} {segment:?}");
            assert!(index.count(&b, &c, "").await.is_err(), "{engine:?} {segment:?}");
            assert!(index.clear(&b, "").await.is_err(), "{engine:?} {segment:?}");
            assert!(
                index.add_member(&b, &c, "", "w2").await.is_err(),
                "{engine:?} {segment:?}"
            );
            assert_eq!(index.members(&b, &c, "fantasy").await.unwrap(), ["w1"]);

            let unique = SecondaryIndex::new("works", "slug", segment.clone());
            assert!(unique.key("").is_err(), "{engine:?} {segment:?}");
        }
    }
}

crate::not_over_ballots! {
    "S3 has no native range",
/// A raw value that continues with a byte below `.` (space, `-`, `+`, ...)
/// used to sort on the wrong side of the `.json` suffix of its own prefix.
#[tokio::test]
async fn a_range_is_over_the_raw_values_not_over_their_keys() {
    let dir = tempfile::tempdir().unwrap();
    let b = backend(dir.path(), LocalEngine::Redb);
    let c = cipher();
    let index = SecondaryIndex::new("events", "day", Segment::Raw);
    let mut raws = [
        "2024",
        "2024 b",
        "2024+b",
        "2024-01",
        "2024-01-15",
        "2024-02",
        "2024.5",
        "20240",
        "2025",
    ];
    for raw in raws {
        assert!(index.claim_once(&b, &c, raw, &raw.to_string()).await.unwrap());
    }
    raws.sort_unstable();

    // Every pair of stored values, and bounds that are not stored themselves.
    let mut bounds = raws.to_vec();
    bounds.extend(["2023", "2024-", "2024-01-", "2024.json", "3"]);
    for start in &bounds {
        for end in &bounds {
            let got: Vec<(String, String)> = index.resolve_range(&b, &c, start, end).await.unwrap();
            assert!(got.iter().all(|(raw, value)| raw == value));
            let got: Vec<&str> = got.iter().map(|(raw, _)| raw.as_str()).collect();
            let want: Vec<&str> = raws.iter().copied().filter(|r| r >= start && r < end).collect();
            assert_eq!(got, want, "[{start:?}, {end:?})");
        }
    }
}
}

/// Every entry without a value would otherwise compete for the same claim.
#[tokio::test]
async fn an_empty_typed_value_cannot_be_claimed_but_an_old_claim_can_be_released() {
    for engine in [LocalEngine::Files, LocalEngine::Redb] {
        let dir = tempfile::tempdir().unwrap();
        let b = backend(dir.path(), engine);
        let c = cipher();
        let index = SecondaryIndex::new("works", "slug", Segment::Base64);

        let error = index.claim_once_typed(&b, &c, "", &1u8).await.err().unwrap();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
        let no_bytes: &[u8] = &[];
        let error = index.claim_once_typed(&b, &c, no_bytes, &1u8).await.err().unwrap();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
        assert!(index.claim_once_typed(&b, &c, &0u64, &1u8).await.unwrap(), "{engine:?}");

        assert_eq!(
            put_json(&b, &index.key_typed(""), &7u8, None, &c).await.unwrap(),
            Cas::Ok
        );
        assert_eq!(index.resolve_typed::<u8>(&b, &c, "").await.unwrap().0, Some(7));
        index.release_typed(&b, "").await.unwrap();
        assert_eq!(index.resolve_typed::<u8>(&b, &c, "").await.unwrap().0, None);
    }
}
