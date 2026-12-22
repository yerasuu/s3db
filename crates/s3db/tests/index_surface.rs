//! The index types through their public surface, for the values a caller can
//! pass that the key layout has to survive.
#![allow(deprecated)]

use s3db::{Cipher, LocalBackend, LocalEngine, LocalParams, MultiIndex, SecondaryIndex, Segment};

fn backend(root: &std::path::Path, engine: LocalEngine) -> LocalBackend {
    LocalBackend::new(&LocalParams {
        bucket: root.to_string_lossy().to_string(),
        engine,
    })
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
            let index = MultiIndex::new("works", "genre", segment);
            index.add_member(&b, &c, "fantasy", "w1").await.unwrap();

            assert!(index.members(&b, "").await.is_err(), "{engine:?} {segment:?}");
            assert!(index.count(&b, "").await.is_err(), "{engine:?} {segment:?}");
            assert!(index.clear(&b, "").await.is_err(), "{engine:?} {segment:?}");
            assert!(
                index.add_member(&b, &c, "", "w2").await.is_err(),
                "{engine:?} {segment:?}"
            );
            assert_eq!(index.members(&b, "fantasy").await.unwrap(), ["w1"]);

            let unique = SecondaryIndex::new("works", "slug", segment);
            assert!(unique.key("").is_err(), "{engine:?} {segment:?}");
        }
    }
}
