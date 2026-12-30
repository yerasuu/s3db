//! Replacing the index hash secret: the old entries answer until the new ones
//! are complete, and every step can be run again.

use s3db::key_rotation::{forget_key, get_or_create_keyring, reencrypt, rotate};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, INDEX_HASH_KEY, IndexHasher, LocalBackend, LocalEngine,
    LocalParams, MultiIndex, SecondaryIndex, Segment, ShardedIndex, list_all_keys,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;

const WORKS: Collection = Collection::new("works");

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
struct Work {
    slug: String,
    genres: Vec<String>,
}

fn local(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[6; 32], CipherAlgorithm::default())
}

fn slugs(hasher: &IndexHasher) -> SecondaryIndex {
    SecondaryIndex::new("works.index", "slug", Segment::Hashed(hasher.clone()))
}

fn genres(hasher: &IndexHasher) -> MultiIndex {
    MultiIndex::new("works.index", "genre", Segment::Hashed(hasher.clone()))
}

fn sharded(hasher: &IndexHasher) -> ShardedIndex {
    ShardedIndex::new("works.index", "sharded-slug", Segment::Hashed(hasher.clone()))
}

/// Makes the three indexes of `works` under `hasher`, as an application does at
/// step 3 of a rehash.
async fn index_all(backend: &dyn Backend, cipher: &Cipher, hasher: &IndexHasher) {
    let report = slugs(hasher)
        .reindex(backend, cipher, &WORKS, |name: &str, work: &Work| {
            Some((work.slug.clone(), name.to_string()))
        })
        .await
        .unwrap();
    assert!(report.conflicts.is_empty(), "{report:?}");
    assert!(
        genres(hasher)
            .reindex(backend, cipher, &WORKS, |name: &str, work: &Work| {
                let name = name.to_string();
                work.genres
                    .iter()
                    .map(move |genre| (genre.clone(), name.clone(), ()))
                    .collect::<Vec<_>>()
            })
            .await
            .unwrap()
            .is_complete()
    );
    let report = sharded(hasher)
        .reindex(backend, cipher, &WORKS, |name: &str, work: &Work| {
            Some((work.slug.clone(), name.to_string()))
        })
        .await
        .unwrap();
    assert!(report.conflicts.is_empty(), "{report:?}");
}

async fn store_works(backend: &dyn Backend, cipher: &Cipher) {
    for (name, slug, genres) in [
        ("w1", "dune", vec!["scifi", "classic"]),
        ("w2", "emma", vec!["classic"]),
        ("w3", "ubik", vec!["scifi"]),
    ] {
        let work = Work {
            slug: slug.into(),
            genres: genres.into_iter().map(str::to_string).collect(),
        };
        assert_eq!(WORKS.put(backend, cipher, name, &work, None).await.unwrap(), Cas::Ok);
    }
}

async fn assert_answers(backend: &dyn Backend, cipher: &Cipher, hasher: &IndexHasher) {
    let found = slugs(hasher).resolve::<String>(backend, cipher, "dune").await.unwrap();
    assert_eq!(found.0.as_deref(), Some("w1"));
    let found = sharded(hasher)
        .resolve::<String>(backend, cipher, "ubik")
        .await
        .unwrap();
    assert_eq!(found.0.as_deref(), Some("w3"));
    assert_eq!(
        genres(hasher).members(backend, cipher, "classic").await.unwrap(),
        ["w1", "w2"]
    );
}

#[tokio::test]
async fn a_rehash_moves_the_indexes_to_a_new_secret_and_directory() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    store_works(&b, &c).await;
    let old = IndexHasher::get_or_create(&b, &c).await.unwrap();
    index_all(&b, &c, &old).await;
    assert!(!IndexHasher::rehash_pending(&b, &c).await.unwrap());

    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    assert_eq!(next.generation(), 2);
    assert!(IndexHasher::rehash_pending(&b, &c).await.unwrap());
    old.ensure_current(&b, &c).await.unwrap();
    assert!(
        next.ensure_current(&b, &c).await.is_err(),
        "not the bucket's secret yet"
    );
    let key = slugs(&next).key("dune").unwrap();
    assert!(key.starts_with("works.index/slug/.h1-2/"), "{key}");
    assert_ne!(
        key.rsplit('/').next(),
        slugs(&old).key("dune").unwrap().rsplit('/').next(),
        "another secret names the value another way"
    );
    // Begun again, by this process or another, it is the same rehash.
    let again = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    assert_eq!(slugs(&again).key("dune").unwrap(), key);
    assert_eq!(IndexHasher::open(&b, &c).await.unwrap().generation(), 1);

    // Interrupted after one index: readers of the current secret see no change.
    assert!(
        slugs(&next)
            .reindex(&b, &c, &WORKS, |name: &str, work: &Work| {
                Some((work.slug.clone(), name.to_string()))
            })
            .await
            .unwrap()
            .is_complete()
    );
    assert_answers(&b, &c, &old).await;
    assert_eq!(genres(&next).members(&b, &c, "classic").await.unwrap().len(), 0);

    // Resumed: everything again, which only adds what is missing.
    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    index_all(&b, &c, &next).await;
    assert_answers(&b, &c, &old).await;
    assert_answers(&b, &c, &next).await;

    let done = IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
    assert_eq!(done.generation(), 2);
    assert_eq!(slugs(&done).key("dune").unwrap(), key);
    assert!(!IndexHasher::rehash_pending(&b, &c).await.unwrap());
    let opened = IndexHasher::open(&b, &c).await.unwrap();
    assert_eq!(slugs(&opened).key("dune").unwrap(), key);
    opened.ensure_current(&b, &c).await.unwrap();
    let error = old.ensure_current(&b, &c).await.unwrap_err();
    assert!(format!("{error:#}").contains("generation 1"), "{error:#}");
    // A completion whose answer was lost is asked again.
    let repeated = IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
    assert_eq!(slugs(&repeated).key("dune").unwrap(), key);
    assert_answers(&b, &c, &opened).await;
}

#[tokio::test]
async fn an_abandoned_rehash_leaves_the_secret_and_its_generation_is_not_reused() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    store_works(&b, &c).await;
    let old = IndexHasher::get_or_create(&b, &c).await.unwrap();
    index_all(&b, &c, &old).await;

    let abandoned = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    index_all(&b, &c, &abandoned).await;
    IndexHasher::abandon_rehash(&b, &c, &abandoned).await.unwrap();

    assert!(!IndexHasher::rehash_pending(&b, &c).await.unwrap());
    old.ensure_current(&b, &c).await.unwrap();
    assert_answers(&b, &c, &old).await;
    assert!(IndexHasher::complete_rehash(&b, &c, &abandoned).await.is_err());

    // Its entries are still in `.h1-2/`: another secret there would mix with them.
    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    assert_eq!(next.generation(), 3);
    let key = slugs(&next).key("dune").unwrap();
    assert!(key.starts_with("works.index/slug/.h1-3/"), "{key}");
}

#[tokio::test]
async fn a_rehash_needs_a_secret_to_replace() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();

    let elsewhere = tempfile::tempdir().unwrap();
    let foreign = IndexHasher::get_or_create(&local(elsewhere.path()), &c).await.unwrap();

    assert!(IndexHasher::begin_rehash(&b, &c).await.is_err());
    assert!(IndexHasher::complete_rehash(&b, &c, &foreign).await.is_err());
    assert!(IndexHasher::abandon_rehash(&b, &c, &foreign).await.is_err());
    assert!(IndexHasher::rehash_pending(&b, &c).await.is_err());
    assert!(IndexHasher::begin_rehash(&b, &Cipher::disabled()).await.is_err());
    assert!(list_all_keys(&b, "").await.unwrap().is_empty());
}

#[tokio::test]
async fn a_hasher_of_another_bucket_is_not_current_in_this_one() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let elsewhere = tempfile::tempdir().unwrap();
    let other = local(elsewhere.path());
    let c = cipher();
    IndexHasher::get_or_create(&b, &c).await.unwrap();
    let foreign = IndexHasher::get_or_create(&other, &c).await.unwrap();

    assert_eq!(foreign.generation(), 1);
    assert!(foreign.ensure_current(&b, &c).await.is_err());
}

async fn put_back(backend: &dyn Backend, secret: Vec<u8>) {
    let etag = backend.get(INDEX_HASH_KEY).await.unwrap().1;
    let outcome = backend.put_cas(INDEX_HASH_KEY, secret, etag.as_deref()).await.unwrap();
    assert_eq!(outcome, Cas::Ok);
}

/// The record put back doesn't know of the generations given out since, and the
/// entries of a lost secret would pass for those of the next one: they would
/// vouch for old entries that nobody made again.
#[tokio::test]
async fn a_rehash_after_an_older_secret_was_put_back_shares_no_directory_with_the_lost_one() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let first = IndexHasher::get_or_create(&b, &c).await.unwrap();
    let older = b.get(INDEX_HASH_KEY).await.unwrap().0;
    let lost = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    for hasher in [&first, &lost] {
        for (slug, work) in [("dune", "w1"), ("ubik", "w3")] {
            assert!(slugs(hasher).claim_once(&b, &c, slug, &work).await.unwrap());
        }
    }
    IndexHasher::complete_rehash(&b, &c, &lost).await.unwrap();
    let of_lost = list_all_keys(&b, "works.index/slug/.h1-2/").await.unwrap();
    put_back(&b, older).await;

    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    assert_eq!(next.generation(), 3);
    assert!(slugs(&next).claim_once(&b, &c, "dune", &"w1").await.unwrap());
    IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
    let report = slugs(&next).clear_unhashed(&b, &c, Segment::Raw, "dune").await.unwrap();
    assert!(!report.is_complete(), "{report:?}");
    // Both secrets still have `ubik`, which the new one doesn't.
    for hasher in [&first, &lost] {
        let found = slugs(hasher).resolve::<String>(&b, &c, "ubik").await.unwrap();
        assert_eq!(found.0.as_deref(), Some("w3"), "{report:?}");
    }
    assert!(
        of_lost.iter().any(|key| report.missing.kept().contains(key)),
        "{report:?}"
    );
}

/// Anybody who can write to the bucket can make a directory of any generation,
/// which must not use them up.
#[tokio::test]
async fn a_forged_generation_does_not_keep_a_rehash_from_beginning() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    IndexHasher::get_or_create(&b, &c).await.unwrap();
    for forged in ["4294967295", "2", "4", "99999999999", "x"] {
        let key = format!("works.index/slug/.h1-{forged}/forged.json");
        assert_eq!(b.put_cas(&key, b"forged".to_vec(), None).await.unwrap(), Cas::Ok);
    }
    for expected in [3, 5] {
        let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
        assert_eq!(next.generation(), expected);
        IndexHasher::abandon_rehash(&b, &c, &next).await.unwrap();
    }
}

/// What a leaked data key calls for: the new secret is under the new key only,
/// so whoever kept the old key can't read it.
#[tokio::test]
async fn after_a_key_rotation_the_new_secret_is_out_of_reach_of_the_old_key() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let mut ring = get_or_create_keyring(&b, "first passphrase", &HashMap::new())
        .await
        .unwrap();
    let leaked = ring.cipher().unwrap();
    let old_key = ring.active_key_id().to_string();
    store_works(&b, &leaked).await;
    let old = IndexHasher::get_or_create(&b, &leaked).await.unwrap();
    index_all(&b, &leaked, &old).await;

    rotate(&b, &mut ring, "second passphrase").await.unwrap();
    assert!(reencrypt(&b, &ring, u64::MAX).await.unwrap().is_complete());
    forget_key(&b, &ring, &old_key).await.unwrap();
    ring.forget_retired(&old_key);
    let c = ring.cipher().unwrap();

    let next = IndexHasher::begin_rehash(&b, &c).await.unwrap();
    index_all(&b, &c, &next).await;
    let done = IndexHasher::complete_rehash(&b, &c, &next).await.unwrap();
    assert_answers(&b, &c, &done).await;

    let (sealed, _) = b.get_uncached(INDEX_HASH_KEY).await.unwrap();
    assert!(leaked.open(INDEX_HASH_KEY, &sealed).is_err());
    assert!(IndexHasher::open(&b, &leaked).await.is_err());
}
