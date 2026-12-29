//! Moving an index by a listing that a store leaves entries out of. What it doesn't see it
//! can't copy, and once the application reads the new names, or the old secret is gone, nothing finds
//! those values.

use super::*;
use s3db::compat::{ApplyOptions, HashedIndex, Step, StepOutcome, apply};
use s3db::index_hash::IndexHasher;
use s3db::{HashedCopyReport, MultiIndex, RehashReport, SecondaryIndex};

const VALUES: [&str; 5] = ["so.a", "so.b", "so.c", "so.d", "so.e"];
const INDEX: &str = "users.index/email";

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

#[track_caller]
pub(super) fn assert_refused<T: std::fmt::Debug>(result: anyhow::Result<T>, case: &str) {
    let error = match result {
        Ok(done) => panic!("{case}: {done:?}"),
        Err(error) => error,
    };
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{case}: {error:#}");
    assert!(
        format!("{error:#}").contains("out of its listings"),
        "{case}: {error:#}"
    );
}

#[track_caller]
pub(super) fn assert_no_witness(fake: &Fake) {
    let keys = fake.keys();
    assert!(!keys.iter().any(|key| key.contains("witness")), "{keys:?}");
}

/// What hides everything below a key.
#[derive(Clone, Copy, Debug)]
pub(super) enum Above {
    Object,
    /// What is left of a deleted one, which reads as absent.
    Marker,
}

impl Above {
    pub(super) const ALL: [Above; 2] = [Above::Object, Above::Marker];

    pub(super) async fn put(self, fake: &Fake, s3: &dyn Backend, key: &str) {
        let etag = fake.store(key, b"mine");
        if matches!(self, Above::Marker) {
            assert_eq!(s3db::delete_object_cas(s3, key, &etag).await.unwrap(), Cas::Ok);
            assert_eq!(s3.get(key).await.unwrap().1, None);
        }
    }
}

pub(super) async fn delete(s3: &dyn Backend, key: &str) {
    s3.delete(key).await.unwrap().ensure_complete().unwrap();
}

/// The two kinds of index that share the calls of these tests.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Unique,
    Members,
}

impl Kind {
    const ALL: [Kind; 2] = [Kind::Unique, Kind::Members];

    fn unique(segment: &Segment) -> SecondaryIndex {
        SecondaryIndex::new("users.index", "email", segment.clone())
    }

    fn members(segment: &Segment) -> MultiIndex {
        MultiIndex::new("users.index", "email", segment.clone())
    }

    fn key(self, segment: &Segment, value: &str) -> String {
        match self {
            Kind::Unique => Self::unique(segment).key(value).unwrap(),
            Kind::Members => Self::members(segment).entry_key(value, "ana").unwrap(),
        }
    }

    async fn claim(self, s3: &dyn Backend, cipher: &Cipher, segment: &Segment, value: &str) {
        match self {
            Kind::Unique => assert!(
                Self::unique(segment)
                    .claim_once(s3, cipher, value, &1u32)
                    .await
                    .unwrap()
            ),
            Kind::Members => Self::members(segment)
                .add(s3, cipher, value, "ana", &1u32)
                .await
                .unwrap(),
        }
    }

    async fn copy(
        self,
        s3: &dyn Backend,
        cipher: &Cipher,
        to: &Segment,
        from: &Segment,
    ) -> anyhow::Result<HashedCopyReport> {
        let (from, known) = (from.clone(), VALUES[0]);
        match self {
            Kind::Unique => Self::unique(to).copy_to_hashed(s3, cipher, from, known).await,
            Kind::Members => Self::members(to).copy_to_hashed(s3, cipher, from, known).await,
        }
    }

    async fn rehash(self, s3: &dyn Backend, cipher: &Cipher, to: &Segment) -> anyhow::Result<RehashReport> {
        match self {
            Kind::Unique => Self::unique(to).rehash(s3, cipher).await,
            Kind::Members => Self::members(to).rehash(s3, cipher).await,
        }
    }

    async fn assert_has_all(self, s3: &dyn Backend, segment: &Segment) {
        for value in VALUES {
            assert!(
                s3.get(&self.key(segment, value)).await.unwrap().1.is_some(),
                "{self:?} {value}"
            );
        }
    }
}

#[tokio::test]
async fn a_hidden_index_is_not_copied_as_if_it_were_empty() {
    let cipher = &cipher();
    for kind in Kind::ALL {
        for from in [Segment::Raw, Segment::Base64] {
            for above in Above::ALL {
                let case = format!("{kind:?} {from:?} {above:?}");
                let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
                let s3 = s3.as_ref();
                let new = Segment::Hashed(IndexHasher::get_or_create(s3, cipher).await.unwrap());
                for value in VALUES {
                    kind.claim(s3, cipher, &from, value).await;
                }
                above.put(&fake, s3, INDEX).await;
                let before = fake.keys();
                assert_refused(kind.copy(s3, cipher, &new, &from).await, &case);
                assert_eq!(fake.keys(), before, "{case}");

                delete(s3, INDEX).await;
                let report = kind.copy(s3, cipher, &new, &from).await.unwrap();
                assert!(report.is_complete() && report.copied == 5, "{case}: {report:?}");
                kind.assert_has_all(s3, &new).await;
                assert_no_witness(&fake);
            }
        }
    }
}

/// The members of one value, of which nothing else in the index tells.
#[tokio::test]
async fn a_known_value_whose_members_are_hidden_is_not_taken_for_a_mistyped_one() {
    let cipher = &cipher();
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    let new = Segment::Hashed(IndexHasher::get_or_create(s3, cipher).await.unwrap());
    for value in VALUES {
        Kind::Members.claim(s3, cipher, &Segment::Raw, value).await;
    }
    let above = format!("{INDEX}/{}", VALUES[0]);
    Above::Marker.put(&fake, s3, &above).await;
    assert_refused(Kind::Members.copy(s3, cipher, &new, &Segment::Raw).await, "marker");
    // One that is in no entry is still the caller's mistake.
    let wrong = Kind::members(&new)
        .copy_to_hashed(s3, cipher, Segment::Raw, "eva")
        .await;
    assert_eq!(ErrorKind::of(&wrong.unwrap_err()), ErrorKind::InvalidInput);
    assert_no_witness(&fake);
}

/// The rest of it, after some pages, also if what hides it is gone before anybody looks.
#[tokio::test]
async fn a_copy_is_not_complete_if_entries_became_hidden_while_it_ran() {
    let cipher = &cipher();
    for kind in Kind::ALL {
        for passes_by in [false, true] {
            let case = format!("{kind:?}, passes by: {passes_by}");
            let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
            let s3 = s3.as_ref();
            let new = Segment::Hashed(IndexHasher::get_or_create(s3, cipher).await.unwrap());
            for value in VALUES {
                kind.claim(s3, cipher, &Segment::Raw, value).await;
            }
            // Asked for already, so that the next listing is of the index.
            assert!(s3.hides_nested_keys().await.unwrap());
            // The last one of a page.
            let last = format!("PUT {}", kind.key(&new, VALUES[1]));
            fake.next(&last, Mishap::WriteAt(INDEX.to_string()));
            if passes_by {
                let next = ("GET ".to_string(), Mishap::Nothing);
                let gone = ("GET ".to_string(), Mishap::VanishAt(INDEX.to_string()));
                let first = format!("PUT {}", kind.key(&new, VALUES[0]));
                fake.next(&first, Mishap::Then(vec![next, gone]));
            }
            assert_refused(kind.copy(s3, cipher, &new, &Segment::Raw).await, &case);
            assert!(fake.mishaps.lock().unwrap().is_empty(), "{case}");

            delete(s3, INDEX).await;
            let report = kind.copy(s3, cipher, &new, &Segment::Raw).await.unwrap();
            assert!(report.is_complete() && report.copied == 3, "{case}: {report:?}");
            kind.assert_has_all(s3, &new).await;
            assert_no_witness(&fake);
        }
    }
}

/// The step that copies them for an application says it too.
#[tokio::test]
async fn hashing_a_hidden_index_is_not_a_step_that_is_done() {
    let cipher = &cipher();
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    let new = Segment::Hashed(IndexHasher::get_or_create(s3, cipher).await.unwrap());
    for value in VALUES {
        Kind::Unique.claim(s3, cipher, &Segment::Raw, value).await;
    }
    let index = Kind::unique(&new);
    let options = ApplyOptions::default()
        .with_steps([Step::HashIndexes])
        .with_hashed_indexes([HashedIndex::secondary(&index, Segment::Raw, VALUES[0].as_bytes())]);
    fake.store(INDEX, b"mine");
    let report = apply(s3, cipher, &options).await.unwrap();
    let outcome = report.outcome(Step::HashIndexes);
    assert!(matches!(outcome, Some(StepOutcome::Failed { .. })), "{outcome:?}");
    assert!(!report.is_complete());
    delete(s3, INDEX).await;
    let report = apply(s3, cipher, &options).await.unwrap();
    assert_eq!(report.outcome(Step::HashIndexes), Some(&StepOutcome::done(5)));
}

/// `directory` of the entries of `segment`, without the `/`.
fn hashed_directory(segment: &Segment) -> String {
    let key = Kind::unique(segment).key("a").unwrap();
    key.rsplit_once('/').unwrap().0.to_string()
}

#[tokio::test]
async fn a_hidden_index_is_not_rehashed_as_if_it_were_empty() {
    let cipher = &cipher();
    for kind in Kind::ALL {
        for above in Above::ALL {
            let case = format!("{kind:?} {above:?}");
            let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
            let s3 = s3.as_ref();
            let old = Segment::Hashed(IndexHasher::get_or_create(s3, cipher).await.unwrap());
            for value in VALUES {
                kind.claim(s3, cipher, &old, value).await;
            }
            let next = Segment::Hashed(IndexHasher::begin_rehash(s3, cipher).await.unwrap());
            let directory = hashed_directory(&old);
            above.put(&fake, s3, &directory).await;
            let before = fake.keys();
            assert_refused(kind.rehash(s3, cipher, &next).await, &case);
            assert_eq!(fake.keys(), before, "{case}");

            delete(s3, &directory).await;
            let report = kind.rehash(s3, cipher, &next).await.unwrap();
            assert!(report.is_complete() && report.copied == 5, "{case}: {report:?}");
            kind.assert_has_all(s3, &next).await;
            assert_no_witness(&fake);
        }
    }
}

#[tokio::test]
async fn a_rehash_is_not_complete_if_entries_became_hidden_while_it_ran() {
    let cipher = &cipher();
    for kind in Kind::ALL {
        let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
        let s3 = s3.as_ref();
        let old = Segment::Hashed(IndexHasher::get_or_create(s3, cipher).await.unwrap());
        for value in VALUES {
            kind.claim(s3, cipher, &old, value).await;
        }
        let next = Segment::Hashed(IndexHasher::begin_rehash(s3, cipher).await.unwrap());
        let directory = hashed_directory(&old);
        // The order is that of the hashes. The first entry is read once its page was listed.
        let mut keys = VALUES.map(|value| kind.key(&old, value));
        keys.sort();
        // Memberships are listed twice, and this one is read the second time only.
        fake.next(&format!("GET {}", keys[0]), Mishap::WriteAt(directory.clone()));
        assert_refused(kind.rehash(s3, cipher, &next).await, &format!("{kind:?}"));
        delete(s3, &directory).await;
        let report = kind.rehash(s3, cipher, &next).await.unwrap();
        assert!(report.is_complete(), "{kind:?}: {report:?}");
        kind.assert_has_all(s3, &next).await;
        assert_no_witness(&fake);
    }
}

/// What is left of a deleted object isn't listed itself, so nothing else tells of the shard.
#[tokio::test]
async fn a_sharded_index_is_not_rehashed_without_the_claims_of_a_hidden_shard() {
    let cipher = &cipher();
    let sharded = |segment: &Segment| ShardedIndex::new("users.index", "email", segment.clone());
    let values: Vec<String> = (0..12).map(|n| format!("v{n:02}")).collect();
    for (shard, above) in [("0", Above::Marker), ("1", Above::Marker), ("0", Above::Object)] {
        let case = format!("{shard} {above:?}");
        let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
        let s3 = s3.as_ref();
        let old = Segment::Hashed(IndexHasher::get_or_create(s3, cipher).await.unwrap());
        for value in &values {
            assert!(sharded(&old).claim_once(s3, cipher, value, &1u32).await.unwrap());
        }
        sharded(&old).begin_rebalance(s3, cipher).await.unwrap();
        sharded(&old).complete_rebalance(s3, cipher).await.unwrap();
        let next = Segment::Hashed(IndexHasher::begin_rehash(s3, cipher).await.unwrap());
        let hidden = format!("{}/{shard}", hashed_directory(&old));
        above.put(&fake, s3, &hidden).await;
        assert_refused(sharded(&next).rehash(s3, cipher).await, &case);
        delete(s3, &hidden).await;
        let report = sharded(&next).rehash(s3, cipher).await.unwrap();
        assert!(report.is_complete() && report.checked == 12, "{case}: {report:?}");
        for value in &values {
            let found = sharded(&next).resolve::<u32>(s3, cipher, value).await.unwrap().0;
            assert_eq!(found, Some(1), "{case} {value}");
        }
        assert_no_witness(&fake);
    }
}

/// It looks the same as a hidden one until it is asked about.
#[tokio::test]
async fn an_index_with_no_entries_is_rehashed() {
    let cipher = &cipher();
    for endpoint in [Endpoint::HidesNested, Endpoint::Aws] {
        let (fake, s3) = Fake::start(endpoint).await;
        let s3 = s3.as_ref();
        IndexHasher::get_or_create(s3, cipher).await.unwrap();
        let next = Segment::Hashed(IndexHasher::begin_rehash(s3, cipher).await.unwrap());
        for kind in Kind::ALL {
            let report = kind.rehash(s3, cipher, &next).await.unwrap();
            assert!(report.is_complete() && report.checked == 0, "{report:?}");
        }
        let sharded = ShardedIndex::new("users.index", "nick", next);
        assert!(sharded.rehash(s3, cipher).await.unwrap().is_complete());
        assert_no_witness(&fake);
    }
}

/// What a check that died left is nobody's entry. A value called as one is somebody's.
#[tokio::test]
async fn an_object_left_by_a_check_is_not_an_entry_and_a_value_named_as_one_is() {
    const LEFT: &str = "\u{10fffd}s3db-listing-witness-00000000000000000000000000000000";
    let cipher = &cipher();
    for kind in Kind::ALL {
        let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
        let s3 = s3.as_ref();
        let old = Segment::Hashed(IndexHasher::get_or_create(s3, cipher).await.unwrap());
        let named = "\u{10fffd}s3db-listing-witness-ana";
        for value in [VALUES[0], named] {
            kind.claim(s3, cipher, &Segment::Raw, value).await;
        }
        fake.store(&format!("{INDEX}/{LEFT}"), b"s3db listing witness");
        let report = kind.copy(s3, cipher, &old, &Segment::Raw).await.unwrap();
        assert!(report.is_complete() && report.copied == 2, "{kind:?}: {report:?}");
        assert!(s3.get(&kind.key(&old, named)).await.unwrap().1.is_some());

        fake.store(&format!("{}/{LEFT}", hashed_directory(&old)), b"s3db listing witness");
        let next = Segment::Hashed(IndexHasher::begin_rehash(s3, cipher).await.unwrap());
        let report = kind.rehash(s3, cipher, &next).await.unwrap();
        assert!(report.is_complete() && report.copied == 2, "{kind:?}: {report:?}");
    }
}

/// How a sharded index gets its hashed names, and any other that has to be made again.
#[tokio::test]
async fn an_index_is_not_made_again_from_a_hidden_collection() {
    let cipher = &cipher();
    let users = Collection::new("users");
    for above in Above::ALL {
        let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
        let s3 = s3.as_ref();
        for value in VALUES {
            let stored = users.put(s3, cipher, value, &value.to_string(), None).await;
            assert_eq!(stored.unwrap(), Cas::Ok);
        }
        let segment = Segment::Hashed(IndexHasher::get_or_create_unchecked(s3, cipher).await.unwrap());
        let unique = Kind::unique(&segment);
        let members = MultiIndex::new("users.index", "team", segment.clone());
        let sharded = ShardedIndex::new("users.index", "nick", segment.clone());
        let reindex = async || {
            let pointer = |name: &str, value: &String| [(value.clone(), name.to_string())];
            let member = |name: &str, value: &String| [(value.clone(), name.to_string(), 1u32)];
            [
                unique.reindex(s3, cipher, &users, pointer).await,
                members.reindex(s3, cipher, &users, member).await,
                sharded.reindex(s3, cipher, &users, pointer).await,
            ]
        };
        above.put(&fake, s3, "users").await;
        for made in reindex().await {
            assert_refused(made, &format!("{above:?}"));
        }
        delete(s3, "users").await;
        for made in reindex().await {
            let report = made.unwrap();
            assert!(report.is_complete() && report.indexed == 5, "{above:?}: {report:?}");
        }
        assert_no_witness(&fake);
    }
}
