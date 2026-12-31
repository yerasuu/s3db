//! A store that leaves an object below another one's key out of its listings. An entry
//! nothing lists is one that no backup has and whose key `forget_key` would let go of.

use super::*;
use s3db::backup::{
    BackupOptions, BlobSource, Destination, RestoreOptions, Source, backup_blobs, backup_collection, restore_blobs,
    restore_collection,
};
use s3db::compat::{ApplyOptions, Issue, Step, StepOutcome, apply};
use s3db::index_hash::IndexHasher;
use s3db::lsm::{Acknowledge, Table, TableConfig, WriterAccess, WriterLease};
use s3db::{DeleteOutcome, LocalBackend, MultiIndex, SecondaryIndex, Update};

const NOTES: Collection = Collection::new("notes");
/// `a` and `a.json/b` have separate directories here, but not the records about them.
const REPOS: Collection = Collection::new_with_suffix("repos", "/.conf/config.json");
const PLAIN: Collection = Collection::new_with_suffix("plain", ".cfg");
const BARE: Collection = Collection::new_with_suffix("some/bare", "");
const FILES: Blob = Blob::new("files");
const BY_FILE: MultiIndex = MultiIndex::new("idx", "file", Segment::Raw);

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

fn add_one(value: &mut u32) -> anyhow::Result<Update> {
    *value += 1;
    Ok(Update::Write)
}

/// Without those of the check for conditional writes.
fn probes(fake: &Fake) -> usize {
    fake.count("PUT .conf/s3-delete-probe/") - fake.count(&format!("PUT {PUT_PROBE}"))
}

/// Refused because the store can't list it, and not for anything else.
#[track_caller]
fn assert_refused<T: std::fmt::Debug>(result: anyhow::Result<T>) {
    let error = result.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(format!("{error:#}").contains("out of its listings"), "{error:#}");
}

/// The fake against what MinIO `RELEASE.2025-09-07T16-13-09Z` answered.
#[tokio::test]
async fn the_fake_hides_what_minio_does() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    for key in ["r/a", "r/a/b", "r/a/x/y", "r/a/x/y/z", "s/a/b"] {
        fake.store(key, b"v");
    }
    for (prefix, listed) in [
        ("r/", vec!["r/a"]),
        ("r/a", vec!["r/a"]),
        ("r/a/", vec![]),
        ("r/a/b", vec![]),
        ("r/a/x", vec![]),
        ("r/a/x/", vec!["r/a/x/y"]),
        ("r/a/x/y/", vec![]),
        ("s/", vec!["s/a/b"]),
    ] {
        let keys: Vec<String> = s3.list_prefix(prefix).await.unwrap().into_iter().map(|e| e.0).collect();
        assert_eq!(keys, listed, "{prefix}");
    }
}

#[tokio::test]
async fn an_entry_that_would_not_be_listed_is_not_created() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let (s3, cipher) = (s3.as_ref(), &cipher());
    assert_eq!(NOTES.put(s3, cipher, "par", &1u32, None).await.unwrap(), Cas::Ok);
    assert_eq!(probes(&fake), 0, "no name asked for it");
    let before = fake.keys();

    // Whether the other entry exists or not: it may be created at the same time.
    for name in ["par.json/kid", "none.json/kid", "a/none.json/b/c"] {
        assert_refused(NOTES.put(s3, cipher, name, &1u32, None).await);
        assert_refused(NOTES.update(s3, cipher, name, add_one).await);
        assert_refused(FILES.put(s3, cipher, name, b"body", None).await);
        assert_refused(BY_FILE.add_member(s3, cipher, "v", name).await);
        assert_refused(REPOS.put(s3, cipher, name, &1u32, None).await);
    }
    assert_refused(PLAIN.put(s3, cipher, "par.cfg/kid", &1u32, None).await);
    // Without a suffix, any entry can be above another.
    assert_refused(BARE.put(s3, cipher, "a/b", &1u32, None).await);
    let below = Collection::new_owned("notes/par.json".to_string());
    assert_refused(below.put(s3, cipher, "kid", &1u32, None).await);

    assert_eq!(fake.keys(), before);
    assert_eq!(probes(&fake), 2, "one probe, of two objects, for all of them");
}

#[tokio::test]
async fn a_transaction_that_would_create_one_writes_nothing() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let (s3, cipher) = (s3.as_ref(), &cipher());
    let accounts = Collection::new(".conf/accounts");
    let entries = [
        NOTES.key("par.json/kid").unwrap(),
        accounts.key("par.json/kid").unwrap(),
    ];
    for key in entries {
        let ops = vec![
            TxnOp::create("notes/a.json".to_string(), &1u32).unwrap(),
            TxnOp::create(key.clone(), &1u32).unwrap(),
        ];
        assert_refused(txn::run(s3, cipher, ops).await);
        assert_refused(run_update(s3, cipher, vec![UpdateOp::create(key, &1u32).unwrap()]).await);
    }
    let member = BY_FILE.add_op("v", "par.json/kid", &()).unwrap();
    assert_refused(txn::run(s3, cipher, vec![member]).await);
    let member = BY_FILE.put_op("v", "par.json/kid", &(), None).unwrap();
    assert_refused(run_update(s3, cipher, vec![member]).await);
    assert!(fake.keys().is_empty(), "{:?}", fake.keys());
}

/// All that is known of the collection is what its key ends in.
#[tokio::test]
async fn a_raw_key_of_a_collection_with_another_suffix_is_refused_as_its_put_is() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let (s3, cipher) = (s3.as_ref(), &cipher());
    let long = Collection::new_with_suffix("long", ".cfg.bin");
    let conf = Collection::new_with_suffix(".conf/plain", ".cfg");
    let below = Collection::new_with_suffix("plain/par.cfg", ".cfg");
    for (collection, name) in [
        (&PLAIN, "par.cfg/kid"),
        (&PLAIN, "a/par.cfg/b/kid"),
        (&long, "par.cfg.bin/kid"),
        (&conf, "par.cfg/kid"),
        (&below, "kid"),
    ] {
        assert_refused(collection.put(s3, cipher, name, &1u32, None).await);
        let key = collection.key(name).unwrap();
        assert_refused(txn::run(s3, cipher, vec![TxnOp::create(key.clone(), &1u32).unwrap()]).await);
        assert_refused(run_update(s3, cipher, vec![UpdateOp::create(key, &1u32).unwrap()]).await);
    }
    assert!(fake.keys().is_empty(), "{:?}", fake.keys());
    assert_eq!(probes(&fake), 2);

    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    let nested = Collection::new_with_suffix("nested", "/.conf/config.toml");
    let first = Collection::new_with_suffix("first.cfg", ".cfg");
    for key in [
        PLAIN.key("par.cfg").unwrap(),
        PLAIN.key("a.txt/b").unwrap(),
        nested.key("par.toml/kid").unwrap(),
        first.key("a").unwrap(),
        // Versions, not suffixes.
        "releases/v1.0/v2.0".to_string(),
    ] {
        let ops = vec![TxnOp::create(key, &1u32).unwrap()];
        assert_eq!(txn::run(s3, cipher, ops).await.unwrap(), Cas::Ok);
    }
    assert_eq!(probes(&fake), 0);
}

/// None of these can be below an entry, though parts of their keys end in `.json`.
#[tokio::test]
async fn other_names_with_json_in_them_are_as_good_as_ever() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let (s3, cipher) = (s3.as_ref(), &cipher());
    for collection in [NOTES, REPOS, Collection::new("data.json")] {
        for name in ["a.json", "b/a.json", "a.jsonl/b"] {
            assert_eq!(collection.put(s3, cipher, name, &1u32, None).await.unwrap(), Cas::Ok);
            let (_, etag) = collection.get::<u32>(s3, cipher, name).await.unwrap();
            let put = collection.put(s3, cipher, name, &2u32, etag.as_deref()).await;
            assert_eq!(put.unwrap(), Cas::Ok);
        }
        assert_eq!(collection.list_names(s3).await.unwrap().len(), 3);
    }
    assert_eq!(BARE.put(s3, cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
    BY_FILE.add_member(s3, cipher, "a.json", "ana").await.unwrap();
    let ops = vec![
        BY_FILE.add_op("a.json", "bo", &()).unwrap(),
        TxnOp::create(REPOS.key("c.json").unwrap(), &1u32).unwrap(),
    ];
    assert_eq!(txn::run(s3, cipher, ops).await.unwrap(), Cas::Ok);
    assert_eq!(BY_FILE.members(s3, cipher, "a.json").await.unwrap(), ["ana", "bo"]);
    assert_eq!(probes(&fake), 0);
}

/// The same as a collection with such a prefix: `notes/par.json` is the key of an entry.
#[tokio::test]
async fn an_index_whose_entries_would_not_be_listed_takes_no_new_ones() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let (s3, cipher) = (s3.as_ref(), &cipher());
    let hasher = IndexHasher::get_or_create(s3, cipher).await.unwrap();
    let before = fake.keys();
    let value = &"ana".to_string();
    for (root, kind) in [("notes/par.json", "mail"), ("idx", "mail.json")] {
        for segment in [Segment::Raw, Segment::Base64, Segment::Hashed(hasher.clone())] {
            let unique = SecondaryIndex::new(root, kind, segment.clone());
            assert_refused(unique.claim_once(s3, cipher, "a", value).await);
            assert_refused(unique.claim_once_typed(s3, cipher, &7u64, value).await);
            assert_refused(unique.confirm_claim(s3, cipher, "a", value).await);
            assert_refused(txn::run(s3, cipher, vec![unique.claim_op("a", value).unwrap()]).await);
            let put = unique.put_op("a", value, None).unwrap();
            assert_refused(run_update(s3, cipher, vec![put]).await);

            let multi = MultiIndex::new(root, kind, segment.clone());
            assert_refused(multi.add_member(s3, cipher, "a", "ana").await);
            let add = multi.add_op("a", "ana", &()).unwrap();
            assert_refused(txn::run(s3, cipher, vec![add]).await);
            let put = multi.put_op("a", "ana", &(), None).unwrap();
            assert_refused(run_update(s3, cipher, vec![put]).await);

            let sharded = ShardedIndex::new(root, kind, segment);
            assert_refused(sharded.claim_once(s3, cipher, "a", value).await);
            assert_refused(sharded.begin_rebalance(s3, cipher).await);
        }
    }
    assert_eq!(fake.keys(), before);
    assert_eq!(probes(&fake), 2, "one probe, of two objects, for all of them");
}

#[tokio::test]
async fn index_roots_that_hide_nothing_are_as_good_as_ever() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let (s3, cipher) = (s3.as_ref(), &cipher());
    let hasher = IndexHasher::get_or_create(s3, cipher).await.unwrap();
    // Nobody's entries are at the root of the bucket.
    for (root, kind) in [("users.json", "mail"), ("users.index", "mail")] {
        for segment in [Segment::Raw, Segment::Hashed(hasher.clone())] {
            let index = SecondaryIndex::new(root, kind, segment);
            assert!(index.claim_once(s3, cipher, "a.json", &1u32).await.unwrap());
            let op = index.claim_op("b.json", &1u32).unwrap();
            assert_eq!(txn::run(s3, cipher, vec![op]).await.unwrap(), Cas::Ok);
        }
    }
    assert_eq!(probes(&fake), 0);

    let (_fake, s3) = Fake::start(Endpoint::Aws).await;
    let index = SecondaryIndex::new("notes/par.json", "mail", Segment::Raw);
    assert!(index.claim_once(s3.as_ref(), cipher, "a", &1u32).await.unwrap());
}

#[tokio::test]
async fn a_claim_already_stored_can_still_be_replaced_and_released() {
    let (_fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let (s3, cipher) = (s3.as_ref(), &cipher());
    let index = SecondaryIndex::new("notes/par.json", "mail", Segment::Raw);
    let stored = put_json(s3, &index.key("a").unwrap(), &1u32, None, cipher).await;
    assert_eq!(stored.unwrap(), Cas::Ok);

    assert!(!index.claim_once(s3, cipher, "a", &2u32).await.unwrap());
    assert!(index.confirm_claim(s3, cipher, "a", &1u32).await.unwrap());
    let (_, etag) = index.resolve::<u32>(s3, cipher, "a").await.unwrap();
    let put = index.put_raw(s3, cipher, "a", &2u32, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    index.release(s3, "a").await.unwrap();
    assert_refused(index.claim_once(s3, cipher, "a", &1u32).await);

    let sharded = ShardedIndex::new("notes/par.json", "nick", Segment::Raw);
    let stored = put_json(s3, "notes/par.json/nick/0/a.json", &1u32, None, cipher).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    assert!(!sharded.claim_once(s3, cipher, "a", &2u32).await.unwrap());
    assert_eq!(sharded.resolve::<u32>(s3, cipher, "a").await.unwrap().0, Some(1));
}

/// These go by listings: an entry the store leaves out would be lost with the old layout.
#[tokio::test]
async fn an_index_is_not_moved_where_its_entries_may_be_hidden() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let (s3, cipher) = (s3.as_ref(), &cipher());
    let hasher = IndexHasher::get_or_create(s3, cipher).await.unwrap();
    let plain = SecondaryIndex::new("notes/par.json", "mail", Segment::Raw);
    let stored = put_json(s3, &plain.key("so.me").unwrap(), &1u32, None, cipher).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    let hashed = SecondaryIndex::new("notes/par.json", "mail", Segment::Hashed(hasher.clone()));
    let before = fake.keys();
    assert_refused(hashed.copy_to_hashed(s3, cipher, Segment::Raw, "so.me").await);
    assert_eq!(fake.keys(), before);

    // A rebalance that an earlier version began.
    let sharded = ShardedIndex::new("notes/par.json", "nick", Segment::Raw);
    let epoch = serde_json::json!({ "epoch": 1, "prefix_bits": 1, "prev_prefix_bits": 0 });
    for (key, value) in [("0/a.json", serde_json::json!(1)), (".shard-epoch.json", epoch)] {
        let stored = put_json(s3, &format!("notes/par.json/nick/{key}"), &value, None, cipher).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
    }
    assert_refused(sharded.complete_rebalance(s3, cipher).await);
    assert_eq!(sharded.resolve::<u32>(s3, cipher, "a").await.unwrap().0, Some(1));

    let next = IndexHasher::begin_rehash(s3, cipher).await.unwrap();
    let rehashed = SecondaryIndex::new("notes/par.json", "mail", Segment::Hashed(next));
    assert_refused(rehashed.rehash(s3, cipher).await);
}

/// An index of twelve claims, `v00` to `v11`, in the shards `0` and `1`, or on its way there from
/// `0` alone if `in_flight`. Made where nothing is hidden, and copied to where it is.
async fn two_shards(
    index: (&str, &str),
    in_flight: bool,
    cipher: &Cipher,
) -> (Arc<Fake>, Arc<dyn Backend>, Vec<String>) {
    two_shards_on(Endpoint::HidesNested, index, in_flight, cipher).await
}

async fn two_shards_on(
    endpoint: Endpoint,
    (root, kind): (&str, &str),
    in_flight: bool,
    cipher: &Cipher,
) -> (Arc<Fake>, Arc<dyn Backend>, Vec<String>) {
    let (made, aws) = Fake::start(Endpoint::Aws).await;
    let aws = aws.as_ref();
    let index = ShardedIndex::new(root, kind, Segment::Raw);
    let values: Vec<String> = (0..12).map(|n| format!("v{n:02}")).collect();
    for value in &values {
        assert!(index.claim_once(aws, cipher, value, &1u32).await.unwrap());
    }
    index.begin_rebalance(aws, cipher).await.unwrap();
    if !in_flight {
        index.complete_rebalance(aws, cipher).await.unwrap();
    }
    let (fake, s3) = Fake::start(endpoint).await;
    for (key, (body, _)) in made.objects.lock().unwrap().iter() {
        fake.store(key, body);
    }
    (fake, s3, values)
}

/// What is hidden isn't moved, and once the old layout is over nothing looks for it there.
#[tokio::test]
async fn a_rebalance_is_not_over_while_an_old_shard_is_hidden() {
    let cipher = &cipher();
    let above = "users.index/email/0";
    for how in ["object", "marker", "passing by"] {
        let (fake, s3, values) = two_shards(("users.index", "email"), true, cipher).await;
        let s3 = s3.as_ref();
        let index = ShardedIndex::new("users.index", "email", Segment::Raw);
        match how {
            "object" => drop(fake.store(above, b"mine")),
            "marker" => {
                let etag = fake.store(above, b"mine");
                let deleted = s3db::delete_object_cas(s3, above, &etag).await.unwrap();
                assert_eq!(deleted, Cas::Ok);
                assert_eq!(s3.get(above).await.unwrap().1, None);
            }
            // Only for the listing of the pass, the first after the check of the epoch record.
            _ => {
                fake.next("GET ", Mishap::WriteAt(above.to_string()));
                fake.next("GET ", Mishap::VanishAt(above.to_string()));
            }
        }
        let completed = index.complete_rebalance(s3, cipher).await;
        let reader = ShardedIndex::new("users.index", "email", Segment::Raw);
        for value in &values {
            let found = reader.resolve::<u32>(s3, cipher, value).await.unwrap().0;
            assert_eq!(found, Some(1), "{how}: {value}");
        }
        match how {
            // Seen in time, so it is left for the next call.
            "passing by" => completed.unwrap(),
            _ => {
                assert_refused(completed);
                s3.delete(above).await.unwrap().ensure_complete().unwrap();
            }
        }
        assert!(
            !fake.keys().iter().any(|key| key.contains("witness")),
            "{:?}",
            fake.keys()
        );

        index.complete_rebalance(s3, cipher).await.unwrap();
        for value in &values {
            let found = reader.resolve::<u32>(s3, cipher, value).await.unwrap().0;
            assert_eq!(found, Some(1), "{how}: {value}");
        }
        // Over at last: another one can begin.
        index.begin_rebalance(s3, cipher).await.unwrap();
    }
}

/// Earlier versions left good claims in an old layout there. One whose value nobody has may be all that tells of it.
#[tokio::test]
async fn a_claim_left_behind_goes_only_if_its_value_is_claimed_where_a_store_hides_some() {
    let cipher = &cipher();
    for endpoint in [Endpoint::HidesNested, Endpoint::Aws] {
        let (fake, s3, values) = two_shards_on(endpoint, ("users.index", "email"), false, cipher).await;
        let s3 = s3.as_ref();
        let index = ShardedIndex::new("users.index", "email", Segment::Raw);
        let is_moved = |value: &&String| fake.keys().contains(&format!("users.index/email/1/{value}.json"));
        let moved: Vec<&String> = values.iter().filter(is_moved).take(2).collect();
        index.release(s3, cipher, moved[1]).await.unwrap();
        for value in &moved {
            let key = format!("users.index/email/0/{value}.json");
            assert_eq!(put_json(s3, &key, &2u32, None, cipher).await.unwrap(), Cas::Ok);
        }
        assert!(!index.maybe_rebalance(s3, cipher, &NoopMetrics, 1000).await.unwrap());
        let left = async |value: &str| {
            let key = format!("users.index/email/0/{value}.json");
            s3.get(&key).await.unwrap().1.is_some()
        };
        assert!(!left(moved[0]).await);
        assert_eq!(left(moved[1]).await, endpoint == Endpoint::HidesNested);
        assert_eq!(index.resolve::<u32>(s3, cipher, moved[0]).await.unwrap().0, Some(1));
    }
}

/// A process that died left it, and it is nobody's claim.
#[tokio::test]
async fn an_object_left_by_a_check_of_a_shard_does_not_stop_a_rebalance() {
    let cipher = &cipher();
    let (fake, s3, values) = two_shards(("users.index", "email"), true, cipher).await;
    fake.next("PUT users.index/email/0/\u{10fffd}*", Mishap::LoseReply);
    fake.next(
        "DELETE users.index/email/0/\u{10fffd}*",
        Mishap::Answer(403, "AccessDenied"),
    );
    let index = ShardedIndex::new("users.index", "email", Segment::Raw);
    index.complete_rebalance(s3.as_ref(), cipher).await.unwrap_err();
    assert!(fake.keys().iter().any(|key| key.contains("witness")));
    index.complete_rebalance(s3.as_ref(), cipher).await.unwrap();
    index.begin_rebalance(s3.as_ref(), cipher).await.unwrap();
    index.complete_rebalance(s3.as_ref(), cipher).await.unwrap();
    for value in &values {
        let found = index.resolve::<u32>(s3.as_ref(), cipher, value).await.unwrap().0;
        assert_eq!(found, Some(1), "{value}");
    }
}

/// Whether the write of the object landed can't be told from its error.
#[tokio::test]
async fn a_check_of_a_shard_whose_write_got_no_answer_leaves_no_object() {
    let cipher = &cipher();
    for (mishap, is_cleared) in [
        (Mishap::LoseReply, true),
        (Mishap::LoseReply, false),
        (Mishap::Fail, true),
    ] {
        let (fake, s3, _) = two_shards(("users.index", "email"), true, cipher).await;
        fake.next("PUT users.index/email/0/\u{10fffd}*", mishap);
        if !is_cleared {
            fake.next(
                "DELETE users.index/email/0/\u{10fffd}*",
                Mishap::Answer(403, "AccessDenied"),
            );
        }
        let index = ShardedIndex::new("users.index", "email", Segment::Raw);
        let error = index.complete_rebalance(s3.as_ref(), cipher).await.unwrap_err();
        let error = format!("{error:#}");
        assert!(
            error.contains("couldn't write an object to check the listing"),
            "{error}"
        );
        assert!(fake.mishaps.lock().unwrap().is_empty());
        let is_left = fake.keys().iter().any(|key| key.contains("witness"));
        assert_eq!(is_left, !is_cleared, "{:?}", fake.keys());
    }
}

/// Without its epoch record, the claims that the store stopped listing can't be found.
#[tokio::test]
async fn an_epoch_record_stays_when_claims_are_hidden_while_an_index_is_cleared() {
    const DIRECTORY: &str = "notes/par.json";
    let cipher = &cipher();
    // Above the whole index, as the entry `par` of `notes` is, and above one shard.
    for above in [DIRECTORY.to_string(), format!("{DIRECTORY}/0")] {
        // Made where nothing is hidden, since claims there are refused by now.
        let (made, aws) = Fake::start(Endpoint::Aws).await;
        let aws = aws.as_ref();
        let old = ShardedIndex::new("notes", "par.json", Segment::Raw);
        let values: Vec<String> = (0..12).map(|n| format!("v{n:02}")).collect();
        for value in &values {
            assert!(old.claim_once(aws, cipher, value, &1u32).await.unwrap());
        }
        old.begin_rebalance(aws, cipher).await.unwrap();
        old.complete_rebalance(aws, cipher).await.unwrap();
        let shard = format!("{DIRECTORY}/0/");
        let in_shard: Vec<String> = made.keys().into_iter().filter(|key| key.starts_with(&shard)).collect();
        assert!(
            in_shard.len() > PAGE,
            "the last one has to be on a later page: {in_shard:?}"
        );
        let hidden = in_shard.last().unwrap()[shard.len()..].trim_end_matches(".json");
        let hasher = IndexHasher::get_or_create(aws, cipher).await.unwrap();
        let new = ShardedIndex::new("notes", "par.json", Segment::Hashed(hasher));
        for value in values.iter().filter(|value| *value != hidden) {
            assert!(new.claim_once(aws, cipher, value, &1u32).await.unwrap());
        }
        let known = values.iter().find(|value| *value != hidden).unwrap();

        let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
        let s3 = s3.as_ref();
        for (key, (body, _)) in made.objects.lock().unwrap().iter() {
            fake.store(key, body);
        }
        // Deleting the first claim, with the rest of the shard still to be listed.
        fake.next(&format!("PUT {}", in_shard[0]), Mishap::WriteAt(above.clone()));
        let report = new.clear_unhashed(s3, cipher, Segment::Raw, known).await.unwrap();
        assert!(fake.keys().contains(&above), "it never got to hide anything");
        assert_eq!(
            report.skipped,
            [format!("{DIRECTORY}/.shard-epoch.json")],
            "{above}: {report:?}"
        );
        assert!(!report.is_complete());

        let reader = ShardedIndex::new("notes", "par.json", Segment::Raw);
        let found = reader.resolve::<u32>(s3, cipher, hidden).await.unwrap().0;
        assert_eq!(found, Some(1), "{above}");

        // Once nothing hides them, the next run sees what this one didn't.
        s3.delete(&above).await.unwrap().ensure_complete().unwrap();
        let report = new.clear_unhashed(s3, cipher, Segment::Raw, known).await.unwrap();
        assert_eq!(
            report.missing,
            [in_shard.last().unwrap().clone()],
            "{above}: {report:?}"
        );
    }
}

#[track_caller]
fn assert_corrupt<T: std::fmt::Debug>(result: anyhow::Result<T>) {
    let error = result.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
}

/// Taken for one that was never rebalanced, all its values would be free.
#[tokio::test]
async fn an_index_that_lost_its_epoch_record_is_told_when_its_claims_are_hidden() {
    let cipher = &cipher();
    for (above, how) in [
        ("users.index/email", "object"),
        ("users.index/email/1", "object"),
        ("users.index/email", "marker"),
    ] {
        let (fake, s3, _) = two_shards(("users.index", "email"), false, cipher).await;
        let s3 = s3.as_ref();
        let epoch = "users.index/email/.shard-epoch.json";
        let record = s3.get(epoch).await.unwrap().0;
        s3.delete(epoch).await.unwrap().ensure_complete().unwrap();
        let in_shard_1 = fake.keys().into_iter().find(|key| key.contains("/email/1/")).unwrap();
        let value = in_shard_1.rsplit_once('/').unwrap().1.trim_end_matches(".json");
        let etag = fake.store(above, b"mine");
        if how == "marker" {
            assert_eq!(s3db::delete_object_cas(s3, above, &etag).await.unwrap(), Cas::Ok);
        }
        let before = fake.keys();

        // Each on its own: what one of them learns isn't what makes the next one fail.
        let index = || ShardedIndex::new("users.index", "email", Segment::Raw);
        assert_corrupt(index().claim_once(s3, cipher, value, &2u32).await);
        assert_corrupt(index().release(s3, cipher, value).await);
        assert_refused(index().claim_once(s3, cipher, "new", &2u32).await);
        assert_refused(index().begin_rebalance(s3, cipher).await);
        if how == "object" {
            // Not on a marker, which only shows to who may write.
            assert_corrupt(index().resolve::<u32>(s3, cipher, value).await);
            let shared = index();
            assert_eq!(shared.resolve::<u32>(s3, cipher, "new").await.unwrap().0, None);
            assert_corrupt(shared.claim_once(s3, cipher, value, &2u32).await);
        }
        assert_eq!(fake.keys(), before, "{above}");

        fake.store(epoch, &record);
        assert!(!index().claim_once(s3, cipher, value, &2u32).await.unwrap());
        assert_eq!(index().resolve::<u32>(s3, cipher, value).await.unwrap().0, Some(1));
    }
}

/// It can't be told from one that was, but each of its claims can.
#[tokio::test]
async fn a_hidden_index_that_was_never_rebalanced_still_answers() {
    let cipher = &cipher();
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    let index = ShardedIndex::new("users.index", "email", Segment::Raw);
    assert!(index.claim_once(s3, cipher, "ana", &1u32).await.unwrap());
    assert!(index.claim_once(s3, cipher, "bo", &1u32).await.unwrap());
    fake.store("users.index/email", b"mine");
    let index = ShardedIndex::new("users.index", "email", Segment::Raw);
    assert_eq!(index.resolve::<u32>(s3, cipher, "ana").await.unwrap().0, Some(1));
    assert_eq!(index.resolve::<u32>(s3, cipher, "eva").await.unwrap().0, None);
    assert!(!index.claim_once(s3, cipher, "ana", &2u32).await.unwrap());
    index.release(s3, cipher, "ana").await.unwrap();
    assert_eq!(index.resolve::<u32>(s3, cipher, "ana").await.unwrap().0, None);
    assert_refused(index.claim_once(s3, cipher, "ana", &2u32).await);
    s3.delete("users.index/email").await.unwrap().ensure_complete().unwrap();
    assert!(index.claim_once(s3, cipher, "ana", &2u32).await.unwrap());
}

#[tokio::test]
async fn an_index_with_no_claims_yet_is_not_taken_for_a_hidden_one() {
    let cipher = &cipher();
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    let index = ShardedIndex::new("users.index", "email", Segment::Raw);
    assert_eq!(index.resolve::<u32>(s3, cipher, "ana").await.unwrap().0, None);
    assert_eq!(fake.count("PUT "), 0, "reading writes nothing");
    index.release(s3, cipher, "ana").await.unwrap();
    index.begin_rebalance(s3, cipher).await.unwrap();
    index.complete_rebalance(s3, cipher).await.unwrap();
    let index = ShardedIndex::new("users.index", "nick", Segment::Raw);
    assert!(index.claim_once(s3, cipher, "ana", &1u32).await.unwrap());
    assert!(
        !fake.keys().iter().any(|key| key.contains("witness")),
        "{:?}",
        fake.keys()
    );
}

/// What hides the claims is there only while they are looked for.
#[tokio::test]
async fn an_epoch_record_stays_when_a_claim_was_hidden_for_a_moment() {
    let cipher = &cipher();
    let (root, kind) = ("users.index", "email");
    // Above the whole index: one above a shard is listed itself.
    let above = "users.index/email";
    let (fake, s3, values) = two_shards((root, kind), false, cipher).await;
    let s3 = s3.as_ref();
    let old = ShardedIndex::new(root, kind, Segment::Raw);
    // One that a writer of the old layout makes again as soon as it was cleared.
    let last = fake.keys().into_iter().rfind(|key| key.ends_with(".json")).unwrap();
    let late = fake.keys().into_iter().find(|key| key.contains("/0/")).unwrap();
    let value = late.rsplit_once('/').unwrap().1.trim_end_matches(".json");
    let claim = s3.get(&late).await.unwrap().0;
    let hasher = IndexHasher::get_or_create_unchecked(s3, cipher).await.unwrap();
    let new = ShardedIndex::new(root, kind, Segment::Hashed(hasher));
    for value in &values {
        assert!(new.claim_once(s3, cipher, value, &1u32).await.unwrap());
    }
    let epoch = "users.index/email/.shard-epoch.json";
    let hidden = vec![
        ("GET ".to_string(), Mishap::WriteAt(above.to_string())),
        ("GET ".to_string(), Mishap::VanishAt(above.to_string())),
    ];
    fake.next(&format!("PUT {last}"), Mishap::StoreAt(late.clone(), claim));
    fake.next(&format!("GET {epoch}"), Mishap::Then(hidden));
    let report = new.clear_unhashed(s3, cipher, Segment::Raw, &values[0]).await.unwrap();
    assert!(fake.mishaps.lock().unwrap().is_empty());
    assert_eq!(report.skipped, [epoch], "{report:?}");
    assert_eq!(old.resolve::<u32>(s3, cipher, value).await.unwrap().0, Some(1));

    let report = new.clear_unhashed(s3, cipher, Segment::Raw, &values[0]).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(s3.get(epoch).await.unwrap().1, None);
    assert!(!fake.keys().iter().any(|key| key.contains("witness")));
}

/// The marker reads as absent and hides as much as the object it was.
#[tokio::test]
async fn an_epoch_record_stays_when_a_deleted_object_hides_a_shard() {
    let cipher = &cipher();
    let (root, kind, above) = ("users.index", "email", "users.index/email/0");
    let (fake, s3, values) = two_shards((root, kind), false, cipher).await;
    let s3 = s3.as_ref();
    let hasher = IndexHasher::get_or_create_unchecked(s3, cipher).await.unwrap();
    let new = ShardedIndex::new(root, kind, Segment::Hashed(hasher));
    assert!(new.claim_once(s3, cipher, &values[0], &1u32).await.unwrap());
    for key in fake.keys().iter().filter(|key| key.contains("/email/1/")) {
        s3.delete(key).await.unwrap().ensure_complete().unwrap();
    }
    let etag = fake.store(above, b"mine");
    assert_eq!(s3db::delete_object_cas(s3, above, &etag).await.unwrap(), Cas::Ok);
    let report = new.clear_unhashed(s3, cipher, Segment::Raw, &values[0]).await.unwrap();
    assert_eq!(report.skipped, ["users.index/email/.shard-epoch.json"], "{report:?}");
}

/// With another secret, every value could be claimed again.
#[tokio::test]
async fn a_lost_index_secret_is_not_replaced_where_its_entries_may_be_hidden() {
    let cipher = &cipher();
    let above = "users.index/email";
    for endpoint in [Endpoint::HidesNested, Endpoint::Aws] {
        let hides = endpoint == Endpoint::HidesNested;
        let (fake, s3) = Fake::start(endpoint).await;
        let s3 = s3.as_ref();
        let hasher = IndexHasher::get_or_create(s3, cipher).await.unwrap();
        let index = SecondaryIndex::new("users.index", "email", Segment::Hashed(hasher));
        assert!(index.claim_once(s3, cipher, "ana", &1u32).await.unwrap());
        fake.store(above, b"mine");
        let secret = s3.get(".conf/index-hash.json").await.unwrap().0;
        s3.delete(".conf/index-hash.json")
            .await
            .unwrap()
            .ensure_complete()
            .unwrap();

        let error = IndexHasher::get_or_create(s3, cipher).await.unwrap_err();
        let kind = if hides { ErrorKind::Refused } else { ErrorKind::NotFound };
        assert_eq!(ErrorKind::of(&error), kind, "{error:#}");
        assert_eq!(
            format!("{error:#}").contains("get_or_create_unchecked"),
            hides,
            "{error:#}"
        );
        assert!(!fake.keys().contains(&".conf/index-hash.json".to_string()));

        // What it takes to go on: the secret back, or the word of the caller, which doesn't
        // count against what is listed.
        fake.store(".conf/index-hash.json", &secret);
        assert_eq!(IndexHasher::get_or_create(s3, cipher).await.unwrap().generation(), 1);
        s3.delete(".conf/index-hash.json")
            .await
            .unwrap()
            .ensure_complete()
            .unwrap();
        s3.delete(above).await.unwrap().ensure_complete().unwrap();
        let error = IndexHasher::get_or_create_unchecked(s3, cipher).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::NotFound, "{error:#}");
        assert!(s3db::delete_prefix(s3, "users.index/").await.unwrap().is_complete());
        fake.store("users/ana.json", b"entry");
        assert_eq!(
            IndexHasher::get_or_create_unchecked(s3, cipher)
                .await
                .unwrap()
                .generation(),
            1
        );
    }
}

/// Where a bucket is set up, there is nothing yet that could hide anything.
#[tokio::test]
async fn an_index_secret_is_created_next_to_the_encryption_config_alone() {
    let (_fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    let cipher = s3db::bootstrap::get_or_create_cipher(s3, "secret").await.unwrap();
    assert_eq!(IndexHasher::get_or_create(s3, &cipher).await.unwrap().generation(), 1);
}

/// With an older copy of the record put back, the next generation has been used already.
#[tokio::test]
async fn a_rehash_does_not_get_the_generation_of_hidden_entries() {
    let cipher = &cipher();
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    IndexHasher::get_or_create(s3, cipher).await.unwrap();
    let older = s3.get(".conf/index-hash.json").await.unwrap().0;
    let second = IndexHasher::begin_rehash(s3, cipher).await.unwrap();
    let used = second.generation();
    let index = SecondaryIndex::new("users.index", "email", Segment::Hashed(second.clone()));
    let key = index.key("ana").unwrap();
    assert_eq!(put_json(s3, &key, &1u32, None, cipher).await.unwrap(), Cas::Ok);
    let _ = IndexHasher::complete_rehash(s3, cipher, &second).await.unwrap();
    fake.store("users.index/email", b"mine");

    fake.store(".conf/index-hash.json", &older);
    let next = IndexHasher::begin_rehash(s3, cipher).await.unwrap();
    assert_ne!(next.generation(), used);
    assert!(next.generation() > 1);
    let now = IndexHasher::complete_rehash(s3, cipher, &next).await.unwrap();
    assert_eq!(now.generation(), next.generation());
}

/// Stores the entries of `old` as they are there, and clears them from `new`, a hashed index that
/// has them all, while an object created at `above` once the first of them was cleared hides the
/// rest. Returns how many are left.
async fn clear_while_hidden(old: &[(&str, &str)], above: &str, passes_by: bool) -> usize {
    let cipher = &cipher();
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    let hasher = IndexHasher::get_or_create(s3, cipher).await.unwrap();
    let plain = MultiIndex::new("users.index", "team", Segment::Raw);
    let hashed = MultiIndex::new("users.index", "team", Segment::Hashed(hasher));
    let mut keys = Vec::new();
    for (value, member) in old {
        plain.add_member(s3, cipher, value, member).await.unwrap();
        hashed.add_member(s3, cipher, value, member).await.unwrap();
        keys.push(plain.entry_key(value, member).unwrap());
    }
    keys.sort();
    // Asked for already, so that the next listing is of the index.
    assert!(s3.hides_nested_keys().await.unwrap());
    fake.next(&format!("PUT {}", keys[0]), Mishap::WriteAt(above.to_string()));
    if passes_by {
        // The one of the next page, and then it is gone.
        let next = ("GET ".to_string(), Mishap::Nothing);
        let gone = ("GET ".to_string(), Mishap::VanishAt(above.to_string()));
        fake.next(&format!("GET {}", keys[0]), Mishap::Then(vec![next, gone]));
    }
    let clear = async || hashed.clear_unhashed(s3, cipher, Segment::Raw, old[0].0).await.unwrap();
    let report = clear().await;
    assert!(fake.mishaps.lock().unwrap().is_empty(), "{above}");
    let mut left = 0;
    for key in &keys {
        left += usize::from(s3.get(key).await.unwrap().1.is_some());
    }
    assert!(!report.is_complete(), "{above}: {left} left, {report:?}");
    assert!(report.unconfirmed > 0, "{above}: {report:?}");

    s3.delete(above).await.unwrap().ensure_complete().unwrap();
    let report = clear().await;
    assert!(report.is_complete(), "{above}: {report:?}");
    for key in &keys {
        assert_eq!(s3.get(key).await.unwrap().1, None, "{key}");
    }
    // Pages with nothing but markers aren't taken for hidden entries.
    let report = clear().await;
    assert!(report.is_complete() && report.checked == 0, "{above}: {report:?}");
    assert!(
        !fake.keys().iter().any(|key| key.contains("witness")),
        "{:?}",
        fake.keys()
    );
    left
}

#[tokio::test]
async fn an_index_is_not_cleared_while_old_entries_became_hidden() {
    let one = [("a", "1"), ("a", "2"), ("a", "3"), ("a", "4"), ("a", "5"), ("a", "6")];
    // The rest of a value's members, with those of another one after them.
    let two = [&one[..], &[("b", "1"), ("b", "2"), ("b", "3")]].concat();
    // `a-b/` sorts between `a` and `a/`.
    let between = [
        ("a-b", "1"),
        ("a-b", "2"),
        ("a-b", "3"),
        ("a", "1"),
        ("a", "2"),
        ("c", "1"),
    ];
    for passes_by in [false, true] {
        assert!(clear_while_hidden(&one, "users.index/team", passes_by).await > 0);
        assert!(clear_while_hidden(&two, "users.index/team/a", passes_by).await > 0);
        assert!(clear_while_hidden(&between, "users.index/team/a", passes_by).await > 0);
    }
}

/// The same with unique values, which have no directories.
#[tokio::test]
async fn a_unique_index_is_not_cleared_while_old_entries_became_hidden() {
    let cipher = &cipher();
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    let hasher = IndexHasher::get_or_create(s3, cipher).await.unwrap();
    let old = SecondaryIndex::new("users.index", "email", Segment::Raw);
    let new = SecondaryIndex::new("users.index", "email", Segment::Hashed(hasher));
    for value in ["so.a", "so.b", "so.c", "so.d", "so.e"] {
        assert!(old.claim_once(s3, cipher, value, &1u32).await.unwrap());
        assert!(new.claim_once(s3, cipher, value, &1u32).await.unwrap());
    }
    let above = "users.index/email";
    let first = old.key("so.a").unwrap();
    fake.next(&format!("PUT {first}"), Mishap::WriteAt(above.to_string()));
    let report = new.clear_unhashed(s3, cipher, Segment::Raw, "so.a").await.unwrap();
    assert_eq!(old.resolve::<u32>(s3, cipher, "so.e").await.unwrap().0, Some(1));
    assert!(!report.is_complete() && report.unconfirmed == 1, "{report:?}");

    s3.delete(above).await.unwrap().ensure_complete().unwrap();
    let report = new.clear_unhashed(s3, cipher, Segment::Raw, "so.a").await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    assert_eq!(old.resolve::<u32>(s3, cipher, "so.e").await.unwrap().0, None);
}

/// Three entries of an earlier secret that hold the same and don't say their value, all but
/// the first of them in the index in use too. Returns their keys, in order, and the object
/// that hides the last one.
async fn earlier_entries(s3: &dyn Backend, cipher: &Cipher, index: &str) -> (Vec<String>, String, Segment) {
    let first = Segment::Hashed(IndexHasher::get_or_create(s3, cipher).await.unwrap());
    let next = IndexHasher::begin_rehash(s3, cipher).await.unwrap();
    let current = Segment::Hashed(IndexHasher::complete_rehash(s3, cipher, &next).await.unwrap());
    let key = |segment: &Segment, value: &str| match index {
        "unique" => SecondaryIndex::new("notes", "par.json", segment.clone()).key(value),
        _ => MultiIndex::new("notes", "par.json", segment.clone()).entry_key(value, "ana"),
    };
    let mut old: Vec<(String, &str)> = ["a", "b", "c"].map(|v| (key(&first, v).unwrap(), v)).into();
    old.sort();
    for (n, (old_key, value)) in old.iter().enumerate() {
        // Stored directly, as those without their value were.
        let kept = (n > 0).then(|| key(&current, value).unwrap());
        for key in [Some(old_key.clone()), kept].into_iter().flatten() {
            assert_eq!(put_json(s3, &key, &1u32, None, cipher).await.unwrap(), Cas::Ok);
        }
    }
    let last = &old[2].0;
    let above = match index {
        "unique" => "notes/par.json",
        _ => last.rsplit_once('/').unwrap().0,
    };
    (
        old.iter().map(|(key, _)| key.clone()).collect(),
        above.to_string(),
        current,
    )
}

/// Without the hidden one, those listed are as many as the index in use has, and the first
/// one, which it doesn't have, would pass for present.
#[tokio::test]
async fn entries_of_an_earlier_secret_are_not_counted_where_some_may_be_hidden() {
    let cipher = &cipher();
    for (index, endpoint) in [
        ("unique", Endpoint::HidesNested),
        ("multi", Endpoint::HidesNested),
        ("unique", Endpoint::Aws),
        ("multi", Endpoint::Aws),
    ] {
        let hides = endpoint == Endpoint::HidesNested;
        let (fake, s3) = Fake::start(endpoint).await;
        let s3 = s3.as_ref();
        let (old, above, current) = earlier_entries(s3, cipher, index).await;
        let clear = async |value| match index {
            "unique" => {
                let index = SecondaryIndex::new("notes", "par.json", current.clone());
                index.clear_unhashed(s3, cipher, Segment::Raw, value).await
            }
            _ => {
                let index = MultiIndex::new("notes", "par.json", current.clone());
                index.clear_unhashed(s3, cipher, Segment::Raw, value).await
            }
        };
        // The second one is read while its page, the first, is gone over, and the third is on
        // the next.
        fake.next(&format!("GET {}", old[1]), Mishap::WriteAt(above.clone()));
        // Any of the three may be the first one, which is refused.
        let report = match clear("a").await {
            Ok(report) => report,
            Err(_) => clear("b").await.unwrap(),
        };
        assert!(fake.keys().contains(&above), "it never got to hide anything");
        let (first, _etag) = get_json::<u32>(s3, &old[0], cipher).await.unwrap();
        assert_eq!((first, report.deleted), (1, 0), "{index}: {report:?}");
        assert!(!report.is_complete(), "{index}: {report:?}");
        let listed = if hides { &old[..2] } else { &old[..] };
        assert_eq!(report.missing.kept(), listed, "{index}: {report:?}");
    }
}

/// A text next to typed keys makes a name that decodes be of either.
#[tokio::test]
async fn a_text_hidden_while_an_index_is_looked_over_does_not_make_the_rest_typed_keys() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let (s3, cipher) = (s3.as_ref(), &cipher());
    let hasher = IndexHasher::get_or_create(s3, cipher).await.unwrap();
    let old = SecondaryIndex::new("notes", "par.json", Segment::Raw);
    // `abcd` and `abce` decode, and `so.me`, on the third page after the hashed ones, doesn't.
    for value in ["abcd", "abce", "so.me"] {
        let key = old.key(value).unwrap();
        assert_eq!(put_json(s3, &key, &1u32, None, cipher).await.unwrap(), Cas::Ok);
    }
    // What a copy that took them for encoded names makes.
    let new = SecondaryIndex::new("notes", "par.json", Segment::Hashed(hasher));
    let decoded: [[u8; 3]; 2] = [[0x69, 0xb7, 0x1d], [0x69, 0xb7, 0x1e]];
    for value in &decoded {
        let key = new.key_typed(value.as_slice());
        assert_eq!(put_json(s3, &key, &1u32, None, cipher).await.unwrap(), Cas::Ok);
    }
    // Remembered, so that every listing from here on is of the index.
    assert!(s3.hides_nested_keys().await.unwrap());
    let above = "notes/par.json".to_string();
    fake.next("GET ", Mishap::Nothing);
    fake.next("GET ", Mishap::Nothing);
    fake.next("GET ", Mishap::WriteAt(above.clone()));
    fake.next("GET ", Mishap::VanishAt(above));
    let report = new
        .clear_unhashed(s3, cipher, Segment::Base64, decoded[0].as_slice())
        .await
        .unwrap();
    assert!(fake.mishaps.lock().unwrap().is_empty());
    assert_eq!(report.deleted, 0, "{report:?}");
    assert_eq!(report.skipped.total(), 3, "{report:?}");
    assert_eq!(old.resolve::<u32>(s3, cipher, "abcd").await.unwrap().0, Some(1));
}

/// An index `idx/file` that an earlier version filled, in a store that hides nested keys.
/// `0` and `z` come before and after `a.json/b` in its listing.
async fn filled(segment: Segment, cipher: &Cipher) -> (Arc<Fake>, Arc<dyn Backend>) {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let index = MultiIndex::new("idx", "file", segment);
    for member in ["0", "a.json/b", "z"] {
        let key = index.entry_key("so.me", member).unwrap();
        assert_eq!(put_json(s3.as_ref(), &key, &1u32, None, cipher).await.unwrap(), Cas::Ok);
    }
    (fake, s3)
}

/// `a.json/b` is a member that would be below the key of `a`. All of the index or nothing.
#[tokio::test]
async fn a_member_that_would_not_be_listed_is_not_copied_nor_any_other() {
    let cipher = &cipher();
    for (segment, encoded) in [(Segment::Raw, "so.me"), (Segment::Base64, "c28ubWU")] {
        let (fake, s3) = filled(segment.clone(), cipher).await;
        let s3 = s3.as_ref();
        let hasher = IndexHasher::get_or_create_unchecked(s3, cipher).await.unwrap();
        let hashed = MultiIndex::new("idx", "file", Segment::Hashed(hasher));
        let before = fake.keys();
        assert_refused(hashed.copy_to_hashed(s3, cipher, segment.clone(), "so.me").await);
        assert_eq!(fake.keys(), before);

        // The way out: under another name.
        let old = MultiIndex::new("idx", "file", segment.clone());
        old.add(s3, cipher, "so.me", "a/b", &1u32).await.unwrap();
        s3.delete(&format!("idx/file/{encoded}/a.json/b.json"))
            .await
            .unwrap()
            .ensure_complete()
            .unwrap();
        let report = hashed.copy_to_hashed(s3, cipher, segment, "so.me").await.unwrap();
        assert!(report.is_complete() && report.copied == 3, "{report:?}");
        assert_eq!(hashed.members(s3, cipher, "so.me").await.unwrap(), ["0", "a/b", "z"]);
    }
}

/// What an earlier version copied is there to be compared, not created.
#[tokio::test]
async fn a_nested_member_copied_already_does_not_stop_a_copy() {
    let cipher = &cipher();
    let (_fake, s3) = filled(Segment::Raw, cipher).await;
    let s3 = s3.as_ref();
    let hasher = IndexHasher::get_or_create_unchecked(s3, cipher).await.unwrap();
    let hashed = MultiIndex::new("idx", "file", Segment::Hashed(hasher));
    let key = hashed.entry_key("so.me", "a.json/b").unwrap();
    // As a build from before entries had their value left it: the copy adds it.
    assert_eq!(put_json(s3, &key, &1u32, None, cipher).await.unwrap(), Cas::Ok);
    let report = hashed.copy_to_hashed(s3, cipher, Segment::Raw, "so.me").await.unwrap();
    assert!(report.is_complete() && report.copied == 3, "{report:?}");
    let report = hashed.copy_to_hashed(s3, cipher, Segment::Raw, "so.me").await.unwrap();
    assert!(report.is_complete() && report.copied == 0, "{report:?}");
}

#[tokio::test]
async fn a_member_that_would_not_be_listed_stops_a_rehash_before_it_copies() {
    let cipher = &cipher();
    let (from, aws) = Fake::start(Endpoint::Aws).await;
    let aws = aws.as_ref();
    let hasher = IndexHasher::get_or_create(aws, cipher).await.unwrap();
    let hashed = MultiIndex::new("idx", "file", Segment::Hashed(hasher));
    // Several values, since the order of their hashes isn't known.
    for value in ["a", "b", "c"] {
        hashed.add_member(aws, cipher, value, "z").await.unwrap();
    }
    hashed.add_member(aws, cipher, "b", "a.json/b").await.unwrap();
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    for key in from.keys() {
        fake.store(&key, &aws.get(&key).await.unwrap().0);
    }

    let next = IndexHasher::begin_rehash(s3, cipher).await.unwrap();
    let rehashed = MultiIndex::new("idx", "file", Segment::Hashed(next));
    let before = fake.keys();
    assert_refused(rehashed.rehash(s3, cipher).await);
    assert_eq!(fake.keys(), before);
    // Forged, it isn't copied, and stops nothing.
    let nested = hashed.entry_key("b", "a.json/b").unwrap();
    fake.store(&nested, b"forged");
    let report = rehashed.rehash(s3, cipher).await.unwrap();
    assert_eq!((report.copied, report.skipped.into_kept()), (3, vec![nested]));

    // Where nothing is hidden, it is copied like any other.
    let next = IndexHasher::begin_rehash(aws, cipher).await.unwrap();
    let rehashed = MultiIndex::new("idx", "file", Segment::Hashed(next));
    let report = rehashed.rehash(aws, cipher).await.unwrap();
    assert!(report.is_complete() && report.copied == 4, "{report:?}");
}

/// One hidden already can't be reported, so the log says that there may be some.
#[tokio::test]
async fn a_copy_of_memberships_warns_that_it_may_not_see_them_all() {
    let cipher = &cipher();
    for (endpoint, expected) in [(Endpoint::HidesNested, 2), (Endpoint::Aws, 0)] {
        let warnings = Warnings::default();
        let _guard = log_capture::set_default(warnings.clone());
        let (_fake, s3) = Fake::start(endpoint).await;
        let s3 = s3.as_ref();
        let hasher = IndexHasher::get_or_create(s3, cipher).await.unwrap();
        BY_FILE.add_member(s3, cipher, "so.me", "z").await.unwrap();
        let hashed = MultiIndex::new("idx", "file", Segment::Hashed(hasher));
        let report = hashed.copy_to_hashed(s3, cipher, Segment::Raw, "so.me").await.unwrap();
        assert_eq!(report.copied, 1);
        let next = IndexHasher::begin_rehash(s3, cipher).await.unwrap();
        let rehashed = MultiIndex::new("idx", "file", Segment::Hashed(next));
        assert_eq!(rehashed.rehash(s3, cipher).await.unwrap().copied, 1);
        assert_eq!(warnings.0.lock().unwrap().len(), expected);
    }
}

/// A name that nobody sealed isn't copied, so it is no reason to refuse the others.
#[tokio::test]
async fn a_forged_nested_member_does_not_stop_a_copy() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let (s3, cipher) = (s3.as_ref(), &cipher());
    let hasher = IndexHasher::get_or_create(s3, cipher).await.unwrap();
    BY_FILE.add_member(s3, cipher, "so.me", "z").await.unwrap();
    let forged = BY_FILE.entry_key("so.me", "a.json/b").unwrap();
    fake.store(&forged, b"forged");
    let hashed = MultiIndex::new("idx", "file", Segment::Hashed(hasher));
    let report = hashed.copy_to_hashed(s3, cipher, Segment::Raw, "so.me").await.unwrap();
    assert_eq!((report.copied, report.skipped.into_kept()), (1, vec![forged]));
}

/// `lsm/par.json` is the key of an entry, and `users.json` at the root of the bucket isn't.
#[tokio::test]
async fn a_table_whose_objects_would_not_be_listed_is_not_created() {
    let dir = tempfile::tempdir().unwrap();
    let ttl = Duration::from_secs(60);
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let config = |root: &str| TableConfig::new(Arc::clone(&s3), cipher(), root, dir.path().join("table.wal"));
    let open = |root| Table::open(config(root), WriterAccess::SingleProcess, Acknowledge::InLocalLog);
    for root in ["lsm/par.json", "lsm/par.json/rows"] {
        assert_refused(open(root).await.map(drop));
        assert_refused(WriterLease::acquire(s3.as_ref(), &cipher(), root, "me", ttl).await);
    }
    assert!(fake.keys().is_empty(), "{:?}", fake.keys());
    assert_eq!(probes(&fake), 2);
    drop(open("users.json").await.unwrap());
}

#[tokio::test]
async fn a_table_already_stored_can_still_be_opened_and_written() {
    let dir = tempfile::tempdir().unwrap();
    let root = "lsm/par.json";
    // Made where nothing is hidden, as an earlier version did anywhere.
    let (from, s3) = Fake::start(Endpoint::Aws).await;
    let config = |s3: &Arc<dyn Backend>, log: &str| {
        let config = TableConfig::new(Arc::clone(s3), cipher(), root, dir.path().join(log));
        Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
    };
    let table = config(&s3, "first.wal").await.unwrap();
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
    table.flush().await.unwrap();
    let keys: Vec<String> = from.keys().into_iter().filter(|key| key.starts_with(root)).collect();
    // Up to v0.7.1 a table without a lease only had a manifest.
    for with_lease in [true, false] {
        let (to, copy) = Fake::start(Endpoint::HidesNested).await;
        for key in keys.iter().filter(|key| with_lease || !key.ends_with("LEASE.json")) {
            to.store(key, &s3.get(key).await.unwrap().0);
        }
        let table = config(&copy, &format!("{with_lease}.wal")).await.unwrap();
        table.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();
        assert!(table.flush().await.unwrap().is_some());
    }
}

#[tokio::test]
async fn a_store_that_lists_everything_takes_them_all() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let (s3, cipher) = (s3.as_ref(), &cipher());
    for name in ["par.json/kid", "par", "par.json/kid.json/x"] {
        assert_eq!(NOTES.put(s3, cipher, name, &1u32, None).await.unwrap(), Cas::Ok);
    }
    let listed = NOTES.list_names(s3).await.unwrap();
    assert_eq!(listed, ["par", "par.json/kid", "par.json/kid.json/x"]);
    assert_eq!(probes(&fake), 2);
    assert!(
        !fake.keys().iter().any(|key| key.contains("probe")),
        "{:?}",
        fake.keys()
    );
}

/// Stores the entry as an earlier version did.
async fn store_nested(s3: &dyn Backend, cipher: &Cipher, value: u32) {
    let key = NOTES.key("par.json/kid").unwrap();
    assert_eq!(put_json(s3, &key, &value, None, cipher).await.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn one_already_stored_can_still_be_written_and_deleted() {
    let (_fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let (s3, cipher) = (s3.as_ref(), &cipher());
    store_nested(s3, cipher, 1).await;
    let name = "par.json/kid";
    assert_eq!(NOTES.put(s3, cipher, name, &9u32, None).await.unwrap(), Cas::Conflict);
    let (value, etag) = NOTES.get::<u32>(s3, cipher, name).await.unwrap();
    assert_eq!(value, Some(1));
    let put = NOTES.put(s3, cipher, name, &2u32, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    assert_eq!(NOTES.update(s3, cipher, name, add_one).await.unwrap(), 3);

    assert_eq!(NOTES.delete(s3, cipher, name).await.unwrap(), PurgeState::Purged);
    // It would be a new one, as hidden as the first.
    assert_refused(NOTES.restore::<u32>(s3, cipher, name).await);
}

#[tokio::test]
async fn a_key_is_not_forgotten_where_an_entry_may_be_hidden() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    let mut ring = get_or_create_keyring(s3, "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    let cipher = ring.cipher().unwrap();
    assert_eq!(NOTES.put(s3, &cipher, "par", &1u32, None).await.unwrap(), Cas::Ok);
    store_nested(s3, &cipher, 7).await;
    rotate(s3, &mut ring, "p2").await.unwrap();
    // Neither of them sees the hidden one.
    assert!(reencrypt(s3, &ring, u64::MAX).await.unwrap().is_complete());

    let error = forget_key(s3, &ring, &old).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused);
    let message = format!("{error:#}");
    for part in ["listings", "scan_key_usage", "forget_key_unchecked"] {
        assert!(message.contains(part), "{message}");
    }
    let ring = get_or_create_keyring(s3, "p2", &HashMap::from([(old, "p1".to_string())]))
        .await
        .unwrap();
    let hidden = NOTES.get::<u32>(s3, &ring.cipher().unwrap(), "par.json/kid").await;
    assert_eq!(hidden.unwrap().0, Some(7));
    assert!(
        !fake.keys().iter().any(|key| key.contains("probe")),
        "{:?}",
        fake.keys()
    );
}

/// What isn't known is neither taken for safe nor remembered.
#[tokio::test]
async fn an_answer_that_did_not_come_is_not_taken_for_a_good_one() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let s3 = s3.as_ref();
    let mut ring = get_or_create_keyring(s3, "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    rotate(s3, &mut ring, "p2").await.unwrap();
    let cipher = ring.cipher().unwrap();
    let before = fake.keys();
    let fail_the_listing = || {
        // Every attempt of the SDK's.
        for _ in 0..4 {
            fake.next("GET ", Mishap::Fail);
        }
    };

    fail_the_listing();
    let error = NOTES.put(s3, &cipher, "a.json/b", &1u32, None).await.unwrap_err();
    assert!(format!("{error:#}").contains("couldn't tell"), "{error:#}");
    fail_the_listing();
    let error = forget_key(s3, &ring, &old).await.unwrap_err();
    assert!(format!("{error:#}").contains("not forgetting"), "{error:#}");
    assert_eq!(fake.keys(), before);

    assert_eq!(NOTES.put(s3, &cipher, "a.json/b", &1u32, None).await.unwrap(), Cas::Ok);
    reencrypt(s3, &ring, u64::MAX).await.unwrap();
    forget_key(s3, &ring, &old).await.unwrap();
}

/// The calls of a rotation write such objects themselves, so it could never end.
#[tokio::test]
async fn a_key_is_forgotten_where_the_probes_cannot_be_deleted() {
    let (fake, s3) = Fake::start(Endpoint::DeniesDeletingProbes).await;
    let s3 = s3.as_ref();
    let mut ring = get_or_create_keyring(s3, "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    let made = NOTES.put(s3, &ring.cipher().unwrap(), "one", &1u32, None).await;
    assert_eq!(made.unwrap(), Cas::Ok);
    // Leaves the one that it asks about conditional deletes with.
    s3.delete_cas("notes/one.json", "\"other\"").await.unwrap_err();
    rotate(s3, &mut ring, "p2").await.unwrap();

    let report = reencrypt(s3, &ring, u64::MAX).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    forget_key(s3, &ring, &old).await.unwrap();
    let kept: Vec<String> = fake.keys().into_iter().filter(|key| key.contains("probe")).collect();
    assert!(kept.len() >= 5, "{kept:?}");
}

/// Only an object of the application, right at its root, is listed.
#[tokio::test]
async fn a_hidden_database_is_found_by_name_before_sealing_again() {
    for kept in ["FORMAT", "log/0000000000000000/0001"] {
        let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
        let mut ring = get_or_create_keyring(s3.as_ref(), "p1", &HashMap::new()).await.unwrap();
        let cipher = Arc::new(ring.cipher().unwrap());
        let made = NOTES.put(s3.as_ref(), &cipher, "one", &1u32, None).await;
        assert_eq!(made.unwrap(), Cas::Ok);
        let root = "par/main";
        match kept {
            "FORMAT" => {
                let new = s3db::db::NewDatabase::new(10).with_retention(10);
                let options = s3db::db::Options::default();
                s3db::db::Database::open_or_create(Arc::clone(&s3), cipher, root, new, options)
                    .await
                    .unwrap();
            }
            record => {
                fake.store(&format!("{root}/{record}"), b"a record");
            }
        }
        fake.store(root, b"of the application");
        let listed = s3.list_prefix("").await.unwrap();
        assert!(!listed.iter().any(|(key, _)| key.ends_with(kept)), "{listed:?}");
        rotate(s3.as_ref(), &mut ring, "p2").await.unwrap();
        let (before, _) = s3.get("notes/one.json").await.unwrap();

        let error = reencrypt(s3.as_ref(), &ring, u64::MAX).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        assert!(format!("{error:#}").contains(root), "{error:#}");
        // The steps before the one that can't be done aren't done either.
        let options = ApplyOptions::default().with_steps([Step::MoveTombstones, Step::ResealOlderFormats]);
        let report = apply(s3.as_ref(), &ring.cipher().unwrap(), &options).await.unwrap();
        let refused = |(_, outcome): &(Step, StepOutcome)| matches!(outcome, StepOutcome::Refused { .. });
        assert!(
            report.steps.len() == 2 && report.steps.iter().all(refused),
            "{report:?}"
        );
        assert_eq!(report.blocked_by[0].issue, Issue::NewEngineDatabase);
        assert_eq!(report.blocked_by[0].examples, [format!("{root}/{kept}")]);
        assert_eq!(s3.get("notes/one.json").await.unwrap().0, before);
    }
}

/// A bucket of a store that hides nested keys, with a database at `app/main` under a key that
/// was then retired, and an object of the application at `above`, stored later.
async fn hidden_database(above: &str) -> (Arc<Fake>, Arc<dyn Backend>, KeyRing, String) {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let mut ring = get_or_create_keyring(s3.as_ref(), "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    create_database(&s3, &ring).await;
    rotate(s3.as_ref(), &mut ring, "p2").await.unwrap();
    let cipher = ring.cipher().unwrap();
    let put = put_json(s3.as_ref(), above, &1u32, None, &cipher).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    let listed = s3.list_prefix("").await.unwrap();
    assert!(
        !listed.iter().any(|(key, _)| key.starts_with("app/main/")),
        "{listed:?}"
    );
    (fake, s3, ring, old)
}

async fn create_database(s3: &Arc<dyn Backend>, ring: &KeyRing) {
    let cipher = Arc::new(ring.cipher().unwrap());
    let (new, options) = (
        s3db::db::NewDatabase::new(10).with_retention(10),
        s3db::db::Options::default(),
    );
    s3db::db::Database::open_or_create(Arc::clone(s3), cipher, "app/main", new, options)
        .await
        .unwrap();
}

/// What the refusal of `forget_key` tells to run has to answer for it.
#[tokio::test]
async fn a_scan_counts_a_hidden_database_that_needs_the_key() {
    let (_fake, s3, ring, old) = hidden_database("app/main").await;
    for prefix in ["", "app/", "app/main", "app/main/"] {
        let usage = scan_key_usage(s3.as_ref(), &ring, &old, prefix).await.unwrap();
        assert_eq!(usage.still_encrypted_under_this_key, 1, "{prefix:?}: {usage:?}");
        assert!(usage.unreadable.is_empty(), "{prefix:?}: {usage:?}");
    }
    // Nobody can find it below an object that isn't at its root, except by its name.
    let (_fake, s3, ring, old) = hidden_database("app").await;
    let usage = scan_key_usage(s3.as_ref(), &ring, &old, "app/main/").await.unwrap();
    assert_eq!(usage.still_encrypted_under_this_key, 1, "{usage:?}");
}

/// Its `FORMAT` is under the key it was created with, and its records under any since.
#[tokio::test]
async fn a_scan_looks_at_every_object_of_a_hidden_database() {
    let (fake, s3, mut ring, first) = hidden_database("app/main").await;
    let second = ring.active_key_id().to_string();
    let record = "app/main/log/0000000000000000/0002";
    let seal = |ring: &KeyRing| {
        let cipher = ring.cipher().unwrap();
        cipher.seal(record, b"a record", CompressionStrategy::None).unwrap()
    };
    fake.store(record, &seal(&ring));
    rotate(s3.as_ref(), &mut ring, "p3").await.unwrap();
    // The object above is under the second key too.
    for (key, needing) in [(&first, 1), (&second, 2)] {
        let usage = scan_key_usage(s3.as_ref(), &ring, key, "").await.unwrap();
        assert_eq!(usage.still_encrypted_under_this_key, needing, "{usage:?}");
        assert_eq!((usage.checked, usage.unreadable.total()), (3, 0), "{usage:?}");
    }
    fake.store(record, b"damaged");
    let usage = scan_key_usage(s3.as_ref(), &ring, &first, "").await.unwrap();
    assert_eq!(usage.unreadable, [record]);

    // Without its `FORMAT` it is what is left of one.
    fake.store("app/main/log/0000000000000000/0001", b"damaged");
    s3.delete("app/main/FORMAT").await.unwrap().ensure_complete().unwrap();
    let usage = scan_key_usage(s3.as_ref(), &ring, &first, "").await.unwrap();
    assert_eq!(usage.unreadable.total(), 2, "{usage:?}");
}

#[tokio::test]
async fn a_hidden_database_created_after_the_rotation_does_not_need_the_key() {
    let (_fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let mut ring = get_or_create_keyring(s3.as_ref(), "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    rotate(s3.as_ref(), &mut ring, "p2").await.unwrap();
    create_database(&s3, &ring).await;
    let put = put_json(s3.as_ref(), "app/main", &1u32, None, &ring.cipher().unwrap()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    let usage = scan_key_usage(s3.as_ref(), &ring, &old, "").await.unwrap();
    assert!(usage.is_unused() && usage.checked == 2, "{usage:?}");
}

/// Following the refusal to the end destroyed the database.
#[tokio::test]
async fn a_refusal_to_forget_a_key_names_the_hidden_database() {
    let (_fake, s3, ring, old) = hidden_database("app/main").await;
    let error = forget_key(s3.as_ref(), &ring, &old).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    let message = format!("{error:#}");
    for part in ["\"app/main\"", "keep the retired passphrase"] {
        assert!(message.contains(part), "{message}");
    }
    // One that can't be found is warned of all the same.
    let (_fake, s3, ring, old) = hidden_database("app").await;
    let error = forget_key(s3.as_ref(), &ring, &old).await.unwrap_err();
    assert!(format!("{error:#}").contains("s3db::db"), "{error:#}");
}

/// An object of the application at a directory of a database, under the key in use.
async fn cover(s3: &dyn Backend, ring: &KeyRing, key: &str) {
    let put = put_json(s3, key, &1u32, None, &ring.cipher().unwrap()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

/// A database at `app/main` with records in two directories of its log, all under a key that
/// was then retired.
async fn database_with_records() -> (Arc<Fake>, Arc<dyn Backend>, KeyRing, String) {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let mut ring = get_or_create_keyring(s3.as_ref(), "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    create_database(&s3, &ring).await;
    for record in ["0000000000000000/0001", "0000000000000001/0000"] {
        let key = format!("app/main/log/{record}");
        let cipher = ring.cipher().unwrap();
        fake.store(
            &key,
            &cipher.seal(&key, b"a record", CompressionStrategy::None).unwrap(),
        );
    }
    rotate(s3.as_ref(), &mut ring, "p2").await.unwrap();
    (fake, s3, ring, old)
}

/// Those records may need the key, and the rest of the database, listed as ever, may not.
#[tokio::test]
async fn a_scan_reports_the_directories_of_a_database_that_are_hidden() {
    for (above, hidden) in [
        ("app/main/log", "app/main/log/"),
        ("app/main/log/0000000000000000", "app/main/log/0000000000000000/"),
        ("app/main/log/0000000000000001", "app/main/log/0000000000000001/"),
        ("app/main/ckpt", "app/main/ckpt/"),
        ("app/main/sst", "app/main/sst/"),
        ("app/main/blob", "app/main/blob/"),
    ] {
        let (_fake, s3, ring, old) = database_with_records().await;
        let s3 = s3.as_ref();
        let usage = scan_key_usage(s3, &ring, &old, "").await.unwrap();
        assert_eq!(usage.still_encrypted_under_this_key, 3, "{usage:?}");
        assert!(usage.unreadable.is_empty(), "{usage:?}");

        cover(s3, &ring, above).await;
        for prefix in ["", "app/main/", hidden] {
            let usage = scan_key_usage(s3, &ring, &old, prefix).await.unwrap();
            assert_eq!(usage.unreadable, [hidden], "{above} from {prefix:?}");
        }
        // One at the root too, which hides the object that hides the directory.
        cover(s3, &ring, "app/main").await;
        let usage = scan_key_usage(s3, &ring, &old, "").await.unwrap();
        assert_eq!(usage.unreadable, [hidden], "{above} below another");

        let error = forget_key(s3, &ring, &old).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        let message = format!("{error:#}");
        for part in ["\"app/main\"", "keep the retired passphrase"] {
            assert!(message.contains(part), "{message}");
        }
    }
}

/// What a conditional delete leaves in this store reads as absent, and hides as much.
#[tokio::test]
async fn a_scan_reports_the_records_that_a_deleted_object_hides() {
    for (above, hidden) in [
        ("app/main/log", "app/main/log/0000000000000000/"),
        ("app/main/log/0000000000000001", "app/main/log/0000000000000001/"),
    ] {
        let (fake, s3, ring, old) = database_with_records().await;
        let s3 = s3.as_ref();
        let etag = fake.store(above, b"mine");
        assert_eq!(s3db::delete_object_cas(s3, above, &etag).await.unwrap(), Cas::Ok);
        assert_eq!(s3.get(above).await.unwrap().1, None);
        let usage = scan_key_usage(s3, &ring, &old, "").await.unwrap();
        assert_eq!(usage.unreadable.total(), 1, "{above}: {usage:?}");
        assert!(hidden.starts_with(&usage.unreadable.kept()[0]), "{above}: {usage:?}");
    }
}

/// With nothing else left of the database in the listing, that object is all that tells of it.
#[tokio::test]
async fn what_is_left_of_a_database_is_found_below_an_object_at_its_log() {
    for above in ["app/main/log", "app/main/log/0000000000000000"] {
        let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
        let s3 = s3.as_ref();
        let mut ring = get_or_create_keyring(s3, "p1", &HashMap::new()).await.unwrap();
        let old = ring.active_key_id().to_string();
        let record = "app/main/log/0000000000000000/0001";
        let sealed = ring
            .cipher()
            .unwrap()
            .seal(record, b"a record", CompressionStrategy::None);
        fake.store(record, &sealed.unwrap());
        rotate(s3, &mut ring, "p2").await.unwrap();
        cover(s3, &ring, above).await;

        let usage = scan_key_usage(s3, &ring, &old, "").await.unwrap();
        assert_eq!(usage.unreadable, [format!("{above}/")], "{usage:?}");
        let error = forget_key(s3, &ring, &old).await.unwrap_err();
        assert!(format!("{error:#}").contains("\"app/main\""), "{error:#}");
        let error = reencrypt(s3, &ring, u64::MAX).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        let options = ApplyOptions::default().with_steps([Step::ResealOlderFormats]);
        let report = apply(s3, &ring.cipher().unwrap(), &options).await.unwrap();
        assert_eq!(report.blocked_by[0].issue, Issue::NewEngineDatabase, "{report:?}");
        assert!(matches!(report.steps[0].1, StepOutcome::Refused { .. }), "{report:?}");
    }
}

/// Neither is of a database, so neither keeps a rotation from ending.
#[tokio::test]
async fn an_entry_called_as_a_directory_of_a_database_is_as_good_as_any() {
    let (_fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let s3 = s3.as_ref();
    let mut ring = get_or_create_keyring(s3, "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    for key in ["app/main/log", "app/other/sst"] {
        cover(s3, &ring, key).await;
    }
    rotate(s3, &mut ring, "p2").await.unwrap();
    assert!(reencrypt(s3, &ring, u64::MAX).await.unwrap().is_complete());
    let usage = scan_key_usage(s3, &ring, &old, "").await.unwrap();
    assert!(usage.is_unused(), "{usage:?}");
}

/// The object above goes, as it is all that is listed, and then the database is.
#[tokio::test]
async fn a_database_that_a_delete_uncovers_is_left_alone() {
    for count in [0, 1000] {
        let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
        fake.store("par/main", b"of the application");
        // So that the page with the object above isn't the last one.
        for n in 0..count {
            fake.store(&format!("par/main-{n:04}"), b"of the application");
        }
        let database = ["par/main/FORMAT", "par/main/log/0000000000000000/0001"];
        for key in database {
            fake.store(key, b"of a database");
        }
        let error = s3db::delete_prefix(s3.as_ref(), "par/").await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        assert!(format!("{error:#}").contains("\"par/main\""), "{error:#}");
        let left = fake.keys();
        assert!(
            database.iter().all(|key| left.iter().any(|left| left == key)),
            "{left:?}"
        );
    }
}

#[tokio::test]
async fn a_listing_without_either_object_tells_nothing() {
    let (_fake, s3) = Fake::start(Endpoint::ListsNothing).await;
    assert!(s3.hides_nested_keys().await.is_err());
    assert!(
        NOTES
            .put(s3.as_ref(), &cipher(), "a.json/b", &1u32, None)
            .await
            .is_err()
    );
}

/// A decorator from before `hides_nested_keys`, which it doesn't forward.
#[derive(Debug)]
struct External(Arc<dyn Backend>);

#[async_trait::async_trait]
impl Backend for External {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        self.0.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> anyhow::Result<Cas> {
        self.0.delete_cas(key, etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.0.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }
}

fn local(root: &Path, engine: LocalEngine) -> Arc<dyn Backend> {
    let params = LocalParams::new(root.to_string_lossy().into_owned(), engine);
    Arc::new(LocalBackend::new(&params))
}

#[tokio::test]
#[allow(deprecated)]
async fn a_decorator_that_does_not_forward_the_question_gets_the_answer() {
    let dir = tempfile::tempdir().unwrap();
    for (inner, hides) in [
        (Fake::start(Endpoint::HidesNested).await.1, true),
        (Fake::start(Endpoint::Aws).await.1, false),
        (local(&dir.path().join("redb"), LocalEngine::Redb), false),
        // Which can't have both.
        (local(&dir.path().join("files"), LocalEngine::Files), false),
    ] {
        let external = External(inner);
        assert_eq!(external.hides_nested_keys().await.unwrap(), hides);
        let left = external.list_prefix(".conf/s3-delete-probe/").await.unwrap();
        assert!(left.is_empty(), "{left:?}");
        let stacked = retrying(Arc::new(external));
        let put = NOTES.put(&stacked, &cipher(), "a.json/b", &1u32, None).await;
        if hides {
            assert_refused(put);
        } else {
            assert_eq!(put.unwrap(), Cas::Ok);
        }
    }
}

/// The whole stack an application gets, spool and caches included: one probe for all.
#[tokio::test]
async fn the_resilience_stack_asks_the_driver_once() {
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let dir = tempfile::tempdir().unwrap();
    let stack = spooling(s3, dir.path());
    for name in ["a.json/b", "a.json/c"] {
        assert_refused(NOTES.put(stack.backend.as_ref(), &cipher(), name, &1u32, None).await);
    }
    assert_eq!(probes(&fake), 2);
    assert!(fake.keys().is_empty(), "{:?}", fake.keys());
}

/// Both entries, with their creation times and a tombstone of such a name.
async fn fill(backend: &dyn Backend, cipher: &Cipher) {
    for (name, value) in [("par", 1u32), ("par.json/kid", 2), ("gone", 3), ("gone.json/kid", 4)] {
        assert_eq!(NOTES.put(backend, cipher, name, &value, None).await.unwrap(), Cas::Ok);
        let put = FILES.put(backend, cipher, name, name.as_bytes(), None).await;
        assert_eq!(put.unwrap(), Cas::Ok);
    }
    for name in ["gone", "gone.json/kid"] {
        assert_eq!(NOTES.delete(backend, cipher, name).await.unwrap(), PurgeState::Purged);
    }
}

#[tokio::test]
async fn a_backup_kept_in_such_a_store_has_every_entry() {
    let dir = tempfile::tempdir().unwrap();
    let from = local(&dir.path().join("from"), LocalEngine::Redb);
    let to = local(&dir.path().join("to"), LocalEngine::Redb);
    let (_fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let cipher = Arc::new(cipher());
    fill(from.as_ref(), &cipher).await;

    let source = Source::new(from.as_ref(), &cipher);
    let kept = Destination::new(s3.as_ref(), &cipher);
    // An id that ends in `.json` is no reason to refuse.
    let id = "day.json";
    let manifest = backup_collection(source, kept, &NOTES, id, BackupOptions::default())
        .await
        .unwrap();
    assert_eq!((manifest.entity_count, manifest.tombstone_count), (2, 2));
    let blobs = backup_blobs(BlobSource::new(&from, &cipher), kept, &FILES, id)
        .await
        .unwrap();
    assert_eq!(blobs.entity_count, 4);

    let kept = Source::new(s3.as_ref(), &cipher);
    let back = Destination::new(to.as_ref(), &cipher);
    restore_collection(kept, back, &NOTES, id, RestoreOptions::default())
        .await
        .unwrap();
    restore_blobs(
        BlobSource::new(&s3, &cipher),
        back,
        &FILES,
        id,
        RestoreOptions::default(),
    )
    .await
    .unwrap();
    for (name, value) in [("par", 1), ("par.json/kid", 2)] {
        assert_eq!(
            NOTES.get::<u32>(to.as_ref(), &cipher, name).await.unwrap().0,
            Some(value)
        );
        assert!(
            NOTES.created_at(to.as_ref(), &cipher, name).await.unwrap().is_some(),
            "{name}"
        );
        assert_eq!(FILES.get(&to, &cipher, name).await.unwrap().0.unwrap(), name.as_bytes());
    }
    NOTES
        .restore::<u32>(to.as_ref(), &cipher, "gone.json/kid")
        .await
        .unwrap();
    assert_eq!(
        NOTES.get::<u32>(to.as_ref(), &cipher, "gone.json/kid").await.unwrap().0,
        Some(4)
    );
}

#[tokio::test]
async fn a_restore_that_would_hide_an_entry_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let from = local(dir.path(), LocalEngine::Redb);
    let (fake, s3) = Fake::start(Endpoint::HidesNested).await;
    let cipher = Arc::new(cipher());
    fill(from.as_ref(), &cipher).await;
    let (source, here) = (
        Source::new(from.as_ref(), &cipher),
        Destination::new(from.as_ref(), &cipher),
    );
    backup_collection(source, here, &NOTES, "one", BackupOptions::default())
        .await
        .unwrap();
    backup_blobs(BlobSource::new(&from, &cipher), here, &FILES, "one")
        .await
        .unwrap();

    let to = Destination::new(s3.as_ref(), &cipher);
    assert_refused(restore_collection(source, to, &NOTES, "one", RestoreOptions::default()).await);
    let blobs = BlobSource::new(&from, &cipher);
    assert_refused(restore_blobs(blobs, to, &FILES, "one", RestoreOptions::default()).await);
    assert!(fake.keys().is_empty(), "{:?}", fake.keys());
}

/// The message of every warning about listings.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

struct Message(String);

impl tracing::field::Visit for Message {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "s3db::nesting" && *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0.lock().unwrap().push(message.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// They do what they can, and say that it may not be everything, also when that isn't known.
/// Each of these steps ends as done over what it was shown.
#[tokio::test]
async fn an_upgrade_step_warns_that_it_may_not_see_everything() {
    for (endpoint, expected) in [(Endpoint::HidesNested, 1), (Endpoint::Aws, 0)] {
        for step in [
            Step::SettleDeletes,
            Step::MoveTombstones,
            Step::MoveTimes,
            Step::ResealOlderFormats,
        ] {
            let warnings = Warnings::default();
            let _guard = log_capture::set_default(warnings.clone());
            let (_fake, s3) = Fake::start(endpoint).await;
            let notes = NOTES;
            let options = ApplyOptions::default().with_steps([step]).with_collections([&notes]);
            let report = apply(s3.as_ref(), &cipher(), &options).await.unwrap();
            assert_eq!(report.outcome(step), Some(&StepOutcome::done(0)));
            let warnings = warnings.0.lock().unwrap();
            assert_eq!(warnings.len(), expected, "{step:?}: {warnings:?}");
            assert!(warnings.iter().all(|warning| warning.contains("leaves objects below")));
        }
    }
}

#[tokio::test]
async fn whatever_goes_by_a_listing_warns_that_it_may_not_be_whole() {
    for (endpoint, said) in [
        (Endpoint::HidesNested, Some("leaves objects below")),
        (Endpoint::ListsNothing, Some("couldn't tell")),
        (Endpoint::Aws, None),
    ] {
        let warnings = Warnings::default();
        let _guard = log_capture::set_default(warnings.clone());
        let (_fake, s3) = Fake::start(endpoint).await;
        let ring = get_or_create_keyring(s3.as_ref(), "p1", &HashMap::new()).await.unwrap();
        let cipher = Arc::new(ring.cipher().unwrap());
        let here = Destination::new(s3.as_ref(), &cipher);

        reencrypt(s3.as_ref(), &ring, u64::MAX).await.unwrap();
        let source = Source::new(s3.as_ref(), &cipher);
        backup_collection(source, here, &NOTES, "one", BackupOptions::default())
            .await
            .unwrap();
        backup_blobs(BlobSource::new(&s3, &cipher), here, &FILES, "one")
            .await
            .unwrap();
        let keep = |value: u32| Ok(s3db::Rewrite::Write(value));
        let entries = s3db::migrate::migrate_entries(s3.as_ref(), &cipher, &NOTES, 1, "one", keep).await;
        let history = s3db::migrate::migrate_history(s3.as_ref(), &cipher, &NOTES, 1, "one", keep).await;
        if endpoint == Endpoint::ListsNothing {
            // Not even what they store to check it with.
            assert_refused(entries);
            history.unwrap_err();
        } else {
            assert!(entries.unwrap().is_clean() && history.unwrap().is_clean());
        }

        let warnings = warnings.0.lock().unwrap();
        assert_eq!(warnings.len(), if said.is_some() { 5 } else { 0 }, "{warnings:?}");
        let said = said.unwrap_or_default();
        assert!(warnings.iter().all(|warning| warning.contains(said)), "{warnings:?}");
    }
}
