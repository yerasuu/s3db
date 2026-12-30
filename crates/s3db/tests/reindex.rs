//! Indexes made again from the entries of a collection, which is all a backup
//! brings back.

use s3db::backup::{BackupOptions, Destination, RestoreOptions, Source, backup_collection, restore_collection};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, Entity, ErrorKind, LocalBackend, LocalEngine, LocalParams,
    MultiIndex, ReindexReport, SecondaryIndex, Segment, ShardedIndex,
};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(collection = "users")]
struct User {
    #[entity(key)]
    id: String,
    #[entity(index(segment = "base64"))]
    email: String,
    #[entity(index(root = "legacy", kind = "nick", pointer_field = "user_id"))]
    nick: Option<String>,
}

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
struct Work {
    title: String,
    slug: String,
    genres: Vec<String>,
}

const WORKS: Collection = Collection::new("works");
const SLUGS: SecondaryIndex = SecondaryIndex::new("works.index", "slug", Segment::Raw);
const GENRES: MultiIndex = MultiIndex::new("works.index", "genre", Segment::Raw);

fn local(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

fn user(id: &str, email: &str, nick: Option<&str>) -> User {
    User {
        id: id.into(),
        email: email.into(),
        nick: nick.map(str::to_string),
    }
}

async fn put_work(backend: &dyn Backend, name: &str, slug: &str, genres: &[&str]) {
    let work = Work {
        title: format!("title of {name}"),
        slug: slug.into(),
        genres: genres.iter().map(|genre| genre.to_string()).collect(),
    };
    let cas = WORKS.put(backend, &cipher(), name, &work, None).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

/// `collection` of one bucket, in a new one by way of a backup.
async fn restored(from: &dyn Backend, to: &dyn Backend, collection: &Collection) {
    let c = cipher();
    backup_collection(
        Source::new(from, &c),
        Destination::new(to, &c),
        collection,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap();
    restore_collection(
        Source::new(to, &c),
        Destination::new(to, &c),
        collection,
        "daily",
        RestoreOptions::default(),
    )
    .await
    .unwrap();
}

fn all_indexed(entities: u64, indexed: u64) -> ReindexReport {
    let mut report = ReindexReport::default();
    report.entities = entities;
    report.indexed = indexed;
    report
}

fn conflict(name: &str, raw: &str) -> (String, String) {
    (name.into(), raw.into())
}

fn conflicts(report: &ReindexReport) -> Vec<(String, String)> {
    report
        .conflicts
        .iter()
        .map(|conflict| (conflict.name.clone(), conflict.raw.clone()))
        .collect()
}

async fn reindex_slugs(backend: &dyn Backend) -> anyhow::Result<ReindexReport> {
    let pointer = |name: &str, work: &Work| Some((work.slug.clone(), name.to_string()));
    SLUGS.reindex(backend, &cipher(), &WORKS, pointer).await
}

async fn slug_owner(backend: &dyn Backend, slug: &str) -> Option<String> {
    SLUGS.resolve(backend, &cipher(), slug).await.unwrap().0
}

#[tokio::test]
async fn a_restored_entity_is_found_again_and_keeps_its_unique_values() {
    let (source, destination) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (from, to) = (local(source.path()), local(destination.path()));
    let c = cipher();
    let alice = user("alice", "alice@example.com", Some("al"));
    let bob = user("bob", "bob@example.com", None);
    let gone = user("gone", "gone@example.com", None);
    for user in [&alice, &bob, &gone] {
        assert_eq!(user.put(&from, &c, None).await.unwrap(), Cas::Ok);
        assert!(user.claim_email(&from, &c).await.unwrap());
        assert!(user.claim_nick(&from, &c).await.unwrap());
    }
    User::delete(&from, &c, "gone").await.unwrap();
    restored(&from, &to, &User::COLLECTION).await;
    let find = |email: &'static str| User::find_by_email(&to, &c, email);
    assert_eq!(find("alice@example.com").await.unwrap(), None);

    // Twice: one that was interrupted is simply run again.
    for _ in 0..2 {
        assert_eq!(User::reindex_email(&to, &c).await.unwrap(), all_indexed(2, 2));
        assert_eq!(User::reindex_nick(&to, &c).await.unwrap(), all_indexed(2, 1));
    }
    assert_eq!(find("alice@example.com").await.unwrap(), Some(alice.clone()));
    assert_eq!(find("bob@example.com").await.unwrap(), Some(bob));
    assert_eq!(User::find_by_nick(&to, &c, "al").await.unwrap(), Some(alice));

    let thief = user("mallory", "alice@example.com", None);
    assert!(!thief.claim_email(&to, &c).await.unwrap());
    // A deleted entry doesn't get its value back.
    let heir = user("heir", "gone@example.com", None);
    assert!(heir.claim_email(&to, &c).await.unwrap());
}

#[tokio::test]
async fn a_value_the_index_gives_to_another_is_reported_and_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    put_work(&b, "w1", "same", &[]).await;
    put_work(&b, "w2", "same", &[]).await;
    put_work(&b, "w3", "taken", &[]).await;
    put_work(&b, "w4", "free", &[]).await;
    let other = "someone else".to_string();
    assert!(SLUGS.claim_once(&b, &cipher(), "taken", &other).await.unwrap());

    let report = reindex_slugs(&b).await.unwrap();
    assert_eq!((report.entities, report.indexed), (4, 2));
    assert_eq!(conflicts(&report), [conflict("w2", "same"), conflict("w3", "taken")]);
    assert_eq!(slug_owner(&b, "same").await.as_deref(), Some("w1"));
    assert_eq!(slug_owner(&b, "taken").await, Some(other));
    assert_eq!(slug_owner(&b, "free").await.as_deref(), Some("w4"));
}

#[tokio::test]
async fn every_member_of_a_multi_index_comes_back_with_its_payload() {
    let (source, destination) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (from, to) = (local(source.path()), local(destination.path()));
    let c = cipher();
    put_work(&from, "es/w1", "one", &["fantasy", "horror"]).await;
    put_work(&from, "es/w2", "two", &["horror"]).await;
    put_work(&from, "es/w3", "three", &[]).await;
    restored(&from, &to, &WORKS).await;
    // Out of date: the payload is a copy of something in the entry.
    GENRES
        .add(&to, &c, "horror", "es/w2", &"old title".to_string())
        .await
        .unwrap();

    let members = |name: &str, work: &Work| -> Vec<(String, String, String)> {
        let member = |genre: &String| (genre.clone(), name.to_string(), work.title.clone());
        work.genres.iter().map(member).collect()
    };
    for _ in 0..2 {
        let report = GENRES.reindex(&to, &c, &WORKS, members).await.unwrap();
        assert_eq!(report, all_indexed(3, 3));
    }
    assert_eq!(GENRES.members(&to, &c, "fantasy").await.unwrap(), ["es/w1"]);
    assert_eq!(GENRES.members(&to, &c, "horror").await.unwrap(), ["es/w1", "es/w2"]);
    let payload = GENRES.payload::<String>(&to, &c, "horror", "es/w2").await.unwrap();
    assert_eq!(payload.as_deref(), Some("title of es/w2"));
}

#[tokio::test]
async fn a_sharded_index_is_filled_in_whatever_layout_it_has() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    for n in 0..20 {
        put_work(&b, &format!("w{n:02}"), &format!("slug-{n}"), &[]).await;
    }
    put_work(&b, "w99", "slug-0", &[]).await;
    let pointer = |name: &str, work: &Work| Some((work.slug.clone(), name.to_string()));
    let index = ShardedIndex::new("works.index", "slug-sharded", Segment::Raw);

    // An empty index, one with a rebalance under way, and one that finished it.
    for step in 0..3 {
        match step {
            0 => {}
            1 => index.begin_rebalance(&b, &c).await.unwrap(),
            _ => index.complete_rebalance(&b, &c).await.unwrap(),
        }
        let report = index.reindex(&b, &c, &WORKS, pointer).await.unwrap();
        assert_eq!((report.entities, report.indexed), (21, 20), "step {step}");
        assert_eq!(conflicts(&report), [conflict("w99", "slug-0")], "step {step}");
        for n in 0..20 {
            let (owner, _) = index.resolve::<String>(&b, &c, &format!("slug-{n}")).await.unwrap();
            assert_eq!(owner, Some(format!("w{n:02}")), "step {step}");
        }
    }
}

/// More entries than one listing page, in a collection whose keys aren't in the
/// order of its names.
#[tokio::test]
async fn a_large_collection_is_indexed_whole() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let spread = Collection::new("numbers").with_hash_prefix(16);
    let index = SecondaryIndex::new("numbers.index", "square", Segment::Raw);
    for n in 0..450u64 {
        assert_eq!(spread.put(&b, &c, &format!("n{n}"), &n, None).await.unwrap(), Cas::Ok);
    }
    let pointer = |name: &str, n: &u64| Some(((n * n).to_string(), name.to_string()));
    let report = index.reindex(&b, &c, &spread, pointer).await.unwrap();
    assert_eq!(report, all_indexed(450, 450));
    for n in 0..450u64 {
        let (owner, _) = index.resolve::<String>(&b, &c, &(n * n).to_string()).await.unwrap();
        assert_eq!(owner, Some(format!("n{n}")));
    }
}

#[tokio::test]
async fn an_entry_with_a_value_the_index_does_not_take_is_an_error_naming_it() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    put_work(&b, "good", "good", &[]).await;
    put_work(&b, "slashed", "not/a/segment", &[]).await;
    let error = format!("{:#}", reindex_slugs(&b).await.unwrap_err());
    assert!(error.contains("slashed"), "{error}");
}

#[tokio::test]
async fn a_damaged_entry_is_in_the_report_which_is_not_complete() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    put_work(&b, "good", "good", &[]).await;
    let key = WORKS.key("damaged").unwrap();
    assert_eq!(b.put_cas(&key, b"not sealed".to_vec(), None).await.unwrap(), Cas::Ok);
    let report = reindex_slugs(&b).await.unwrap();
    assert!(!report.is_complete());
    assert_eq!((report.entities, report.indexed), (1, 1));
    assert_eq!(report.unreadable.total(), 1, "{report:?}");
    assert_eq!(
        (&report.unreadable.kept()[0].key, report.unreadable.kept()[0].kind),
        (&key, ErrorKind::Corrupt)
    );
}

/// A server runs it as a task.
#[tokio::test]
async fn it_can_be_spawned() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    assert_eq!(
        user("alice", "alice@example.com", None)
            .put(&b, &cipher(), None)
            .await
            .unwrap(),
        Cas::Ok
    );
    let task = tokio::spawn(async move { User::reindex_email(&b, &cipher()).await });
    assert_eq!(task.await.unwrap().unwrap(), all_indexed(1, 1));
}
