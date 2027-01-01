//! Destroying a database: what it takes to do it, what is left, and what the handles that are open
//! are told.

use super::LocalBackend;
use super::checkpoint::{
    PREFIX, another_checkpoint, forged, has_all, key as checkpoint_key, put_row, stored, with_checkpoint,
};
use super::commit::{WAIT, one, read, with_table};
use super::large::large;
use super::log::{Edit, HEADER, Record, key, next, opened, sealed};
use super::open::{create, id, open};
use super::outcomes::assert_not_stored;
use super::store::{Store, cipher, objects, put, redb};
use s3db::cipher::SALT_LEN;
use s3db::db::{Database, DatabaseId, NewDatabase, Options};
use s3db::{Backend, Cipher, ErrorKind, delete_prefix};
use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;
use std::sync::Arc;

const FORMAT: &str = "app/main/FORMAT";

/// What each of the two calls leaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Remains {
    Fence,
    Nothing,
}

pub const BOTH: [Remains; 2] = [Remains::Fence, Remains::Nothing];

/// What section 9.1 of the document says that ends a log.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Fence {
    requires: u32,
    database: ByteBuf,
    lsn: u64,
    id: ByteBuf,
    previous: ByteBuf,
}

/// And what takes the place of `FORMAT`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Destroyed {
    format: u32,
    database: ByteBuf,
    root: String,
    end: u64,
}

pub async fn destroy(backend: &Arc<dyn Backend>, id: DatabaseId, remains: Remains) -> anyhow::Result<()> {
    destroy_at(backend, cipher(), "app/main", id, remains).await
}

async fn destroy_at(
    backend: &Arc<dyn Backend>,
    cipher: Arc<Cipher>,
    root: &str,
    id: DatabaseId,
    remains: Remains,
) -> anyhow::Result<()> {
    let backend = Arc::clone(backend);
    match remains {
        Remains::Fence => Database::destroy(backend, cipher, root, id).await,
        Remains::Nothing => Database::destroy_leaving_nothing(backend, cipher, root, id).await,
    }
}

#[track_caller]
pub fn assert_destroyed<T>(result: anyhow::Result<T>) {
    let Err(error) = result else {
        panic!("it is still there");
    };
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(format!("{error:#}").contains("destroyed"), "{error:#}");
}

async fn decoded<T: serde::de::DeserializeOwned + Serialize>(backend: &dyn Backend, key: &str) -> T {
    let (body, _) = backend.get(key).await.unwrap();
    let plain = opened(key, &body);
    let found = rmp_serde::from_slice(&plain).unwrap();
    assert_eq!(
        plain,
        rmp_serde::to_vec_named(&found).unwrap(),
        "{key}: the documented encoding"
    );
    found
}

pub fn is_fence(key: &str, body: &[u8]) -> bool {
    let plain = opened(key, body);
    rmp_serde::from_slice::<Fence>(&plain).is_ok_and(|fence| fence.requires == 2)
}

/// Which positions have a remnant, and that all the others up to the last one have a fence.
pub async fn fenced(backend: &dyn Backend) -> (u64, u64) {
    let listed = backend.list_prefix("app/main/").await.unwrap();
    // One that couldn't be deleted by whoever put it to check a listing.
    let count = listed
        .iter()
        .filter(|(key, _)| !key.contains("s3db-listing-witness-"))
        .count() as u64
        - 1;
    let mut remnants = 0;
    for lsn in 1..=count {
        let (body, etag) = backend.get(&key(lsn)).await.unwrap();
        assert!(etag.is_some(), "position {lsn} is free");
        if body.starts_with(HEADER) {
            assert_eq!(remnants, lsn - 1, "a fence before a record");
            remnants = lsn;
            continue;
        }
        let fence: Fence = decoded(backend, &key(lsn)).await;
        assert_eq!(
            (fence.requires, fence.lsn, fence.previous.as_slice()),
            (2, lsn, [0; 32].as_slice())
        );
    }
    let gone: Destroyed = decoded(backend, FORMAT).await;
    assert_eq!((gone.format, gone.root.as_str()), (2, "app/main"));
    assert!(gone.end > remnants && gone.end <= count, "{gone:?}");
    (remnants, count)
}

#[tokio::test]
async fn nothing_of_the_rows_is_left_and_the_log_stays_taken() {
    let (_dir, backend, database) = with_checkpoint().await;
    database.commit(large("k", "big"), WAIT).await.unwrap();
    for other in [
        "app/main2",
        "app/mine/log/x",
        "app/main/log-of-mine",
        "app/main/sst/1760000000000-0123456789abcdef.sst",
    ] {
        put(backend.as_ref(), other, b"of the application").await;
    }
    destroy(&backend, database.id(), Remains::Fence).await.unwrap();
    for other in [
        "app/main/log-of-mine",
        "app/main/sst/1760000000000-0123456789abcdef.sst",
    ] {
        assert!(backend.delete(other).await.unwrap().ensure_complete().is_ok());
    }
    assert_eq!(fenced(backend.as_ref()).await, (8, 9));
    assert!(backend.get("app/main2").await.unwrap().1.is_some());
    assert!(backend.get("app/mine/log/x").await.unwrap().1.is_some());

    assert_destroyed(open(Arc::clone(&backend)).await);
    assert_destroyed(create(Arc::clone(&backend)).await);
    // Again it changes nothing, and the id can still be asked for.
    let before = objects(backend.as_ref()).await;
    let found = Database::id_at(backend.as_ref(), &cipher(), "app/main").await.unwrap();
    assert_eq!(found, database.id());
    destroy(&backend, found, Remains::Fence).await.unwrap();
    assert_eq!(objects(backend.as_ref()).await, before);

    // Its log is still not to be deleted by whoever doesn't mean to.
    let refused = delete_prefix(backend.as_ref(), "app/main/").await.unwrap_err();
    assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused);
    destroy(&backend, found, Remains::Nothing).await.unwrap();
    assert_eq!(backend.list_prefix("app/main/").await.unwrap(), []);
}

#[tokio::test]
async fn with_nothing_left_the_root_can_be_used_again() {
    let (_dir, backend, database) = with_checkpoint().await;
    let inner = NewDatabase::new(10).with_retention(10);
    let inner = Database::open_or_create(Arc::clone(&backend), cipher(), "app/main/in", inner, Options::default());
    let inner = inner.await.unwrap();
    inner.create_table("t", WAIT).await.unwrap();
    let id = database.id();
    drop(database);
    destroy(&backend, id, Remains::Nothing).await.unwrap();
    let left = backend.list_prefix("app/").await.unwrap();
    assert!(left.iter().all(|(key, _)| key.starts_with("app/main/in/")), "{left:?}");
    inner.create_table("u", WAIT).await.unwrap();

    let gone = destroy(&backend, id, Remains::Nothing).await.unwrap_err();
    assert_eq!(ErrorKind::of(&gone), ErrorKind::NotFound, "{gone:#}");
    let again = create(Arc::clone(&backend)).await.unwrap();
    assert_ne!(again.id(), id);
    again.create_table("t", WAIT).await.unwrap();
    // The confirmation was for the other one.
    let wrong = destroy(&backend, id, Remains::Nothing).await.unwrap_err();
    assert_eq!(ErrorKind::of(&wrong), ErrorKind::InvalidInput, "{wrong:#}");
    put_row(&open(backend).await.unwrap(), "k", "v").await;
}

#[tokio::test]
async fn nothing_changes_without_the_right_id_root_and_key() {
    let (_dir, backend, database) = with_checkpoint().await;
    put(backend.as_ref(), "app/other/FORMAT", b"an entry").await;
    put(backend.as_ref(), "app/entries/a.json", b"an entry").await;
    put(backend.as_ref(), "app/lost/ckpt/00000000000000000007", b"x").await;
    let before = objects(backend.as_ref()).await;
    let store = Store::over(&backend);
    let through: Arc<dyn Backend> = store.clone();
    let id = database.id();
    let other = DatabaseId::from_text("00112233445566778899aabbccddeeff");
    for remains in BOTH {
        for (root, id, kind) in [
            ("app/main", other, ErrorKind::InvalidInput),
            ("app", id, ErrorKind::NotFound),
            ("app/entries", id, ErrorKind::NotFound),
            ("app/none", id, ErrorKind::NotFound),
            ("app/main/", id, ErrorKind::InvalidInput),
            ("", id, ErrorKind::InvalidInput),
            ("app/main/log", id, ErrorKind::InvalidInput),
            ("app/other", id, ErrorKind::Corrupt),
            ("app/lost", id, ErrorKind::Corrupt),
        ] {
            let error = destroy_at(&through, cipher(), root, id, remains).await;
            let error = error.unwrap_err();
            assert_eq!(ErrorKind::of(&error), kind, "{root}: {error:#}");
            // Whoever has the wrong one isn't handed the right one.
            assert!(!format!("{error:#}").contains(&database.id().to_string()), "{error:#}");
        }
        let another = Arc::new(Cipher::derive("another passphrase", &[7; SALT_LEN]).unwrap());
        let error = destroy_at(&through, another, "app/main", id, remains).await;
        assert_eq!(ErrorKind::of(&error.unwrap_err()), ErrorKind::Corrupt);
    }
    assert_eq!(objects(backend.as_ref()).await, before);
    has_all(&open(backend).await.unwrap()).await;
}

trait FromText {
    fn from_text(text: &str) -> Self;
}

impl FromText for DatabaseId {
    fn from_text(text: &str) -> Self {
        text.parse().unwrap()
    }
}

#[tokio::test]
async fn an_id_is_read_back_as_it_is_shown() {
    let dir = tempfile::tempdir().unwrap();
    let database = create(redb(dir.path())).await.unwrap();
    let shown = database.id().to_string();
    assert_eq!(shown, id(&database));
    assert_eq!(DatabaseId::from_text(&shown.to_uppercase()), database.id());
    let signed = format!("+{}", &shown[1..]);
    for wrong in [
        "",
        "app/main",
        &shown[1..],
        &format!("{shown}0"),
        &signed,
        &format!(" {}", &shown[1..]),
    ] {
        let error = wrong.parse::<DatabaseId>().unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{wrong:?}");
    }
}

/// One that knows all of the log, one that is far behind, and one that never read any of it.
#[tokio::test(start_paused = true)]
async fn no_handle_commits_to_a_fenced_database() {
    for is_trimmed in [false, true] {
        let (_dir, backend, _) = with_table().await;
        let behind = open(Arc::clone(&backend)).await.unwrap();
        let database = open(Arc::clone(&backend)).await.unwrap();
        for value in ["1", "2", "3"] {
            put_row(&database, "k", value).await;
        }
        if is_trimmed {
            database.flush(WAIT).await.unwrap();
            database.checkpoint().await.unwrap();
            another_checkpoint(&database).await;
            assert_eq!(database.trim().await.unwrap(), 4);
        }
        let kept = database.snapshot();
        destroy(&backend, database.id(), Remains::Fence).await.unwrap();
        let before = objects(backend.as_ref()).await;

        for handle in [&database, &behind] {
            for _ in 0..2 {
                assert_not_stored(handle.commit(one("t", "k", "late"), WAIT).await, ErrorKind::Refused);
                assert_destroyed(handle.commit(one("t", "k", "late"), WAIT).await);
                assert_destroyed(handle.create_table("u", WAIT).await);
                assert_destroyed(handle.latest().await);
                assert_destroyed(handle.checkpoint().await);
            }
        }
        assert_eq!(objects(backend.as_ref()).await, before, "nothing was written");
        if !is_trimmed {
            assert_eq!(read(&kept, "t", "k").await.unwrap(), "3");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn rows_that_are_not_in_memory_are_told_to_be_destroyed() {
    let (_dir, backend, database) = with_table().await;
    database.commit(large("k", "big"), WAIT).await.unwrap();
    let snapshot = database.snapshot();
    destroy(&backend, database.id(), Remains::Fence).await.unwrap();
    assert_destroyed(snapshot.get("t", "k").await);
}

/// The last record of a database that nobody has written to is none.
#[tokio::test]
async fn an_empty_database_is_destroyed_too() {
    for remains in BOTH {
        let dir = tempfile::tempdir().unwrap();
        let backend = redb(dir.path());
        let database = create(Arc::clone(&backend)).await.unwrap();
        destroy(&backend, database.id(), remains).await.unwrap();
        match remains {
            Remains::Fence => {
                assert_eq!(fenced(backend.as_ref()).await, (0, 1));
                assert_destroyed(database.create_table("t", WAIT).await);
            }
            Remains::Nothing => assert_eq!(objects(backend.as_ref()).await, []),
        }
    }
}

pub async fn id_there(backend: &Arc<dyn Backend>) -> anyhow::Result<DatabaseId> {
    Database::id_at(backend.as_ref(), &cipher(), "app/main").await
}

async fn lose(backend: &Arc<dyn Backend>, keys: &[String]) {
    for key in keys {
        backend.delete(key).await.unwrap().ensure_complete().unwrap();
    }
}

/// Each object of the log says which database it is of.
#[tokio::test]
async fn a_database_without_format_goes_by_its_log() {
    let all: Vec<String> = (1..=8).map(key).collect();
    for (is_trimmed, lost) in [
        (false, &all[..0]),
        (false, &all[..3]),
        (false, &all[1..]),
        (true, &all[4..]),
    ] {
        for remains in BOTH {
            let (_dir, backend, database) = with_checkpoint().await;
            let id = database.id();
            if is_trimmed {
                another_checkpoint(&database).await;
                assert_eq!(database.trim().await.unwrap(), 4);
            }
            lose(&backend, lost).await;
            lose(&backend, &[FORMAT.to_string()]).await;
            assert_eq!(id_there(&backend).await.unwrap(), id);
            let before = objects(backend.as_ref()).await;
            let other = DatabaseId::from_text("00112233445566778899aabbccddeeff");
            let wrong = destroy(&backend, other, remains).await.unwrap_err();
            assert_eq!(ErrorKind::of(&wrong), ErrorKind::InvalidInput, "{wrong:#}");
            assert!(!format!("{wrong:#}").contains(&id.to_string()), "{wrong:#}");
            assert_eq!(objects(backend.as_ref()).await, before);

            destroy(&backend, id, remains).await.unwrap();
            if remains == Remains::Nothing {
                assert_eq!(objects(backend.as_ref()).await, []);
                create(backend).await.unwrap();
                continue;
            }
            assert_destroyed(open(Arc::clone(&backend)).await);
            assert_destroyed(create(Arc::clone(&backend)).await);
            assert_eq!(id_there(&backend).await.unwrap(), id);
            for lsn in 1..=8 {
                assert!(backend.get(&key(lsn)).await.unwrap().1.is_some(), "{lsn} is free");
            }
            assert_destroyed(database.commit(one("t", "k", "late"), WAIT).await);
            let left = backend.list_prefix("").await.unwrap();
            assert!(
                left.iter()
                    .all(|(key, _)| !key.contains("/sst/") && !key.contains("/ckpt/")),
                "{left:?}"
            );
        }
    }
}

/// Also what a call that came late left behind, wherever it is.
#[tokio::test]
async fn a_fence_alone_says_which_database_it_was() {
    let (_dir, backend, database) = with_checkpoint().await;
    let id = database.id();
    destroy(&backend, id, Remains::Fence).await.unwrap();
    let fence = backend.get(&key(8)).await.unwrap().0;
    destroy(&backend, id, Remains::Nothing).await.unwrap();
    put(backend.as_ref(), &key(8), &fence).await;
    assert_eq!(
        ErrorKind::of(&create(Arc::clone(&backend)).await.unwrap_err()),
        ErrorKind::Corrupt
    );
    assert_eq!(id_there(&backend).await.unwrap(), id);
    destroy(&backend, id, Remains::Nothing).await.unwrap();
    assert_eq!(objects(backend.as_ref()).await, []);
}

/// One object that doesn't say so, or that says something else, is enough.
#[tokio::test]
async fn what_is_left_without_format_has_to_agree() {
    let (_dir, backend, database) = with_checkpoint().await;
    let id = database.id();
    let mut record = next(backend.as_ref(), vec![], vec![Edit::Noop]).await;
    let mut checkpoint = stored(backend.as_ref(), 7).await;
    lose(&backend, &[FORMAT.to_string()]).await;

    let copied = backend.get(&key(3)).await.unwrap().0;
    let of_newer = sealed(
        &key(8),
        &Record {
            requires: 3,
            ..record.clone()
        },
    );
    record.database = ByteBuf::from([3; 16]);
    let of_another = sealed(&key(8), &record);
    checkpoint.applied = 9;
    checkpoint.database = ByteBuf::from([3; 16]);
    let checkpoint = forged(9, &checkpoint);
    let far = key(9_000_000_000_000_000);
    for (what, at, body, kind) in [
        ("another", key(8), of_another, ErrorKind::Corrupt),
        ("damaged", key(8), b"a record".to_vec(), ErrorKind::Corrupt),
        ("copied", key(8), copied, ErrorKind::Corrupt),
        ("newer", key(8), of_newer, ErrorKind::Config),
        ("stray", far, b"x".to_vec(), ErrorKind::Corrupt),
        ("checkpoint", checkpoint_key(9), checkpoint, ErrorKind::Corrupt),
        (
            "damaged checkpoint",
            checkpoint_key(9),
            b"x".to_vec(),
            ErrorKind::Corrupt,
        ),
    ] {
        put(backend.as_ref(), &at, &body).await;
        let before = objects(backend.as_ref()).await;
        let error = id_there(&backend).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), kind, "{what}: {error:#}");
        assert!(format!("{error:#}").contains(&at), "{what}: {error:#}");
        for remains in BOTH {
            let error = destroy(&backend, id, remains).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), kind, "{what}: {error:#}");
        }
        assert_eq!(objects(backend.as_ref()).await, before, "{what}");
        lose(&backend, &[at]).await;
    }
}

/// What a handle that was left open stores after everything was deleted, or what a lifecycle rule left: neither
/// `FORMAT` nor the log.
async fn without_log(is_kept: fn(&str) -> bool) -> (tempfile::TempDir, Arc<dyn Backend>, Database) {
    let (dir, backend, database) = with_checkpoint().await;
    assert!(database.flush(WAIT).await.unwrap());
    let all = backend.list_prefix("app/main/").await.unwrap().into_iter();
    let lost: Vec<String> = all.map(|(key, _)| key).filter(|key| !is_kept(key)).collect();
    lose(&backend, &lost).await;
    assert!(!objects(backend.as_ref()).await.is_empty());
    (dir, backend, database)
}

/// Checkpoints and SSTs say which database they are of too.
#[tokio::test]
async fn a_database_without_format_nor_log_goes_by_what_is_left() {
    let kinds: [fn(&str) -> bool; 3] = [
        |key| key.contains("/ckpt/"),
        |key| key.contains("/sst/"),
        |key| key.contains("/ckpt/") || key.contains("/sst/"),
    ];
    for is_kept in kinds {
        for remains in BOTH {
            let (_dir, backend, database) = without_log(is_kept).await;
            let id = database.id();
            let before = objects(backend.as_ref()).await;
            let kept: Vec<_> = before.iter().map(|(key, ..)| key).collect();
            assert_eq!(
                ErrorKind::of(&create(Arc::clone(&backend)).await.unwrap_err()),
                ErrorKind::Corrupt
            );
            assert_eq!(id_there(&backend).await.unwrap(), id, "{kept:?}");
            let other = DatabaseId::from_text("00112233445566778899aabbccddeeff");
            let wrong = destroy(&backend, other, remains).await.unwrap_err();
            assert_eq!(ErrorKind::of(&wrong), ErrorKind::InvalidInput, "{wrong:#}");
            assert_eq!(objects(backend.as_ref()).await, before);

            // The last commit was the flush, after all that is left.
            let last = database.snapshot().lsn();
            destroy(&backend, id, remains).await.unwrap();
            if remains == Remains::Nothing {
                assert_eq!(objects(backend.as_ref()).await, [], "{kept:?}");
                create(backend).await.unwrap();
                continue;
            }
            assert_destroyed(open(Arc::clone(&backend)).await);
            let (remnants, fences) = fenced(backend.as_ref()).await;
            assert_eq!(remnants, 0);
            // One right after the last thing that is left, which is where the flush was.
            assert_eq!(fences, last, "{kept:?}");
        }
    }
}

/// Nobody who knew the log up to the last thing that is left can go on.
#[tokio::test]
async fn a_handle_does_not_commit_past_the_last_sst_that_is_left() {
    let (_dir, backend, database) = with_table().await;
    // A large batch is stored before the record that names it, by whoever knows the log up to there.
    for value in ["1", "2"] {
        database.commit(large("k", value), WAIT).await.unwrap();
    }
    let behind = open(Arc::clone(&backend)).await.unwrap();
    database.commit(large("k", "3"), WAIT).await.unwrap();
    let all = backend.list_prefix("app/main/").await.unwrap().into_iter();
    let lost = all.map(|(key, _)| key).filter(|key| !key.contains("/sst/"));
    lose(&backend, &lost.collect::<Vec<_>>()).await;
    destroy(&backend, database.id(), Remains::Fence).await.unwrap();
    assert_destroyed(behind.commit(one("t", "k", "late"), WAIT).await);
}

/// Without a log every one of them has to say so: there may be some of two databases.
#[tokio::test]
async fn what_is_left_without_format_nor_log_has_to_agree() {
    let (_dir, backend, database) = without_log(|key| key.contains("/ckpt/") || key.contains("/sst/")).await;
    let id = database.id();
    let mut checkpoint = stored(backend.as_ref(), 7).await;
    let copied = backend.get(&checkpoint_key(7)).await.unwrap().0;
    checkpoint.applied = 9;
    checkpoint.database = ByteBuf::from([3; 16]);
    let of_another = forged(9, &checkpoint);
    let name = "00000000000000000009-0123456789abcdef0123456789abcdef";
    let (sst, blob) = (format!("app/main/sst/{name}.sst"), format!("app/main/blob/{name}"));
    let healthy = backend.list_prefix("app/main/sst/").await.unwrap().remove(0).0;
    let healthy = backend.get(&healthy).await.unwrap().0;
    for (what, at, body) in [
        ("another", checkpoint_key(9), of_another),
        ("copied", checkpoint_key(9), copied),
        ("damaged", checkpoint_key(9), b"x".to_vec()),
        ("short sst", sst.clone(), b"x".to_vec()),
        ("damaged sst", sst.clone(), vec![b'x'; 200]),
        ("empty sst", sst.clone(), vec![0; 200]),
        ("copied sst", sst, healthy),
        ("blob", blob, b"x".to_vec()),
    ] {
        put(backend.as_ref(), &at, &body).await;
        let before = objects(backend.as_ref()).await;
        let error = id_there(&backend).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}: {error:#}");
        assert!(format!("{error:#}").contains(&at), "{what}: {error:#}");
        for remains in BOTH {
            let error = destroy(&backend, id, remains).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}: {error:#}");
        }
        assert_eq!(objects(backend.as_ref()).await, before, "{what}");
        lose(&backend, &[at]).await;
    }
    destroy(&backend, id, Remains::Nothing).await.unwrap();
    assert_eq!(objects(backend.as_ref()).await, []);
}

/// It can't be opened, and the remnant of a record would need what can't be read.
#[tokio::test]
async fn a_damaged_database_can_only_go_whole() {
    let (_dir, backend, database) = with_checkpoint().await;
    let id = database.id();
    backend.delete(&key(3)).await.unwrap().ensure_complete().unwrap();
    put(backend.as_ref(), &key(3), b"not a record").await;
    let error = destroy(&backend, id, Remains::Fence).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert!(
        format!("{error:#}").contains("Database::destroy_leaving_nothing"),
        "{error:#}"
    );
    assert_destroyed(open(Arc::clone(&backend)).await);
    assert_destroyed(database.commit(one("t", "k", "v"), WAIT).await);
    destroy(&backend, id, Remains::Nothing).await.unwrap();
    assert_eq!(objects(backend.as_ref()).await, []);
}

/// A position that was lost gets a fence, as there is nothing to make a remnant of.
#[tokio::test]
async fn a_database_that_lost_records_is_destroyed() {
    for lost in [&[1][..], &[3], &[6, 7], &[1, 2, 3, 4, 5, 6, 7]] {
        for remains in BOTH {
            let (_dir, backend, database) = with_checkpoint().await;
            for lsn in lost {
                backend.delete(&key(*lsn)).await.unwrap().ensure_complete().unwrap();
            }
            destroy(&backend, database.id(), remains).await.unwrap();
            if remains == Remains::Nothing {
                assert_eq!(objects(backend.as_ref()).await, [], "{lost:?}");
                continue;
            }
            assert_destroyed(open(Arc::clone(&backend)).await);
            for lsn in lost {
                let (body, etag) = backend.get(&key(*lsn)).await.unwrap();
                assert!(etag.is_some() && is_fence(&key(*lsn), &body), "{lost:?} {lsn}");
            }
            // Whoever knows the whole log can't go on, whatever is missing in it: if that is all of it, the
            // checkpoint says how far it went.
            assert_destroyed(database.commit(one("t", "k", "v"), WAIT).await);
        }
    }
}

/// More than one request can delete, and than one directory of the log has.
#[tokio::test]
async fn a_long_log_is_deleted_whole() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let database = create(Arc::clone(&backend)).await.unwrap();
    let gone = Destroyed {
        format: 2,
        database: ByteBuf::from(
            database
                .id()
                .to_string()
                .as_bytes()
                .chunks(2)
                .map(hex)
                .collect::<Vec<u8>>(),
        ),
        root: "app/main".to_string(),
        end: 10_050,
    };
    let (_, etag) = backend.get(FORMAT).await.unwrap();
    let body = sealed(FORMAT, &gone);
    assert_eq!(
        backend.put_cas(FORMAT, body, etag.as_deref()).await.unwrap(),
        s3db::Cas::Ok
    );
    for lsn in [1, 2, 1001, 1002, 9999, 10_000, 10_050, 10_051] {
        put(backend.as_ref(), &key(lsn), b"a record").await;
    }
    destroy(&backend, database.id(), Remains::Nothing).await.unwrap();
    assert_eq!(objects(backend.as_ref()).await, []);
}

fn hex(digits: &[u8]) -> u8 {
    u8::from_str_radix(std::str::from_utf8(digits).unwrap(), 16).unwrap()
}

/// What a handle was storing when the database was destroyed goes with another call.
#[tokio::test]
async fn what_arrives_late_goes_with_another_call() {
    let (_dir, backend, database) = with_checkpoint().await;
    destroy(&backend, database.id(), Remains::Fence).await.unwrap();
    put(backend.as_ref(), &checkpoint_key(7), b"late").await;
    let upload = "app/main/sst/00000000000000000001-0123456789abcdef0123456789abcdef.sst";
    put(backend.as_ref(), upload, b"late").await;
    assert_destroyed(open(Arc::clone(&backend)).await);
    destroy(&backend, database.id(), Remains::Fence).await.unwrap();
    assert_eq!(backend.list_prefix(PREFIX).await.unwrap(), []);
    assert_eq!(fenced(backend.as_ref()).await, (7, 8));
}

not_over_ballots! {
    "about the files engine",
#[tokio::test]
#[allow(deprecated)]
async fn the_files_engine_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let params = s3db::LocalParams::new(dir.path().to_string_lossy().into_owned(), s3db::LocalEngine::Files);
    let backend: Arc<dyn Backend> = Arc::new(LocalBackend::new(&params));
    let id = DatabaseId::from_text("00112233445566778899aabbccddeeff");
    let error = destroy(&backend, id, Remains::Fence).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
}
}
