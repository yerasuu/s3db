//! Making a database of its own out of a copy, section 9.2 of `docs/s3db-commit-log.md`: what it has, and that neither
//! the copy nor its original has anything to do with it. The clock is paused.

use super::bucket::Memory;
use super::checkpoint::overwrite;
use super::commit::{WAIT, one};
use super::large::large;
use super::store::{cipher, objects, put};
use s3db::cipher::SALT_LEN;
use s3db::db::{Batch, Database, DatabaseId, NewDatabase, Options, Unknown, Version};
use s3db::{Backend, Cipher, ErrorKind};
use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub const ORIGINAL: &str = "app/main";
pub const COPY: &str = "app/copy";
pub const NEW: &str = "app/new";
const KEYS: [&str; 7] = ["big", "deleted", "first", "flushed", "last", "large", "never"];

/// What the log of the original has by the time that it is copied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Has {
    /// `FORMAT` alone.
    Nothing,
    /// Records, none of which was flushed.
    Records,
    /// Everything there can be: trimmed records, others that are flushed and weren't trimmed, two checkpoints, and
    /// records after them, with rows and with an object of their own.
    All,
}

pub const EACH: [Has; 3] = [Has::Nothing, Has::Records, Has::All];

pub async fn open_at(backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>, root: &str) -> anyhow::Result<Database> {
    Database::open(Arc::clone(backend), Arc::clone(cipher), root, Options::default()).await
}

pub async fn adopt(backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>) -> anyhow::Result<DatabaseId> {
    Database::adopt(Arc::clone(backend), Arc::clone(cipher), NEW, COPY, ORIGINAL).await
}

async fn delete(database: &Database, key: &str) {
    let mut batch = Batch::new();
    batch.delete("t", key);
    database.commit(batch, WAIT).await.unwrap();
}

pub async fn original(backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>, has: Has) -> Database {
    let new = NewDatabase::new(1000).with_retention(100);
    let (shared, options) = (Arc::clone(backend), Options::default());
    let database = Database::open_or_create(shared, Arc::clone(cipher), ORIGINAL, new, options);
    let database = database.await.unwrap();
    if has == Has::Nothing {
        return database;
    }
    database.create_table("t", WAIT).await.unwrap();
    database.commit(one("t", "first", "1"), WAIT).await.unwrap();
    database.commit(one("t", "deleted", "1"), WAIT).await.unwrap();
    if has == Has::All {
        for value in ["old", "new"] {
            database.commit(one("t", "flushed", value), WAIT).await.unwrap();
            database.commit(large("big", value), WAIT).await.unwrap();
            assert!(database.flush(WAIT).await.unwrap());
            database.checkpoint().await.unwrap();
            database.trim().await.unwrap();
        }
        database.create_table("another", WAIT).await.unwrap();
        database.commit(one("another", "k", "v"), WAIT).await.unwrap();
    }
    delete(&database, "deleted").await;
    database.commit(large("large", "1"), WAIT).await.unwrap();
    database.commit(one("t", "last", "1"), WAIT).await.unwrap();
    database
}

/// Copies what is below `root` to below `to` in `target`, as the tools of a store do.
pub async fn copy(backend: &dyn Backend, root: &str, target: &dyn Backend, to: &str) {
    for (key, body, _) in objects(backend).await {
        if let Some(rest) = key.strip_prefix(root).filter(|rest| rest.starts_with('/')) {
            put(target, &format!("{to}{rest}"), &body).await;
        }
    }
}

/// A bucket with an original and a copy of it at another root.
pub async fn copied(cipher: &Arc<Cipher>, has: Has) -> (Arc<dyn Backend>, Database) {
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    let database = original(&backend, cipher, has).await;
    copy(backend.as_ref(), ORIGINAL, backend.as_ref(), COPY).await;
    (backend, database)
}

/// Every row there may be of the table `t`, with its version, and the position that they are of.
pub type Contents = (u64, Vec<Option<(Vec<u8>, Version)>>);

pub async fn contents(database: &Database) -> Contents {
    let snapshot = database.snapshot();
    let mut rows = Vec::new();
    for key in KEYS {
        let row = match snapshot.get("t", key).await {
            Err(error) if ErrorKind::of(&error) == ErrorKind::NotFound => None,
            row => row.unwrap(),
        };
        rows.push(row.map(|row| (row.value, row.version)));
    }
    (snapshot.lsn(), rows)
}

/// All that isn't the new database.
pub async fn others(backend: &dyn Backend) -> Vec<(String, Vec<u8>, Option<String>)> {
    let mut all = objects(backend).await;
    all.retain(|(key, ..)| !key.starts_with(&format!("{NEW}/")));
    all
}

#[track_caller]
fn assert_kind<T>(result: anyhow::Result<T>, kind: ErrorKind) -> String {
    let Err(error) = result else {
        panic!("it went well");
    };
    assert_eq!(ErrorKind::of(&error), kind, "{error:#}");
    format!("{error:#}")
}

/// Uses `database` for all that one is used for.
async fn goes_on(database: &Database, backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>, root: &str, value: &str) {
    database.create_table("t", WAIT).await.unwrap();
    database.commit(one("t", "first", value), WAIT).await.unwrap();
    database.commit(large("big", value), WAIT).await.unwrap();
    for _ in 0..2 {
        assert!(database.flush(WAIT).await.unwrap());
        database.checkpoint().await.unwrap();
        database.trim().await.unwrap();
        database.commit(one("t", "last", value), WAIT).await.unwrap();
    }
    let reopened = open_at(backend, cipher, root).await.unwrap();
    assert_eq!(contents(&reopened).await, contents(database).await);
    let read = reopened.snapshot().get("t", "first").await.unwrap().unwrap();
    assert_eq!(read.value, value.as_bytes());
}

#[tokio::test(start_paused = true)]
async fn a_copy_becomes_a_database_of_its_own() {
    for cipher in [cipher(), Arc::new(Cipher::disabled())] {
        for has in EACH {
            let (backend, database) = copied(&cipher, has).await;
            let before = objects(backend.as_ref()).await;
            let (lsn, rows) = contents(&database).await;

            let id = adopt(&backend, &cipher).await.unwrap();
            assert_ne!(id, database.id());
            assert_eq!(others(backend.as_ref()).await, before, "{has:?}");
            let new = open_at(&backend, &cipher, NEW).await.unwrap();
            assert_eq!(new.id(), id);
            let (at, found) = contents(&new).await;
            assert_eq!(found, rows, "{has:?}");
            // The one more is for the second checkpoint.
            assert_eq!(at, lsn + u64::from(has == Has::All));

            // Asking again is fine, as the answer may have been lost.
            let whole = objects(backend.as_ref()).await;
            assert_eq!(adopt(&backend, &cipher).await.unwrap(), id);
            assert_eq!(objects(backend.as_ref()).await, whole);

            // Neither knows of what the other does.
            goes_on(&new, &backend, &cipher, NEW, "new").await;
            assert_eq!(others(backend.as_ref()).await, before, "{has:?}");
            let adopted = contents(&new).await;
            goes_on(&database, &backend, &cipher, ORIGINAL, "original").await;
            let reopened = open_at(&backend, &cipher, NEW).await.unwrap();
            assert_eq!(contents(&reopened).await, adopted);
        }
    }
}

/// As with a backup in another bucket, where it can be at the root that it was made of.
#[tokio::test(start_paused = true)]
async fn a_copy_at_the_same_root_of_another_bucket_is_adopted_too() {
    let cipher = cipher();
    let source: Arc<dyn Backend> = Arc::new(Memory::default());
    let database = original(&source, &cipher, Has::All).await;
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    copy(source.as_ref(), ORIGINAL, backend.as_ref(), ORIGINAL).await;
    // Somebody took it for the original, and has it open.
    let old = open_at(&backend, &cipher, ORIGINAL).await.unwrap();

    let adopt = || Database::adopt(Arc::clone(&backend), Arc::clone(&cipher), NEW, ORIGINAL, ORIGINAL);
    let id = adopt().await.unwrap();
    let new = open_at(&backend, &cipher, NEW).await.unwrap();
    let adopted = contents(&new).await;
    assert_eq!(adopted.1, contents(&database).await.1);

    // What they write goes to the copy, and never to the new one.
    old.commit(one("t", "first", "late"), WAIT).await.unwrap();
    old.flush(WAIT).await.unwrap();
    assert_eq!(contents(&new).await, adopted);
    assert_eq!(new.latest().await.unwrap().lsn(), adopted.0);
    let reopened = open_at(&backend, &cipher, NEW).await.unwrap();
    assert_eq!(contents(&reopened).await, adopted);
    // And by now it isn't what the new one was made of.
    let text = assert_kind(adopt().await, ErrorKind::Refused);
    assert!(text.contains(&id.to_string()), "{text}");

    // Once it is destroyed they can't write anywhere.
    let destroyed = Database::destroy(Arc::clone(&backend), Arc::clone(&cipher), ORIGINAL, old.id());
    destroyed.await.unwrap();
    assert_kind(old.commit(one("t", "first", "later"), WAIT).await, ErrorKind::Refused);
    let reopened = open_at(&backend, &cipher, NEW).await.unwrap();
    assert_eq!(contents(&reopened).await, adopted);
}

/// Then it is the original that is only read.
#[tokio::test(start_paused = true)]
async fn the_original_by_mistake_is_not_changed() {
    let cipher = cipher();
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    let database = original(&backend, &cipher, Has::All).await;
    let before = objects(backend.as_ref()).await;
    let adopt = |root| Database::adopt(Arc::clone(&backend), Arc::clone(&cipher), root, ORIGINAL, ORIGINAL);
    assert_kind(adopt(ORIGINAL).await, ErrorKind::InvalidInput);
    assert_eq!(objects(backend.as_ref()).await, before);
    let id = adopt(NEW).await.unwrap();
    assert_ne!(id, database.id());
    assert_eq!(others(backend.as_ref()).await, before);
    database.commit(one("t", "last", "2"), WAIT).await.unwrap();
    assert_eq!(open_at(&backend, &cipher, ORIGINAL).await.unwrap().id(), database.id());
}

/// Nothing is written then.
#[tokio::test(start_paused = true)]
async fn what_can_not_be_adopted_is_refused() {
    let (cipher, other) = (cipher(), Arc::new(Cipher::derive("another", &[7; SALT_LEN]).unwrap()));
    let (backend, database) = copied(&cipher, Has::All).await;
    let new = NewDatabase::new(1000);
    let (shared, options) = (Arc::clone(&backend), Options::default());
    let taken = Database::open_or_create(shared, Arc::clone(&cipher), "app/taken", new, options);
    drop(taken.await.unwrap());
    copy(backend.as_ref(), "app/taken", backend.as_ref(), "app/gone").await;
    put(backend.as_ref(), "app/lost/log/0000000000000000/0001", b"a record").await;
    put(backend.as_ref(), "app/entry", b"of the application").await;
    let before = objects(backend.as_ref()).await;
    for (cipher, root, copy, from, kind) in [
        (&cipher, COPY, COPY, ORIGINAL, ErrorKind::InvalidInput),
        // Whoever still has the original open would write to it.
        (&cipher, ORIGINAL, COPY, ORIGINAL, ErrorKind::InvalidInput),
        (&cipher, "app/log/x", COPY, ORIGINAL, ErrorKind::InvalidInput),
        (&cipher, NEW, "a.b", ORIGINAL, ErrorKind::InvalidInput),
        (&cipher, NEW, COPY, "", ErrorKind::InvalidInput),
        (&cipher, NEW, "app/nothing", ORIGINAL, ErrorKind::NotFound),
        (&cipher, NEW, COPY, "app/other", ErrorKind::Corrupt),
        (&cipher, NEW, COPY, COPY, ErrorKind::Corrupt),
        (&other, NEW, COPY, ORIGINAL, ErrorKind::Corrupt),
        (&cipher, "app/taken", COPY, ORIGINAL, ErrorKind::Refused),
        (&cipher, "app/lost", COPY, ORIGINAL, ErrorKind::Corrupt),
        (&cipher, "app/entry/new", COPY, ORIGINAL, ErrorKind::Refused),
    ] {
        let adopted = Database::adopt(Arc::clone(&backend), Arc::clone(cipher), root, copy, from);
        assert_kind(adopted.await, kind);
        assert_eq!(objects(backend.as_ref()).await, before, "{root}, {copy}, {from}");
    }

    let destroy = Database::destroy(Arc::clone(&backend), Arc::clone(&cipher), ORIGINAL, database.id());
    destroy.await.unwrap();
    let before = objects(backend.as_ref()).await;
    let adopt = |copy| Database::adopt(Arc::clone(&backend), Arc::clone(&cipher), NEW, copy, ORIGINAL);
    let text = assert_kind(adopt(ORIGINAL).await, ErrorKind::Refused);
    assert!(text.contains("destroyed"), "{text}");
    assert_eq!(objects(backend.as_ref()).await, before);
    // The copy doesn't need the original.
    adopt(COPY).await.unwrap();
}

/// A tool that was cut short, or a lifecycle rule. What isn't needed can be missing.
#[tokio::test(start_paused = true)]
async fn a_copy_that_lacks_anything_is_not_adopted() {
    for cipher in [cipher(), Arc::new(Cipher::disabled())] {
        for has in EACH {
            let (backend, database) = copied(&cipher, has).await;
            let (_, rows) = contents(&database).await;
            let mut refused = 0;
            let mut whole = objects(backend.as_ref()).await;
            whole.retain(|(key, ..)| key.starts_with(COPY));
            for (lost, body, _) in &whole {
                let _ = backend.delete(lost).await.unwrap();
                let before = objects(backend.as_ref()).await;
                match adopt(&backend, &cipher).await {
                    Ok(id) => {
                        let new = open_at(&backend, &cipher, NEW).await.unwrap();
                        // The last records of a log leave no trace, as for whoever opens the copy as it is.
                        let is_last = contents(&new).await.1 != rows;
                        assert!(!is_last || lost.contains("/log/"), "{lost}");
                        let destroy = Database::destroy_leaving_nothing;
                        destroy(Arc::clone(&backend), Arc::clone(&cipher), NEW, id)
                            .await
                            .unwrap();
                    }
                    Err(error) => {
                        assert!(
                            [ErrorKind::Corrupt, ErrorKind::NotFound].contains(&ErrorKind::of(&error)),
                            "{lost}: {error:#}"
                        );
                        refused += 1;
                    }
                }
                assert_eq!(objects(backend.as_ref()).await, before, "{lost}");
                put(backend.as_ref(), lost, body).await;
            }
            let least = match has {
                Has::Nothing => 1,
                Has::Records => whole.len() - 1,
                // An older checkpoint, the objects that were replaced and the last record.
                Has::All => whole.len() - 6,
            };
            assert!(refused >= least, "{refused} of {}, {has:?}", whole.len());
        }
    }
}

/// Every byte of a row is looked at, though that is after the new database was begun.
#[tokio::test(start_paused = true)]
async fn a_copy_with_damaged_rows_is_not_adopted() {
    let cipher = Arc::new(Cipher::disabled());
    let (backend, database) = copied(&cipher, Has::All).await;
    let (_, rows) = contents(&database).await;
    let mut ssts = objects(backend.as_ref()).await;
    ssts.retain(|(key, ..)| key.starts_with(&format!("{COPY}/sst/")));
    let mut refused = 0;
    for (key, sound, _) in &ssts {
        for at in [10, sound.len() / 3] {
            let mut damaged = sound.clone();
            damaged[at] ^= 1;
            overwrite(backend.as_ref(), key, damaged).await;
            let adopted = adopt(&backend, &cipher).await;
            overwrite(backend.as_ref(), key, sound.clone()).await;
            if let Err(error) = adopted {
                assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
                assert!(format!("{error:#}").contains(&key[COPY.len()..]), "{error:#}");
                assert!(open_at(&backend, &cipher, NEW).await.is_err());
                refused += 1;
                // With it put right, it goes on.
                adopt(&backend, &cipher).await.unwrap();
            }
            let new = open_at(&backend, &cipher, NEW).await.unwrap();
            assert_eq!(contents(&new).await.1, rows);
            let destroy = Database::destroy_leaving_nothing;
            destroy(Arc::clone(&backend), Arc::clone(&cipher), NEW, new.id())
                .await
                .unwrap();
        }
    }
    // Of the two flushes, and of the large commit after them. The others were replaced.
    assert_eq!((refused, ssts.len()), (2 * 3, 5));
}

/// Whoever had no answer from the original can ask the new one, if it was flushed by then. What isn't known is never
/// a no.
#[tokio::test(start_paused = true)]
async fn what_became_of_a_commit_of_the_original_is_still_known() {
    #[derive(Deserialize)]
    struct Named {
        id: ByteBuf,
    }
    let cipher = cipher();
    let (backend, database) = copied(&cipher, Has::Records).await;
    let mut sent = Vec::new();
    for lsn in 1..=3 {
        let key = format!("{ORIGINAL}/log/{:016}/{lsn:04}", 0);
        let (stored, _) = backend.get(&key).await.unwrap();
        let plain = cipher.open(&key, super::log::undigested(&stored)).unwrap();
        let Named { id } = rmp_serde::from_slice(&plain).unwrap();
        sent.push(Unknown::new(
            lsn,
            id.into_vec().try_into().unwrap(),
            Sha256::digest(&stored).into(),
        ));
    }
    adopt(&backend, &cipher).await.unwrap();
    let new = open_at(&backend, &cipher, NEW).await.unwrap();
    for unknown in &sent {
        let error = new.settle(unknown, WAIT).await.unwrap_err();
        assert_eq!(error.downcast_ref::<Unknown>(), Some(unknown), "{error:#}");
    }

    assert!(database.flush(WAIT).await.unwrap());
    copy(backend.as_ref(), ORIGINAL, backend.as_ref(), "app/flushed").await;
    let adopted = Database::adopt(
        Arc::clone(&backend),
        Arc::clone(&cipher),
        "app/2",
        "app/flushed",
        ORIGINAL,
    );
    adopted.await.unwrap();
    let new = open_at(&backend, &cipher, "app/2").await.unwrap();
    for unknown in &sent {
        assert!(new.settle(unknown, WAIT).await.unwrap());
        let other = Unknown::new(unknown.lsn(), [7; 16], unknown.digest());
        assert!(!new.settle(&other, WAIT).await.unwrap());
    }
}

/// `FORMAT` as section 4.6 of the document has it.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Format {
    format: u32,
    database: ByteBuf,
    root: String,
    key_window: u64,
    retention: u64,
    origin: Origin,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Origin {
    database: ByteBuf,
    lsn: u64,
    digest: ByteBuf,
}

#[tokio::test(start_paused = true)]
async fn format_says_what_it_was_made_of() {
    let cipher = cipher();
    let (backend, database) = copied(&cipher, Has::Records).await;
    let key = format!("{NEW}/FORMAT");
    adopt(&backend, &cipher).await.unwrap();
    let (stored, etag) = backend.get(&key).await.unwrap();
    let plain = cipher.open(&key, super::log::undigested(&stored)).unwrap();
    let mut format: Format = rmp_serde::from_slice(&plain).unwrap();
    assert_eq!(plain, rmp_serde::to_vec_named(&format).unwrap());
    assert_eq!((format.format, format.root.as_str()), (1, NEW));
    assert_eq!((format.key_window, format.retention), (1000, 100));
    let hex = |bytes: &[u8]| bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    assert_eq!(hex(&format.origin.database), database.id().to_string());
    let last = format!("{ORIGINAL}/log/{:016}/{:04}", 0, database.snapshot().lsn());
    assert_eq!(format.origin.lsn, database.snapshot().lsn());
    let (last, _) = backend.get(&last).await.unwrap();
    assert_eq!(format.origin.digest, Sha256::digest(&last).as_slice());

    // Until it is whole.
    format.format = 3;
    let sealed = cipher.seal(
        &key,
        &rmp_serde::to_vec_named(&format).unwrap(),
        s3db::CompressionStrategy::None,
    );
    let body = super::log::digested(sealed.unwrap());
    let put = backend.put_cas(&key, body, etag.as_deref());
    assert_eq!(put.await.unwrap(), s3db::Cas::Ok);
    let id = Database::id_at(backend.as_ref(), &cipher, NEW).await.unwrap();
    assert_eq!(id.to_string(), hex(&format.database));
    let text = assert_kind(open_at(&backend, &cipher, NEW).await, ErrorKind::Refused);
    assert!(text.contains("Database::adopt"), "{text}");
    let new = NewDatabase::new(1);
    let created = Database::open_or_create(Arc::clone(&backend), cipher.clone(), NEW, new, Options::default());
    assert_kind(created.await, ErrorKind::Refused);
    assert_eq!(adopt(&backend, &cipher).await.unwrap(), id);
    open_at(&backend, &cipher, NEW).await.unwrap();
}
