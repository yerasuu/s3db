//! Without encryption any byte opens, so only the digest that an object ends with tells that one of it changed.
//! What it says of a checkpoint is in `damaged_checkpoints`. The clock is paused.

use super::bucket::Memory;
use super::checkpoint::{has_all, overwrite, write_checkpoint};
use super::commit::{WAIT, one};
use super::damaged_checkpoints::open_unencrypted;
use super::flush::insert;
use super::log::{HEADER, Record, key, undigested};
use super::store::{objects, put};
use s3db::db::{Database, NewDatabase, Options, Unknown};
use s3db::{Backend, Cipher, ErrorKind};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const FORMAT: &str = "app/main/FORMAT";

async fn open(backend: &Arc<dyn Backend>) -> anyhow::Result<Database> {
    let cipher = Arc::new(Cipher::disabled());
    Database::open(Arc::clone(backend), cipher, "app/main", Options::default()).await
}

/// `sound` with each of its bytes altered in turn.
fn alterations(sound: &[u8]) -> impl Iterator<Item = (usize, Vec<u8>)> {
    (0..sound.len()).map(|at| {
        let mut altered = sound.to_vec();
        altered[at] ^= 1;
        (at, altered)
    })
}

/// Another window would have each process forget other keys, and another identifier would leave it without its log.
#[tokio::test(start_paused = true)]
async fn no_byte_of_a_format_changes_unseen() {
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    let id = open_unencrypted(&backend).await.id();
    for is_destroyed in [false, true] {
        if is_destroyed {
            let (backend, cipher) = (Arc::clone(&backend), Arc::new(Cipher::disabled()));
            Database::destroy(backend, cipher, "app/main", id).await.unwrap();
        }
        let (sound, _) = backend.get(FORMAT).await.unwrap();
        for (at, altered) in alterations(&sound) {
            overwrite(backend.as_ref(), FORMAT, altered.clone()).await;
            let error = open(&backend).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "byte {at}: {error:#}");
            assert!(backend.get(FORMAT).await.unwrap().0 == altered, "byte {at}");
        }
        overwrite(backend.as_ref(), FORMAT, sound).await;
        assert_eq!(open(&backend).await.is_err(), is_destroyed);
    }
}

/// A handle on the copy and one on the original would each commit to a log of its own, of what both take for the
/// same database. With encryption the copy doesn't open either, as each object is sealed under its key.
#[tokio::test(start_paused = true)]
async fn a_copy_at_another_root_is_told_from_the_original() {
    let plain = || Arc::new(Cipher::disabled());
    for is_destroyed in [false, true] {
        let backend: Arc<dyn Backend> = Arc::new(Memory::default());
        let database = open_unencrypted(&backend).await;
        database.create_table("t", WAIT).await.unwrap();
        write_checkpoint(&database).await;
        if is_destroyed {
            let destroyed = Database::destroy(Arc::clone(&backend), plain(), "app/main", database.id());
            destroyed.await.unwrap();
        }
        let elsewhere: Arc<dyn Backend> = Arc::new(Memory::default());
        for (key, body, _) in objects(backend.as_ref()).await {
            put(elsewhere.as_ref(), &key, &body).await;
            put(backend.as_ref(), &key.replacen("app/main/", "app/copy/", 1), &body).await;
        }
        let before = objects(backend.as_ref()).await;

        let shared = || Arc::clone(&backend);
        let (root, id, options) = ("app/copy", database.id(), Options::default);
        let new = NewDatabase::new(1000).with_retention(100);
        for result in [
            Database::open(shared(), plain(), root, options()).await.map(drop),
            Database::open_or_create(shared(), plain(), root, new, options())
                .await
                .map(drop),
            Database::id_at(backend.as_ref(), &plain(), root).await.map(drop),
            Database::destroy(shared(), plain(), root, id).await,
            Database::destroy_leaving_nothing(shared(), plain(), root, id).await,
        ] {
            let error = result.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
            assert!(format!("{error:#}").contains("\"app/main\""), "{error:#}");
        }
        assert_eq!(objects(backend.as_ref()).await, before);

        // Put back at the same root, of whatever bucket, it is the database that it was.
        for backend in [&backend, &elsewhere] {
            match is_destroyed {
                false => has_all(&open(backend).await.unwrap()).await,
                true => assert_eq!(ErrorKind::of(&open(backend).await.unwrap_err()), ErrorKind::Refused),
            }
        }
    }
}

/// The digest of a record is in the next one, and the last one has none.
#[tokio::test(start_paused = true)]
async fn no_byte_of_the_last_record_changes_unseen() {
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    let database = open_unencrypted(&backend).await;
    database.create_table("t", WAIT).await.unwrap();
    let behind = open(&backend).await.unwrap();
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    let (sound, _) = backend.get(&key(2)).await.unwrap();
    for (at, altered) in alterations(&sound) {
        overwrite(backend.as_ref(), &key(2), altered).await;
        let behind = behind.latest().await.map(drop);
        for error in [open(&backend).await.map(drop), behind] {
            let error = error.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "byte {at}: {error:#}");
        }
    }
    overwrite(backend.as_ref(), &key(2), sound).await;
    assert_eq!(behind.latest().await.unwrap().lsn(), 2);
}

/// It is all that tells whoever sent the record whether it was stored.
#[tokio::test(start_paused = true)]
async fn no_byte_of_what_a_trimmed_record_leaves_changes_unseen() {
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    let database = open_unencrypted(&backend).await;
    database.create_table("t", WAIT).await.unwrap();
    write_checkpoint(&database).await;
    let (stored, _) = backend.get(&key(2)).await.unwrap();
    let plain = Cipher::disabled().open(&key(2), undigested(&stored)).unwrap();
    let record: Record = rmp_serde::from_slice(&plain).unwrap();
    let id = record.id.into_vec().try_into().unwrap();
    let sent = Unknown::new(2, id, Sha256::digest(&stored).into());
    database.commit(insert("another", "v"), WAIT).await.unwrap();
    database.checkpoint().await.unwrap();
    assert_eq!(database.trim().await.unwrap(), 4);

    let (sound, _) = backend.get(&key(2)).await.unwrap();
    assert!(sound.starts_with(HEADER));
    let settled = database.settle(&sent, WAIT).await.unwrap();
    for (at, altered) in alterations(&sound) {
        overwrite(backend.as_ref(), &key(2), altered).await;
        let error = database.settle(&sent, WAIT).await.unwrap_err();
        let still = error.downcast_ref::<Unknown>();
        assert_eq!(still, Some(&sent), "byte {at}: {error:#}");
        assert!(format!("{error:#}").contains("damaged"), "byte {at}: {error:#}");
    }
    overwrite(backend.as_ref(), &key(2), sound).await;
    assert_eq!(database.settle(&sent, WAIT).await.unwrap(), settled);
    has_all(&open(&backend).await.unwrap()).await;
}
