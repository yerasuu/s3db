//! Without encryption any byte opens, so only the digest that an object ends with tells that one of it changed.
//! What it says of a checkpoint is in `damaged_checkpoints`. The clock is paused.

use crate::bucket::Memory;
use crate::checkpoint::{has_all, overwrite, write_checkpoint};
use crate::commit::{WAIT, one};
use crate::damaged_checkpoints::open_unencrypted;
use crate::flush::insert;
use crate::log::{HEADER, Record, key, undigested};
use s3db::db::{Database, Options, Unknown};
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
