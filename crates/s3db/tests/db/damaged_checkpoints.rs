//! What tells a checkpoint that was altered from a sound one.

use crate::bucket::Memory;
use crate::checkpoint::{has_all, key, overwrite, write_checkpoint};
use crate::commit::WAIT;
use s3db::db::{Database, NewDatabase, Options};
use s3db::{Backend, Cipher};
use std::sync::Arc;

async fn open_unencrypted(backend: &Arc<dyn Backend>) -> Database {
    let (backend, cipher) = (Arc::clone(backend), Arc::new(Cipher::disabled()));
    let new = NewDatabase::new(1000, 100);
    let database = Database::open_or_create(backend, cipher, "app/main", new, Options::default()).await;
    database.unwrap()
}

/// Without encryption any byte opens, and a change in a name or in a number leaves a checkpoint that breaks no rule.
/// Whoever opened the database from it would go on with a state that no record ever led to.
#[tokio::test(start_paused = true)]
async fn no_byte_of_an_unencrypted_checkpoint_changes_unseen() {
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    let database = open_unencrypted(&backend).await;
    database.create_table("t", WAIT).await.unwrap();
    write_checkpoint(&database).await;
    let (sound, _) = backend.get(&key(7)).await.unwrap();
    assert!(sound.windows(9).any(|part| part == b"retention"), "it isn't encrypted");
    for at in 0..sound.len() {
        let mut altered = sound.clone();
        altered[at] ^= 1;
        overwrite(backend.as_ref(), &key(7), altered).await;
        // The log is whole, so it is passed over.
        let opened = open_unencrypted(&backend).await;
        has_all(&opened).await;
        let _ = backend.delete(&key(7)).await.unwrap();
        assert_eq!(opened.checkpoint().await.unwrap(), 7);
        let (again, _) = backend.get(&key(7)).await.unwrap();
        // All but the nonce, which is random, and the digest of the whole.
        let content = |body: &[u8]| body[24..body.len() - 32].to_vec();
        assert!(content(&again) == content(&sound), "byte {at}");
    }
}
