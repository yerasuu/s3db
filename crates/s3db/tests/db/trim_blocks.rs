//! That trimming reads the blocks of the SSTs that are about to be the only ones with their rows, and how much of
//! them at a time.

use crate::bucket::{Memory, Random};
use crate::checkpoint::{another_checkpoint, overwrite};
use crate::commit::WAIT;
use crate::open::{create, open};
use crate::sst::{key as sst_key, named};
use crate::store::{Fault, Op, Store, objects};
use crate::trim::maintain;
use anyhow::Result;
use s3db::db::{Batch, Database};
use s3db::{Backend, Cas, DeleteOutcome, ErrorKind, ListPage};
use std::sync::{Arc, Mutex};

const ROWS: usize = 10;
const MIB: usize = 1024 * 1024;

/// A store that knows the length of each part of an object that it was asked for.
#[derive(Debug)]
struct Lengths {
    inner: Arc<dyn Backend>,
    asked: Mutex<Vec<u64>>,
}

#[async_trait::async_trait]
impl Backend for Lengths {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.inner.put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }

    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, etag).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        self.inner.list_page(prefix, after, limit).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.asked.lock().unwrap().push(len);
        self.inner.get_range(key, offset, len).await
    }
}

/// What the row `number` has: nothing that can be compressed.
fn value(number: usize) -> Vec<u8> {
    let mut random = Random::new(1, number as u64);
    let words = std::iter::repeat_with(|| random.below(u64::MAX).to_le_bytes());
    words.flatten().take(MIB).collect()
}

/// With an SST of [`ROWS`] blocks, and all that it takes to trim the records that had their rows.
async fn with_large_sst() -> (Arc<dyn Backend>, Database) {
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    let database = create(Arc::clone(&backend)).await.unwrap();
    database.create_table("t", WAIT).await.unwrap();
    for number in 0..ROWS {
        let mut batch = Batch::new();
        batch.put("t", number.to_string(), value(number));
        database.commit(batch, WAIT).await.unwrap();
    }
    assert!(database.flush(WAIT).await.unwrap());
    database.checkpoint().await.unwrap();
    another_checkpoint(&database).await;
    (backend, database)
}

#[tokio::test]
async fn a_damaged_block_of_a_large_sst_stops_the_trim() {
    let (backend, database) = with_large_sst().await;
    let at = sst_key(&named(backend.as_ref()).await[0].name);
    let (sound, _) = backend.get(&at).await.unwrap();
    assert!(sound.len() > ROWS * MIB);
    for number in 0..ROWS {
        let mut damaged = sound.clone();
        damaged[number * sound.len() / ROWS + MIB / 2] ^= 1;
        overwrite(backend.as_ref(), &at, damaged).await;
        let before = objects(backend.as_ref()).await;
        let error = database.trim().await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{number}: {error:#}");
        let text = format!("{error:#}");
        assert!(text.contains(&at) && text.contains("nothing was trimmed"), "{text}");
        assert!(objects(backend.as_ref()).await == before, "{number}");
    }
    overwrite(backend.as_ref(), &at, sound).await;
    assert_eq!(database.trim().await.unwrap(), 1 + ROWS as u64);
    let snapshot = open(backend).await.unwrap().snapshot();
    for number in 0..ROWS {
        let row = snapshot.get("t", number.to_string()).await.unwrap().unwrap();
        assert!(row.value == value(number), "{number}");
    }
}

/// It may be of any size, and it is read again if the store fails.
#[tokio::test(start_paused = true)]
async fn a_large_sst_is_checked_part_by_part() {
    let (backend, _) = with_large_sst().await;
    let lengths = Arc::new(Lengths {
        inner: Arc::clone(&backend),
        asked: Mutex::default(),
    });
    let store = Store::over(&(Arc::clone(&lengths) as Arc<dyn Backend>));
    let database = open(store.clone()).await.unwrap();
    let at = sst_key(&named(backend.as_ref()).await[0].name);
    for _ in 0..3 {
        store.next(Op::Range, &at, Fault::Fail);
    }
    assert_eq!(database.trim().await.unwrap(), 1 + ROWS as u64);
    assert!(!store.has_faults());
    let asked = std::mem::take(&mut *lengths.asked.lock().unwrap());
    let longest = usize::try_from(*asked.iter().max().unwrap()).unwrap();
    assert!((3 * MIB..=4 * MIB + 1024).contains(&longest), "{asked:?}");
    // The footer, and three or four blocks each time.
    assert!(asked.len() <= 1 + ROWS.div_ceil(3), "{asked:?}");

    // Whoever comes next, which every process that does the maintenance is once, has nothing to check.
    let next = open(lengths.clone()).await.unwrap();
    assert_eq!(next.trim().await.unwrap(), 0);
    assert_eq!(*lengths.asked.lock().unwrap(), [0; 0]);
    // Nor are those of before read again for the records that came after.
    next.create_table("u", WAIT).await.unwrap();
    assert!(maintain(&next).await > 0);
    assert_eq!(*lengths.asked.lock().unwrap(), [0; 0]);
}
