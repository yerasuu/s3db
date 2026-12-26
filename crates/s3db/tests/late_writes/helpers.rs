//! Calls whose every write is made to fail in turn, and what they work on.

use crate::bucket::{Bucket, Renamed};
use anyhow::{Result, bail};
use s3db::{Backend, Blob, Cas, Cipher, CipherAlgorithm, Collection};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

pub static NOTES: Collection = Collection::new("notes");
pub static FILES: Blob = Blob::new("files").with_part_bytes(4);
pub const HOUR: Duration = Duration::from_secs(3600);
/// Every write there is.
pub const ALL: &str = "";

pub type Db = Arc<dyn Backend>;

pub fn cipher() -> &'static Cipher {
    static CIPHER: LazyLock<Cipher> = LazyLock::new(|| Cipher::from_key(&[7; 32], CipherAlgorithm::default()));
    &CIPHER
}

/// Runs `change` on a bucket that `prepare` made, over and over with one more of its writes
/// to the keys with `part` in them getting through and the rest failing. A sweep must never
/// find anything to write afterwards. Then all of it again with those keys renamed.
pub async fn assert_never_late(part: &str, prepare: impl AsyncFn(&Db), change: impl AsyncFn(&Db) -> Result<()>) {
    for is_renamed in [false, true] {
        let mut failures = 0;
        for spared in 0.. {
            let bucket = Bucket::new();
            let mut db: Db = bucket.db.clone();
            let mut part = part.to_string();
            if is_renamed {
                db = Arc::new(Renamed(db));
                part = part.replace('.', "~");
            }
            prepare(&db).await;
            bucket.down(&part, spared);
            let outcome = change(&db).await;
            let refused = bucket.up();
            if refused == 0 {
                outcome.unwrap();
                break;
            }
            failures += usize::from(outcome.is_err());
            let when = format!("after {spared} writes, renamed: {is_renamed}");
            bucket.assert_nothing_queued(&when).await;
        }
        assert!(failures > 0, "no write of it made it fail");
    }
}

pub async fn put(db: &Db, name: &str, value: u32) {
    let (_, etag) = NOTES.get::<u32>(db.as_ref(), cipher(), name).await.unwrap();
    let put = NOTES.put(db.as_ref(), cipher(), name, &value, etag.as_deref());
    assert_eq!(put.await.unwrap(), Cas::Ok);
}

pub async fn get(db: &Db, name: &str) -> Option<u32> {
    NOTES.get(db.as_ref(), cipher(), name).await.unwrap().0
}

pub async fn two_notes(db: &Db) {
    put(db, "a", 1).await;
    put(db, "b", 1).await;
    put(db, "b", 2).await;
}

pub async fn put_file(db: &Db, body: &[u8]) -> Result<()> {
    let (_, etag) = FILES.head(db.as_ref(), cipher(), "photo").await?;
    match FILES.put(db.as_ref(), cipher(), "photo", body, etag.as_deref()).await? {
        Cas::Ok => Ok(()),
        Cas::Conflict => bail!("conflict"),
    }
}

pub async fn a_file(db: &Db) {
    put_file(db, b"0123456789").await.unwrap();
}
