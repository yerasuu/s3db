//! A bucket behind a spool, whose store can be made to refuse writes.

use anyhow::{Result, bail};
use s3db::{Backend, Cas, DeleteOutcome, LocalBackend, LocalEngine, LocalParams, RecoveryReport, SpooledBackend};
use serde::Serialize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

/// Which writes fail.
#[derive(Debug)]
struct Down {
    /// Those to the keys with this in them.
    part: String,
    /// How many of them still get through first.
    spared: usize,
    refused: usize,
}

/// A store whose writes, and only those, can be made to fail.
#[derive(Debug)]
pub struct Store {
    inner: LocalBackend,
    down: Mutex<Option<Down>>,
    /// While set, writes land and their answer is lost.
    pub mute: AtomicBool,
}

#[async_trait::async_trait]
impl Backend for Store {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if let Some(down) = self.down.lock().unwrap().as_mut()
            && key.contains(&down.part)
        {
            if down.spared == 0 {
                down.refused += 1;
                bail!("remote unreachable");
            }
            down.spared -= 1;
        }
        let written = self.inner.put_cas(key, body, expected_etag).await;
        if self.mute.load(Ordering::SeqCst) {
            bail!("connection reset after the request was sent");
        }
        written
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

/// An application's decorator that keeps everything under a prefix of its own, and without
/// dots: the spool can't tell by their key what the objects of this crate are.
#[derive(Debug)]
pub struct Renamed(pub Arc<dyn Backend>);

const TENANT: &str = "tenant/";

impl Renamed {
    fn key(key: &str) -> String {
        format!("{TENANT}{}", key.replace('.', "~"))
    }
}

#[async_trait::async_trait]
impl Backend for Renamed {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.0.get(&Self::key(key)).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.0.put_cas(&Self::key(key), body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.0.delete(&Self::key(key)).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let keys: Vec<_> = keys.iter().map(|key| Self::key(key)).collect();
        self.0.delete_many(&keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.0.delete_cas(&Self::key(key), expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let listed = self.0.list_prefix(&Self::key(prefix)).await?;
        let own = |(key, size): (String, u64)| Some((key.strip_prefix(TENANT)?.replace('~', "."), size));
        let mut listed: Vec<_> = listed.into_iter().filter_map(own).collect();
        listed.sort();
        Ok(listed)
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.0.get_range(&Self::key(key), offset, len).await
    }
}

pub struct Bucket {
    pub dir: tempfile::TempDir,
    pub store: Arc<Store>,
    pub db: Arc<SpooledBackend>,
}

impl Bucket {
    pub fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let params = LocalParams::new(
            dir.path().join("bucket").to_string_lossy().into_owned(),
            LocalEngine::Redb,
        );
        let store = Arc::new(Store {
            inner: LocalBackend::new(&params),
            down: Mutex::new(None),
            mute: AtomicBool::new(false),
        });
        let db = Arc::new(SpooledBackend::new(store.clone(), dir.path().join("spool")));
        Bucket { dir, store, db }
    }

    /// Makes the writes to the keys with `part` in them fail, after the first `spared`.
    pub fn down(&self, part: &str, spared: usize) {
        *self.store.down.lock().unwrap() = Some(Down {
            part: part.to_string(),
            spared,
            refused: 0,
        });
    }

    /// Lets every write through again. Returns how many had failed.
    pub fn up(&self) -> usize {
        self.store.down.lock().unwrap().take().map_or(0, |down| down.refused)
    }

    pub async fn everything(&self) -> Vec<(String, Vec<u8>)> {
        let mut all = Vec::new();
        for (key, _) in self.store.list_prefix("").await.unwrap() {
            let body = self.store.get(&key).await.unwrap().0;
            all.push((key, body));
        }
        all
    }

    /// Runs `change` with the store refusing writes, and then the sweep that comes once it
    /// takes them again: the bucket has to be as it was.
    pub async fn assert_fails_for_good<T>(&self, change: impl Future<Output = Result<T>>) {
        let before = self.everything().await;
        self.down("", 0);
        let failed = change.await;
        self.up();
        assert!(failed.is_err());
        self.assert_nothing_queued("").await;
        assert!(self.everything().await == before, "applied after it had failed");
    }

    /// The sweep that comes once the store answers again, which leaves nothing queued.
    pub async fn sweep(&self) {
        assert_eq!(self.db.recover_pending().await.unwrap().still_pending, 0);
    }

    /// A sweep has nothing left to write.
    pub async fn assert_nothing_queued(&self, when: &str) {
        let before = self.everything().await;
        let swept = self.db.recover_pending().await.unwrap();
        let after = self.everything().await;
        let late: Vec<_> = after.iter().filter(|object| !before.contains(object)).collect();
        let late: Vec<_> = late.iter().map(|(key, _)| key).collect();
        assert!(late.is_empty(), "{when}: {late:?} written after the call had failed");
        assert_eq!(swept, RecoveryReport::default(), "{when}");
    }

    /// The only write that was set aside, which goes.
    pub fn take_set_aside(&self) -> serde_json::Value {
        let files = std::fs::read_dir(self.dir.path().join("spool/rejected")).unwrap();
        let files: Vec<_> = files.map(|file| file.unwrap().path()).collect();
        assert_eq!(files.len(), 1, "{files:?}");
        let write = std::fs::read(&files[0]).unwrap();
        std::fs::remove_file(&files[0]).unwrap();
        serde_json::from_slice(&write).unwrap()
    }

    /// Leaves in the spool what a process of an earlier release, gone by now, had queued.
    pub fn queue_as_before(&self, key: &str, body: &[u8], expected_etag: Option<&str>) -> PathBuf {
        #[derive(Serialize)]
        struct PendingWrite<'a> {
            key: &'a str,
            expected_etag: Option<&'a str>,
            body: &'a [u8],
        }
        let spool = self.dir.path().join("spool");
        std::fs::create_dir_all(&spool).unwrap();
        let file = spool.join("00112233445566778899aabbccddeeff.redb");
        let write = rmp_serde::to_vec_named(&PendingWrite {
            key,
            expected_etag,
            body,
        });
        let table: redb::TableDefinition<&str, &[u8]> = redb::TableDefinition::new("pending_writes");
        let db = redb::Database::create(&file).unwrap();
        let txn = db.begin_write().unwrap();
        txn.open_table(table)
            .unwrap()
            .insert("0a", write.unwrap().as_slice())
            .unwrap();
        txn.commit().unwrap();
        drop(db);
        let handle = std::fs::File::options().write(true).open(&file).unwrap();
        handle
            .set_modified(SystemTime::now() - Duration::from_secs(120))
            .unwrap();
        file
    }
}
