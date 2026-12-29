//! Writes the local logs under `tests/fixtures/wal/<tag>/<mode>/` with the code of
//! a released tag. Not built with this crate: `generate.sh` copies it into a
//! checkout of the tag as an example and runs it there.
//!
//! `gen_wal <out dir> <xchacha|aes|plain>`
//!
//! `tests/lsm_wal_compat.rs` says which rows each directory has to give back.

#![allow(unexpected_cfgs, dead_code)]

use anyhow::{Result, bail};
use s3db::cipher::Cipher;
#[cfg(not(no_from_key))]
use s3db::cipher::CipherAlgorithm;
use s3db::{BackendConfig, LocalEngine, LocalParams, Table, TableConfig, build_backend};
use std::path::Path;
#[cfg(not(no_rotation))]
use {s3db::backend::Backend, std::sync::Arc};

/// A dummy key: the fixtures hold nothing but test rows.
const KEY: [u8; 32] = [0x42; 32];
const ROOT: &str = "tables/events";

#[cfg(not(no_rotation))]
mod store {
    use anyhow::{Result, bail};
    use async_trait::async_trait;
    use s3db::backend::{Backend, Cas, DeleteOutcome};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::Notify;

    /// Once closed, its next write waits for `answer` and then fails.
    pub struct Gate {
        inner: Arc<dyn Backend>,
        closed: AtomicBool,
        pub reached: Notify,
        pub answer: Notify,
    }

    impl Gate {
        pub fn new(inner: Arc<dyn Backend>) -> Self {
            Gate {
                inner,
                closed: AtomicBool::new(false),
                reached: Notify::new(),
                answer: Notify::new(),
            }
        }

        pub fn close(&self) {
            self.closed.store(true, Ordering::SeqCst);
        }
    }

    impl std::fmt::Debug for Gate {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Gate")
        }
    }

    #[async_trait]
    impl Backend for Gate {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
            self.inner.get(key).await
        }
        async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
            if self.closed.swap(false, Ordering::SeqCst) {
                self.reached.notify_one();
                self.answer.notified().await;
                bail!("the store stopped answering");
            }
            self.inner.put_cas(key, body, expected_etag).await
        }
        async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
            self.inner.delete(key).await
        }
        async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
            self.inner.delete_many(keys).await
        }
        #[cfg(not(no_delete_cas))]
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
}

fn copy_dir(from: &Path, to: &Path) -> Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&entry.path(), &target)?;
        } else if entry.path().extension().is_none_or(|ext| ext != "s3dblock") {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

/// The log, and what an unfinished flush set aside next to it.
fn keep_log(work: &Path, to: &Path) -> Result<()> {
    std::fs::create_dir_all(to)?;
    for name in ["events.wal", "events.wal.rotating"] {
        if work.join(name).exists() {
            std::fs::copy(work.join(name), to.join(name))?;
        }
    }
    Ok(())
}

async fn put(table: &Table, key: &str, value: &str) -> Result<()> {
    table.put(key.into(), value.into()).await
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [out, mode] = args.as_slice() else {
        bail!("usage: gen_wal <out dir> <xchacha|aes|plain>");
    };
    let out = Path::new(out);
    let work = out.with_extension("work");
    let bucket = work.join("bucket");
    std::fs::create_dir_all(&bucket)?;
    #[allow(deprecated)]
    let params = LocalParams {
        bucket: bucket.to_str().unwrap().to_string(),
        engine: LocalEngine::Files,
    };
    #[cfg(old_backend)]
    let db = build_backend(&BackendConfig::Local(params));
    #[cfg(not(old_backend))]
    let db = build_backend(&BackendConfig::Local(params))?;
    let cipher = match mode.as_str() {
        "plain" => Cipher::disabled(),
        #[cfg(not(no_from_key))]
        "xchacha" => Cipher::from_key(&KEY, CipherAlgorithm::XChaCha20Poly1305),
        #[cfg(not(no_from_key))]
        "aes" => Cipher::from_key(&KEY, CipherAlgorithm::Aes256Gcm),
        other => bail!("unknown mode {other}"),
    };
    #[cfg(not(no_rotation))]
    let gate = Arc::new(store::Gate::new(db.clone()));
    #[cfg(not(no_rotation))]
    let db: Arc<dyn Backend> = gate.clone();
    let table = Table::open(TableConfig::new(db.clone(), cipher, ROOT, work.join("events.wal"))).await?;

    for n in 0..6 {
        put(&table, &format!("row-{n:02}"), &format!("value-{n:02}")).await?;
    }
    table.delete(b"row-02".to_vec()).await?;
    put(&table, "row-00", "value-00-new").await?;
    keep_log(&work, &out.join("unflushed"))?;

    // Read as framed, the first bytes of a clear log are a length of about
    // 1.5 KB, so only logs past that can be taken for sealed ones.
    #[cfg(no_rotation)]
    {
        let open = async |name: &str| -> Result<(Table, std::path::PathBuf)> {
            let dir = work.join(name);
            std::fs::create_dir_all(&dir)?;
            let config = TableConfig::new(
                db.clone(),
                Cipher::disabled(),
                format!("tables/{name}"),
                dir.join("events.wal"),
            );
            Ok((Table::open(config).await?, dir))
        };
        for name in ["long", "delete_first", "lookalike"] {
            let (table, dir) = open(name).await?;
            match name {
                "lookalike" => {
                    // Byte 28 of the log, where a frame says how it was sealed,
                    // says "not encrypted", a whole record of another row
                    // follows, and zeros from where that frame would end.
                    let mut value = vec![0u8; 2000];
                    value[13..26].copy_from_slice(b"\xf0\0\x02\0\0\0zz\x01\0\0\0!");
                    table.put(b"row-00".to_vec(), value).await?;
                }
                _ => {
                    if name == "delete_first" {
                        table.delete(b"row-99".to_vec()).await?;
                    }
                    for n in 0..100 {
                        put(&table, &format!("row-{n:02}"), &format!("value-{n:02}")).await?;
                    }
                }
            }
            keep_log(&dir, &out.join(name))?;
        }
    }

    // With encryption disabled nothing but chance keeps a sealed log from reading
    // as a clear one. This one does: its length says "delete" and a key of one
    // byte, and the nonce after it a second record. One log in 32768 is like that,
    // so this takes some minutes.
    #[cfg(clear_shape)]
    if mode == "plain" {
        let dir = work.join("clear_shape");
        let log = dir.join("events.wal");
        loop {
            std::fs::create_dir_all(&dir)?;
            let config = TableConfig::new(db.clone(), Cipher::disabled(), "tables/clear_shape", log.clone());
            let table = Table::open(config).await?;
            // A sealed length of 257.
            put(&table, "row-00", &"x".repeat(217)).await?;
            drop(table);
            let bytes = std::fs::read(&log)?;
            anyhow::ensure!(bytes[..4] == [1, 1, 0, 0], "the first frame has another length");
            if bytes[4] == 0 && bytes[6] < 2 {
                break;
            }
            std::fs::remove_dir_all(&dir)?;
        }
        keep_log(&dir, &out.join("clear_shape"))?;
    }

    // Releases before v0.4.0 kept one log and never set it aside.
    #[cfg(not(no_rotation))]
    {
        // What a process that dies while the store has not answered leaves: the
        // log set aside, and a new one with what was written meanwhile.
        {
            gate.close();
            let flush = table.flush();
            tokio::pin!(flush);
            tokio::select! {
                done = &mut flush => bail!("the flush did not wait for the store: {}", done.is_ok()),
                () = gate.reached.notified() => {}
            }
            put(&table, "row-06", "value-06").await?;
            table.delete(b"row-03".to_vec()).await?;
            put(&table, "row-01", "value-01-new").await?;
            anyhow::ensure!(work.join("events.wal.rotating").exists(), "no log was set aside");
            keep_log(&work, &out.join("interrupted"))?;
            gate.answer.notify_one();
            anyhow::ensure!(flush.await.is_err(), "the flush was meant to fail");
        }

        // Rows in the bucket, and newer ones only the log has.
        table.flush().await?;
        put(&table, "row-07", "value-07").await?;
        table.delete(b"row-00".to_vec()).await?;
        keep_log(&work, &out.join("after_flush"))?;
        copy_dir(&bucket, &out.join("after_flush/bucket"))?;
    }

    drop(table);
    std::fs::remove_dir_all(&work)?;
    Ok(())
}
