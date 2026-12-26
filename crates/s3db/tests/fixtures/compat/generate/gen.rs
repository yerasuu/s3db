//! Writes the buckets under `tests/fixtures/compat/<tag>/` with the code of a
//! released tag. Not built with this crate: `generate.sh` copies it into a
//! checkout of the tag as an example and runs it there, with a `--cfg` for
//! each thing that release didn't have yet.
//!
//! `gen <out dir> <files|redb> <xchacha|aes|plain> [spool dir]`
//!
//! With `GEN_WAL` set it copies there the local log of the LSM table, holding
//! rows that weren't flushed.
//!
//! With a spool dir (v0.4.11 on) it also leaves there a write that never
//! reached the bucket: `users/eve.json`.
//!
//! Besides ordinary data it leaves what a process that died leaves: a
//! transaction and a `run_update` halfway, a delete that isn't confirmed, a
//! migration with its cursor, an expiry claimed by a sweep, a `.conf/wal/`
//! record. `tests/compat.rs` says what it expects of each.

#![allow(unexpected_cfgs)]

use anyhow::{Result, bail};
use async_trait::async_trait;
#[cfg(not(no_engine))]
use s3db::LocalEngine;
use s3db::backend::{Backend, Cas, DeleteOutcome};
#[cfg(not(no_modes))]
use s3db::cipher::{CipherAlgorithm, EncryptionMode};
use s3db::collection::{Collection, Singleton};
use s3db::index::{SecondaryIndex, Segment};
#[cfg(not(no_v04))]
use s3db::migrate::{Rewrite, migrate_entries};
#[cfg(not(no_v04))]
use s3db::multi_index::MultiIndex;
#[cfg(not(no_spool))]
use s3db::SpooledBackend;
use s3db::sharded_index::ShardedIndex;
use s3db::snapshot::ReadSnapshot;
#[cfg(not(no_v04))]
use s3db::ttl::{ExpiryConfig, expire_due, set_expiry};
use s3db::txn::{self, TxnOp};
use s3db::{BackendConfig, LocalParams, build_backend};
#[cfg(not(no_v04))]
use s3db::{Blob, UpdateOp, run_update};
#[cfg(not(no_lsm))]
use s3db::{Table, TableConfig};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

const PASSPHRASE: &str = "compat fixture passphrase";

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct User {
    email: String,
    age: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct ItemV0 {
    label: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct ItemV1 {
    title: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct ItemV2 {
    title: String,
    stock: u32,
}

/// The process "dies" after a number of writes or deletes: from then on every
/// call fails, so that nothing is cleaned up.
struct Dying {
    inner: Arc<dyn Backend>,
    writes_left: AtomicI64,
    deletes_left: AtomicI64,
}

impl Dying {
    fn new(inner: &Arc<dyn Backend>, writes: i64, deletes: i64) -> Self {
        Dying {
            inner: inner.clone(),
            writes_left: AtomicI64::new(writes),
            deletes_left: AtomicI64::new(deletes),
        }
    }

    fn dead(&self) -> bool {
        self.writes_left.load(Ordering::SeqCst) < 0 || self.deletes_left.load(Ordering::SeqCst) < 0
    }

    fn alive(&self) -> Result<()> {
        if self.dead() {
            bail!("the process died");
        }
        Ok(())
    }
}

impl std::fmt::Debug for Dying {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Dying")
    }
}

#[async_trait]
impl Backend for Dying {
    #[cfg(not(no_as_any))]
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.alive()?;
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.alive()?;
        if self.writes_left.fetch_sub(1, Ordering::SeqCst) <= 0 {
            bail!("the process died");
        }
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.alive()?;
        if self.deletes_left.fetch_sub(1, Ordering::SeqCst) <= 0 {
            bail!("the process died");
        }
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.alive()?;
        if self.deletes_left.fetch_sub(1, Ordering::SeqCst) <= 0 {
            bail!("the process died");
        }
        self.inner.delete_many(keys).await
    }
    #[cfg(not(no_delete_cas))]
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.alive()?;
        if self.deletes_left.fetch_sub(1, Ordering::SeqCst) <= 0 {
            bail!("the process died");
        }
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.alive()?;
        self.inner.list_prefix(prefix).await
    }
    #[cfg(not(no_get_range))]
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.alive()?;
        self.inner.get_range(key, offset, len).await
    }
}

const USERS: Collection = Collection::new("users");
const ITEMS: Collection = Collection::new("items");
const SESSIONS: Collection = Collection::new("sessions");
const BY_EMAIL: SecondaryIndex = SecondaryIndex::new("idx", "email", Segment::Base64);
#[cfg(not(no_v04))]
const BY_AGE: MultiIndex = MultiIndex::new("idx", "age", Segment::Base64);
const SETTINGS: Singleton = Singleton::new("settings.json");
#[cfg(not(no_v04))]
const FILES: Blob = Blob::new("files");

fn user(email: &str, age: u32) -> User {
    User {
        email: email.to_string(),
        age,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [out, engine, mode, spool @ ..] = args.as_slice() else {
        bail!("usage: gen <out dir> <files|redb> <xchacha|aes|plain> [spool dir]");
    };
    std::fs::create_dir_all(out)?;
    #[cfg(no_engine)]
    let params = {
        anyhow::ensure!(engine == "files", "this release has no engine but files");
        LocalParams { bucket: out.clone() }
    };
    #[cfg(not(no_engine))]
    #[allow(deprecated)]
    let params = LocalParams {
        bucket: out.clone(),
        engine: match engine.as_str() {
            "files" => LocalEngine::Files,
            "redb" => LocalEngine::Redb,
            other => bail!("unknown engine {other}"),
        },
    };
    #[cfg(old_backend)]
    let db = build_backend(&BackendConfig::Local(params));
    #[cfg(not(old_backend))]
    let db = build_backend(&BackendConfig::Local(params))?;
    #[cfg(no_modes)]
    let cipher = {
        anyhow::ensure!(mode == "xchacha", "this release has one cipher");
        s3db::bootstrap::get_or_create_cipher(db.as_ref(), PASSPHRASE).await?
    };
    #[cfg(not(no_modes))]
    let cipher = {
        let mode = match mode.as_str() {
            "xchacha" => EncryptionMode::Enabled {
                algorithm: CipherAlgorithm::XChaCha20Poly1305,
            },
            "aes" => EncryptionMode::Enabled {
                algorithm: CipherAlgorithm::Aes256Gcm,
            },
            "plain" => EncryptionMode::Disabled,
            other => bail!("unknown mode {other}"),
        };
        s3db::bootstrap::get_or_create_cipher_for(db.as_ref(), mode, PASSPHRASE).await?
    };
    let db_ref = db.as_ref();

    // Entries, history, a settled delete.
    for (name, value) in [
        ("ana", user("ana@x.org", 30)),
        ("bea", user("bea@x.org", 41)),
        ("carl", user("carl@x.org", 52)),
        ("dan", user("dan@x.org", 63)),
    ] {
        USERS.put(db_ref, &cipher, name, &value, None).await?;
        BY_EMAIL.claim_once(db_ref, &cipher, &value.email, &name).await?;
        #[cfg(not(no_v04))]
        BY_AGE.add_member(db_ref, &cipher, &value.age.to_string(), name).await?;
    }
    for age in [31, 32] {
        let (_, etag) = USERS.get::<User>(db_ref, &cipher, "ana").await?;
        USERS
            .put_versioned(db_ref, &cipher, "ana", &user("ana@x.org", age), etag.as_deref())
            .await?;
    }
    // `()` in the first releases, a `Result` since.
    let _ = USERS.delete(db_ref, &cipher, "bea").await;

    // A delete that isn't confirmed: the tombstone stays pending.
    let dying = Dying::new(&db, i64::MAX, 0);
    let _ = USERS.delete(&dying, &cipher, "dan").await;

    SETTINGS.put(db_ref, &cipher, &user("settings@x.org", 1), None).await?;
    #[cfg(not(no_v04))]
    FILES.put(db_ref, &cipher, "report.bin", &[7u8; 3000], None).await?;

    let sharded = ShardedIndex::new("idx", "handle", Segment::Base64);
    sharded.claim_once(db_ref, &cipher, "ana-handle", &"ana").await?;

    #[cfg(not(no_v04))]
    {
        // Deadlines: one far ahead, one past and never swept, and one that a sweep
        // claimed before it died.
        for (name, age) in [("s-future", 1), ("s-past", 2), ("s-claimed", 3)] {
            SESSIONS
                .put(db_ref, &cipher, name, &user("session@x.org", age), None)
                .await?;
        }
        set_expiry(db_ref, &cipher, &SESSIONS, "s-future", 4_102_444_800_000).await?;
        set_expiry(db_ref, &cipher, &SESSIONS, "s-claimed", 1_000).await?;
        let dying = Dying::new(&db, i64::MAX, 0);
        let _ = expire_due(&dying, &cipher, &SESSIONS, 2_000, &ExpiryConfig { soft: false }).await;
        set_expiry(db_ref, &cipher, &SESSIONS, "s-past", 1_000).await?;
    }

    // A transaction that died after its first key, and one that finished.
    txn::run(
        db_ref,
        &cipher,
        vec![
            TxnOp::create("txn/done-a.json".into(), &1u32)?,
            TxnOp::create("txn/done-b.json".into(), &2u32)?,
        ],
    )
    .await?;
    let dying = Dying::new(&db, 2, i64::MAX);
    let _ = txn::run(
        &dying,
        &cipher,
        vec![
            TxnOp::create("txn/half-a.json".into(), &1u32)?,
            TxnOp::create("txn/half-b.json".into(), &2u32)?,
        ],
    )
    .await;

    #[cfg(not(no_v04))]
    {
        // A `run_update` that died after its commit point. With `redb`, one of its
        // keys is long enough for a lock name over 255 bytes, which `files` can't
        // hold.
        let long = format!("upd/{}.json", "k".repeat(200));
        let mut keys = vec!["upd/a.json".to_string(), "upd/b.json".to_string()];
        if engine == "redb" {
            keys.push(long);
        }
        let ops = keys
            .iter()
            .map(|key| UpdateOp::create(key.clone(), &9u32))
            .collect::<Result<Vec<_>>>()?;
        // Record, one lock per key, the commit point, then it dies on the first write.
        let dying = Dying::new(&db, 2 + keys.len() as i64, i64::MAX);
        let _ = run_update(&dying, &cipher, ops).await;
        run_update(db_ref, &cipher, vec![UpdateOp::create("upd/done.json".into(), &5u32)?]).await?;

        // Migration 1 applied; migration 2 died after two entries. The archives
        // of both are still in the first shape.
        for n in 0..5 {
            let name = format!("item-{n}");
            ITEMS
                .put(
                    db_ref,
                    &cipher,
                    &name,
                    &ItemV0 {
                        label: format!("label {n}"),
                    },
                    None,
                )
                .await?;
        }
        let (_, etag) = ITEMS.get::<ItemV0>(db_ref, &cipher, "item-0").await?;
        ITEMS
            .put_versioned(
                db_ref,
                &cipher,
                "item-0",
                &ItemV0 {
                    label: "label 0 again".into(),
                },
                etag.as_deref(),
            )
            .await?;
        let arc_cipher = Arc::new(cipher.clone());
        migrate_entries(&db, &arc_cipher, &ITEMS, 1, "label to title", |old: ItemV0| {
            Ok(Rewrite::Write(ItemV1 { title: old.label }))
        })
        .await?;
        // Each entry: the cursor, then the entry. It dies writing the third cursor.
        let dying: Arc<dyn Backend> = Arc::new(Dying::new(&db, 5, i64::MAX));
        let _ = migrate_entries(&dying, &arc_cipher, &ITEMS, 2, "add stock", |old: ItemV1| {
            Ok(Rewrite::Write(ItemV2 {
                title: old.title,
                stock: 1,
            }))
        })
        .await;
    }

    // A backup in the same bucket, and a `put_cas_with_wal` whose write failed.
    s3db::backup::backup_collection(db_ref, &cipher, db_ref, &cipher, &USERS, "daily", true).await?;
    let dying = Dying::new(&db, 1, i64::MAX);
    // The write never happens, so what it would have stored doesn't matter.
    let sealed = vec![1u8, 2, 3];
    #[allow(deprecated)]
    let _ = s3db::wal::put_cas_with_wal(&dying, &cipher, "wal/target.json", sealed, None).await;

    // A stream-sealed object and an LSM table with one flushed SSTable.
    let tmp = std::path::Path::new(out).with_extension("tmp");
    std::fs::create_dir_all(&tmp)?;
    std::fs::write(tmp.join("plain"), vec![3u8; 5000])?;
    cipher
        .seal_stream("streams/pack.bin", &tmp.join("plain"), &tmp.join("sealed"))
        .await?;
    db.put_cas("streams/pack.bin", std::fs::read(tmp.join("sealed"))?, None)
        .await?;

    #[cfg(not(no_lsm))]
    {
        let table = Table::open(TableConfig::new(
            db.clone(),
            cipher.clone(),
            "tables/events",
            tmp.join("events.wal"),
        ))
        .await?;
        for n in 0..20u32 {
            table
                .put(format!("row-{n:02}").into_bytes(), n.to_le_bytes().to_vec())
                .await?;
        }
        table.flush().await?;
        // Rows only the local log has, as a process that dies leaves them.
        if let Some(wal) = std::env::var_os("GEN_WAL").filter(|wal| !wal.is_empty()) {
            table.put(b"row-20".to_vec(), 20u32.to_le_bytes().to_vec()).await?;
            table.delete(b"row-07".to_vec()).await?;
            std::fs::copy(tmp.join("events.wal"), wal)?;
        }
        drop(table);
    }

    std::fs::remove_dir_all(&tmp)?;

    #[cfg(no_spool)]
    anyhow::ensure!(spool.is_empty(), "this release has no spool");
    #[cfg(not(no_spool))]
    if let Some(spool) = spool.first() {
        // Queued by a process whose store stopped answering.
        let dying: Arc<dyn Backend> = Arc::new(Dying::new(&db, 0, i64::MAX));
        let spooled = SpooledBackend::new(dying, spool);
        let queued = USERS.put(&spooled, &cipher, "eve", &user("eve@x.org", 27), None).await;
        anyhow::ensure!(queued.is_err(), "the write reached the store");
    }

    // A snapshot lease nobody closed.
    let _ = ReadSnapshot::open(db_ref, &cipher, Duration::from_secs(1)).await?;

    let mut keys: Vec<String> = db.list_prefix("").await?.into_iter().map(|(key, _)| key).collect();
    keys.sort();
    for key in keys {
        println!("{key}");
    }
    Ok(())
}
