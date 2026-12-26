//! A manifest that lists objects of somebody else. Without encryption anyone who
//! can write to the bucket can store one, and a compaction deletes what it merged.

use s3db::lsm::WriterLease;
use s3db::payload::{get_json, put_json};
use s3db::{
    Acknowledge, Backend, Cas, Cipher, ErrorKind, LocalBackend, LocalEngine, LocalParams, Table, TableConfig,
    WriterAccess,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const MANIFEST: &str = "t/MANIFEST.json";

/// As the manifest of a table is stored.
#[derive(Default, serde::Serialize, serde::Deserialize)]
struct StoredManifest {
    sstables: Vec<StoredEntry>,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct StoredEntry {
    key: String,
    min_key: Vec<u8>,
    max_key: Vec<u8>,
    byte_len: u64,
    footer_len: u64,
    level: u32,
    flushed_at_ms: u64,
}

#[allow(deprecated)]
fn bucket(dir: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        dir.join("bucket").to_string_lossy().into_owned(),
        LocalEngine::Files,
    )))
}

fn config(backend: &Arc<dyn Backend>, dir: &Path, root: &str) -> TableConfig {
    let wal = dir.join(format!("{}.wal", root.replace('/', "-")));
    TableConfig::new(backend.clone(), Cipher::disabled(), root, wal)
}

async fn open(backend: &Arc<dyn Backend>, dir: &Path, root: &str) -> Table {
    Table::open(
        config(backend, dir, root),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap()
}

/// One SSTable per key, each with its own key as the value.
async fn flush_each(table: &Table, keys: &[&str]) {
    for key in keys {
        table
            .put(key.as_bytes().to_vec(), key.as_bytes().to_vec())
            .await
            .unwrap();
        table.flush().await.unwrap().unwrap();
    }
}

async fn manifest_of(backend: &dyn Backend, root: &str) -> (StoredManifest, Option<String>) {
    let key = format!("{root}/MANIFEST.json");
    get_json(backend, &key, &Cipher::disabled()).await.unwrap()
}

/// Puts `entries` after those that the manifest of `t` has. It loses its
/// generation, as in one of v0.6.3.
async fn list_in_manifest(backend: &dyn Backend, entries: &[StoredEntry]) {
    let (mut manifest, etag) = manifest_of(backend, "t").await;
    manifest.sstables.extend_from_slice(entries);
    let stored = put_json(backend, MANIFEST, &manifest, etag.as_deref(), &Cipher::disabled()).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
}

async fn every_key(backend: &dyn Backend) -> Vec<String> {
    let listed = backend.list_prefix("").await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

fn assert_corrupt<T>(what: &str, result: anyhow::Result<T>) {
    let Err(error) = result else {
        panic!("{what} took the SSTables of another table");
    };
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}: {error:#}");
    assert!(format!("{error:#}").contains(MANIFEST), "{what}: {error:#}");
}

#[tokio::test]
async fn a_table_leaves_the_sstables_of_another_that_its_manifest_lists() {
    // The last two are under the directory of the SSTables of `t`.
    for other_root in ["other", "t2", "t/sst/nested", "t/sst"] {
        let dir = tempfile::tempdir().unwrap();
        let backend = bucket(dir.path());
        let other = open(&backend, dir.path(), other_root).await;
        flush_each(&other, &["x", "y"]).await;
        flush_each(&open(&backend, dir.path(), "t").await, &["a", "b"]).await;
        let (theirs, _) = manifest_of(backend.as_ref(), other_root).await;
        list_in_manifest(backend.as_ref(), &theirs.sstables).await;
        let before = every_key(backend.as_ref()).await;

        let cipher = Cipher::disabled();
        let compacted = s3db::lsm::compactor::compact(backend.as_ref(), &cipher, "t", None, 500).await;
        assert_eq!(every_key(backend.as_ref()).await, before, "{other_root}");
        assert_corrupt("compact", compacted);
        let opened = Table::open(
            config(&backend, dir.path(), "t"),
            WriterAccess::SingleProcess,
            Acknowledge::InLocalLog,
        )
        .await;
        assert_corrupt("open", opened);
        let reader = Table::open_read_only(config(&backend, dir.path(), "t")).await.unwrap();
        assert_corrupt("scan", reader.scan(None, None).await);

        assert_eq!(other.scan(None, None).await.unwrap().len(), 2, "{other_root}");
    }
}

/// The manifest changes under a table that is open already.
#[tokio::test]
async fn an_open_table_checks_every_manifest_it_reads() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    let other = open(&backend, dir.path(), "other").await;
    flush_each(&other, &["x", "y"]).await;
    let lease = WriterLease::acquire(
        backend.as_ref(),
        &Cipher::disabled(),
        "t",
        "writer",
        Duration::from_secs(600),
    )
    .await
    .unwrap();
    let table = Table::open(
        config(&backend, dir.path(), "t"),
        WriterAccess::Leased(lease),
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    let reader = Table::open_read_only(config(&backend, dir.path(), "t")).await.unwrap();
    table.put(b"a".to_vec(), b"a".to_vec()).await.unwrap();
    let (theirs, _) = manifest_of(backend.as_ref(), "other").await;
    list_in_manifest(backend.as_ref(), &theirs.sstables).await;
    let before = every_key(backend.as_ref()).await;

    assert_corrupt("compact", table.compact().await);
    assert_corrupt("recover_oversized", table.recover_oversized(1 << 20).await);
    assert_corrupt("should_compact", table.should_compact().await);
    assert_corrupt("flush", table.flush().await);
    assert_corrupt("get", reader.get(b"x").await);
    assert_corrupt("scan", reader.scan(None, None).await);

    assert_eq!(every_key(backend.as_ref()).await, before);
    assert_eq!(other.scan(None, None).await.unwrap().len(), 2);
    // Its own rows wait for the manifest to be repaired.
    assert_eq!(table.get(b"a").await.unwrap(), Some(b"a".to_vec()));
}

/// Objects that no SSTable of `t` could be, though they are in its prefix.
#[tokio::test]
async fn a_manifest_lists_only_what_a_flush_could_have_stored() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    flush_each(&open(&backend, dir.path(), "t").await, &["a", "b"]).await;
    let (own, _) = manifest_of(backend.as_ref(), "t").await;
    let reader = Table::open_read_only(config(&backend, dir.path(), "t")).await.unwrap();
    for key in [
        "",
        MANIFEST,
        "t/WRITER-LEASE.json",
        "t/sst/",
        "t/sst/1700000000000-00112233aabbccdd.sst.bak",
        "t/sst/1700000000000-notes.sst",
        "t/sst/../../other/sst/1700000000000-00112233aabbccdd.sst",
        "/t/sst/1700000000000-00112233aabbccdd.sst",
        ".conf/encryption.json",
    ] {
        let (_, etag) = manifest_of(backend.as_ref(), "t").await;
        let mut forged = own.sstables.clone();
        forged[0].key = key.to_string();
        let forged = StoredManifest { sstables: forged };
        let stored = put_json(
            backend.as_ref(),
            MANIFEST,
            &forged,
            etag.as_deref(),
            &Cipher::disabled(),
        )
        .await;
        assert_eq!(stored.unwrap(), Cas::Ok);
        assert_corrupt(key, reader.scan(None, None).await);
    }

    // With the manifest repaired, nothing is lost.
    let (_, etag) = manifest_of(backend.as_ref(), "t").await;
    let repaired = put_json(backend.as_ref(), MANIFEST, &own, etag.as_deref(), &Cipher::disabled()).await;
    assert_eq!(repaired.unwrap(), Cas::Ok);
    assert_eq!(reader.scan(None, None).await.unwrap().len(), 2);
}
