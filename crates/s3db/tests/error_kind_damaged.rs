//! Stored objects that are missing, short or rearranged, told apart by
//! `ErrorKind`. Encryption is off where a test has to rebuild an object: the
//! framing is what is under test, not the seal.

use s3db::backup::{
    BackupOptions, BlobSource, Destination, RestoreOptions, Source, backup_blobs, backup_collection, restore_blobs,
    restore_collection,
};
use s3db::bootstrap::migrate_unwrapped_meta;
use s3db::key_rotation::get_or_create_keyring;
use s3db::{
    Acknowledge, Backend, Blob, Cas, Cipher, CipherAlgorithm, Collection, ColumnDef, CompressionStrategy, ErrorKind,
    LocalBackend, LocalEngine, LocalParams, Schema, SecondaryIndex, Segment, Table, TableConfig, Value, ValueKind,
    WriterAccess,
};
use serde_json::json;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

/// `crate::not_over_ballots!(why, test)`: a test that `s3_semantics`, which mounts this file over ballots, ignores. By
/// the path it is the one of that binary there, and this one where this file is the binary.
#[allow(unused_macros)]
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}
#[allow(unused_imports)]
pub(crate) use not_over_ballots;

const NOTES: Collection = Collection::new("notes");
const FILES: Blob = Blob::new("files");
const CONFIG: &str = ".conf/encryption.json";
const MANIFEST: &str = "t/MANIFEST.json";

fn backend(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

#[track_caller]
fn assert_kind(error: &anyhow::Error, kind: ErrorKind) {
    assert_eq!(ErrorKind::of(error), kind, "{error:#}");
}

async fn replace(backend: &dyn Backend, key: &str, body: Vec<u8>) {
    let etag = backend.get(key).await.unwrap().1;
    let written = backend.put_cas(key, body, etag.as_deref()).await;
    assert_eq!(written.unwrap(), Cas::Ok);
}

async fn key_ending(backend: &dyn Backend, end: &str) -> String {
    let listed = backend.list_prefix("").await.unwrap();
    let found = listed.iter().find(|(key, _)| key.ends_with(end));
    found.unwrap_or_else(|| panic!("no {end} among {listed:?}")).0.clone()
}

#[tokio::test]
async fn a_blob_backup_short_of_a_blob_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let live: Arc<dyn Backend> = Arc::new(backend(&dir.path().join("live")));
    let store: Arc<dyn Backend> = Arc::new(backend(&dir.path().join("store")));
    let cipher = Arc::new(Cipher::disabled());
    assert_eq!(
        FILES.put(live.as_ref(), &cipher, "a", b"body", None).await.unwrap(),
        Cas::Ok
    );
    backup_blobs(
        BlobSource::new(&live, &cipher),
        Destination::new(store.as_ref(), &cipher),
        &FILES,
        "daily",
    )
    .await
    .unwrap();

    // A part of the backup is damaged, then gone.
    let restore = async || {
        let fresh = backend(&dir.path().join("fresh"));
        let destination = Destination::new(&fresh, &cipher);
        let source = BlobSource::new(&store, &cipher);
        restore_blobs(source, destination, &FILES, "daily", RestoreOptions::default()).await
    };
    let manifest = key_ending(store.as_ref(), "/a.json").await;
    store.delete(&manifest).await.unwrap().ensure_complete().unwrap();
    assert_kind(&restore().await.unwrap_err(), ErrorKind::Corrupt);
}

#[tokio::test]
async fn a_live_blob_that_does_not_open_stops_a_restore_as_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let live: Arc<dyn Backend> = Arc::new(backend(&dir.path().join("live")));
    let store = backend(&dir.path().join("store"));
    let cipher = Arc::new(Cipher::from_key(&[7u8; 32], CipherAlgorithm::default()));
    assert_eq!(
        FILES.put(live.as_ref(), &cipher, "a", b"body", None).await.unwrap(),
        Cas::Ok
    );
    backup_blobs(
        BlobSource::new(&live, &cipher),
        Destination::new(&store, &cipher),
        &FILES,
        "daily",
    )
    .await
    .unwrap();

    let listed = live.list_prefix("files/.parts/").await.unwrap();
    replace(live.as_ref(), &listed[0].0, b"damaged".to_vec()).await;
    let store: Arc<dyn Backend> = Arc::new(store);
    let restored = restore_blobs(
        BlobSource::new(&store, &cipher),
        Destination::new(live.as_ref(), &cipher),
        &FILES,
        "daily",
        RestoreOptions::default(),
    )
    .await;
    assert_kind(&restored.unwrap_err(), ErrorKind::Corrupt);
}

#[tokio::test]
async fn a_backed_up_version_that_does_not_open_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let live = backend(&dir.path().join("live"));
    let store = backend(&dir.path().join("store"));
    let cipher = Cipher::from_key(&[7u8; 32], CipherAlgorithm::default());
    assert_eq!(NOTES.put(&live, &cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
    NOTES.delete(&live, &cipher, "a").await.unwrap();
    backup_collection(
        Source::new(&live, &cipher),
        Destination::new(&store, &cipher),
        &NOTES,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap();

    let listed = store.list_prefix("").await.unwrap();
    let (version, _) = listed.iter().find(|(key, _)| key.contains("/.history/")).unwrap();
    replace(&store, version, b"damaged".to_vec()).await;
    let fresh = backend(&dir.path().join("fresh"));
    let restored = restore_collection(
        Source::new(&store, &cipher),
        Destination::new(&fresh, &cipher),
        &NOTES,
        "daily",
        RestoreOptions::default(),
    )
    .await;
    assert_kind(&restored.unwrap_err(), ErrorKind::Corrupt);
}

#[tokio::test]
async fn a_config_with_nothing_to_prove_a_passphrase_by_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let meta = json!({"salt": "AAAAAAAAAAAAAAAAAAAAAA==", "verifier": ""});
    replace(&backend, CONFIG, serde_json::to_vec(&meta).unwrap()).await;
    let migrated = migrate_unwrapped_meta(&backend, "pw", CipherAlgorithm::default()).await;
    assert_kind(&migrated.map(drop).unwrap_err(), ErrorKind::Corrupt);
}

#[tokio::test]
async fn a_key_this_build_cannot_derive_is_a_configuration_error() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let none = HashMap::new();
    get_or_create_keyring(&backend, "pw", &none).await.unwrap();
    let good: serde_json::Value = serde_json::from_slice(&backend.get(CONFIG).await.unwrap().0).unwrap();
    for (field, value) in [("wrapped_key", json!("")), ("kdf_version", json!(99))] {
        let mut config = good.clone();
        config["keys"][0][field] = value;
        replace(&backend, CONFIG, serde_json::to_vec(&config).unwrap()).await;
        let error = get_or_create_keyring(&backend, "pw", &none).await.map(drop);
        assert_kind(&error.unwrap_err(), ErrorKind::Config);
    }
}

crate::not_over_ballots! {
    "S3 has no native range",
#[tokio::test]
async fn an_index_key_of_another_shape_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let cipher = Cipher::disabled();
    let index = SecondaryIndex::new("by", "word", Segment::Raw);
    replace(&backend, "by/word/b.txt", b"stray".to_vec()).await;
    let resolved = index.resolve_range::<u32>(&backend, &cipher, "a", "c").await;
    assert_kind(&resolved.unwrap_err(), ErrorKind::Corrupt);
}
}

#[tokio::test]
async fn a_pointer_a_reindex_cannot_open_is_reported_as_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let cipher = Cipher::from_key(&[7u8; 32], CipherAlgorithm::default());
    let index = SecondaryIndex::new("by", "word", Segment::Raw);
    assert_eq!(NOTES.put(&backend, &cipher, "n", &1u32, None).await.unwrap(), Cas::Ok);
    replace(&backend, "by/word/a.json", b"damaged".to_vec()).await;
    let report = index
        .reindex(&backend, &cipher, &NOTES, |_, _: &u32| [("a".to_string(), 1u32)])
        .await
        .unwrap();
    assert_eq!(report.unreadable.total(), 1, "{report:?}");
    assert_eq!(report.unreadable.kept()[0].kind, ErrorKind::Corrupt);
}

/// A flushed SSTable taken apart: its blocks and footer in the clear.
struct Sstable {
    backend: Arc<LocalBackend>,
    cipher: Cipher,
    key: String,
    blocks: Vec<Vec<u8>>,
    footer: Vec<u8>,
}

impl Sstable {
    fn config(backend: &Arc<LocalBackend>, dir: &Path, schema: Option<Schema>) -> TableConfig {
        let config =
            TableConfig::new(backend.clone(), Cipher::disabled(), "t", dir.join("t.wal")).with_rows_per_block(1);
        match schema {
            Some(schema) => config.with_schema(schema),
            None => config,
        }
    }

    async fn flushed(dir: &Path, schema: Option<Schema>) -> (Table, Sstable) {
        let backend = Arc::new(backend(&dir.join("store")));
        let cipher = Cipher::disabled();
        let typed = schema.is_some();
        let table = Table::open(
            Self::config(&backend, dir, schema),
            WriterAccess::SingleProcess,
            Acknowledge::InLocalLog,
        )
        .await
        .unwrap();
        for key in [b"a", b"b"] {
            if typed {
                table.put_typed(key.to_vec(), vec![Value::Int64(1)]).await.unwrap();
            } else {
                table.put(key.to_vec(), b"v".to_vec()).await.unwrap();
            }
        }
        let key = table.flush().await.unwrap().unwrap().key;
        // A compaction with a single SSTable has nothing to read.
        if typed {
            table.put_typed(b"z".to_vec(), vec![Value::Int64(1)]).await.unwrap();
        } else {
            table.put(b"z".to_vec(), b"v".to_vec()).await.unwrap();
        }
        table.flush().await.unwrap().unwrap();
        let object = backend.get(&key).await.unwrap().0;
        let (body, footer_len) = object.split_last_chunk::<8>().unwrap();
        let (mut blocks, sealed_footer) = body.split_at(body.len() - u64::from_le_bytes(*footer_len) as usize);
        let footer = cipher.open("footer", sealed_footer).unwrap();
        let mut taken = Vec::new();
        while let Some((len, rest)) = blocks.split_first_chunk::<4>() {
            let (sealed, rest) = rest.split_at(u32::from_le_bytes(*len) as usize);
            taken.push(cipher.open("block", sealed).unwrap());
            blocks = rest;
        }
        let sstable = Sstable {
            backend,
            cipher,
            key,
            blocks: taken,
            footer,
        };
        (table, sstable)
    }

    fn seal(&self, plain: &[u8]) -> Vec<u8> {
        self.cipher.seal("any", plain, CompressionStrategy::None).unwrap()
    }

    /// The object holding `blocks` behind a footer of `footer`.
    fn assemble(&self, blocks: &[Vec<u8>], footer: &[u8]) -> Vec<u8> {
        let mut object = Vec::new();
        for block in blocks {
            let sealed = self.seal(block);
            object.extend(u32::try_from(sealed.len()).unwrap().to_le_bytes());
            object.extend(sealed);
        }
        let sealed = self.seal(footer);
        object.extend(&sealed);
        object.extend((sealed.len() as u64).to_le_bytes());
        object
    }

    /// Stores `object` as the SSTable, and lists it at the length it has, so
    /// that a compaction reads it instead of stopping at its size.
    async fn store(&self, object: Vec<u8>) {
        let length = object.len();
        replace(self.backend.as_ref(), &self.key, object).await;
        self.edit_manifest("byte_len", length as u64).await;
    }

    async fn edit_manifest(&self, field: &str, value: u64) {
        let (stored, _) = self.backend.get(MANIFEST).await.unwrap();
        let plain = self.cipher.open(MANIFEST, &stored).unwrap();
        let mut manifest: serde_json::Value = rmp_serde::from_slice(&plain).unwrap();
        let listed = manifest["sstables"].as_array_mut().unwrap();
        let entry = listed.iter_mut().find(|entry| entry["key"] == self.key.as_str());
        entry.unwrap()[field] = json!(value);
        let plain = rmp_serde::to_vec_named(&manifest).unwrap();
        replace(self.backend.as_ref(), MANIFEST, self.seal(&plain)).await;
    }
}

#[tokio::test]
async fn a_footer_that_does_not_add_up_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let (table, sstable) = Sstable::flushed(dir.path(), None).await;
    let footer = &sstable.footer;
    let bloom_len = u32::from_le_bytes(footer[..4].try_into().unwrap()) as usize;
    let mut bad_index = footer[..4 + bloom_len].to_vec();
    bad_index.push(0xc1); // the one byte MessagePack never uses
    let mut too_long = sstable.assemble(&sstable.blocks, footer);
    let at = too_long.len() - 8;
    too_long[at..].copy_from_slice(&u64::MAX.to_le_bytes());
    // A footer under a key this table doesn't have.
    let sealed = Cipher::from_key(&[9u8; 32], CipherAlgorithm::default())
        .seal("footer", footer, CompressionStrategy::None)
        .unwrap();
    let mut unsealed = sstable.assemble(&sstable.blocks, footer);
    let at = unsealed.len() - 8;
    let footer_len = u64::from_le_bytes(unsealed[at..].try_into().unwrap()) as usize;
    unsealed.truncate(at - footer_len);
    unsealed.extend(&sealed);
    unsealed.extend((sealed.len() as u64).to_le_bytes());

    let damaged = [
        ("no room for a bloom length", sstable.assemble(&sstable.blocks, b"")),
        ("a bloom past the end", sstable.assemble(&sstable.blocks, &[0xff; 4])),
        ("no block index", sstable.assemble(&sstable.blocks, &bad_index)),
        ("a length past the object", too_long),
        ("a footer that does not open", unsealed),
        (
            "fewer blocks than listed",
            sstable.assemble(&sstable.blocks[..1], footer),
        ),
        (
            "a block the footer does not list",
            sstable.assemble(&[&sstable.blocks[..], &sstable.blocks[..1]].concat(), footer),
        ),
    ];
    for (what, object) in damaged {
        sstable.store(object).await;
        let error = table.compact().await.map(drop).expect_err(what);
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{what}: {error:#}");
    }
}

#[tokio::test]
async fn a_manifest_that_does_not_fit_its_sstable_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let (table, sstable) = Sstable::flushed(dir.path(), None).await;
    drop(table);
    sstable.edit_manifest("footer_len", u64::MAX / 2).await;
    // A new handle, so that nothing is remembered of the manifest.
    let config = Sstable::config(&sstable.backend, dir.path(), None);
    let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    assert_kind(&table.get(b"a").await.unwrap_err(), ErrorKind::Corrupt);
    assert_kind(&table.scan(None, None).await.unwrap_err(), ErrorKind::Corrupt);

    sstable
        .backend
        .delete(&sstable.key)
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    assert_kind(&table.compact().await.map(drop).unwrap_err(), ErrorKind::Corrupt);
}

#[tokio::test]
async fn a_block_that_is_not_a_typed_block_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![ColumnDef::new("n", ValueKind::Int64)]);
    let (table, sstable) = Sstable::flushed(dir.path(), Some(schema)).await;
    // As long as the block it replaces, so that the footer still points at it.
    let blocks = [vec![0xc1; sstable.blocks[0].len()], sstable.blocks[1].clone()];
    sstable.store(sstable.assemble(&blocks, &sstable.footer)).await;
    assert_kind(&table.compact().await.map(drop).unwrap_err(), ErrorKind::Corrupt);
}

#[tokio::test]
async fn a_record_too_large_for_a_log_frame_is_invalid_input() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(backend(&dir.path().join("store")));
    let config = TableConfig::new(store, Cipher::disabled(), "t", dir.path().join("t.wal"));
    let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    let written = table.put(b"a".to_vec(), vec![0; 64 * 1024 * 1024]).await;
    assert_kind(&written.unwrap_err(), ErrorKind::InvalidInput);
}

/// On 32 bits the end of the second value overflows: it has to be refused, not
/// added up.
#[tokio::test]
async fn a_log_in_the_clear_with_a_value_length_past_any_file_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(backend(&dir.path().join("store")));
    let wal = dir.path().join("t.wal");
    // Put, key length, key, value length, value: as v0.4.0 wrote them.
    let mut log = b"\0\x01\0\0\0a\x01\0\0\0v".to_vec();
    log.extend_from_slice(b"\0\x01\0\0\0b\xff\xff\xff\xff");
    std::fs::write(&wal, &log).unwrap();
    let config = TableConfig::new(store, Cipher::disabled(), "t", wal.clone());
    let opened = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog).await;
    assert_kind(&opened.map(drop).unwrap_err(), ErrorKind::Corrupt);
    assert_eq!(std::fs::read(&wal).unwrap(), log);
}
