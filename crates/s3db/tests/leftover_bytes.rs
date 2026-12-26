//! A stored value with bytes left over after it was cut short by damage. Taken
//! for a whole one, a single flipped bit empties a table or an entry, and the
//! next write makes that permanent.
//!
//! Mostly with encryption disabled: otherwise such damage doesn't get past
//! authentication.

use s3db::ErrorKind;
use s3db::migrate::migrate_entries;
use s3db::{
    Acknowledge, Backend, Cas, Cipher, Collection, CompressionStrategy, LocalBackend, LocalEngine, LocalParams,
    Rewrite, Table, TableConfig, WriterAccess, get_json, put_json,
};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::Arc;

const MANIFEST: &str = "t/MANIFEST.json";

/// Nonce and header, ahead of the plaintext of an object that isn't encrypted.
const SEALED_PREFIX: usize = 24 + 1;

/// What v0.6.3 stored. Nothing follows the list, so an empty one leaves every
/// entry behind as leftovers.
#[derive(Default, Serialize, Deserialize)]
struct OldManifest {
    sstables: Vec<OldEntry>,
}

#[derive(Serialize, Deserialize)]
struct OldEntry {
    key: String,
    min_key: Vec<u8>,
    max_key: Vec<u8>,
    byte_len: u64,
    footer_len: u64,
    level: u32,
    flushed_at_ms: u64,
}

fn bucket(dir: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        dir.join("bucket").to_string_lossy().into_owned(),
        LocalEngine::Redb,
    )))
}

async fn overwrite(backend: &dyn Backend, key: &str, body: Vec<u8>) {
    let (_, etag) = backend.get(key).await.unwrap();
    let written = backend.put_cas(key, body, etag.as_deref()).await.unwrap();
    assert_eq!(written, Cas::Ok);
}

/// Turns the list of one at `at` into an empty list, and back.
async fn flip_list(backend: &dyn Backend, key: &str, at: usize) {
    let (mut body, _) = backend.get(key).await.unwrap();
    assert!(matches!(body[at], 0x90 | 0x91), "{:#x} at {at} of {key}", body[at]);
    body[at] ^= 1;
    overwrite(backend, key, body).await;
}

/// A table of one row whose manifest is as v0.6.3 wrote it. Returns the key of
/// its SSTable.
async fn old_table(backend: &Arc<dyn Backend>, cipher: &Cipher, dir: &Path) -> String {
    let config = TableConfig::new(backend.clone(), cipher.clone(), "t", dir.join("old.wal"));
    let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    table.put(b"a".to_vec(), vec![1]).await.unwrap();
    let flushed = table.flush().await.unwrap().unwrap();
    store_as_old(backend.as_ref(), cipher).await;
    flushed.key
}

/// Opening a table to write stores the manifest as this version does.
async fn store_as_old(backend: &dyn Backend, cipher: &Cipher) {
    let (manifest, etag) = get_json::<OldManifest>(backend, MANIFEST, cipher).await.unwrap();
    let written = put_json(backend, MANIFEST, &manifest, etag.as_deref(), cipher).await;
    assert_eq!(written.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn one_flipped_bit_does_not_empty_a_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (bucket(dir.path()), Cipher::disabled());
    old_table(&backend, &cipher, dir.path()).await;
    let config = || TableConfig::new(backend.clone(), cipher.clone(), "t", dir.path().join("t.wal"));
    let table = Table::open(config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    store_as_old(backend.as_ref(), &cipher).await;
    assert_eq!(table.get(b"a").await.unwrap(), Some(vec![1]));

    let list = SEALED_PREFIX + 1 + 1 + "sstables".len();
    flip_list(backend.as_ref(), MANIFEST, list).await;
    let error = table.get(b"a").await.expect_err("the row is there, only not listed");
    assert!(format!("{error:#}").contains("left over"), "{error:#}");
    assert!(table.scan(None, None).await.is_err());
    table.put(b"b".to_vec(), vec![2]).await.unwrap();
    assert!(table.flush().await.is_err(), "would drop the first SSTable for good");
    drop(table);
    assert!(
        Table::open(config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .is_err()
    );

    flip_list(backend.as_ref(), MANIFEST, list).await;
    let table = Table::open(config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    table.flush().await.unwrap().unwrap();
    assert_eq!(table.scan(None, None).await.unwrap().len(), 2);
}

#[tokio::test]
async fn one_flipped_bit_does_not_empty_a_block() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (bucket(dir.path()), Cipher::disabled());
    let sstable = old_table(&backend, &cipher, dir.path()).await;
    // Past the length of the first block.
    flip_list(backend.as_ref(), &sstable, 4 + SEALED_PREFIX).await;

    let config = TableConfig::new(backend.clone(), cipher.clone(), "t", dir.path().join("t.wal"));
    let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    let error = table.get(b"a").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert!(table.scan(None, None).await.is_err());
    table.put(b"b".to_vec(), vec![2]).await.unwrap();
    table.flush().await.unwrap().unwrap();
    assert!(table.compact().await.is_err(), "would delete the damaged SSTable");
}

/// Reading an entry as less than it holds is bad enough, and migrating it would
/// write that back.
#[tokio::test]
async fn an_entry_with_leftovers_is_neither_read_nor_migrated() {
    #[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
    struct Tags {
        tags: Vec<String>,
    }
    const DOCS: Collection = Collection::new("docs");

    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    let cipher = Arc::new(Cipher::from_key(&[7; 32], Default::default()));
    let value = Tags { tags: vec!["a".into()] };
    assert_eq!(
        DOCS.put(backend.as_ref(), &cipher, "one", &value, None).await.unwrap(),
        Cas::Ok
    );
    let key = DOCS.key("one").unwrap();
    let mut plain = rmp_serde::to_vec_named(&value).unwrap();
    plain.push(0xc0);
    let damaged = cipher.seal(&key, &plain, CompressionStrategy::None).unwrap();
    overwrite(backend.as_ref(), &key, damaged.clone()).await;

    assert!(get_json::<Tags>(backend.as_ref(), &key, &cipher).await.is_err());
    assert!(DOCS.list_all::<Tags>(&backend, &cipher).await.is_err());
    let migrated = migrate_entries::<Tags, Tags, _>(backend.as_ref(), &cipher, &DOCS, 1, "same", |old| {
        Ok(Rewrite::Write(old))
    })
    .await;
    assert!(migrated.is_err());
    assert_eq!(backend.get(&key).await.unwrap().0, damaged);
}
