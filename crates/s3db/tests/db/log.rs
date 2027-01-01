//! The records of a log as `docs/s3db-commit-log.md` describes them, to read those that the
//! crate writes and to write those that it can't.

use super::store::{cipher, put};
use s3db::{Backend, CompressionStrategy};
use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;
use sha2::{Digest, Sha256};

pub fn key(lsn: u64) -> String {
    format!("app/main/log/{:016}/{:04}", lsn / 10_000, lsn % 10_000)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub requires: u32,
    pub database: ByteBuf,
    pub lsn: u64,
    pub id: ByteBuf,
    pub previous: ByteBuf,
    pub txns: Vec<Txn>,
    pub edits: Vec<Edit>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Txn {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<IdempotencyKey>,
    pub writes: Vec<(u32, ByteBuf, Option<ByteBuf>)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Data>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdempotencyKey {
    Own { id: ByteBuf, created: u64 },
    Client { id: ByteBuf, request: ByteBuf },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Data {
    pub name: String,
    pub bytes: u64,
    pub footer: u32,
    pub digest: ByteBuf,
    pub tables: Vec<(u32, ByteBuf, ByteBuf, u64)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Sst {
    pub name: String,
    pub level: u8,
    pub bytes: u64,
    pub footer: u32,
    pub digest: ByteBuf,
    pub rows: u64,
    pub min: (u32, ByteBuf),
    pub max: (u32, ByteBuf),
    pub oldest: (u64, u32),
    pub newest: (u64, u32),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Edit {
    Tables {
        from: u64,
        to: u64,
        remove: Vec<String>,
        add: Vec<Sst>,
    },
    Candidates {
        names: Vec<String>,
    },
    CreateTable {
        name: String,
    },
    Options {
        key_window: u64,
        retention: u64,
    },
    Noop,
}

pub fn create_table(name: &str) -> Edit {
    Edit::CreateTable { name: name.to_string() }
}

/// What the remnant of a record starts with, in the clear.
pub const HEADER: &[u8] = b"s3db remnant 1\n\0";

pub fn txn(writes: &[(u32, &str, Option<&str>)]) -> Txn {
    let bytes = |text: &str| ByteBuf::from(text.as_bytes());
    Txn {
        writes: writes
            .iter()
            .map(|(table, key, value)| (*table, bytes(key), value.map(bytes)))
            .collect(),
        ..Txn::default()
    }
}

/// The records of the log, checking that each one follows the one before. Without those that were
/// trimmed, which can only be the first ones.
pub async fn records(backend: &dyn Backend) -> Vec<Record> {
    let mut found = Vec::new();
    let mut previous = Some(ByteBuf::from([0; 32]));
    let listed = backend.list_prefix("app/main/log/").await.unwrap();
    for lsn in 1..=u64::try_from(listed.len()).unwrap() {
        let key = key(lsn);
        let (stored, etag) = backend.get(&key).await.unwrap();
        assert!(etag.is_some(), "a gap at {lsn}");
        if found.is_empty() && stored.starts_with(HEADER) {
            previous = None;
            continue;
        }
        let plain = opened(&key, &stored);
        let record: Record = rmp_serde::from_slice(&plain).unwrap();
        assert_eq!((record.requires, record.lsn), (1, lsn));
        assert!(previous.is_none_or(|previous| previous == record.previous), "{lsn}");
        previous = Some(ByteBuf::from(Sha256::digest(&stored).to_vec()));
        found.push(record);
    }
    found
}

/// A record that is right to write next.
pub async fn next(backend: &dyn Backend, txns: Vec<Txn>, edits: Vec<Edit>) -> Record {
    let lsn = u64::try_from(backend.list_prefix("app/main/log/").await.unwrap().len()).unwrap() + 1;
    let previous = match lsn {
        1 => vec![0; 32],
        _ => Sha256::digest(backend.get(&key(lsn - 1)).await.unwrap().0).to_vec(),
    };
    #[derive(Deserialize)]
    struct Format {
        database: ByteBuf,
    }
    let format = backend.get("app/main/FORMAT").await.unwrap().0;
    let format = opened("app/main/FORMAT", &format);
    Record {
        requires: 1,
        database: rmp_serde::from_slice::<Format>(&format).unwrap().database,
        lsn,
        id: ByteBuf::from([9; 16]),
        previous: ByteBuf::from(previous),
        txns,
        edits,
    }
}

/// `object` as it is stored: with its SHA-256 behind it.
pub fn digested(mut object: Vec<u8>) -> Vec<u8> {
    let digest = Sha256::digest(&object);
    object.extend_from_slice(&digest);
    object
}

/// What is before the SHA-256 that `stored` ends with, which has to be right.
pub fn undigested(stored: &[u8]) -> &[u8] {
    let (object, digest) = stored.split_at(stored.len() - 32);
    assert_eq!(digest, Sha256::digest(object).as_slice());
    object
}

/// What is inside the seal of the object `stored` at `key`, which is sealed whole.
pub fn opened(key: &str, stored: &[u8]) -> Vec<u8> {
    cipher().open(key, undigested(stored)).unwrap()
}

/// The object that `plain` is stored as at `key`.
pub fn sealed_bytes(key: &str, plain: &[u8]) -> Vec<u8> {
    digested(cipher().seal(key, plain, CompressionStrategy::None).unwrap())
}

pub fn sealed(key: &str, value: &impl Serialize) -> Vec<u8> {
    sealed_bytes(key, &rmp_serde::to_vec_named(value).unwrap())
}

pub async fn append(backend: &dyn Backend, txns: Vec<Txn>, edits: Vec<Edit>) {
    let record = next(backend, txns, edits).await;
    let key = key(record.lsn);
    put(backend, &key, &sealed(&key, &record)).await;
}
