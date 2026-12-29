//! A record of the log, sections 4.2, 4.4 and 4.6 of `docs/s3db-commit-log.md`: all of the
//! format, also what this version can't apply yet, so that it is told from damage.

use super::bin::{Bin, Digest, Id};
use super::format::decode;
use crate::cipher::{Cipher, CompressionStrategy};
use crate::error::{ErrorKind, check};
use anyhow::{Context, Result};
use serde::de::Error;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub(super) const VERSION: u32 = 1;

/// What a trimmed record leaves in its place starts with this, in the clear.
const REMNANT: &[u8; 16] = b"s3db remnant 1\n\0";

pub(super) fn is_remnant(stored: &[u8]) -> bool {
    stored.starts_with(REMNANT)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    pub(super) requires: u32,
    pub(super) database: Id,
    pub(super) lsn: u64,
    pub(super) id: Id,
    pub(super) previous: Digest,
    pub(super) txns: Vec<Txn>,
    pub(super) edits: Vec<Edit>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Txn {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) key: Option<IdempotencyKey>,
    pub(super) writes: Vec<Write>,
    /// The rows are in this object instead of in `writes`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) data: Option<Data>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub(super) enum IdempotencyKey {
    /// Of this crate's making.
    Own { id: Id, created: u64 },
    /// Of a client of the application, with the fingerprint of what it asked for.
    Client { id: Id, request: Id },
}

/// Stored as `[table, key, value]`, without a value for a deletion.
pub(super) struct Write {
    pub(super) table: u32,
    pub(super) key: Bin,
    pub(super) value: Option<Bin>,
}

impl Serialize for Write {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (self.table, &self.key, &self.value).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Write {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (table, key, value) = Deserialize::deserialize(deserializer)?;
        Ok(Write { table, key, value })
    }
}

/// An object with the rows of one transaction.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Data {
    name: SstName,
    bytes: u64,
    footer: u32,
    digest: Digest,
    /// Of each table, its lowest and highest key and how many rows it has.
    tables: Vec<(u32, Bin, Bin, u64)>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Sst {
    name: SstName,
    level: u8,
    bytes: u64,
    footer: u32,
    digest: Digest,
    rows: u64,
    min: (u32, Bin),
    max: (u32, Bin),
    oldest: (u64, u32),
    newest: (u64, u32),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub(super) enum Edit {
    Tables {
        from: u64,
        to: u64,
        remove: Vec<SstName>,
        add: Vec<Sst>,
    },
    Candidates {
        names: Vec<ObjectName>,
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

/// `<20 digits>-<32 hex>.sst`. It becomes part of a key, so nothing else is taken.
#[derive(Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct SstName(String);

/// An [`SstName`], or that of a part of a large value, which is the same without the `.sst`.
#[derive(Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ObjectName(String);

fn is_object_name(name: &str) -> bool {
    name.split_once('-').is_some_and(|(lsn, random)| {
        lsn.len() == 20
            && lsn.bytes().all(|byte| byte.is_ascii_digit())
            && random.len() == 32
            && random.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    })
}

impl<'de> Deserialize<'de> for SstName {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        match name.strip_suffix(".sst").is_some_and(is_object_name) {
            true => Ok(SstName(name)),
            false => Err(D::Error::custom("invalid name of an SST")),
        }
    }
}

impl<'de> Deserialize<'de> for ObjectName {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        match is_object_name(name.strip_suffix(".sst").unwrap_or(&name)) {
            true => Ok(ObjectName(name)),
            false => Err(D::Error::custom("invalid name of an object")),
        }
    }
}

/// What the records of every version have, whatever else a newer one adds.
#[derive(Deserialize)]
struct Header {
    requires: u32,
    database: Id,
    lsn: u64,
    id: Id,
}

/// A stored record that is authentic, and that nobody has looked into yet.
pub(super) struct Opened<'a> {
    key: &'a str,
    plain: Vec<u8>,
    header: Header,
}

impl<'a> Opened<'a> {
    pub(super) fn new(key: &'a str, sealed: &[u8], cipher: &Cipher) -> Result<Self> {
        let plain = cipher
            .open(key, sealed)
            .with_context(|| format!("couldn't open {key}: it is damaged, or sealed under another key"))
            .map_err(|e| ErrorKind::Corrupt.tag(e))?;
        let header = decode(key, &plain)?;
        Ok(Opened { key, plain, header })
    }

    pub(super) fn id(&self) -> Id {
        self.header.id
    }

    /// [`Self::id`], of a record that has to be the one of `database` at `lsn`.
    pub(super) fn id_at(&self, database: Id, lsn: u64) -> Result<Id> {
        let Opened { key, header, .. } = self;
        check!(
            Corrupt,
            header.database == database && header.lsn == lsn,
            "{key} has the record of another place: it was copied there"
        );
        Ok(header.id)
    }

    /// The record, which has to be the one of `database` at `lsn`.
    pub(super) fn record(&self, database: Id, lsn: u64) -> Result<Record> {
        self.id_at(database, lsn)?;
        let Opened { key, plain, header } = self;
        // Before the strict decoding, which would take a field of a newer version for damage.
        check!(
            Config,
            header.requires <= VERSION,
            "{key} needs format {}, and this version of s3db knows up to {VERSION}: use a newer one",
            header.requires
        );
        let record: Record = decode(key, plain)?;
        check!(
            Corrupt,
            record.requires == VERSION && record.is_well_formed(),
            "{key} breaks the rules of its format: it is damaged"
        );
        Ok(record)
    }
}

impl Record {
    pub(super) fn seal(&self, key: &str, cipher: &Cipher) -> Result<Vec<u8>> {
        let plain = rmp_serde::to_vec_named(self).with_context(|| format!("encoding {key}"))?;
        cipher
            .seal(key, &plain, CompressionStrategy::None)
            .with_context(|| format!("sealing {key}"))
    }

    fn is_well_formed(&self) -> bool {
        self.txns.iter().all(Txn::is_well_formed) && self.edits.iter().all(Edit::is_well_formed)
    }
}

impl Txn {
    fn is_well_formed(&self) -> bool {
        self.writes.is_sorted_by(|a, b| (a.table, &a.key) < (b.table, &b.key))
            && self
                .data
                .as_ref()
                .is_none_or(|data| self.writes.is_empty() && data.tables.is_sorted_by(|(a, ..), (b, ..)| a < b))
    }
}

impl Edit {
    fn is_well_formed(&self) -> bool {
        match self {
            Edit::Tables { remove, add, .. } => {
                remove.is_sorted_by(|a, b| a < b) && add.is_sorted_by(|a, b| (a.level, &a.name) < (b.level, &b.name))
            }
            Edit::Candidates { names } => names.is_sorted_by(|a, b| a < b),
            Edit::CreateTable { .. } | Edit::Options { .. } | Edit::Noop => true,
        }
    }
}
