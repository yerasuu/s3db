//! A record of the log, sections 4.2, 4.4 and 4.6 of `docs/s3db-commit-log.md`.

use super::bin::{Bin, Digest, Id};
use super::format::{decode, seal, unseal};
use super::forms::REMNANT;
use crate::cipher::Cipher;
use crate::error::{ErrorKind, check};
use anyhow::Result;
use serde::de::Error;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub(super) const VERSION: u32 = 1;
/// What only a [`Fence`] requires.
const FENCE: u32 = 2;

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

#[derive(Clone, Serialize, Deserialize)]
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

/// An object with the rows of one transaction, in the format of an SST. It is stored before anybody
/// knows its position, so its rows have the version 0 and theirs is that of the transaction.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Data {
    pub(super) name: SstName,
    pub(super) bytes: u64,
    pub(super) footer: u32,
    pub(super) digest: Digest,
    /// Of each table, its lowest and highest key and how many rows it has.
    pub(super) tables: Vec<(u32, Bin, Bin, u64)>,
}

/// What a record says of an SST, which is all that anybody goes by to read it.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Sst {
    pub(super) name: SstName,
    pub(super) level: u8,
    /// Of the whole object.
    pub(super) bytes: u64,
    /// The length of its sealed footer, and the digest of it.
    pub(super) footer: u32,
    pub(super) digest: Digest,
    pub(super) rows: u64,
    pub(super) min: Place,
    pub(super) max: Place,
    pub(super) oldest: (u64, u32),
    pub(super) newest: (u64, u32),
}

/// A table and a key in it, in the order that rows are stored in.
pub(super) type Place = (u32, Bin);

/// [`Place`] without owning it.
pub(super) type At<'a> = (u32, &'a [u8]);

pub(super) fn at(place: &Place) -> At<'_> {
    (place.0, &place.1.0)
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
#[derive(Debug, Clone, Serialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct SstName(String);

impl SstName {
    /// A new one, for whoever knows the log up to `lsn`.
    pub(super) fn new(lsn: u64) -> Result<Self> {
        Ok(SstName(format!("{lsn:020}-{:?}.sst", Id::random()?)))
    }

    /// The name of what this object is in the new `database` that is made out of a copy. Always the same one, so that
    /// whoever goes on with that finds what is there. Not the old one: if the half was destroyed and another one begun
    /// at that root, a request of the first that arrives late would take the place of an object of the second.
    pub(super) fn in_copy(&self, database: Id) -> Self {
        let digest = Digest::of(&[database.bytes().as_slice(), self.0.as_bytes()].concat()).bytes();
        let lsn = self.0.split_once('-').map_or("", |(lsn, _)| lsn);
        let id = digest.first_chunk::<16>().map_or(database, |half| Id::from(*half));
        SstName(format!("{lsn}-{id:?}.sst"))
    }

    pub(super) fn as_str(&self) -> &str {
        &self.0
    }
}

/// An [`SstName`], or that of a part of a large value, which is the same without the `.sst`.
#[derive(Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ObjectName(String);

impl ObjectName {
    pub(super) fn is(&self, sst: &SstName) -> bool {
        self.0 == sst.0
    }
}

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

/// What ends the log of a database that is destroyed, at the first position that no record had. It
/// has the fields of every record and no other, and a version that is only its own: whoever doesn't
/// know it can't write past it either.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Fence {
    requires: u32,
    database: Id,
    lsn: u64,
    id: Id,
    /// Always [`Digest::NONE`]: it isn't of any use to know what it ends, and reading that first would let
    /// writers get ahead of it again and again.
    previous: Digest,
}

impl Fence {
    pub(super) fn new(database: Id, lsn: u64) -> Result<Self> {
        Ok(Fence {
            requires: FENCE,
            database,
            lsn,
            id: Id::random()?,
            previous: Digest::NONE,
        })
    }

    pub(super) fn seal(&self, key: &str, cipher: &Cipher) -> Result<Vec<u8>> {
        seal(self, key, cipher)
    }
}

/// The answer to whoever still uses a database that is destroyed. `key` is what says so.
pub(super) fn destroyed(key: &str) -> anyhow::Error {
    ErrorKind::Refused.tag(anyhow::anyhow!(
        "{key} says that this database was destroyed: nothing can be read from it or written to it any more"
    ))
}

/// A stored record that is authentic, and that nobody has looked into yet.
pub(super) struct Opened<'a> {
    key: &'a str,
    plain: Vec<u8>,
    header: Header,
}

impl<'a> Opened<'a> {
    pub(super) fn new(key: &'a str, stored: &[u8], cipher: &Cipher) -> Result<Self> {
        let plain = unseal(cipher, key, stored)?;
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

    /// The database that it says it is of, at the position `lsn`.
    pub(super) fn database_at(&self, lsn: u64) -> Result<Id> {
        let Header { requires, database, .. } = self.header;
        self.id_at(database, lsn)?;
        check!(
            Config,
            requires <= FENCE,
            "{} needs format {requires}, and this version of s3db knows up to {VERSION}: use a newer one",
            self.key
        );
        Ok(database)
    }

    /// Whether it is a [`Fence`], whole and of that place.
    pub(super) fn is_fence_of(&self, database: Id, lsn: u64) -> bool {
        self.header.requires == FENCE
            && self.id_at(database, lsn).is_ok()
            && decode::<Fence>(self.key, &self.plain).is_ok()
    }

    /// The record, which has to be the one of `database` at `lsn`. An error if it is a [`Fence`]: nothing
    /// can go on from there.
    pub(super) fn record(&self, database: Id, lsn: u64) -> Result<Record> {
        self.id_at(database, lsn)?;
        let Opened { key, plain, header } = self;
        if self.is_fence_of(database, lsn) {
            return Err(destroyed(key));
        }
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
        seal(self, key, cipher)
    }

    /// Whether it only moves rows out of the log, or merges those that are out of it.
    pub(super) fn is_maintenance(&self) -> bool {
        self.txns.is_empty() && self.edits.iter().all(|edit| matches!(edit, Edit::Tables { .. }))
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
                .is_none_or(|data| self.writes.is_empty() && data.is_well_formed())
    }
}

impl Data {
    /// As for [`Sst::is_well_formed`].
    fn is_well_formed(&self) -> bool {
        !self.tables.is_empty()
            && self.tables.is_sorted_by(|(a, ..), (b, ..)| a < b)
            && self.tables.iter().all(|(_, min, max, rows)| *rows > 0 && min <= max)
    }
}

impl Sst {
    /// `to` is the last position that it can have rows of. One that breaks this would be passed over
    /// by reads that need it.
    pub(super) fn is_well_formed(&self, to: u64) -> bool {
        self.rows > 0 && self.min <= self.max && self.oldest <= self.newest && self.oldest.0 > 0 && self.newest.0 <= to
    }
}

impl Edit {
    fn is_well_formed(&self) -> bool {
        match self {
            Edit::Tables { to, remove, add, .. } => {
                remove.is_sorted_by(|a, b| a < b)
                    && add.is_sorted_by(|a, b| (a.level, &a.name) < (b.level, &b.name))
                    && add.iter().all(|sst| sst.is_well_formed(*to))
            }
            Edit::Candidates { names } => names.is_sorted_by(|a, b| a < b),
            Edit::CreateTable { .. } | Edit::Options { .. } | Edit::Noop => true,
        }
    }
}
