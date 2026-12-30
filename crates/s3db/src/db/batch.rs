//! What a transaction writes, and the limits of section 4.8 of `docs/s3db-commit-log.md`.

use super::Version;
use super::bin::Bin;
use super::queue::Size;
use super::record::{At, Txn, Write};
use super::rows::{AT_ONCE, ROW_OVERHEAD, drop_apart};
use super::sst::{NO_VERSION, Row, bytes_apart, max_footer_bytes};
use super::state::{Flushed, Shared, Tables, no_table};
use super::upload::Apart;
use crate::error::check;
use anyhow::Result;
use std::collections::{BTreeMap, BTreeSet};

const MAX_NAME_LEN: usize = 64;
const MAX_KEY_LEN: usize = 1024;
pub(super) const MAX_VALUE_LEN: usize = 1024 * 1024;
pub(super) const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;
const MAX_OPERATIONS: usize = 10_000;

/// What the encoding of a write, and of a transaction, adds to its keys and values, at most.
const WRITE_OVERHEAD: usize = 16;
const TXN_OVERHEAD: usize = 16;
/// A larger transaction has its rows in an object of their own, so that nobody has to download
/// them to follow the log.
const MAX_INLINE_BYTES: usize = 64 * 1024;
/// What naming that object adds to a record, at most, and what each of its tables does besides two
/// keys.
const DATA_OVERHEAD: usize = 256;
const DATA_TABLE_OVERHEAD: usize = 32;

/// Writes that are committed together, all of them or none.
///
/// Keys and values are any bytes. Several writes of the same key are one, the last.
///
/// It can have conditions on what is stored, of the rows that it writes or of any other. If one
/// of them doesn't hold right before the batch, nothing of it is written, and the commit ends
/// with [`crate::ErrorKind::Conflict`]. The writes of the batch itself don't count.
///
/// One with more than 64 KiB, some bytes for each write included, takes two requests to the store
/// instead of one, and its rows are read from there until they are written again.
///
/// Its limits are checked when it is committed: a key has 1 to 1024 bytes, a value 1 MiB at
/// most, and a batch at least one write, and 10 000 writes and conditions with 16 MiB of keys
/// and values at most.
///
/// ```
/// use s3db::ErrorKind;
/// use s3db::db::{Batch, Database};
/// use std::time::Duration;
///
/// async fn rename(database: &Database, from: &str, to: &str, user: &[u8]) -> anyhow::Result<()> {
///     let mut batch = Batch::new();
///     batch.delete("users", from).put("users", to, user);
///     database.commit(batch, Duration::from_secs(10)).await?;
///     Ok(())
/// }
///
/// /// Adds one to a counter, whoever else does it at the same time.
/// async fn count(database: &Database, name: &str) -> anyhow::Result<()> {
///     loop {
///         let row = database.latest().await?.get("counters", name).await?;
///         let mut batch = Batch::new();
///         let count = match row {
///             Some(row) => {
///                 batch.require_version("counters", name, row.version);
///                 String::from_utf8(row.value)?.parse::<u64>()?
///             }
///             None => {
///                 batch.require_absent("counters", name);
///                 0
///             }
///         };
///         batch.put("counters", name, (count + 1).to_string());
///         match database.commit(batch, Duration::from_secs(10)).await {
///             Err(error) if ErrorKind::of(&error) == ErrorKind::Conflict => {}
///             ended => return ended.map(drop),
///         }
///     }
/// }
/// ```
#[derive(Clone, Default)]
#[must_use = "it does nothing until it is committed"]
pub struct Batch {
    /// By table and key, without a value for a deletion.
    writes: BTreeMap<String, BTreeMap<Vec<u8>, Option<Vec<u8>>>>,
    /// By table. A set, since two that contradict each other must both be checked.
    conditions: BTreeMap<String, BTreeSet<Required>>,
}

/// A key and the version its row has to have, or `None` if there has to be none.
type Required = (Vec<u8>, Option<Version>);

/// A [`Batch`] with its tables by identifier.
pub(super) struct Resolved {
    pub(super) writes: Writes,
    pub(super) conditions: Vec<Condition>,
}

/// Frees what is over, in a thread apart if it takes longer than starting one does.
pub(super) fn free_apart(done: Vec<Resolved>) {
    if done.iter().map(Resolved::count).sum::<usize>() > AT_ONCE {
        drop_apart(done);
    }
}

impl Resolved {
    /// How many writes and conditions it has to free, at most.
    pub(super) fn count(&self) -> usize {
        self.writes.len() + self.conditions.len()
    }
}

pub(super) enum Writes {
    /// They go in the record.
    Inline(Vec<Write>),
    Apart(Apart),
}

impl Writes {
    /// The rows it writes, and whether each is there afterwards.
    pub(super) fn written(&self) -> impl Iterator<Item = (At<'_>, bool)> {
        let (inline, apart) = match self {
            Writes::Inline(writes) => (Some(writes), None),
            Writes::Apart(apart) => (None, Some(apart)),
        };
        let inline = inline.into_iter().flatten();
        inline
            .map(|write| ((write.table, write.key.0.as_slice()), write.value.is_some()))
            .chain(apart.into_iter().flat_map(Apart::written))
    }

    /// How many rows it writes. None while the rows of one that is [`Self::Apart`] are lent.
    pub(super) fn len(&self) -> usize {
        match self {
            Writes::Inline(writes) => writes.len(),
            Writes::Apart(apart) => apart.len(),
        }
    }

    /// Whether everything that goes before the record is stored.
    pub(super) fn is_ready(&self, state: &Shared) -> bool {
        match self {
            Writes::Inline(_) => true,
            Writes::Apart(apart) => apart.is_ready(state),
        }
    }

    /// What a record has of them, once [`Self::is_ready`]. Those that go in it are moved there.
    pub(super) fn txn(&mut self) -> Txn {
        let (writes, data) = match self {
            Writes::Inline(writes) => (std::mem::take(writes), None),
            Writes::Apart(apart) => (Vec::new(), apart.data().cloned()),
        };
        Txn {
            key: None,
            writes,
            data,
        }
    }

    /// The record with `txn` was not stored.
    pub(super) fn take_back(&mut self, txn: Txn) {
        if let Writes::Inline(writes) = self {
            *writes = txn.writes;
        }
    }
}

pub(super) struct Condition {
    pub(super) table: u32,
    pub(super) key: Vec<u8>,
    /// `None` if there has to be no row.
    pub(super) version: Option<Version>,
    /// What the objects say of the row, once they were read.
    pub(super) flushed: Option<Flushed>,
}

impl Condition {
    pub(super) fn at(&self) -> At<'_> {
        (self.table, &self.key)
    }
}

impl std::fmt::Debug for Batch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Neither keys nor values: it may end up in a log.
        f.debug_struct("Batch")
            .field("writes", &self.len())
            .field("conditions", &self.count_conditions())
            .finish_non_exhaustive()
    }
}

impl Batch {
    pub fn new() -> Self {
        Batch::default()
    }

    /// Stores `value`, whether the row exists or not. An empty one is a value, not a deletion.
    pub fn put(&mut self, table: impl Into<String>, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> &mut Self {
        self.write(table.into(), key.into(), Some(value.into()))
    }

    /// Deletes the row, if it is there.
    pub fn delete(&mut self, table: impl Into<String>, key: impl Into<Vec<u8>>) -> &mut Self {
        self.write(table.into(), key.into(), None)
    }

    fn write(&mut self, table: String, key: Vec<u8>, value: Option<Vec<u8>>) -> &mut Self {
        self.writes.entry(table).or_default().insert(key, value);
        self
    }

    /// Only commits the batch if there is no such row. One that was deleted isn't there.
    pub fn require_absent(&mut self, table: impl Into<String>, key: impl Into<Vec<u8>>) -> &mut Self {
        self.require(table.into(), key.into(), None)
    }

    /// Only commits the batch if the row is there and `version` is the one that wrote it, which is
    /// what [`Row::version`](super::Row::version) says, and what the commit returned.
    pub fn require_version(
        &mut self,
        table: impl Into<String>,
        key: impl Into<Vec<u8>>,
        version: Version,
    ) -> &mut Self {
        self.require(table.into(), key.into(), Some(version))
    }

    fn require(&mut self, table: String, key: Vec<u8>, version: Option<Version>) -> &mut Self {
        self.conditions.entry(table).or_default().insert((key, version));
        self
    }

    fn count_conditions(&self) -> usize {
        self.conditions.values().map(BTreeSet::len).sum()
    }

    /// How many writes and conditions it has.
    pub(super) fn count(&self) -> usize {
        self.len() + self.count_conditions()
    }

    /// How many rows it writes. Its conditions don't count.
    #[must_use]
    pub fn len(&self) -> usize {
        self.writes.values().map(BTreeMap::len).sum()
    }

    /// Whether it writes nothing. It can't be committed then, whatever its conditions.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.writes.is_empty()
    }

    pub(super) fn validate(&self) -> Result<()> {
        self.tables().try_for_each(validate_table_name)?;
        check!(InvalidInput, !self.is_empty(), "a batch has at least one write");
        let count = self.count();
        check!(
            InvalidInput,
            count <= MAX_OPERATIONS,
            "a batch has {MAX_OPERATIONS} writes and conditions at most, and this one has {count}"
        );
        for key in self.keys() {
            check!(
                InvalidInput,
                (1..=MAX_KEY_LEN).contains(&key.len()),
                "the key of a row has 1 to {MAX_KEY_LEN} bytes, and one has {}",
                key.len()
            );
        }
        for value in self.writes.values().flat_map(BTreeMap::values).flatten() {
            check!(
                InvalidInput,
                value.len() <= MAX_VALUE_LEN,
                "a value has {MAX_VALUE_LEN} bytes at most, and one has {}",
                value.len()
            );
        }
        let bytes = self.size().held;
        check!(
            InvalidInput,
            bytes <= MAX_BATCH_BYTES,
            "the keys and values of a batch have {MAX_BATCH_BYTES} bytes at most, and these have {bytes}"
        );
        Ok(())
    }

    /// The names of the tables it writes to or has conditions on.
    fn tables(&self) -> impl Iterator<Item = &str> {
        self.writes.keys().chain(self.conditions.keys()).map(String::as_str)
    }

    fn keys(&self) -> impl Iterator<Item = &[u8]> {
        let written = self.writes.values().flat_map(BTreeMap::keys);
        let required = self.conditions.values().flatten().map(|(key, _)| key);
        written.chain(required).map(Vec::as_slice)
    }

    fn written_bytes(&self) -> usize {
        let rows = self.writes.values().flatten();
        rows.map(|(key, value)| key.len() + value.as_ref().map_or(0, Vec::len))
            .sum()
    }

    pub(super) fn size(&self) -> Size {
        let written = self.written_bytes();
        let required = self.conditions.values().flatten().map(|(key, _)| key.len());
        let inline = self.inline_bytes();
        let (stored, unflushed) = match inline > MAX_INLINE_BYTES {
            true => {
                let keys = self.range_keys_bytes();
                let named = TXN_OVERHEAD + DATA_OVERHEAD + DATA_TABLE_OVERHEAD * self.writes.len() + keys;
                let longest_key = self.writes.values().flat_map(BTreeMap::keys).map(Vec::len).max();
                let footer = max_footer_bytes(self.len(), written, longest_key.unwrap_or(0));
                (named, bytes_apart(self.writes.len(), keys, footer))
            }
            false => (inline, written + ROW_OVERHEAD * self.len()),
        };
        Size {
            held: written + required.sum::<usize>(),
            stored,
            // Only one that names more tables than a database can have gets there: 12 MiB is the most for the
            // others. It is never stored, but it has to get to where it is turned down for that.
            unflushed: unflushed.min(MAX_BATCH_BYTES),
        }
    }

    /// How much it takes up in a record that has its rows, at most.
    fn inline_bytes(&self) -> usize {
        TXN_OVERHEAD + self.written_bytes() + WRITE_OVERHEAD * self.len()
    }

    /// The lowest and the highest key of each table, which a record says of the rows that aren't in it.
    fn range_keys_bytes(&self) -> usize {
        let tables = self.writes.values().filter_map(|rows| {
            let ((first, _), (last, _)) = (rows.first_key_value()?, rows.last_key_value()?);
            Some(first.len() + last.len())
        });
        tables.sum()
    }

    pub(super) fn has_its_tables_in(&self, tables: &Tables) -> bool {
        self.tables().all(|name| tables.id(name).is_some())
    }

    /// With its writes in the order they are stored in.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::NotFound`] if a table isn't in `tables`.
    pub(super) fn resolve(self, tables: &Tables) -> Result<Resolved> {
        let id = |name: &str| tables.id(name).ok_or_else(|| no_table(name));
        let is_large = self.inline_bytes() > MAX_INLINE_BYTES;
        let mut conditions = Vec::with_capacity(self.count_conditions());
        for (name, required) in self.conditions {
            let table = id(&name)?;
            conditions.extend(required.into_iter().map(|(key, version)| Condition {
                table,
                key,
                version,
                flushed: None,
            }));
        }
        let by_id = self.writes.into_iter().map(|(name, rows)| Ok((id(&name)?, rows)));
        let by_id: BTreeMap<_, _> = by_id.collect::<Result<_>>()?;
        let rows = by_id.into_iter().flat_map(|(table, rows)| {
            rows.into_iter()
                .map(move |(key, value)| (table, Bin(key), value.map(Bin)))
        });
        let writes = match is_large {
            true => Writes::Apart(Apart::new(
                rows.map(|(table, key, value)| Row {
                    table,
                    key,
                    version: NO_VERSION,
                    value,
                })
                .collect(),
            )),
            false => Writes::Inline(rows.map(|(table, key, value)| Write { table, key, value }).collect()),
        };
        Ok(Resolved { writes, conditions })
    }
}

/// Not in the record, only here: a later version may take other names.
pub(super) fn validate_table_name(name: &str) -> Result<()> {
    let is_name = name
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'));
    check!(
        InvalidInput,
        is_name && (1..=MAX_NAME_LEN).contains(&name.len()),
        "invalid name of a table: it has 1 to {MAX_NAME_LEN} characters of [A-Za-z0-9_-]"
    );
    Ok(())
}
