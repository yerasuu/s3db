//! What a transaction writes, and the limits of section 4.8 of `docs/s3db-commit-log.md`.

use super::Version;
use super::bin::Bin;
use super::queue::Size;
use super::record::{At, Write};
use super::state::{Flushed, Tables, no_table};
use crate::error::check;
use anyhow::Result;
use std::collections::{BTreeMap, BTreeSet};

const MAX_NAME_LEN: usize = 64;
const MAX_KEY_LEN: usize = 1024;
const MAX_VALUE_LEN: usize = 1024 * 1024;
pub(super) const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;
const MAX_OPERATIONS: usize = 10_000;

/// What the encoding of a write, and of a transaction, adds to its keys and values, at most.
const WRITE_OVERHEAD: usize = 16;
const TXN_OVERHEAD: usize = 16;

/// Writes that are committed together, all of them or none.
///
/// Keys and values are any bytes. Several writes of the same key are one, the last.
///
/// It can have conditions on what is stored, of the rows that it writes or of any other. If one
/// of them doesn't hold right before the batch, nothing of it is written, and the commit ends
/// with [`crate::ErrorKind::Conflict`]. The writes of the batch itself don't count.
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
    pub(super) writes: Vec<Write>,
    pub(super) conditions: Vec<Condition>,
}

pub(super) struct Condition {
    pub(super) table: u32,
    pub(super) key: Vec<u8>,
    /// `None` if there has to be no row.
    pub(super) version: Option<Version>,
    /// What the SSTs say of the row, once they were read.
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
        let count = self.len() + self.count_conditions();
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

    pub(super) fn size(&self) -> Size {
        let rows = self.writes.values().flatten();
        let written: usize = rows
            .map(|(key, value)| key.len() + value.as_ref().map_or(0, Vec::len))
            .sum();
        let required = self.conditions.values().flatten().map(|(key, _)| key.len());
        Size {
            held: written + required.sum::<usize>(),
            stored: TXN_OVERHEAD + written + WRITE_OVERHEAD * self.len(),
        }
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
        let writes = by_id.into_iter().flat_map(|(table, rows)| {
            rows.into_iter().map(move |(key, value)| Write {
                table,
                key: Bin(key),
                value: value.map(Bin),
            })
        });
        Ok(Resolved {
            writes: writes.collect(),
            conditions,
        })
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
