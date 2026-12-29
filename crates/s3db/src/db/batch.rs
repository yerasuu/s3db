//! What a transaction writes, and the limits of section 4.8 of `docs/s3db-commit-log.md`.

use super::bin::Bin;
use super::record::Write;
use super::state::{Tables, no_table};
use crate::error::check;
use anyhow::Result;
use std::collections::BTreeMap;

const MAX_NAME_LEN: usize = 64;
const MAX_KEY_LEN: usize = 1024;
const MAX_VALUE_LEN: usize = 1024 * 1024;
const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;
const MAX_WRITES: usize = 10_000;

/// Writes that are committed together, all of them or none.
///
/// Keys and values are any bytes. Several writes of the same key are one, the last.
///
/// Its limits are checked when it is committed: a key has 1 to 1024 bytes, a value 1 MiB at
/// most, and a batch 1 to 10 000 writes with 16 MiB of keys and values.
///
/// ```
/// use s3db::db::{Batch, Database};
/// use std::time::Duration;
///
/// async fn rename(database: &Database, from: &str, to: &str, user: &[u8]) -> anyhow::Result<()> {
///     let mut batch = Batch::new();
///     batch.delete("users", from).put("users", to, user);
///     database.commit(batch, Duration::from_secs(10)).await?;
///     Ok(())
/// }
/// ```
#[derive(Clone, Default)]
#[must_use = "it does nothing until it is committed"]
pub struct Batch {
    /// By table and key, without a value for a deletion.
    writes: BTreeMap<String, BTreeMap<Vec<u8>, Option<Vec<u8>>>>,
}

impl std::fmt::Debug for Batch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Neither keys nor values: it may end up in a log.
        f.debug_struct("Batch")
            .field("writes", &self.len())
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

    /// How many rows it writes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.writes.values().map(BTreeMap::len).sum()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.writes.is_empty()
    }

    pub(super) fn validate(&self) -> Result<()> {
        self.writes.keys().try_for_each(|name| validate_table_name(name))?;
        let count = self.len();
        check!(
            InvalidInput,
            (1..=MAX_WRITES).contains(&count),
            "a batch has 1 to {MAX_WRITES} writes, and this one has {count}"
        );
        let mut bytes = 0;
        for (key, value) in self.writes.values().flatten() {
            let len = value.as_ref().map_or(0, Vec::len);
            check!(
                InvalidInput,
                (1..=MAX_KEY_LEN).contains(&key.len()),
                "the key of a row has 1 to {MAX_KEY_LEN} bytes, and one has {}",
                key.len()
            );
            check!(
                InvalidInput,
                len <= MAX_VALUE_LEN,
                "a value has {MAX_VALUE_LEN} bytes at most, and one has {len}"
            );
            bytes += key.len() + len;
        }
        check!(
            InvalidInput,
            bytes <= MAX_BATCH_BYTES,
            "the keys and values of a batch have {MAX_BATCH_BYTES} bytes at most, and these have {bytes}"
        );
        Ok(())
    }

    pub(super) fn has_its_tables_in(&self, tables: &Tables) -> bool {
        self.writes.keys().all(|name| tables.id(name).is_some())
    }

    /// Its writes, in the order they are stored in.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::NotFound`] if a table isn't in `tables`.
    pub(super) fn resolve(self, tables: &Tables) -> Result<Vec<Write>> {
        let by_id = self.writes.into_iter().map(|(name, rows)| match tables.id(&name) {
            Some(id) => Ok((id, rows)),
            None => Err(no_table(&name)),
        });
        let by_id: BTreeMap<_, _> = by_id.collect::<Result<_>>()?;
        let writes = by_id.into_iter().flat_map(|(table, rows)| {
            rows.into_iter().map(move |(key, value)| Write {
                table,
                key: Bin(key),
                value: value.map(Bin),
            })
        });
        Ok(writes.collect())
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
