//! A secondary index over an LSM [`Table`] — `docs/s3db-fulldb-roadmap.md`
//! phase 5's other half (see [`Table::scan`] for range scans over the
//! *primary* key). A row's primary key already sorts the base table by
//! whatever the caller chose; this is for the equally common case of
//! needing to find rows by some *other* field ("every row where `status ==
//! X`", "every row with `created_at` in this window") without a full scan.
//!
//! Implemented as a second, ordinary LSM [`Table`] whose own keys are a
//! `secondary_key || 0x00 || primary_key` composite (values are never
//! stored here -- a hit only ever needs to hand back the primary key, which
//! the caller then looks up in the real table). Same division of labor as
//! [`crate::index::SecondaryIndex`]: this crate only ever compares raw
//! bytes, so a caller who wants numeric or timestamp ordering on the
//! secondary field picks a byte encoding that already sorts that way
//! ([`crate::ordinal`] names for integers, ISO-8601 timestamps).
//!
//! A `secondary_key` that contains a `0x00` can't be stored that way: the first
//! one is what ends it. And every key with a `0x00` in it already means something
//! in an index written before those were accepted (up to v0.7.1), so theirs has
//! none: `escape(secondary_key) || 0x01 0x01 || escape(primary_key)`, where
//! [`escape`] writes `0x00` as `0x01 0x02` and `0x01` as `0x01 0x03`. Whether a
//! stored key contains a `0x00` therefore says which of the two it is, and old
//! indexes need no migration. Each form sorts by secondary key and then primary
//! key on its own, but not among the keys of the other: hence the two ranges of
//! [`SecondaryLsmIndex::scan`].

use super::LsmKey;
use super::acknowledge::Acknowledge;
use super::lease::WriterAccess;
use super::table::{KeyRange, Table, TableConfig};
use anyhow::Result;

const SEPARATOR: u8 = 0x00;

/// Starts every escape sequence. Not `0x00`, which an escaped key can't contain.
const ESCAPE: u8 = 0x01;
/// After [`ESCAPE`], the end of the secondary key. The lowest of the three codes,
/// so that a key sorts before the longer ones it is a prefix of.
const END_CODE: u8 = 0x01;
const ZERO_CODE: u8 = 0x02;
const ESCAPE_CODE: u8 = 0x03;

/// `bytes` without any `0x00`, sorting as `bytes` does.
fn escape(bytes: &[u8]) -> Vec<u8> {
    let mut escaped = Vec::with_capacity(bytes.len() + 2);
    for &byte in bytes {
        match byte {
            SEPARATOR => escaped.extend([ESCAPE, ZERO_CODE]),
            ESCAPE => escaped.extend([ESCAPE, ESCAPE_CODE]),
            _ => escaped.push(byte),
        }
    }
    escaped
}

/// What every stored key of `secondary` starts with, and no other's in the same form.
fn secondary_prefix(secondary: &[u8]) -> Vec<u8> {
    if secondary.contains(&SEPARATOR) {
        let mut prefix = escape(secondary);
        prefix.extend([ESCAPE, END_CODE]);
        prefix
    } else {
        let mut prefix = secondary.to_vec();
        prefix.push(SEPARATOR);
        prefix
    }
}

/// The key stored in the index table, in the form the module docs give for
/// `secondary`.
fn compose_key(secondary: &[u8], primary: &[u8]) -> LsmKey {
    let mut key = secondary_prefix(secondary);
    if secondary.contains(&SEPARATOR) {
        key.extend(escape(primary));
    } else {
        key.extend_from_slice(primary);
    }
    key
}

/// Reverses [`compose_key`], refusing what it never returns.
fn split_key(composite: &[u8]) -> Result<(LsmKey, LsmKey)> {
    if let Some(separator_at) = composite.iter().position(|&b| b == SEPARATOR) {
        return Ok((
            composite[..separator_at].to_vec(),
            composite[separator_at + 1..].to_vec(),
        ));
    }
    split_escaped(composite).ok_or_else(|| {
        // Not quoted: it holds the indexed value, which is sealed in the bucket.
        crate::error::ErrorKind::Corrupt.tag(anyhow::anyhow!(
            "a stored key of {} bytes isn't a composite secondary-index key",
            composite.len()
        ))
    })
}

fn split_escaped(composite: &[u8]) -> Option<(LsmKey, LsmKey)> {
    let mut secondary = None;
    let mut current = Vec::with_capacity(composite.len());
    let mut bytes = composite.iter();
    while let Some(&byte) = bytes.next() {
        if byte != ESCAPE {
            current.push(byte);
            continue;
        }
        match *bytes.next()? {
            ZERO_CODE => current.push(SEPARATOR),
            ESCAPE_CODE => current.push(ESCAPE),
            // Without a 0x00 it would have been stored in the other form, where
            // `lookup` and `delete` go for it.
            END_CODE if secondary.is_none() && current.contains(&SEPARATOR) => {
                secondary = Some(std::mem::take(&mut current));
            }
            _ => return None,
        }
    }
    Some((secondary?, current))
}

/// A bound that splits the unescaped keys as `bound` splits their secondary keys.
/// With a `0x00` in it, `bound` itself would fall among the primary keys of the
/// secondary key before that `0x00`. No other secondary key without one lies
/// between that and `before || 0x01`, so this moves none across.
fn unescaped_bound(bound: &[u8]) -> Vec<u8> {
    match bound.iter().position(|&b| b == SEPARATOR) {
        Some(zero_at) => [&bound[..zero_at], &[SEPARATOR + 1]].concat(),
        None => bound.to_vec(),
    }
}

/// The ranges of stored keys that hold every secondary key from `start` up to
/// `end`: one for each form, or a single one where they overlap, so that nothing
/// is read twice. With no `0x00` or `0x01` in the bounds they are the same range.
///
/// They can also hold entries of the other form that are out of bounds.
fn stored_ranges(start: &[u8], end: Option<&[u8]>) -> Vec<(LsmKey, Option<LsmKey>)> {
    let mut ranges = vec![
        (unescaped_bound(start), end.map(unescaped_bound)),
        (escape(start), end.map(escape)),
    ];
    ranges.retain(|(from, to)| to.as_ref().is_none_or(|to| from < to));
    ranges.sort();
    if let [(_, first_end), (second_start, second_end)] = ranges.as_mut_slice()
        && first_end.as_ref().is_none_or(|end| *second_start <= *end)
    {
        *first_end = match (first_end.take(), second_end.take()) {
            (Some(first), Some(second)) => Some(first.max(second)),
            _ => None,
        };
        ranges.truncate(1);
    }
    ranges
}

/// The smallest byte string that sorts strictly after every string starting
/// with `prefix` -- `None` only if `prefix` is empty or entirely `0xFF`
/// bytes, meaning there's no finite upper bound (nothing *does* sort past
/// "all 0xFF forever").
///
/// Standard technique: drop trailing `0xFF` bytes (they can't be
/// incremented without changing length, which would break the "same
/// length or shorter, sorts higher" property this needs), then increment
/// the last remaining byte. E.g. `[0x61, 0xFF]` -> `[0x62]`.
pub(crate) fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut bytes = prefix.to_vec();
    while bytes.last() == Some(&0xFF) {
        bytes.pop();
    }
    let last = bytes.last_mut()?;
    *last += 1;
    Some(bytes)
}

/// A second ordered [`Table`] mapping `secondary_key -> {primary_key, ...}`.
/// Every write against the real data must pair a [`Self::put`] here with
/// the base row write (and [`Self::delete`] with the base row's removal) --
/// nothing here keeps the two in sync automatically, same as
/// [`crate::index::SecondaryIndex`] never auto-syncs either.
///
/// Not even with [`Acknowledge::InBucket`] do the two get published at once: a crash, or
/// an error of the second one, leaves a row without its entry or an entry without its
/// row, for the caller to write again.
///
/// Like any [`Table`], it needs somebody to flush and compact it: drive it through
/// [`Self::table`] as well as the base table.
pub struct SecondaryLsmIndex {
    table: Table,
}

impl SecondaryLsmIndex {
    /// `config`'s `root` should be a dedicated prefix (e.g. `"{base_root}/by_status"`)
    /// distinct from the base table's own -- they're two independent
    /// [`Table`]s, sharing a bucket but nothing else. So `access`, as in
    /// [`Table::open`], can't be the base table's lease: this one needs its own.
    /// `acknowledge` is what the `Ok` of [`Self::put`] and [`Self::delete`] promises,
    /// whatever the base table was opened with.
    pub async fn open(config: TableConfig, access: WriterAccess, acknowledge: Acknowledge) -> Result<Self> {
        Ok(SecondaryLsmIndex {
            table: Table::open(config, access, acknowledge).await?,
        })
    }

    /// How a process that isn't the writer looks things up -- see
    /// [`Table::open_read_only`]: it finds what the writer has flushed, and
    /// [`Self::put`] and [`Self::delete`] refuse.
    pub async fn open_read_only(config: TableConfig) -> Result<Self> {
        Ok(SecondaryLsmIndex {
            table: Table::open_read_only(config).await?,
        })
    }

    /// The table the entries are in, to flush, compact and renew the lease of
    /// (or [`super::tick`]) like the base one. Its rows are this index's own
    /// business: a key written directly into it that isn't a composite one
    /// makes every scan over it fail.
    pub fn table(&self) -> &Table {
        &self.table
    }

    /// Records that `primary` has `secondary`. Both can be any bytes. Together they
    /// have to stay under the limit [`Table::put`] sets for one key, 4 KiB with the
    /// separator. If `secondary` contains a `0x00`, the separator takes two bytes,
    /// and so does every `0x00` and `0x01` in either of them.
    ///
    /// v0.7.x can't read an entry whose `secondary` contains a `0x00`: its `scan`
    /// fails if there is one in the range. Its `lookup` isn't affected by them.
    ///
    /// Returns when [`Table::put`] would, with the same errors.
    pub async fn put(&self, secondary: &[u8], primary: &[u8]) -> Result<()> {
        self.table.put(compose_key(secondary, primary), Vec::new()).await
    }

    /// Removes what [`Self::put`] recorded, with the same promise and errors.
    pub async fn delete(&self, secondary: &[u8], primary: &[u8]) -> Result<()> {
        self.table.delete(compose_key(secondary, primary)).await
    }

    /// Every primary key currently indexed under exactly `secondary` --
    /// an equality lookup, not a range.
    ///
    /// The scan covers the keys starting with `secondary` *and* what ends it, not
    /// with bare `secondary`: a longer secondary key that merely starts with these
    /// same bytes (`"abc"` when looking up `"ab"`) would be in that range too.
    pub async fn lookup(&self, secondary: &[u8]) -> Result<Vec<LsmKey>> {
        let prefix = secondary_prefix(secondary);
        let upper = prefix_successor(&prefix);
        let rows = self.table.scan(Some(&prefix), upper.as_deref()).await?;
        let mut found = Vec::with_capacity(rows.len());
        for (key, _) in rows {
            let (stored, primary) = split_key(&key)?;
            // An unescaped key can start with the bytes of an escaped one.
            if stored == secondary {
                found.push(primary);
            }
        }
        Ok(found)
    }

    /// Every `(secondary_key, primary_key)` pair with `start <= secondary_key < end`
    /// (either bound `None` for unbounded), sorted -- a genuine range over the
    /// secondary field, e.g. "every row with `created_at` in this window."
    ///
    /// With a `0x00` in `start` it can read more entries than it returns, up to all
    /// those that share with `start` what comes before that `0x00`. An `end` that
    /// shares it too avoids that. For big-endian integers, which nearly always begin
    /// with one, that means giving both bounds, or indexing
    /// [`crate::ordinal::encode_u64`] of them instead.
    pub async fn scan(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<Vec<(LsmKey, LsmKey)>> {
        // Nothing sorts before the empty key, so it is the same as no bound.
        let start = start.unwrap_or_default();
        if end.is_some_and(|end| start >= end) {
            return Ok(Vec::new());
        }
        let ranges = stored_ranges(start, end);
        let ranges: Vec<KeyRange<'_>> = ranges
            .iter()
            .map(|(from, to)| (Some(from.as_slice()), to.as_deref()))
            .collect();
        let rows = self.table.scan_ranges(&ranges).await?;
        let mut found = Vec::with_capacity(rows.len());
        for (key, _) in rows {
            let (secondary, primary) = split_key(&key)?;
            if secondary.as_slice() >= start && end.is_none_or(|end| secondary.as_slice() < end) {
                found.push((secondary, primary));
            }
        }
        // The two forms come interleaved in the order of their stored bytes.
        found.sort();
        Ok(found)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/lsm/secondary_index.rs"]
mod tests;
