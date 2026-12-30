//! The rows that are in the records of the log and in no object, kept in memory: sections 7.3 and 8.1 of
//! `docs/s3db-commit-log.md`.

use super::Version;
use super::bin::Bin;
use super::record::{At, Place, Sst, at};
use super::sst::Row;
use std::collections::BTreeMap;
use std::ops::Bound;

/// The versions of each row that somebody can still read here, oldest first.
#[derive(Default)]
pub(super) struct Rows {
    tables: BTreeMap<u32, BTreeMap<Vec<u8>, Vec<Stored>>>,
    /// By their position. One of an earlier position never has a later `flushed`.
    snapshots: BTreeMap<u64, Held>,
    flushed: u64,
}

pub(super) struct Stored {
    pub(super) version: Version,
    /// `None` for a deletion.
    pub(super) value: Option<Vec<u8>>,
}

/// The snapshots of a position.
struct Held {
    count: usize,
    /// They read the rows up to here from SSTs.
    flushed: u64,
}

impl Rows {
    /// The rows of the records up to this one are in SSTs.
    pub(super) fn flushed(&self) -> u64 {
        self.flushed
    }

    /// None, for a state that starts when those up to `flushed` are in SSTs.
    pub(super) fn after(flushed: u64) -> Self {
        Rows {
            flushed,
            ..Rows::default()
        }
    }

    /// Takes in the rows of a later state, which are all of later records than those here. What the
    /// snapshots that are held need stays.
    pub(super) fn go_on_to(&mut self, later: Rows) {
        self.flush(later.flushed);
        for (table, rows) in later.tables {
            let here = self.tables.entry(table).or_default();
            for (key, versions) in rows {
                here.entry(key).or_default().extend(versions);
            }
        }
    }

    pub(super) fn write(&mut self, table: u32, key: Vec<u8>, new: Stored) {
        let versions = self.tables.entry(table).or_default().entry(key).or_default();
        // A replaced version only matters to the snapshots taken while it was the last one.
        // Nobody would drop it otherwise: a row that is written often would keep them all.
        keep(versions, new.version.lsn, |old, next| {
            self.snapshots.range(old..next).next().is_some()
        });
        versions.push(new);
    }

    /// The last version of the row in the records after `flushed` up to `lsn`. Those are the position
    /// of a snapshot that is held and its `flushed`, or the last ones. `None` if the SSTs of then
    /// have to tell.
    pub(super) fn find(&self, (table, key): At<'_>, flushed: u64, lsn: u64) -> Option<&Stored> {
        let versions = self.tables.get(&table)?.get(key)?;
        let last = versions.iter().rev().find(|stored| stored.version.lsn <= lsn)?;
        // An older one may be here for an older snapshot, and one after it only in an SST or an object of its own.
        (last.version.lsn > flushed).then_some(last)
    }

    pub(super) fn hold(&mut self, lsn: u64) {
        let flushed = self.flushed;
        let held = self.snapshots.entry(lsn).or_insert(Held { count: 0, flushed });
        held.count += 1;
    }

    pub(super) fn release(&mut self, lsn: u64) {
        let Some(held) = self.snapshots.get_mut(&lsn) else {
            return;
        };
        held.count -= 1;
        if held.count > 0 {
            return;
        }
        let was_behind = held.flushed < self.flushed;
        self.snapshots.remove(&lsn);
        // Only once for each flush, as it goes over all the rows.
        let is_any_behind = self
            .snapshots
            .first_key_value()
            .is_some_and(|(_, held)| held.flushed < self.flushed);
        if was_behind && !is_any_behind {
            self.sweep();
        }
    }

    /// Whether moving the rows up to `to` out of here, into the SSTs `add`, would lose any for sure.
    /// Those up to `from` are out already. `is_replaced` is whether a row may have a later version
    /// than the one given that isn't here.
    pub(super) fn would_lose(
        &self,
        from: u64,
        to: u64,
        add: &[Sst],
        is_replaced: impl Fn(At<'_>, Version) -> bool,
    ) -> bool {
        self.tables.iter().any(|(table, rows)| {
            rows.iter().any(|(key, versions)| {
                // Not one that was replaced later: only some processes still have it, and all of them
                // have to say the same.
                versions.last().is_some_and(|last| {
                    let (row, version) = ((*table, key.as_slice()), last.version);
                    // There may be nothing left that a deletion hides.
                    version.lsn > from
                        && version.lsn <= to
                        && last.value.is_some()
                        && !add.iter().any(|sst| sst.may_have(row, version))
                        && !is_replaced(row, version)
                })
            })
        })
    }

    /// The rows of the records up to `to` are in SSTs from now on.
    pub(super) fn flush(&mut self, to: u64) {
        if to > self.flushed {
            self.flushed = to;
            self.sweep();
        }
    }

    /// Drops what everybody who can read it has in an SST.
    fn sweep(&mut self) {
        let Rows {
            tables,
            snapshots,
            flushed,
        } = self;
        for rows in tables.values_mut() {
            rows.retain(|_, versions| {
                keep(versions, u64::MAX, |version, next| {
                    version > *flushed || snapshots.range(version..next).any(|(_, held)| held.flushed < version)
                });
                !versions.is_empty()
            });
        }
        tables.retain(|_, rows| !rows.is_empty());
    }

    /// The rows behind `after`, in order, as the snapshot `lsn` has them, but only those that it
    /// doesn't have in SSTs. Deletions too. It stops once they take `bytes`, and there are none
    /// only at the end.
    pub(super) fn behind(&self, after: Option<&Place>, flushed: u64, lsn: u64, bytes: usize) -> Vec<Row> {
        let mut found = Vec::new();
        let mut taken = 0;
        let first = after.map_or(0, |(table, _)| *table);
        for (table, rows) in self.tables.range(first..) {
            let start = match after.map(at) {
                Some((last, key)) if last == *table => Bound::Excluded(key),
                _ => Bound::Unbounded,
            };
            for (key, _) in rows.range::<[u8], _>((start, Bound::Unbounded)) {
                let Some(stored) = self.find((*table, key), flushed, lsn) else {
                    continue;
                };
                let row = Row {
                    table: *table,
                    key: Bin(key.clone()),
                    version: stored.version,
                    value: stored.value.clone().map(Bin),
                };
                taken += row.size();
                found.push(row);
                if taken >= bytes {
                    return found;
                }
            }
        }
        found
    }
}

/// Drops the `versions` of a row that aren't needed, by the position of each and that of the one
/// after it. `end` is that of the last one.
fn keep(versions: &mut Vec<Stored>, end: u64, is_needed: impl Fn(u64, u64) -> bool) {
    let mut next = end;
    let mut kept: Vec<Stored> = std::mem::take(versions)
        .into_iter()
        .rev()
        .filter(|stored| {
            let version = stored.version.lsn;
            is_needed(version, std::mem::replace(&mut next, version))
        })
        .collect();
    kept.reverse();
    *versions = kept;
}
