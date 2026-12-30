//! The rows that are in the records of the log and in no object, kept in memory: sections 7.3 and 8.1 of
//! `docs/s3db-commit-log.md`.

use super::Version;
use super::bin::Bin;
use super::record::{At, Place, Sst, at};
use super::sst::Row;
use std::collections::BTreeMap;
use std::ops::Bound;

/// How many rows are gone over without letting others at them.
const AT_ONCE: usize = 1024;

/// The versions of each row that somebody can still read here, oldest first. Also those that nobody
/// can, until [`Self::sweep`] gets to them: nothing that reads the rows may count on their being gone.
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

/// Rows that were taken out. Dropping them takes a while, so not where others wait for it.
pub(super) type Swept = Vec<(Vec<u8>, Vec<Stored>)>;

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
    /// snapshots that are held need stays, and the rest is to be [swept](Self::sweep).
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

    /// Whether there may be rows to [sweep](Self::sweep) from now on.
    #[must_use]
    pub(super) fn release(&mut self, lsn: u64) -> bool {
        let Some(held) = self.snapshots.get_mut(&lsn) else {
            return false;
        };
        held.count -= 1;
        if held.count > 0 {
            return false;
        }
        let was_behind = held.flushed < self.flushed;
        self.snapshots.remove(&lsn);
        // Only once for each flush, as it goes over all the rows.
        let is_any_behind = self
            .snapshots
            .first_key_value()
            .is_some_and(|(_, held)| held.flushed < self.flushed);
        was_behind && !is_any_behind
    }

    /// Whether moving the rows up to `to` out of here, into the SSTs `add`, would lose any for sure.
    /// Those up to `from` are out already. `is_replaced` is whether a row may have a later version
    /// than the one given that isn't here.
    ///
    /// It only looks at some of the rows behind `after`. `None` if the answer depends on the others:
    /// then `after` is where to go on.
    pub(super) fn would_lose(
        &self,
        after: &mut Option<Place>,
        (from, to): (u64, u64),
        add: &[Sst],
        is_replaced: impl Fn(At<'_>, Version) -> bool,
    ) -> Option<bool> {
        let mut last_seen = None;
        for (row, versions) in self.all_behind(after.as_ref()).take(AT_ONCE) {
            // Not one that was replaced later: only some processes still have it, and all of them
            // have to say the same.
            let is_lost = versions.last().is_some_and(|last| {
                let version = last.version;
                // There may be nothing left that a deletion hides.
                version.lsn > from
                    && version.lsn <= to
                    && last.value.is_some()
                    && !add.iter().any(|sst| sst.may_have(row, version))
                    && !is_replaced(row, version)
            });
            if is_lost {
                return Some(true);
            }
            last_seen = Some(row);
        }
        let Some((table, key)) = last_seen else {
            return Some(false);
        };
        *after = Some((table, Bin(key.to_vec())));
        None
    }

    /// The rows of the records up to `to` are in SSTs from now on. Those that nobody needs here any more
    /// are to be [swept](Self::sweep).
    pub(super) fn flush(&mut self, to: u64) {
        self.flushed = self.flushed.max(to);
    }

    /// Takes out what everybody who can read it has in an SST, of some of the rows from `start` on.
    /// Also returns where to go on, or `None` if there are no rows there.
    pub(super) fn sweep(&mut self, (first, start): Place) -> Option<(Swept, Place)> {
        let Rows {
            tables,
            snapshots,
            flushed,
        } = self;
        let (&table, rows) = tables.range_mut(first..).next()?;
        let start = if table == first { start.0 } else { Vec::new() };
        let end = rows.range(start.clone()..).nth(AT_ONCE).map(|(key, _)| key.clone());
        let some = (
            Bound::Included(start),
            end.clone().map_or(Bound::Unbounded, Bound::Excluded),
        );
        let swept = rows.extract_if(some, |_, versions| {
            // Most of those that were written while the others were flushed.
            if versions.first().is_some_and(|oldest| oldest.version.lsn > *flushed) {
                return false;
            }
            keep(versions, u64::MAX, |version, next| {
                version > *flushed || snapshots.range(version..next).any(|(_, held)| held.flushed < version)
            });
            versions.is_empty()
        });
        let swept = swept.collect();
        if rows.is_empty() {
            tables.remove(&table);
        }
        let next = match end {
            Some(key) => (table, Bin(key)),
            // There can't be so many tables that the last one has the last number.
            None => (table.checked_add(1)?, Bin(Vec::new())),
        };
        Some((swept, next))
    }

    /// All the rows behind `after`, in order, with their versions.
    fn all_behind(&self, after: Option<&Place>) -> impl Iterator<Item = (At<'_>, &[Stored])> {
        let after = after.map(at);
        let first = after.map_or(0, |(table, _)| table);
        self.tables.range(first..).flat_map(move |(table, rows)| {
            let start = match after {
                Some((last, key)) if last == *table => Bound::Excluded(key),
                _ => Bound::Unbounded,
            };
            let rows = rows.range::<[u8], _>((start, Bound::Unbounded));
            rows.map(|(key, versions)| ((*table, key.as_slice()), versions.as_slice()))
        })
    }

    /// Some of the rows behind `after`, in order, as the snapshot `lsn` has them, but only those that
    /// it doesn't have in SSTs. Deletions too. It stops once they take `bytes`.
    ///
    /// Also returns the last place it looked at, which is where to go on. There may be no rows up to
    /// there and some behind it: only `None` is the end.
    pub(super) fn behind(
        &self,
        after: Option<&Place>,
        flushed: u64,
        lsn: u64,
        bytes: usize,
    ) -> Option<(Vec<Row>, Place)> {
        let mut found = Vec::new();
        let mut taken = 0;
        let mut last_seen = None;
        // Those that are passed over count too: there may be millions of them.
        for ((table, key), _) in self.all_behind(after).take(AT_ONCE) {
            last_seen = Some((table, key));
            let Some(stored) = self.find((table, key), flushed, lsn) else {
                continue;
            };
            let row = Row {
                table,
                key: Bin(key.to_vec()),
                version: stored.version,
                value: stored.value.clone().map(Bin),
            };
            taken += row.size();
            found.push(row);
            if taken >= bytes {
                break;
            }
        }
        let (table, key) = last_seen?;
        Some((found, (table, Bin(key.to_vec()))))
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
