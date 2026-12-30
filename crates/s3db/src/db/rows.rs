//! The rows that are in the records of the log and in no object, kept in memory: sections 7.3 and 8.1 of
//! `docs/s3db-commit-log.md`.

use super::Version;
use super::bin::Bin;
use super::record::{At, Place, Sst, at};
use super::sst::Row;
use std::collections::BTreeMap;
use std::ops::Bound;

/// How many rows are gone over without letting others at them.
pub(super) const AT_ONCE: usize = 1024;

/// What a version of a row takes up besides its key and its value: its place in the maps and what the allocator
/// adds. As measured with many small rows, which would take up many times the limit if only their bytes counted.
pub(super) const ROW_OVERHEAD: usize = 232;

/// By table and key, the versions of each row that somebody can still read here, oldest first. Also those
/// that nobody can, until [`Rows::sweep`] gets to them: nothing that reads the rows may count on their
/// being gone.
type Tables = BTreeMap<u32, BTreeMap<Vec<u8>, Vec<Stored>>>;

#[derive(Default)]
pub(super) struct Rows {
    tables: Tables,
    /// Those from before each [jump](Self::go_on_to), by the last position they are of. Only the snapshots
    /// up to it need them, and those need no others: putting them together would keep everybody waiting
    /// for millions of rows.
    past: BTreeMap<u64, Tables>,
    /// By their position. One of an earlier position never has a later `flushed`.
    snapshots: BTreeMap<u64, Held>,
    flushed: u64,
    /// What [`Self::tables`] and [`Self::past`] take up.
    bytes: usize,
}

pub(super) struct Stored {
    pub(super) version: Version,
    /// `None` for a deletion.
    pub(super) value: Option<Vec<u8>>,
}

impl Stored {
    /// What it takes up. The key counts for each version, although they share it.
    fn bytes(&self, key_len: usize) -> usize {
        key_len + self.value.as_ref().map_or(0, Vec::len) + ROW_OVERHEAD
    }
}

/// Rows that were taken out. Dropping them takes a while, so not where others wait for it.
pub(super) type Swept = Vec<(Vec<u8>, Vec<Stored>)>;

/// Where a [sweep](Rows::sweep) goes on.
pub(super) struct Sweep {
    /// The key in [`Rows::past`], or the last number for [`Rows::tables`], which come after all of those.
    until: u64,
    from: Place,
}

impl Sweep {
    pub(super) fn new() -> Self {
        Sweep::of(0)
    }

    fn of(until: u64) -> Self {
        Sweep {
            until,
            from: (0, Bin(Vec::new())),
        }
    }
}

/// Drops something that has up to millions of rows without keeping the thread of a runtime for it. Nor one
/// of those for what blocks: they may all be taken, and then the memory would be too.
pub(super) fn drop_apart<T: Send + 'static>(rows: T) {
    let thread = std::thread::Builder::new().name("s3db-drop".to_string());
    // Without a thread they are dropped here, with the closure.
    let _ = thread.spawn(move || drop(rows));
}

/// Rows on their way to an SST, up to millions of them. Whoever waits for a flush may leave at any point,
/// and then they are dropped in a thread of the runtime.
#[derive(Default)]
pub(super) struct Gathered(pub(super) Vec<Row>);

impl Drop for Gathered {
    fn drop(&mut self) {
        if !self.0.is_empty() {
            drop_apart(std::mem::take(&mut self.0));
        }
    }
}

impl Drop for Rows {
    /// Also those of a state that nobody got to see: whoever was reading it left halfway, or others were
    /// faster.
    fn drop(&mut self) {
        let tables = std::mem::take(&mut self.tables);
        let past = std::mem::take(&mut self.past);
        let all = past.values().chain([&tables]).flat_map(BTreeMap::values);
        if all.map(BTreeMap::len).sum::<usize>() > AT_ONCE {
            drop_apart((tables, past));
        }
    }
}

/// Which rows there may be to [sweep](Rows::sweep) once a snapshot is released.
pub(super) enum Released {
    Nothing,
    /// Those that no other snapshot from before the last flush needs, if there are any. Which ones is only known
    /// by going over all the rows, and that for each snapshot is too much unless somebody needs the memory.
    Some,
    /// All those that were flushed.
    Rest,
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

    /// How much memory they take up, more or less: also those that are only here for a snapshot, or until they
    /// are [swept](Self::sweep).
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    /// None, for a state that starts when those up to `flushed` are in SSTs.
    pub(super) fn after(flushed: u64) -> Self {
        let mut rows = Rows::default();
        rows.flush(flushed);
        rows
    }

    /// Goes on to the rows of a later state, which are all of records after `applied`, the last one here,
    /// and which has those up to there in SSTs. What the snapshots that are held need stays, and the rest
    /// is to be [swept](Self::sweep).
    pub(super) fn go_on_to(&mut self, applied: u64, mut later: Rows) {
        self.flush(later.flushed);
        self.bytes += later.bytes;
        let before = std::mem::replace(&mut self.tables, std::mem::take(&mut later.tables));
        if !before.is_empty() {
            self.past.insert(applied, before);
        }
    }

    /// Where the rows are that a snapshot of the position `lsn` needs.
    fn as_of(&self, lsn: u64) -> &Tables {
        self.past.range(lsn..).next().map_or(&self.tables, |(_, tables)| tables)
    }

    pub(super) fn write(&mut self, table: u32, key: Vec<u8>, new: Stored) {
        let key_len = key.len();
        self.bytes += new.bytes(key_len);
        let versions = self.tables.entry(table).or_default().entry(key).or_default();
        // A replaced version only matters to the snapshots taken while it was the last one.
        // Nobody would drop it otherwise: a row that is written often would keep them all.
        self.bytes -= keep(key_len, versions, new.version.lsn, |old, next| {
            self.snapshots.range(old..next).next().is_some()
        });
        // By itself it would make room for four, and almost all rows have one.
        versions.reserve_exact(1);
        versions.push(new);
    }

    /// The last version of the row in the records after `flushed` up to `lsn`. Those are the position
    /// of a snapshot that is held and its `flushed`, or the last ones. `None` if the SSTs of then
    /// have to tell.
    pub(super) fn find(&self, (table, key): At<'_>, flushed: u64, lsn: u64) -> Option<&Stored> {
        let versions = self.as_of(lsn).get(&table)?.get(key)?;
        let last = versions.iter().rev().find(|stored| stored.version.lsn <= lsn)?;
        // An older one may be here for an older snapshot, and one after it only in an SST or an object of its own.
        (last.version.lsn > flushed).then_some(last)
    }

    pub(super) fn hold(&mut self, lsn: u64) {
        let flushed = self.flushed;
        let held = self.snapshots.entry(lsn).or_insert(Held { count: 0, flushed });
        held.count += 1;
    }

    #[must_use]
    pub(super) fn release(&mut self, lsn: u64) -> Released {
        let Some(held) = self.snapshots.get_mut(&lsn) else {
            return Released::Nothing;
        };
        held.count -= 1;
        if held.count > 0 {
            return Released::Nothing;
        }
        let was_behind = held.flushed < self.flushed;
        self.snapshots.remove(&lsn);
        let is_any_behind = self
            .snapshots
            .first_key_value()
            .is_some_and(|(_, held)| held.flushed < self.flushed);
        match (was_behind, is_any_behind) {
            (false, _) => Released::Nothing,
            (true, true) => Released::Some,
            (true, false) => Released::Rest,
        }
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
        for (row, versions) in all_behind(&self.tables, after.as_ref()).take(AT_ONCE) {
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
    /// Also returns where to go on, or `None` if those were the last ones.
    pub(super) fn sweep(&mut self, start: Sweep) -> (Swept, Option<Sweep>) {
        let mut swept = Vec::new();
        let mut next = Some(start);
        let mut left = AT_ONCE;
        // There may be thousands of tables with a few rows each.
        while left > 0
            && let Some(start) = next
        {
            next = self.sweep_table(start, &mut left, &mut swept);
        }
        (swept, next)
    }

    /// [`Self::sweep`], of the first table there is from `start` on, going over `left` rows at most.
    fn sweep_table(&mut self, start: Sweep, left: &mut usize, swept: &mut Swept) -> Option<Sweep> {
        let Rows {
            tables,
            past,
            snapshots,
            flushed,
            bytes,
        } = self;
        let (until, tables) = match past.range_mut(start.until..).next() {
            Some((until, tables)) => (*until, tables),
            None => (u64::MAX, tables),
        };
        let Sweep {
            from: (first, start), ..
        } = if until == start.until { start } else { Sweep::of(until) };
        let Some((&table, rows)) = tables.range_mut(first..).next() else {
            if tables.is_empty() {
                past.remove(&until);
            }
            // No position is the last number, so this ends with the rows that aren't of the past.
            return until.checked_add(1).map(Sweep::of);
        };
        let start = if table == first { start.0 } else { Vec::new() };
        let mut behind = rows.range(start.clone()..);
        let seen = behind.by_ref().take(*left).count();
        let end = behind.next().map(|(key, _)| key.clone());
        // One at least, as a table takes some time too.
        *left = left.saturating_sub(seen.max(1));
        let some = (
            Bound::Included(start),
            end.clone().map_or(Bound::Unbounded, Bound::Excluded),
        );
        swept.extend(rows.extract_if(some, |key, versions| {
            // Most of those that were written while the others were flushed.
            if versions.first().is_some_and(|oldest| oldest.version.lsn > *flushed) {
                return false;
            }
            *bytes -= keep(key.len(), versions, u64::MAX, |version, next| {
                version > *flushed || snapshots.range(version..next).any(|(_, held)| held.flushed < version)
            });
            versions.is_empty()
        }));
        if rows.is_empty() {
            tables.remove(&table);
        }
        let from = match end {
            Some(key) => (table, Bin(key)),
            // There can't be so many tables that the last one has the last number.
            None => (table.checked_add(1)?, Bin(Vec::new())),
        };
        Some(Sweep { until, from })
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
        for ((table, key), _) in all_behind(self.as_of(lsn), after).take(AT_ONCE) {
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

/// All the rows of `tables` behind `after`, in order, with their versions.
fn all_behind<'a>(tables: &'a Tables, after: Option<&'a Place>) -> impl Iterator<Item = (At<'a>, &'a [Stored])> {
    let after = after.map(at);
    let first = after.map_or(0, |(table, _)| table);
    tables.range(first..).flat_map(move |(table, rows)| {
        let start = match after {
            Some((last, key)) if last == *table => Bound::Excluded(key),
            _ => Bound::Unbounded,
        };
        let rows = rows.range::<[u8], _>((start, Bound::Unbounded));
        rows.map(|(key, versions)| ((*table, key.as_slice()), versions.as_slice()))
    })
}

/// Drops the `versions` of a row that aren't needed, by the position of each and that of the one
/// after it. `end` is that of the last one. Returns how much they took up.
fn keep(key_len: usize, versions: &mut Vec<Stored>, end: u64, is_needed: impl Fn(u64, u64) -> bool) -> usize {
    let mut dropped = 0;
    let mut next = end;
    let mut kept: Vec<Stored> = std::mem::take(versions)
        .into_iter()
        .rev()
        .filter(|stored| {
            let version = stored.version.lsn;
            let is_kept = is_needed(version, std::mem::replace(&mut next, version));
            if !is_kept {
                dropped += stored.bytes(key_len);
            }
            is_kept
        })
        .collect();
    kept.reverse();
    // With room for the one that may come next: what was collected may have it for many more.
    kept.shrink_to(kept.len() + 1);
    *versions = kept;
    dropped
}
