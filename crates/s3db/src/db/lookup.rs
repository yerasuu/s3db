//! Finding rows in the objects of a state, sections 4.7, 6 and 7.3 of `docs/s3db-commit-log.md`.

use super::Version;
use super::log::Log;
use super::patience::insist;
use super::record::{At, at};
use super::sst::{Live, Missing, Row};
use crate::error::{ErrorKind, find};
use anyhow::Result;
use futures::future::{join_all, try_join_all};
use std::collections::BTreeMap;
use std::sync::Arc;

/// How many requests there are at once at most. With the largest blocks that this version writes,
/// it takes some 16 MiB.
pub(super) const MAX_READS: usize = 16;

/// What the footers that are read at once take in the store at most, but for one that is larger. They are all in
/// memory until the rows were looked for in each.
const MAX_FOOTERS_BYTES: u64 = 16 * 1024 * 1024;

/// The SSTs with rows of a state, the one with the newest rows first.
pub(super) type Ssts = Arc<Vec<Arc<Live>>>;

/// The objects with rows of a state.
#[derive(Clone, Default)]
pub(super) struct Objects {
    pub(super) ssts: Ssts,
    /// Those of the transactions of the records that no SST has, oldest first. All of them are newer
    /// than the SSTs.
    pub(super) data: Ssts,
}

impl Objects {
    /// Whether any of them has to be read for the last version of `row`.
    pub(super) fn may_have(&self, row: &Wanted<'_>) -> bool {
        let row = std::slice::from_ref(row);
        self.newest_first().any(|live| live.wanted(row).next().is_some())
    }

    fn newest_first(&self) -> impl Iterator<Item = &Arc<Live>> {
        self.data.iter().rev().chain(self.ssts.iter())
    }
}

/// A row to be looked for.
pub(super) struct Wanted<'a> {
    pub(super) at: At<'a>,
    /// Only a version after this one matters.
    pub(super) after: Option<Version>,
}

impl Live {
    /// Which of `rows` it may have, by their number, with a version that matters.
    fn wanted(&self, rows: &[Wanted<'_>]) -> impl Iterator<Item = usize> {
        let newest = self.newest();
        let covered = self.ranges().iter().flat_map(|(min, max)| {
            let from = rows.partition_point(|row| row.at < at(min));
            let to = rows.partition_point(|row| row.at <= at(max));
            from..to
        });
        covered.filter(move |&number| rows[number].after.is_none_or(|after| after < newest))
    }
}

/// Where each of some rows was found, and what [`Log::find`] was told to keep of it.
pub(super) type Found<T> = Vec<Option<(Version, T)>>;

/// Why rows couldn't be looked for in the objects of a state.
pub(super) enum Failure {
    /// One of them was deleted, and the state is no longer the last one that this handle knows.
    TooOld,
    Other(anyhow::Error),
}

impl Log {
    /// [`Self::find`], for as long as it is worth it.
    pub(super) async fn look_up<T>(
        &self,
        objects: &Objects,
        rows: &[Wanted<'_>],
        keep: impl Fn(&Row) -> T,
    ) -> Result<Found<T>, Failure> {
        match insist("the objects with the rows", || self.find(objects, rows, &keep)).await {
            Ok(found) => Ok(found),
            Err(error) => Err(self.failure(error).await),
        }
    }

    /// What it means that an object of a state couldn't be read.
    pub(super) async fn failure(&self, error: anyhow::Error) -> Failure {
        let Some(Missing(name)) = find::<Missing>(&error) else {
            return Failure::Other(error);
        };
        // Whether anybody could delete it is only known at the end of the log. That the log has
        // grown says nothing: it always does, and a lost object would pass for an old snapshot.
        match self.follow().await {
            Ok(()) if self.state.may_not_be_deleted(name) => {
                let lost = "an object that the database needs was deleted: restore it from a backup";
                Failure::Other(ErrorKind::Corrupt.context(error, lost))
            }
            Ok(()) => Failure::TooOld,
            Err(unread) => Failure::Other(unread.context(format!("{error:#}"))),
        }
    }

    /// The last version that `objects` have of each of `rows`, which are in order and not repeated.
    /// Deletions too. Each request is sent once, and none for the blocks that this handle
    /// keeps.
    pub(super) async fn find<T>(
        &self,
        objects: &Objects,
        rows: &[Wanted<'_>],
        keep: impl Fn(&Row) -> T,
    ) -> Result<Found<T>> {
        let mut found: Found<T> = rows.iter().map(|_| None).collect();
        let mut needed = objects
            .newest_first()
            .filter(|live| live.wanted(rows).next().is_some())
            .collect::<Vec<_>>()
            .into_iter()
            .peekable();
        while needed.peek().is_some() {
            let mut some = Vec::new();
            let mut bytes = 0;
            while some.len() < MAX_READS
                && let Some(live) = needed.next_if(|live| {
                    bytes += u64::from(live.sst.footer);
                    some.is_empty() || bytes <= MAX_FOOTERS_BYTES
                })
            {
                some.push(live);
            }
            self.find_in(&some, rows, &mut found, &keep).await?;
        }
        Ok(found)
    }

    /// [`Self::find`] in `some` of the objects, for what is `found` in none that is newer.
    async fn find_in<T>(
        &self,
        some: &[&Arc<Live>],
        rows: &[Wanted<'_>],
        found: &mut Found<T>,
        keep: &impl Fn(&Row) -> T,
    ) -> Result<()> {
        let pending = |live: &Live, found: &Found<T>| -> Vec<usize> {
            let newest = live.newest();
            let pending = live.wanted(rows).filter(|&number| {
                let known: &Option<(Version, T)> = &found[number];
                known.as_ref().is_none_or(|(version, _)| *version < newest)
            });
            // Not the iterator itself: no future that holds it could be sent to another thread.
            pending.collect()
        };
        let mut needed: Vec<_> = some.iter().map(|live| (*live, None)).collect();
        needed.retain(|(live, _)| !pending(live, found).is_empty());
        if needed.len() > 1 {
            // One after another would be slow. Whether one fails only matters if it turns out to be needed.
            join_all(needed.iter_mut().map(|(live, footer)| async {
                *footer = live.footer(self).await.ok();
            }))
            .await;
        }
        for (live, footer) in needed {
            let mut wanted: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
            let pending = pending(live, found);
            if pending.is_empty() {
                continue;
            }
            let footer = match footer {
                Some(footer) => footer,
                None => live.footer(self).await?,
            };
            for number in pending {
                if let Some(block) = footer.block_of(rows[number].at) {
                    wanted.entry(block).or_default().push(number);
                }
            }
            let wanted: Vec<_> = wanted.into_iter().collect();
            for some in wanted.chunks(MAX_READS) {
                let blocks = some.iter().map(|(block, _)| live.block(self, &footer, *block));
                let blocks = try_join_all(blocks).await?;
                for ((_, numbers), block) in some.iter().zip(blocks) {
                    for &number in numbers {
                        // The first one of the row, which is its last version.
                        let place = block.partition_point(|row| row.at() < rows[number].at);
                        let Some(row) = block.get(place).filter(|row| row.at() == rows[number].at) else {
                            continue;
                        };
                        let is_newer = found[number].as_ref().is_none_or(|(version, _)| *version < row.version);
                        if is_newer {
                            found[number] = Some((row.version, keep(row)));
                        }
                    }
                }
            }
        }
        Ok(())
    }
}
