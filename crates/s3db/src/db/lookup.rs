//! Finding rows in the SSTs of a state, sections 4.7, 6 and 7.3 of `docs/s3db-commit-log.md`.

use super::Version;
use super::log::Log;
use super::patience::insist;
use super::record::At;
use super::sst::{Live, Missing, Row};
use crate::error::{ErrorKind, find};
use anyhow::Result;
use futures::StreamExt;
use futures::future::try_join_all;
use std::collections::BTreeMap;
use std::sync::Arc;

/// How many requests there are at once at most. With the largest blocks that this version writes,
/// it takes some 16 MiB.
const MAX_READS: usize = 16;

/// The SSTs with rows of a state, the one with the newest rows first.
pub(super) type Ssts = Arc<Vec<Arc<Live>>>;

/// Where each of some rows was found, and what [`Log::find`] was told to keep of it.
pub(super) type Found<T> = Vec<Option<(Version, T)>>;

/// Why rows couldn't be looked for in the SSTs of a state.
pub(super) enum Failure {
    /// One of them was deleted, and the state is no longer the last one that this handle knows.
    TooOld,
    Other(anyhow::Error),
}

impl Log {
    /// [`Self::find`], for as long as it is worth it.
    pub(super) async fn look_up<T>(
        &self,
        ssts: &Ssts,
        rows: &[At<'_>],
        keep: impl Fn(&mut Row) -> T,
    ) -> Result<Found<T>, Failure> {
        let error = match insist("the SSTs", || self.find(ssts, rows, &keep)).await {
            Ok(found) => return Ok(found),
            Err(error) => error,
        };
        let Some(Missing(name)) = find::<Missing>(&error) else {
            return Err(Failure::Other(error));
        };
        // Whether anybody could delete it is only known at the end of the log. That the log has
        // grown says nothing: it always does, and a lost object would pass for an old snapshot.
        match self.follow().await {
            Ok(()) if self.state.may_not_be_deleted(name) => {
                let lost = "an object that the database needs was deleted: restore it from a backup";
                Err(Failure::Other(ErrorKind::Corrupt.context(error, lost)))
            }
            Ok(()) => Err(Failure::TooOld),
            Err(unread) => Err(Failure::Other(unread.context(format!("{error:#}")))),
        }
    }

    /// The last version that `ssts` have of each of `rows`, which are in order and not repeated.
    /// Deletions too. Each request is sent once.
    pub(super) async fn find<T>(&self, ssts: &Ssts, rows: &[At<'_>], keep: impl Fn(&mut Row) -> T) -> Result<Found<T>> {
        let mut found: Found<T> = rows.iter().map(|_| None).collect();
        let covered = |live: &Live| {
            let from = rows.partition_point(|row| *row < super::record::at(&live.sst.min));
            let to = rows.partition_point(|row| *row <= super::record::at(&live.sst.max));
            from..to
        };
        let needed: Vec<&Arc<Live>> = ssts.iter().filter(|live| !covered(live).is_empty()).collect();
        if needed.len() > 1 {
            // Only once for each handle, but one after another it would be slow. Whether one fails
            // only matters if it turns out to be needed.
            let footers = futures::stream::iter(&needed);
            footers
                .for_each_concurrent(MAX_READS, |live| async move {
                    let _ = live.footer(self).await;
                })
                .await;
        }
        for live in needed {
            // Every row that this one has is as new as that at most.
            let (lsn, index) = live.sst.newest;
            let newest = Version { lsn, index };
            let mut wanted: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
            let mut pending = covered(live).filter(|&number| {
                let known: &Option<(Version, T)> = &found[number];
                known.as_ref().is_none_or(|(version, _)| *version < newest)
            });
            let Some(first) = pending.next() else { continue };
            let footer = live.footer(self).await?;
            for number in std::iter::once(first).chain(pending) {
                if let Some(block) = footer.block_of(rows[number]) {
                    wanted.entry(block).or_default().push(number);
                }
            }
            let wanted: Vec<_> = wanted.into_iter().collect();
            for some in wanted.chunks(MAX_READS) {
                let blocks = some.iter().map(|(block, _)| live.block(self, footer, *block));
                let blocks = try_join_all(blocks).await?;
                for ((_, numbers), mut block) in some.iter().zip(blocks) {
                    for &number in numbers {
                        // The first one of the row, which is its last version.
                        let place = block.partition_point(|row| row.at() < rows[number]);
                        let Some(row) = block.get_mut(place).filter(|row| row.at() == rows[number]) else {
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
        Ok(found)
    }
}
