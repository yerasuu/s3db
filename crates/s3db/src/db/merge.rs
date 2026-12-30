//! The rows of a view that no SST has, in order, wherever they are: in memory, or in the objects
//! of large transactions. Sections 4.7 and 8.1 of `docs/s3db-commit-log.md`.

use super::Version;
use super::log::Log;
use super::lookup::MAX_READS;
use super::patience::insist;
use super::record::Place;
use super::rows::drop_apart;
use super::sst::{Footer, Live, MAX_BLOCK_BYTES, Row};
use super::state::View;
use crate::error::check;
use anyhow::Result;
use futures::future::try_join_all;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;
use tokio::sync::Mutex;

/// How much is read ahead of the objects, all of them together. A block of each is read at least.
const READ_AHEAD_BYTES: usize = 64 * 1024 * 1024;
/// How much is copied without letting others write to the state.
const COPIED_AT_ONCE: usize = 1024 * 1024;
/// How many rows are gone over without letting others at the thread, older versions too. Those that were read
/// ahead take no request, and there may be a million of them.
const MERGED_AT_ONCE: usize = 16 * 1024;

/// Goes over the last version of each row, deletions too.
pub(super) struct Merge<'a> {
    log: &'a Log,
    view: &'a View,
    sources: Vec<Source<'a>>,
    /// Where the next row of each source is, the lowest one first, and its newest version before
    /// the others.
    heads: BinaryHeap<Reverse<(Place, Reverse<Version>, usize)>>,
    /// The last row that was returned.
    last: Option<Place>,
    /// To open blocks.
    turns: Mutex<()>,
    /// How many rows were gone over since others were let at the thread.
    passed: usize,
}

struct Source<'a> {
    origin: Origin<'a>,
    next: Option<Row>,
    /// Behind the next one.
    rows: std::vec::IntoIter<Row>,
}

enum Origin<'a> {
    /// The rows behind this place, whether or not the view has one there.
    Memory(Option<Place>),
    Object {
        live: &'a Live,
        /// Once it was read. The handle may not have room to keep it, and it is needed for each run of blocks.
        footer: Option<Arc<Footer>>,
        /// The first block that wasn't read.
        block: usize,
        /// How many are read at once.
        run: usize,
        /// How many rows were read.
        rows: u64,
    },
}

impl<'a> Merge<'a> {
    pub(super) async fn new(log: &'a Log, view: &'a View) -> Result<Self> {
        let data = &view.objects.data;
        let run = READ_AHEAD_BYTES / MAX_BLOCK_BYTES / data.len().max(1);
        let objects = data.iter().map(|live| Origin::Object {
            live,
            footer: None,
            block: 0,
            run: run.max(1),
            rows: 0,
        });
        let origins = std::iter::once(Origin::Memory(None)).chain(objects);
        // Before anything is read, so that whatever was is dropped with it.
        let mut merge = Merge {
            log,
            view,
            sources: origins.map(Source::new).collect(),
            heads: BinaryHeap::new(),
            last: None,
            turns: Mutex::new(()),
            passed: 0,
        };
        // One after another they would take long: each has a request or two to make.
        for some in merge.sources.chunks_mut(MAX_READS) {
            try_join_all(some.iter_mut().map(|source| source.advance(log, view, &merge.turns))).await?;
        }
        let heads = merge.sources.iter().enumerate().filter_map(|(number, source)| {
            let next = source.next.as_ref()?;
            Some(Reverse((next.place(), Reverse(next.version), number)))
        });
        merge.heads = heads.collect();
        Ok(merge)
    }

    /// The next rows. It stops once they take [`COPIED_AT_ONCE`], and there are none only at the
    /// end.
    pub(super) async fn next(&mut self) -> Result<Vec<Row>> {
        let mut found = Vec::new();
        let mut taken = 0;
        while taken < COPIED_AT_ONCE
            && let Some(Reverse((place, _, number))) = self.heads.pop()
        {
            self.passed += 1;
            if self.passed == MERGED_AT_ONCE {
                self.passed = 0;
                tokio::task::yield_now().await;
            }
            let source = &mut self.sources[number];
            let row = source.next.take();
            source.advance(self.log, self.view, &self.turns).await?;
            if let Some(next) = &source.next {
                self.heads.push(Reverse((next.place(), Reverse(next.version), number)));
            }
            // An older version of the row before.
            if self.last.as_ref() == Some(&place) {
                continue;
            }
            self.last = Some(place);
            if let Some(row) = row {
                taken += row.size();
                found.push(row);
            }
        }
        Ok(found)
    }
}

impl Drop for Merge<'_> {
    /// Whoever waits for a flush may leave with all that was read ahead still here, up to a million rows, and
    /// then this is in a thread of the runtime.
    fn drop(&mut self) {
        let rows = self.sources.iter_mut().map(|source| std::mem::take(&mut source.rows));
        let left: Vec<_> = rows.filter(|rows| rows.len() > 0).collect();
        if !left.is_empty() {
            drop_apart(left);
        }
    }
}

impl<'a> Source<'a> {
    /// At its start: it has a row once it [advances](Self::advance).
    fn new(origin: Origin<'a>) -> Self {
        Source {
            origin,
            next: None,
            rows: Vec::new().into_iter(),
        }
    }

    /// Goes on to the next row, reading more if it has to.
    async fn advance(&mut self, log: &Log, view: &View, turns: &Mutex<()>) -> Result<()> {
        self.next = self.rows.next();
        if self.next.is_none() {
            self.rows = self.origin.read(log, view, turns).await?.into_iter();
            self.next = self.rows.next();
        }
        Ok(())
    }
}

impl Origin<'_> {
    /// More rows, or none at the end.
    async fn read(&mut self, log: &Log, view: &View, turns: &Mutex<()>) -> Result<Vec<Row>> {
        match self {
            Origin::Memory(after) => {
                // Without rows this would be the end of the source, and those further on would be lost.
                while let Some((rows, last)) = log.state.rows_behind(view, after.as_ref(), COPIED_AT_ONCE) {
                    *after = Some(last);
                    tokio::task::yield_now().await;
                    if !rows.is_empty() {
                        return Ok(rows);
                    }
                }
                Ok(Vec::new())
            }
            Origin::Object {
                live,
                footer,
                block,
                run,
                rows,
            } => {
                let name = live.sst.name.as_str();
                let footer = match footer {
                    Some(footer) => footer,
                    None => footer.insert(insist(name, || live.footer(log)).await?),
                };
                let numbers = footer.run(*block, *run, (*run * MAX_BLOCK_BYTES) as u64);
                if numbers.is_empty() {
                    // What it lacks would be lost once it isn't needed any more.
                    check!(
                        Corrupt,
                        *rows == live.sst.rows,
                        "{name} has {rows} rows, and the log says that it has {}",
                        live.sst.rows
                    );
                    return Ok(Vec::new());
                }
                let more = insist(name, || live.blocks(log, footer, numbers.clone(), Some(turns))).await?;
                *block = numbers.end;
                *rows += more.len() as u64;
                Ok(more)
            }
        }
    }
}
