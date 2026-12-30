//! What can still be read of a log that is damaged before its end, for
//! [`super::super::Table::salvage_log`]. Everything else here stops at damage,
//! because going on would pass for having every row; this goes on, and says what
//! it went over.

use super::super::LsmKey;
use super::super::halfway;
use super::super::memtable::MemValue;
use super::reading::LogReader;
use super::{Header, Record, log_files, next_frame, next_intact_frame, parse_whole_record, split_number};
use crate::blocking;
use crate::cipher::Cipher;
use anyhow::{Context, Result};
use std::collections::BTreeMap;
use std::ops::Range;
use std::path::{Path, PathBuf};

/// What [`super::super::Table::salvage_log`] could still read.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SalvagedLog {
    /// The last readable write of each key, as in
    /// [`LogContents::rows`](super::super::LogContents::rows). Any of them may be
    /// older than one lost in a gap, which may have replaced or deleted it.
    pub rows: BTreeMap<LsmKey, MemValue>,
    /// Every place where something is missing, oldest first. Empty if the log is
    /// whole. One with zero `missing_records` cost nothing.
    pub gaps: Vec<LogGap>,
}

/// A part of a log that [`super::super::Table::salvage_log`] had to go over.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct LogGap {
    /// The log is up to two files: `wal_path`, and `<wal_path>.rotating` with the
    /// older rows of a flush that didn't finish.
    pub file: PathBuf,
    /// The bytes of `file` that can't be read. Empty where records are missing
    /// and nothing is left of them.
    pub bytes: Range<u64>,
    /// How many acknowledged writes were there, some of which may be the table's
    /// own notes and not rows. Zero for a write that a crash interrupted. `None` if
    /// the log doesn't say: one begun by v0.7.x or older, one whose first bytes are
    /// damaged, or a part put together from two files.
    pub missing_records: Option<u64>,
}

/// See [`super::super::Table::salvage_log`].
pub(in crate::lsm) async fn salvage_log(path: &Path, cipher: &Cipher, aad: &str) -> Result<SalvagedLog> {
    let (path, cipher, aad) = (path.to_path_buf(), cipher.clone(), aad.to_string());
    halfway::run(|holder| async move {
        let (_lock, files) = log_files(&path, &holder).await?;
        blocking::run(move || salvage(&path, files, &cipher, &aad))
            .await
            .context("salvaging a log panicked")?
    })
    .await
}

fn salvage(path: &Path, files: Vec<LogReader>, cipher: &Cipher, aad: &str) -> Result<SalvagedLog> {
    let mut rows = BTreeMap::new();
    let mut gaps = Vec::new();
    let mut readable = files.iter().all(|log| log.len() == 0);
    // Oldest first, so that newer rows replace them.
    for mut log in files {
        let mut reader = Salvage {
            file: log.path().to_path_buf(),
            rows: &mut rows,
            gaps: &mut gaps,
            header: None,
            before: None,
            last_number: None,
            unread: None,
        };
        readable |= reader.read(&mut log, cipher, aad)?;
    }
    // Not an empty answer, which would pass for a log with nothing worth keeping.
    crate::error::check!(
        Corrupt,
        readable,
        "WAL {} has nothing this table's key can open -- a log from another table, a different encryption key, or \
         damage all over it",
        path.display()
    );
    Ok(SalvagedLog { rows, gaps })
}

struct Salvage<'a> {
    file: PathBuf,
    rows: &'a mut BTreeMap<LsmKey, MemValue>,
    gaps: &'a mut Vec<LogGap>,
    header: Option<Header>,
    /// How many of the records that `header` counts come before the next frame,
    /// lost ones included. `None` once that can't be told.
    before: Option<u64>,
    last_number: Option<u64>,
    /// What was gone over since the last frame that could be read.
    unread: Option<Range<u64>>,
}

impl Salvage<'_> {
    /// Whether anything in `log` could be read.
    fn read(&mut self, log: &mut LogReader, cipher: &Cipher, aad: &str) -> Result<bool> {
        let mut readable = false;
        let mut pos = 0;
        while pos < log.len() {
            let opened =
                next_frame(log, pos)?.and_then(|frame| Some((frame.consumed, cipher.open(aad, frame.sealed).ok()?)));
            let whole =
                opened.and_then(|(len, opened)| Some((len, split_number(&opened).0, parse_whole_record(&opened)?)));
            let len = match whole {
                Some((len, _, Record::Header(header))) if pos == 0 => {
                    self.header = Some(header);
                    self.before = Some(0);
                    len
                }
                Some((len, number, Record::Row(key, value))) => {
                    if self.place(pos, number) {
                        self.rows.insert(key, value);
                    } else {
                        self.rows.entry(key).or_insert(value);
                    }
                    len
                }
                Some((len, number, Record::Mark(_))) => {
                    self.place(pos, number);
                    len
                }
                Some((_, _, Record::Header(_))) | None => {
                    let next = next_intact_frame(log, pos, cipher, aad)?.unwrap_or(log.len());
                    let start = self.unread.take().map_or(pos, |unread| unread.start);
                    self.unread = Some(start..next);
                    pos = next;
                    continue;
                }
            };
            readable = true;
            pos += len;
        }
        self.finish(log.len());
        Ok(readable)
    }

    /// Takes note of the frame at `pos` and of what is missing right before it.
    /// `false` if it is out of place, behind ones that were written later.
    fn place(&mut self, pos: u64, number: Option<u64>) -> bool {
        let last_number = std::mem::replace(&mut self.last_number, number);
        let numbered_from = self.header.map(|header| header.carried);
        match (self.before, numbered_from, number) {
            (Some(before), Some(carried), Some(number)) if before >= carried => {
                let index = carried.saturating_add(number.saturating_sub(1));
                let missing = index.checked_sub(before);
                if self.unread.is_some() || missing.is_some_and(|missing| missing > 0) {
                    self.gap(pos, missing);
                }
                if missing.is_some() {
                    self.before = Some(index.saturating_add(1));
                }
                missing.is_some()
            }
            // Numbers start over with each file that was put into this one, and
            // the oldest ones may have none: they only tell that something is
            // missing.
            _ => {
                let follows = match (last_number, number) {
                    (Some(last), Some(number)) => number == 1 || number == last.saturating_add(1),
                    (None, Some(number)) => number == 1 && self.header.is_some(),
                    // Only ones carried over, or in a log without a header.
                    (_, None) => self
                        .before
                        .zip(numbered_from)
                        .is_none_or(|(before, carried)| before < carried),
                };
                if self.unread.is_some() || !follows {
                    self.gap(pos, None);
                    self.before = None;
                } else {
                    self.before = self.before.map(|before| before.saturating_add(1));
                }
                true
            }
        }
    }

    /// Whatever is missing at the end of the file, `len` bytes long.
    fn finish(&mut self, len: u64) {
        let missing = self
            .header
            .zip(self.before)
            .map(|(header, before)| header.records().saturating_sub(before));
        let cut = match missing {
            Some(missing) => missing > 0,
            // Whatever came before, the last number is the header's if all is there.
            None => self
                .header
                .is_some_and(|header| self.last_number.unwrap_or(0) < header.numbered),
        };
        if self.unread.is_some() || cut {
            self.gap(len, missing);
        }
    }

    fn gap(&mut self, pos: u64, missing_records: Option<u64>) {
        let bytes = self.unread.take().unwrap_or(pos..pos);
        self.gaps.push(LogGap {
            file: self.file.clone(),
            bytes,
            missing_records,
        });
    }
}
