//! Reading a log a stretch at a time. It holds every write since the last flush, most of which later ones may have
//! replaced, so its size says nothing of how much memory its rows need.
//!
//! What is in memory is a frame of the log at most, and as much again of what surrounds it.

use anyhow::{Context, Result};
use std::fs::File;
use std::io::{self, ErrorKind, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

/// The least that is read of the file at once.
pub(super) const READ_LEN: u64 = 1024 * 1024;

/// A log with the length it had when it was opened. Everything here blocks.
pub(super) struct LogReader {
    path: PathBuf,
    file: File,
    len: u64,
    /// What there is in memory of the file, and where it starts.
    window: Vec<u8>,
    window_at: u64,
}

impl LogReader {
    /// `None` if there is no file.
    pub(super) fn open(path: &Path) -> Result<Option<Self>> {
        let reading = || format!("reading WAL {}", path.display());
        let file = match File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).with_context(reading),
        };
        let len = file.metadata().with_context(reading)?.len();
        Ok(Some(LogReader {
            path: path.to_path_buf(),
            file,
            len,
            window: Vec::new(),
            window_at: 0,
        }))
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn len(&self) -> u64 {
        self.len
    }

    /// `len` bytes from `at` on, or as many as there are.
    pub(super) fn get(&mut self, at: u64, len: usize) -> Result<&[u8]> {
        let at = at.min(self.len);
        let end = at.saturating_add(len as u64).min(self.len);
        if at < self.window_at || at > self.window_end() {
            self.window.clear();
            self.window_at = at;
        }
        if end > self.window_end() {
            self.extend(at, end)
                .with_context(|| format!("reading WAL {}", self.path.display()))?;
        }
        let from = (at - self.window_at) as usize;
        Ok(&self.window[from..from + (end - at) as usize])
    }

    /// A few bytes from `at` on, `len` or as many as there are, without giving up what is in memory: `at` may be far
    /// from what is read next.
    pub(super) fn peek(&self, at: u64, len: usize) -> Result<Vec<u8>> {
        let left = self.len.saturating_sub(at);
        let mut few = vec![0; left.min(len as u64) as usize];
        self.file
            .read_exact_at(&mut few, at)
            .with_context(|| format!("reading WAL {}", self.path.display()))?;
        Ok(few)
    }

    fn window_end(&self) -> u64 {
        self.window_at + self.window.len() as u64
    }

    /// Reads up to `end`, at least. What is before `at` isn't needed any more.
    fn extend(&mut self, at: u64, end: u64) -> io::Result<()> {
        let unneeded = (at - self.window_at) as usize;
        // Not for less, or a search that goes on byte by byte would move the rest each time.
        if unneeded >= self.window.len() - unneeded {
            self.window.drain(..unneeded);
            self.window_at = at;
        }
        let had = self.window.len();
        let from = self.window_end();
        let to = end.max(from.saturating_add(READ_LEN)).min(self.len);
        let more = (to - from) as usize;
        self.window.try_reserve_exact(more)?;
        self.window.resize(had + more, 0);
        let read = self.file.read_exact_at(&mut self.window[had..], from);
        if read.is_err() {
            self.window.truncate(had);
        }
        read
    }

    /// Whether there is nothing but zeros from `at` on.
    pub(super) fn is_zero_from(&mut self, mut at: u64) -> Result<bool> {
        while at < self.len {
            let part = self.get(at, READ_LEN as usize)?;
            if part.iter().any(|&byte| byte != 0) {
                return Ok(false);
            }
            at += part.len() as u64;
        }
        Ok(true)
    }

    /// Writes what there is between two places to `to`, without taking it to memory.
    pub(super) fn copy(&self, from: u64, end: u64, to: &mut File) -> Result<()> {
        use std::io::Read;
        let mut copy = || {
            let mut file = &self.file;
            file.seek(SeekFrom::Start(from))?;
            let copied = io::copy(&mut file.take(end - from), to)?;
            if copied != end - from {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            to.flush()
        };
        copy().with_context(|| format!("copying WAL {}", self.path.display()))
    }
}
