//! Local, per-[`super::Table`] write-ahead log — every [`super::Table::put`]/
//! [`super::Table::delete`] lands here (and is `fsync`'d) before it's
//! acknowledged, so a crash between writes and the next flush loses
//! nothing: [`Wal::recover`] on [`super::Table::open`] reconstructs the
//! memtable exactly as it stood. `docs/s3db-fulldb-roadmap.md`: "ack rápido
//! al caller sin tocar S3 por write individual."
//!
//! Deliberately local disk, not the bucket -- durability here is about
//! surviving *this process* crashing, not about surviving losing the whole
//! machine, which the eventual SSTable flush to the bucket already covers.
//! Single-writer per table, same as everywhere else in this crate's
//! CAS-based concurrency story: two handles on the same WAL file would
//! interleave their frames and rotate each other's file away, so opening one
//! takes a [`WalLock`] that a second handle, in this process or another, is
//! refused.
//!
//! Format: a flat sequence of `[frame_len: u32 LE][sealed frame]` frames.
//! Each frame is one AEAD-sealed record, and the record inside it is
//! `[tag: u8][key_len: u32 LE][key][value_len: u32 LE][value]`
//! (`value_len`/`value` omitted for a delete tag). A third kind,
//! `[tag: u8][flushes: u64 LE][flush_id: 16 bytes][writer: u64 LE]`, holds
//! no row but a [`Generation`]: the records after it follow that flush, and the ones before
//! it, if any are still there, are what that flush publishes. That is how
//! [`super::Table::open`] tells a log that still has something to add from one
//! the table has moved past. Records ahead of the first mark come from a table
//! that hadn't flushed, or from a version that wrote none.
//!
//! Since v0.8.0 the first frame is a header, `[tag: u8][carried: u64 LE][numbered: u64 LE]`,
//! and every record is written as `[tag: u8][number: u64 LE][record]`, numbered
//! from one. Without that, a log that lost whole records at its end is as good
//! as one that never had them. `carried` is how many frames, numbered or not,
//! [`heal_rotating_wal`] put between the header and the first number.
//! `numbered` is how many records after those have been acknowledged. It is
//! rewritten in place after each append is synced, never before, and gets to
//! disk with the next one: so it can be behind what the log holds, which is no
//! damage, but never ahead unless acknowledged records are missing.
//!
//! What this can't tell, because the file is then one that this code also
//! writes: the loss of just the last record, if the power also went before the
//! header that counts it was written out; a log cut within its header or to
//! nothing, which is what the first append leaves if interrupted; and an older
//! copy of the whole log put in its place.
//!
//! A log an older version began goes on without numbers until it is emptied or
//! rotated, so that version can still read it. A numbered one it refuses, at its
//! first frame, for not being a valid record.
//!
//! Sealed, not raw: this file holds every acknowledged write until the next
//! flush, so writing it in the clear would put the same rows on local disk
//! that the bucket only ever sees encrypted -- and a `.rotating` leftover
//! from a crashed flush can sit there indefinitely. The AAD binds the
//! table's own root prefix, so a WAL file moved to another table's path
//! fails to open rather than replaying someone else's rows.
//!
//! [`Wal::recover`] stops at a *torn tail* rather than erroring -- the one
//! way a crash can corrupt this file is a truncated write in progress at the
//! moment of the crash, always at the very end, and stopping there recovers
//! everything before it instead of losing the whole log over its last,
//! incomplete record. A power loss can also leave that last write with its
//! full size but only some of its data, the rest reading as zeros; that counts
//! as torn too. Anything else is a hard error, because silently
//! continuing would drop acknowledged writes: a frame that is complete but
//! doesn't open (a WAL from another table, a different key, or tampering), a
//! length no append ever writes, an incomplete frame with intact ones
//! after it, or fewer records than the header counts.
//!
//! A torn tail has to be cut off before anything is appended after it:
//! left in place, its length prefix would swallow the next acknowledged
//! frames. Every append does that first, for a tail a crash left as much as for
//! one from an earlier failed or cancelled append.
//!
//! [`Wal::rotate`] lets [`super::Table::flush`] hand off the current file to
//! a sibling `<path>.rotating` name and keep appending new writes to a
//! fresh one at `path`, so a flush's SSTable build + bucket write can run
//! without blocking those new writes on the same lock. A flush that fails or
//! is cancelled just leaves the rotated file there: until the rows are
//! published it's their only copy on disk, so [`heal_rotating_wal`] folds it
//! back into `path`, oldest-first, before the next rotation reuses its name
//! or, if the process died, before [`super::Table::open`] replays anything --
//! from then on it's exactly as if that flush had never started.
//!
//! The rotated file was synced whole before it got that name, so unlike the
//! live log's, a torn tail in it is no crash's doing: it held acknowledged
//! writes. Neither are records missing at its end. What can be read is folded
//! back all the same, and the file is kept as `<path>.damaged-<n>`, which nothing
//! here reads or removes again.
//!
//! [`super::Table`] runs each append and each rotation whole within one job of
//! [`crate::blocking`], with the log locked, so that no future ever has it: one can
//! be left halfway for good. Before that, while a table opens, the renames and removals of
//! those two files are plain blocking calls, not jobs: such a job still runs after its
//! future is dropped, and could land on a *later* rotation's file. They touch only
//! directory entries, so they don't hold a worker up.
//!
//! A file's own fsync says nothing about its name: after a power loss, a log
//! just created or renamed into place may not be there. So no write is
//! acknowledged, and no leftover removed, until the directory is synced too.

mod reading;
mod salvage;

pub(super) use salvage::salvage_log;
pub use salvage::{LogGap, SalvagedLog};

use super::LsmKey;
use super::halfway::{self, Holder};
use super::manifest::Generation;
use super::memtable::MemValue;
use super::table::LogContents;
use crate::blocking;
use crate::cipher::{Cipher, CompressionStrategy, EncryptionMode};
use crate::durable_dir;
use anyhow::{Context, Result};
use reading::{LogReader, READ_LEN};
use std::collections::BTreeMap;
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{ErrorKind, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempPath;
use tokio::sync::Mutex;

const TAG_PUT: u8 = 0;
const TAG_DELETE: u8 = 1;
const TAG_MARK: u8 = 2;
/// Of a whole mark record: its tag, two counters and a flush id.
const MARK_LEN: usize = 1 + 8 + 16 + 8;
const TAG_NUMBERED: u8 = 3;
/// What a numbered record has before the record itself: its tag and number.
const NUMBER_LEN: usize = 1 + 8;
const TAG_HEADER: u8 = 4;
/// Of a whole header record: its tag and two counters.
const HEADER_LEN: usize = 1 + 8 + 8;

/// The one fixed sibling name [`Wal::rotate`] hands the current file off
/// to. A single fixed name (not a generation counter) is enough because
/// [`Wal::rotate`] first folds back whatever is still there, and [`super::Table`]
/// only removes the file if no other flush has rotated the log since.
fn rotating_path(path: &Path) -> PathBuf {
    let mut p = path.as_os_str().to_owned();
    p.push(".rotating");
    PathBuf::from(p)
}

/// The first `<path>.damaged-<n>` nothing has yet. It stays free until used
/// because whoever folds a log holds its [`WalLock`].
fn unused_damaged_path(path: &Path) -> Result<PathBuf> {
    let mut n = 1u64;
    loop {
        let mut candidate = path.as_os_str().to_owned();
        candidate.push(format!(".damaged-{n}"));
        let candidate = PathBuf::from(candidate);
        // Not `exists`, which misses a dangling link and hides errors: either
        // way the rename could replace something.
        match std::fs::symlink_metadata(&candidate) {
            Ok(_) => n += 1,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(candidate),
            Err(e) => return Err(e).with_context(|| format!("looking for {}", candidate.display())),
        }
    }
}

/// The directory `path` is in, as something that can be opened.
fn dir_of(path: &Path) -> &Path {
    match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    }
}

/// Makes the names created, renamed and removed in `dir` so far durable.
async fn sync_dir(dir: &Path) -> Result<()> {
    let owned = dir.to_path_buf();
    blocking::run(move || {
        let opened = File::open(&owned).with_context(|| format!("opening {} to sync it", owned.display()))?;
        opened
            .sync_all()
            .with_context(|| format!("syncing {}", owned.display()))
    })
    .await
    .with_context(|| format!("syncing {}", dir.display()))?
}

/// Creates `dir` and its missing parents, durably.
async fn create_dir_synced(dir: &Path) -> Result<()> {
    let owned = dir.to_path_buf();
    blocking::run(move || durable_dir::create_dir(&owned, &DirBuilder::new()))
        .await
        .context("creating the WAL's directory panicked")?
        .with_context(|| format!("creating {}", dir.display()))
}

/// Fails if the file system of the log at `path` can't keep the names of its files, before
/// anything is created or moved there.
pub(super) async fn require_sync(path: &Path) -> Result<()> {
    let dir = dir_of(path).to_path_buf();
    blocking::run(move || durable_dir::require_sync(&dir))
        .await
        .context("checking the WAL's directory panicked")?
}

/// The right to use the WAL at one path, given up when dropped (or by the
/// kernel, if the process dies). What writes to the log has a share of it, see
/// [`LogFile`].
///
/// An advisory lock on a `<path>.lock` sibling, because the log itself won't
/// do: [`Wal::rotate`] and [`heal_rotating_wal`] put other files in its place.
/// The sibling is never removed, since whoever is about to lock it would then
/// hold a file nobody else can find.
#[derive(Debug)]
pub(super) struct WalLock(File);

impl WalLock {
    /// Creates `path`'s missing parent directories on the way. Fails instead of
    /// waiting when another handle has it: that one may live as long as its
    /// process. Only a call of this process that was left halfway is made to let go
    /// of it, see [`halfway`]. `holder` is the call that this is for.
    pub(super) async fn acquire(path: &Path, holder: &Holder) -> Result<Self> {
        create_dir_synced(dir_of(path)).await?;
        let mut lock_path = path.as_os_str().to_owned();
        lock_path.push(".lock");
        let lock_path = PathBuf::from(lock_path);
        let mut options = OpenOptions::new();
        options.create(true).truncate(false).write(true);
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let file = options
            .open(&lock_path)
            .with_context(|| format!("opening {}", lock_path.display()))?;
        let locking = || format!("locking {}", lock_path.display());
        let mut lock = WalLock(file);
        let mut is_ours = holder.lock(&lock.0, path).with_context(locking)?;
        if !is_ours && halfway::is_held_by_a_call(&lock.0).with_context(locking)? {
            let (holder, log) = (holder.clone(), path.to_path_buf());
            let take_over = move || holder.take_over(&lock.0, &log).map(|is_ours| (lock, is_ours));
            (lock, is_ours) = blocking::run_io(take_over).await.with_context(locking)?;
        }
        crate::error::check!(
            Conflict,
            is_ours,
            "WAL {} is already open, in this process or another, or a write that was cancelled is still on its \
             way to it -- a table's log takes one handle at a time; open the table read-only to read it",
            path.display()
        );
        Ok(lock)
    }
}

impl Drop for WalLock {
    /// Closing the file isn't enough: a child process being spawned at this
    /// moment holds a copy of it until it execs, and the lock with it.
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// Folds a leftover `<path>.rotating` file (left behind by a flush that
/// failed, was cancelled, or died with its process) into `path`, in the
/// correct oldest-first order -- see this module's own doc comment. `None`
/// if there's no such file, which is by far the common case (most flushes
/// complete normally). A file damaged at its end is kept under another name,
/// which a warning gives.
pub async fn heal_rotating_wal(path: &Path, cipher: &Cipher, aad: &str) -> Result<()> {
    let Some(folded) = fold_rotating_wal(path, cipher, aad).await? else {
        return Ok(());
    };
    sync_dir(dir_of(path)).await?;
    retire_folded(path, folded.lost).await
}

/// Gets the rotated file out of the way once [`fold_rotating_wal`]'s result is
/// durable: removed, or kept under a name of its own if some of it is missing
/// or couldn't be read.
///
/// Removing is best-effort: folding it in again changes nothing, since its
/// records go before the ones already folded. Keeping is not, because the next
/// rotation would replace a damaged file still there. A rename and not a copy,
/// so that it needs no room and dying at any point leaves exactly one of them.
async fn retire_folded(path: &Path, lost: Lost) -> Result<()> {
    let rotating = rotating_path(path);
    if lost.bytes == 0 && lost.records == 0 {
        let _ = std::fs::remove_file(&rotating);
        return Ok(());
    }
    // Whatever damaged it may also have left it unsynced, a restore for one.
    let damaged = rotating.clone();
    blocking::run(move || {
        OpenOptions::new()
            .read(true)
            .open(&damaged)
            .with_context(|| format!("opening {} to sync it", damaged.display()))?
            .sync_all()
            .with_context(|| format!("syncing {}", damaged.display()))
    })
    .await
    .context("syncing a damaged log panicked")??;
    let kept = unused_damaged_path(path)?;
    std::fs::rename(&rotating, &kept)
        .with_context(|| format!("keeping {} as {}", rotating.display(), kept.display()))?;
    tracing::warn!(
        target: "s3db::lsm",
        path = %rotating.display(),
        kept = %kept.display(),
        dropped_bytes = lost.bytes,
        missing_records = lost.records,
        "the log an unfinished flush left is damaged at its end, dropping acknowledged writes that can't be read; \
         the damaged file is kept"
    );
    // Before anything else takes the rotated name.
    sync_dir(dir_of(path)).await
}

/// What [`fold_rotating_wal`] put at the log's path.
struct FoldedLog {
    file: File,
    /// Another handle on `file`, see [`Wal::head`].
    head: File,
    len: u64,
    header: Option<Header>,
    lost: Lost,
}

/// What the end of the rotated file should have added to the log and didn't.
#[derive(Clone, Copy)]
struct Lost {
    /// That are there, and couldn't be read.
    bytes: u64,
    /// That were acknowledged, as far as the file says.
    records: u64,
}

/// [`heal_rotating_wal`] up to where `path` has everything but isn't durable
/// under that name yet, so the rotated file is still needed. `None` if there
/// is none.
///
/// Otherwise `path` is a new file, so a [`Wal`] already open on it has to
/// continue on the handle and length returned here. Nothing is awaited after
/// `path` is replaced, so a caller can't be cancelled before it gets them.
async fn fold_rotating_wal(path: &Path, cipher: &Cipher, aad: &str) -> Result<Option<FoldedLog>> {
    let (log, own_cipher, own_aad) = (path.to_path_buf(), cipher.clone(), aad.to_string());
    let written = blocking::run(move || write_folded(&log, &own_cipher, &own_aad)).await;
    let Some((folded, tmp_path)) = written.context("folding a log panicked")?? else {
        return Ok(None);
    };
    tmp_path
        .persist(path)
        .with_context(|| format!("healing WAL -> {}", path.display()))?;
    Ok(Some(folded))
}

/// The two files of the log at `path` in a new one next to it, which is on disk but has yet to take its
/// place. Neither is taken to memory, as together they can be far more than their rows.
fn write_folded(path: &Path, cipher: &Cipher, aad: &str) -> Result<Option<(FoldedLog, TempPath)>> {
    let Some(mut old) = LogReader::open(&rotating_path(path))? else {
        return Ok(None);
    };
    let mut current = LogReader::open(path)?;
    // A torn tail is only harmless at the very end of a log: `path`'s frames
    // are about to follow this one, and it would swallow them.
    let older = decode_log(&mut old, cipher, aad, |_, _| {})?;
    let current_header = match &mut current {
        Some(current) => read_header(current, cipher, aad)?,
        None => None,
    };
    let (header, current_frames_at) = match current_header {
        Some((current, frames_at)) => {
            let carried = older.records.saturating_add(current.carried);
            (Some(Header { carried, ..current }), frames_at)
        }
        None if older.header.is_some() => {
            let records = match &mut current {
                Some(current) => decode_log(current, cipher, aad, |_, _| {})?.records,
                None => 0,
            };
            let carried = older.records + records;
            (Some(Header { carried, numbered: 0 }), 0)
        }
        // Both as an older version left them, which can still read the result.
        None => (None, 0),
    };

    let dir = dir_of(path);
    let tmp = tempfile::Builder::new()
        .prefix(".s3db-wal-heal-")
        .tempfile_in(dir)
        .with_context(|| format!("creating temp file in {}", dir.display()))?;
    let tmp_path = tmp.into_temp_path();
    let writing = || format!("writing {}", tmp_path.display());
    // Not opened for appending yet, which the kernel can't copy to from another file.
    let mut file = OpenOptions::new().write(true).open(&tmp_path).with_context(writing)?;
    if let Some(header) = &header {
        let frame = seal_frame(cipher, aad, &header.to_record())?;
        file.write_all(&frame).with_context(writing)?;
    }
    old.copy(older.frames_at, older.intact_len, &mut file)?;
    if let Some(current) = &current {
        current.copy(current_frames_at, current.len(), &mut file)?;
    }
    file.sync_all()
        .with_context(|| format!("syncing {}", tmp_path.display()))?;
    let len = file.metadata().with_context(writing)?.len();
    let reopening = || format!("reopening {}", tmp_path.display());
    let file = OpenOptions::new()
        .append(true)
        .open(&tmp_path)
        .with_context(reopening)?;
    let head = open_head(&tmp_path)?;
    let folded = FoldedLog {
        file,
        head,
        len,
        header,
        lost: Lost {
            bytes: old.len() - older.intact_len,
            records: older.missing,
        },
    };
    Ok(Some((folded, tmp_path)))
}

/// Both files of the log at `path`, those that are there, oldest first, and the
/// lock they are to be read under: without it a flush could move rows from one file to
/// the other between the two reads.
async fn log_files(path: &Path, holder: &Holder) -> Result<(WalLock, Vec<LogReader>)> {
    let files = [rotating_path(path), path.to_path_buf()];
    // Before locking, which would create the directories of a mistyped path.
    // An error and not an empty log: it would pass for having nothing to recover.
    let mut found = false;
    for file in &files {
        found |= blocking::on_path(file, |file| file.try_exists())
            .await
            .with_context(|| format!("looking for WAL {}", file.display()))?;
    }
    crate::error::check!(NotFound, found, "there is no WAL at {}", path.display());
    let lock = WalLock::acquire(path, holder).await?;
    let opened = blocking::run(move || {
        let logs = files.iter().filter_map(|file| LogReader::open(file).transpose());
        logs.collect::<Result<Vec<_>>>()
    });
    Ok((lock, opened.await.context("opening a log panicked")??))
}

/// Fails as [`Wal::recover`] would refuse the log at `path`, writing and creating
/// nothing.
pub(super) async fn check_log(path: &Path, cipher: &Cipher, aad: &str, accept_lost: bool) -> Result<()> {
    let (path, cipher, aad) = (path.to_path_buf(), cipher.clone(), aad.to_string());
    let check = move || {
        // Folded in only after the table is claimed, too late to refuse this.
        if let Some(mut rotating) = LogReader::open(&rotating_path(&path))? {
            ensure_not_in_the_clear(&mut rotating, &cipher, &aad)?;
        }
        let Some(mut log) = LogReader::open(&path)? else {
            return Ok(());
        };
        let decoded = decode_log(&mut log, &cipher, &aad, |_, _| {})?;
        ensure_nothing_lost(&path, decoded.missing, accept_lost)
    };
    blocking::run(check).await.context("checking a log panicked")?
}

/// v0.4.0 and older wrote records without sealing them. The first bytes of one
/// read as the length of a frame longer than a small log, so it would pass for a
/// torn tail and be cut off with every row in it. Its rows aren't read either:
/// nothing vouches for them.
fn ensure_not_in_the_clear(log: &mut LogReader, cipher: &Cipher, aad: &str) -> Result<()> {
    let is_clear = is_cleartext_log(log)? && !is_surely_sealed(log, cipher, aad)?;
    crate::error::check!(
        Corrupt,
        !is_clear,
        "WAL {} holds rows written in the clear, by s3db v0.4.0 or older: open the table with that release and \
         flush it, or move the file away to open the table without them",
        log.path().display()
    );
    Ok(())
}

/// Whether `log`, which reads as one in the clear, is a sealed one after all.
///
/// One frame that opens settles it, except with encryption disabled: there it
/// vouches for nothing, and a clear row long enough can hold what passes for one.
/// But with some lengths of its first record a sealed log reads as a clear one by
/// chance too, once in 2^15 or even 2^8. So there it has to be frames right to its
/// end, which a clear log only is if its rows were made for it.
fn is_surely_sealed(log: &mut LogReader, cipher: &Cipher, aad: &str) -> Result<bool> {
    let mut pos = 0;
    while let Some(frame) = next_frame(log, pos, cipher, aad)? {
        let Ok(record) = frame.opened else {
            return Ok(false);
        };
        if cipher.mode() != EncryptionMode::Disabled {
            return Ok(true);
        }
        if parse_whole_record(&record).is_none() {
            return Ok(false);
        }
        pos += frame.consumed;
    }
    Ok(pos == log.len())
}

/// Whether `log` is whole records of v0.4.0, the last one possibly cut short.
/// Sealed data passes for that about once in millions of torn first writes, and
/// is then refused rather than cut.
fn is_cleartext_log(log: &mut LogReader) -> Result<bool> {
    // A tail of zeros is what a power loss leaves, and parses as empty records.
    if log.is_zero_from(0)? {
        return Ok(false);
    }
    let mut pos = 0;
    while let Some(len) = clear_row_len(log, pos)? {
        pos += len;
    }
    let next = log.get(pos, 1)?.first();
    Ok(pos > 0 && next.is_none_or(|&tag| tag == TAG_PUT || tag == TAG_DELETE))
}

/// How long the row in the clear at `at` is, if there is a whole one: as [`parse_record`] reads it, but without the
/// row, as nothing has vouched yet for lengths of up to 4 GiB.
fn clear_row_len(log: &mut LogReader, at: u64) -> Result<Option<u64>> {
    let Some(&tag) = log.get(at, 1)?.first() else {
        return Ok(None);
    };
    let Some(key_len) = u32_at(log, at + 1)? else {
        return Ok(None);
    };
    let after_key = 1 + 4 + u64::from(key_len);
    let len = match tag {
        TAG_DELETE => after_key,
        TAG_PUT => match u32_at(log, at + after_key)? {
            Some(value_len) => after_key + 4 + u64::from(value_len),
            None => return Ok(None),
        },
        _ => return Ok(None),
    };
    Ok((at + len <= log.len()).then_some(len))
}

fn u32_at(log: &mut LogReader, at: u64) -> Result<Option<u32>> {
    let bytes = log.get(at, 4)?.first_chunk::<4>();
    Ok(bytes.map(|bytes| u32::from_le_bytes(*bytes)))
}

fn ensure_nothing_lost(path: &Path, missing: u64, accept_lost: bool) -> Result<()> {
    crate::error::check!(
        Corrupt,
        missing == 0 || accept_lost,
        "WAL {} has lost {missing} acknowledged record(s) at its end: it was cut short, or the disk dropped \
         writes it had confirmed. Table::salvage_log returns the rows still in it; move the file away to open the \
         table without them, or set TableConfig::accept_lost_records",
        path.display()
    );
    Ok(())
}

/// Both files of the log at `path`, as [`heal_rotating_wal`] and [`Wal::recover`]
/// would leave them, without writing to either.
pub(super) async fn read_log(path: &Path, cipher: &Cipher, aad: &str) -> Result<LogContents> {
    let (path, cipher, aad) = (path.to_path_buf(), cipher.clone(), aad.to_string());
    let read = move |files: Vec<LogReader>| {
        let mut contents = LogContents {
            rows: BTreeMap::new(),
            unreadable_bytes: 0,
            missing_records: 0,
        };
        // Oldest first, so that newer rows replace them.
        for mut log in files {
            let decoded = decode_log(&mut log, &cipher, &aad, |key, value| {
                contents.rows.insert(key, value);
            })?;
            contents.unreadable_bytes += log.len() - decoded.intact_len;
            contents.missing_records = contents.missing_records.saturating_add(decoded.missing);
        }
        Ok(contents)
    };
    halfway::run(|holder| async move {
        let (_lock, files) = log_files(&path, &holder).await?;
        blocking::run(move || read(files))
            .await
            .context("reading a log panicked")?
    })
    .await
}

/// Ceiling on one frame's sealed length, so a corrupt or hostile length
/// prefix can't make replay allocate before anything has been
/// authenticated. Generous next to any real record: a memtable row that
/// approached this would never have fit the flush threshold either.
const MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

/// The file of a log, for one job at a time. An append goes on after its future is dropped,
/// and has the file until it ends: whatever comes next, such as cutting off what it left,
/// waits for that.
struct LogFile(Arc<Mutex<LockedFile>>);

/// The two together, so that whoever has the file keeps other handles off the log too: were
/// the lock only the [`Wal`]'s, dropping that would let another one read the log, and
/// append to it, with a write still to land.
struct LockedFile {
    // Declared first, so that it is closed before the lock goes.
    file: File,
    _lock: Arc<WalLock>,
}

impl LogFile {
    fn new(file: File, lock: &Arc<WalLock>) -> Self {
        let _lock = Arc::clone(lock);
        LogFile(Arc::new(Mutex::new(LockedFile { file, _lock })))
    }

    async fn with<T: Send + 'static>(&self, work: impl FnOnce(&mut File) -> T + Send + 'static) -> Result<T> {
        let mut locked = Arc::clone(&self.0).lock_owned().await;
        blocking::run(move || work(&mut locked.file))
            .await
            .context("the last operation on a log panicked")
    }
}

pub struct Wal {
    path: PathBuf,
    file: LogFile,
    /// `file` again, to rewrite its header with: one that is open for
    /// appending writes at the end wherever it is told to.
    head: File,
    /// `None` in a log an older version began, which goes on without numbers. In
    /// an empty one, the header its first append writes.
    header: Option<Header>,
    cipher: Cipher,
    /// What every frame's AEAD binds -- see this module's doc comment.
    aad: String,
    /// Bytes of `file` known to be whole frames -- where the next append
    /// has to start.
    intact_len: u64,
    /// Bytes of the rotated file while there is one, see [`Self::size`].
    rotated_len: u64,
    /// Set while an append is in progress, so it stays set when that append
    /// fails or its future is dropped, and from the start if an earlier process
    /// left one: `file` may then hold part of a frame past `intact_len`.
    append_unfinished: bool,
    /// Set from before `path` is renamed or created until its directory is
    /// synced, so that it stays set if that fails or is cancelled.
    dir_unsynced: bool,
    lock: Arc<WalLock>,
}

/// How many bytes the files of a log have.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct LogSize {
    pub(super) current: u64,
    pub(super) rotated: u64,
}

/// What a log says of itself in its first frame, see this module's doc comment.
#[derive(Debug, Clone, Copy, Default)]
struct Header {
    carried: u64,
    numbered: u64,
}

impl Header {
    /// Saturating because with encryption disabled nothing vouches for either.
    fn records(self) -> u64 {
        self.carried.saturating_add(self.numbered)
    }

    fn to_record(self) -> [u8; HEADER_LEN] {
        let mut record = [TAG_HEADER; HEADER_LEN];
        record[1..9].copy_from_slice(&self.carried.to_le_bytes());
        record[9..].copy_from_slice(&self.numbered.to_le_bytes());
        record
    }
}

/// The header `log` starts with, and where the frames after it do.
fn read_header(log: &mut LogReader, cipher: &Cipher, aad: &str) -> Result<Option<(Header, u64)>> {
    let Some(frame) = next_frame(log, 0, cipher, aad)? else {
        return Ok(None);
    };
    Ok(match frame.opened.ok().and_then(|record| parse_whole_record(&record)) {
        Some(Record::Header(header)) => Some((header, frame.consumed)),
        _ => None,
    })
}

/// A handle that can write over the start of the log at `path`.
fn open_head(path: &Path) -> Result<File> {
    OpenOptions::new()
        .write(true)
        .open(path)
        .with_context(|| format!("opening WAL {} to count its records", path.display()))
}

fn seal_frame(cipher: &Cipher, aad: &str, record: &[u8]) -> Result<Vec<u8>> {
    let sealed = cipher.seal(aad, record, CompressionStrategy::None)?;
    crate::error::check!(
        InvalidInput,
        sealed.len() <= MAX_FRAME_LEN,
        "a record of {} bytes sealed is over the {MAX_FRAME_LEN}-byte frame ceiling",
        sealed.len()
    );
    let mut frame = Vec::with_capacity(4 + sealed.len());
    frame.extend_from_slice(&(sealed.len() as u32).to_le_bytes());
    frame.extend_from_slice(&sealed);
    Ok(frame)
}

/// The AAD every frame of the WAL for the table rooted at `root` is sealed
/// under.
pub fn wal_aad(root: &str) -> String {
    format!("{root}\0lsm-wal")
}

impl Wal {
    /// Opens (creating if missing) `path` for appending, and returns the state it
    /// describes, from a single read of the file -- so a torn tail (see this
    /// module's doc comment) is exactly what the returned rows stop at. The first
    /// append cuts it off, not this: the table may still refuse the log, whose
    /// file is then all there is to examine. Errors on a damaged log, leaving the
    /// file untouched. `lock` is the one on `path`.
    /// With `accept_lost`, a log short of acknowledged records at its end is
    /// opened all the same, see [`super::TableConfig::accept_lost_records`].
    pub(super) async fn recover(
        lock: WalLock,
        path: PathBuf,
        cipher: Cipher,
        aad: String,
        accept_lost: bool,
    ) -> Result<RecoveredWal> {
        let mut options = OpenOptions::new();
        options.create(true).append(true);
        // Owner-only: the frames are sealed, but the file's existence and
        // size still describe this table's write activity, and there is no
        // reason for any other account on the machine to read it.
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let lock = Arc::new(lock);
        let held = Arc::clone(&lock);
        let file = blocking::on_path(&path, move |path| {
            let opened = options.open(path);
            // It may have created the file, which is a change to the log as any other.
            drop(held);
            opened
        })
        .await
        .with_context(|| format!("opening WAL {}", path.display()))?;
        let (own_path, own_cipher, own_aad) = (path.clone(), cipher.clone(), aad.clone());
        let decode = move || {
            let log = LogReader::open(&own_path)?;
            let mut log = log.with_context(|| format!("WAL {} is gone", own_path.display()))?;
            let mut rows = BTreeMap::new();
            let decoded = decode_log(&mut log, &own_cipher, &own_aad, |key, value| {
                rows.insert(key, value);
            })?;
            anyhow::Ok((decoded, rows, log.len()))
        };
        let decoded = blocking::run(decode).await.context("replaying a log panicked")??;
        let (
            DecodedLog {
                follows,
                intact_len,
                header,
                records,
                missing,
                ..
            },
            rows,
            len,
        ) = decoded;
        ensure_nothing_lost(&path, missing, accept_lost)?;
        if missing > 0 {
            tracing::warn!(
                target: "s3db::lsm",
                path = %path.display(),
                missing_records = missing,
                "opening a log that has lost acknowledged writes at its end, as asked"
            );
        }
        let header = match header {
            // It may have one record more than it counts.
            // Fewer records than were carried over is only possible with some lost.
            Some(header) => Some(Header {
                carried: header.carried.min(records),
                numbered: records - header.carried.min(records),
            }),
            None if intact_len == 0 => Some(Header::default()),
            None => None,
        };
        let head = open_head(&path)?;
        let mut wal = Wal {
            path,
            file: LogFile::new(file, &lock),
            head,
            header,
            cipher,
            aad,
            intact_len,
            // Folded in before this, so there is none.
            rotated_len: 0,
            append_unfinished: intact_len < len,
            dir_unsynced: true,
            lock,
        };
        if intact_len < len {
            tracing::warn!(
                target: "s3db::lsm",
                path = %wal.path.display(),
                dropped_bytes = len - intact_len,
                "the log ends in a record a crash left incomplete, which the next write cuts off"
            );
        }
        // Even if the file was already there: whoever created it may not have
        // got this far.
        wal.ensure_dir_synced().await?;
        Ok(RecoveredWal { wal, rows, follows })
    }

    pub async fn append_put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let mut record = Vec::with_capacity(1 + 4 + key.len() + 4 + value.len());
        record.push(TAG_PUT);
        record.extend_from_slice(&(key.len() as u32).to_le_bytes());
        record.extend_from_slice(key);
        record.extend_from_slice(&(value.len() as u32).to_le_bytes());
        record.extend_from_slice(value);
        self.append_record(&record).await
    }

    pub async fn append_delete(&mut self, key: &[u8]) -> Result<()> {
        let mut record = Vec::with_capacity(1 + 4 + key.len());
        record.push(TAG_DELETE);
        record.extend_from_slice(&(key.len() as u32).to_le_bytes());
        record.extend_from_slice(key);
        self.append_record(&record).await
    }

    /// Says that what is appended from here on follows `generation`.
    pub(super) async fn append_mark(&mut self, generation: &Generation) -> Result<()> {
        let mut record = Vec::with_capacity(MARK_LEN);
        record.push(TAG_MARK);
        record.extend_from_slice(&generation.flushes.to_le_bytes());
        record.extend_from_slice(&generation.flush_id);
        record.extend_from_slice(&generation.writer.to_le_bytes());
        self.append_record(&record).await
    }

    async fn append_record(&mut self, record: &[u8]) -> Result<()> {
        let frame = self
            .frame_for(record)
            .with_context(|| format!("sealing a WAL record for {}", self.path.display()))?;
        self.ensure_dir_synced().await?;
        self.discard_unfinished_append().await?;
        self.append_unfinished = true;
        let len = frame.len() as u64;
        let path = self.path.clone();
        self.file
            .with(move |file| {
                file.write_all(&frame)
                    .with_context(|| format!("appending to WAL {}", path.display()))?;
                // Durability before this call returns is the entire point of a
                // WAL -- an ack that hasn't hit disk yet isn't a real ack.
                file.sync_all()
                    .with_context(|| format!("syncing WAL {}", path.display()))
            })
            .await??;
        self.intact_len += len;
        self.append_unfinished = false;
        if let Some(header) = &mut self.header {
            header.numbered += 1;
            // The record is on disk and would be replayed, so this can't fail the
            // write. The count stays behind until the next one, no worse.
            if let Err(error) = self.write_header() {
                tracing::warn!(
                    target: "s3db::lsm",
                    path = %self.path.display(),
                    error = format!("{error:#}"),
                    "couldn't count the last record in the log's header, so losing it would go unnoticed"
                );
            }
        }
        Ok(())
    }

    /// What appending `record` adds to the file.
    fn frame_for(&self, record: &[u8]) -> Result<Vec<u8>> {
        let Some(header) = &self.header else {
            return seal_frame(&self.cipher, &self.aad, record);
        };
        let mut numbered = Vec::with_capacity(NUMBER_LEN + record.len());
        numbered.push(TAG_NUMBERED);
        numbered.extend_from_slice(&(header.numbered + 1).to_le_bytes());
        numbered.extend_from_slice(record);
        let frame = seal_frame(&self.cipher, &self.aad, &numbered)?;
        if self.intact_len > 0 {
            return Ok(frame);
        }
        // Together, so that a log's first write takes no more syncs than others.
        let mut start = seal_frame(&self.cipher, &self.aad, &header.to_record())?;
        start.extend_from_slice(&frame);
        Ok(start)
    }

    /// Writes the header over the one the file has: every cipher that opens that
    /// one seals to the same length. It lies within the first sector, which a disk
    /// writes whole or not at all.
    ///
    /// Blocking, and so impossible to cancel: landing later, it could hide a newer
    /// one. It only reaches the page cache.
    fn write_header(&mut self) -> Result<()> {
        let Some(header) = self.header.filter(|_| self.intact_len > 0) else {
            return Ok(());
        };
        let frame = seal_frame(&self.cipher, &self.aad, &header.to_record())?;
        self.head
            .seek(SeekFrom::Start(0))
            .and_then(|_| self.head.write_all(&frame))
            .with_context(|| format!("writing the header of WAL {}", self.path.display()))
    }

    /// Removes whatever an append that failed or was cancelled left behind.
    /// Nothing may be appended or rotated before this succeeds.
    async fn discard_unfinished_append(&mut self) -> Result<()> {
        if !self.append_unfinished {
            return Ok(());
        }
        // The abandoned append can't land after this: see `LogFile`.
        self.truncate_to_intact().await?;
        self.append_unfinished = false;
        Ok(())
    }

    async fn ensure_dir_synced(&mut self) -> Result<()> {
        if self.dir_unsynced {
            sync_dir(dir_of(&self.path)).await?;
            self.dir_unsynced = false;
        }
        Ok(())
    }

    async fn truncate_to_intact(&self) -> Result<()> {
        let (path, len) = (self.path.clone(), self.intact_len);
        self.file
            .with(move |file| {
                file.set_len(len)
                    .with_context(|| format!("truncating WAL {}", path.display()))?;
                file.sync_all()
                    .with_context(|| format!("syncing WAL {}", path.display()))
            })
            .await?
    }

    /// Truncates the log to empty -- called once a flush has durably
    /// written every record here into an SSTable, so replaying them again
    /// would be redundant. `append` mode means the next write always lands
    /// at end-of-file, so truncating to zero length is enough; no seek or
    /// reopen needed.
    pub async fn reset(&mut self) -> Result<()> {
        self.file
            .with(|file| file.set_len(0))
            .await?
            .with_context(|| format!("truncating WAL {}", self.path.display()))?;
        self.intact_len = 0;
        self.header = Some(Header::default());
        Ok(())
    }

    /// Hands the current file off to its `.rotating` sibling and reopens a
    /// fresh, empty file at this `Wal`'s own path for it to keep appending
    /// to -- see this module's doc comment. A sibling an earlier rotation
    /// left behind is folded in first, so its records end up in the new one
    /// instead of being replaced by it. Returns the rotated-away file's path;
    /// the caller has [`Self::remove_rotated`] remove it once its records are
    /// durable elsewhere, and leaves it alone otherwise.
    ///
    /// On error or cancellation no record is lost and this `Wal` can still
    /// append: its handle follows its file wherever a rename took it.
    pub async fn rotate(&mut self) -> Result<PathBuf> {
        self.discard_unfinished_append().await?;
        // Folding takes the count from the file.
        self.write_header()?;
        if let Some(folded) = fold_rotating_wal(&self.path, &self.cipher, &self.aad).await? {
            self.file = LogFile::new(folded.file, &self.lock);
            self.head = folded.head;
            self.intact_len = folded.len;
            self.header = folded.header;
            self.dir_unsynced = true;
            self.ensure_dir_synced().await?;
            retire_folded(&self.path, folded.lost).await?;
        }
        self.rotated_len = 0;
        let rotating = rotating_path(&self.path);
        self.dir_unsynced = true;
        std::fs::rename(&self.path, &rotating)
            .with_context(|| format!("rotating WAL {} -> {}", self.path.display(), rotating.display()))?;
        let mut options = OpenOptions::new();
        options.create(true).append(true);
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let file = options
            .open(&self.path)
            .with_context(|| format!("reopening WAL {}", self.path.display()))?;
        self.head = open_head(&self.path)?;
        self.file = LogFile::new(file, &self.lock);
        self.rotated_len = std::mem::take(&mut self.intact_len);
        self.header = Some(Header::default());
        self.ensure_dir_synced().await?;
        Ok(rotating)
    }

    /// Removes the file that [`Self::rotate`] set aside, once its records are durable elsewhere.
    ///
    /// Not a correctness problem if it fails: the next rotation or [`super::Table::open`] folds
    /// it in. Until then it goes on counting as part of the log.
    pub(super) fn remove_rotated(&mut self) {
        match std::fs::remove_file(rotating_path(&self.path)) {
            Err(error) if error.kind() != ErrorKind::NotFound => {}
            _ => self.rotated_len = 0,
        }
    }

    /// What the log takes on disk, except for what an unfinished append left.
    pub(super) fn size(&self) -> LogSize {
        LogSize {
            current: self.intact_len,
            rotated: self.rotated_len,
        }
    }
}

/// What [`Wal::recover`] found in a log, ready to append to.
pub(super) struct RecoveredWal {
    pub(super) wal: Wal,
    pub(super) rows: BTreeMap<LsmKey, MemValue>,
    /// See [`DecodedLog::follows`].
    pub(super) follows: Vec<Generation>,
}

/// What a log's bytes describe, and how many of them are whole frames --
/// anything past `intact_len` is a torn tail.
struct DecodedLog {
    /// Every generation some record of the log follows, oldest first. More than
    /// one when a flush was interrupted; empty in an empty log.
    follows: Vec<Generation>,
    intact_len: u64,
    /// `None` in the log of an older version, and in one with no whole frame.
    header: Option<Header>,
    /// Where the first frame after the header starts.
    frames_at: u64,
    /// How many whole frames there are, the header aside.
    records: u64,
    /// How many acknowledged records the header counts past the last one here.
    missing: u64,
}

/// Gives each row to `add`, those of a key in the order they were written.
fn decode_log(
    log: &mut LogReader,
    cipher: &Cipher,
    aad: &str,
    mut add: impl FnMut(LsmKey, MemValue),
) -> Result<DecodedLog> {
    ensure_not_in_the_clear(log, cipher, aad)?;
    let path = log.path().to_path_buf();
    let mut follows = Vec::new();
    let (header, frames_at) = read_header(log, cipher, aad)?.map_or((None, 0), |(header, at)| (Some(header), at));
    let mut records = 0u64;
    let mut pos = frames_at;
    while pos < log.len() {
        let Some(frame) = next_frame(log, pos, cipher, aad)? else {
            if !is_torn_tail(log, pos, cipher, aad)? {
                crate::error::fail!(
                    Corrupt,
                    "WAL {} is damaged at byte {pos}, before its end: what follows isn't a write a crash \
                     interrupted. Refusing to replay past it rather than silently dropping acknowledged writes. \
                     Table::salvage_log returns the rows around the damage.",
                    path.display()
                );
            }
            break;
        };
        let consumed = frame.consumed;
        let record = match frame.opened {
            Ok(record) => record,
            Err(error) => {
                // Each append is synced before the next one starts, so only the
                // last frame can be missing part of its data.
                if pos + consumed == log.len()
                    && cipher.mode() != EncryptionMode::Disabled
                    && has_encrypted_header(&log.peek(pos + 4, SEALED_HEADER_AT + 1)?)
                    && has_unwritten_part(log, pos)?
                    && next_intact_frame(log, pos, cipher, aad)?.is_none()
                {
                    break;
                }
                return Err(crate::error::ErrorKind::Corrupt.tag(error.context(format!(
                    "WAL {} has a frame this table's key can't open -- a log from another table, a different \
                     encryption key, or tampering. Refusing to replay past it rather than silently dropping \
                     acknowledged writes. Table::salvage_log returns the rows around damage.",
                    path.display()
                ))));
            }
        };
        let (number, record) = split_number(&record);
        let in_order = match &header {
            // A log without a header has no numbers either.
            None => number.is_none(),
            // Carried over with the number each had in the file it was in.
            Some(header) if records < header.carried => true,
            Some(header) => number == Some(records - header.carried + 1),
        };
        crate::error::check!(
            Corrupt,
            in_order,
            "WAL {} has a record at byte {pos} that doesn't follow the one before it: others are missing or out of \
             place. Refusing to replay it rather than silently dropping acknowledged writes. Table::salvage_log \
             returns the rows around the damage.",
            path.display()
        );
        pos += consumed;
        records += 1;
        match parse_record(record) {
            Some((_consumed, Record::Row(key, value))) => {
                if follows.is_empty() {
                    follows.push(Generation::default());
                }
                add(key, value);
            }
            Some((_consumed, Record::Mark(generation))) => follows.push(generation),
            // A frame that opened but doesn't parse can't come from a
            // partial write (the AEAD tag covers the whole record), so
            // this is a real inconsistency rather than the crash case.
            Some((_, Record::Header(_))) | None => crate::error::fail!(
                Corrupt,
                "WAL {} holds a sealed frame that isn't a valid record. Table::salvage_log returns the others.",
                path.display()
            ),
        }
    }
    Ok(DecodedLog {
        follows,
        intact_len: pos,
        header,
        frames_at,
        records,
        missing: header.map_or(0, |header| header.records().saturating_sub(records)),
    })
}

/// Whether what `log` has from `pos` on, which doesn't start with a complete frame, is what one
/// interrupted append leaves at the end of a log -- as opposed to damage in
/// the middle of it, with acknowledged writes further on.
fn is_torn_tail(log: &mut LogReader, pos: u64, cipher: &Cipher, aad: &str) -> Result<bool> {
    match u32_at(log, pos)? {
        // A power loss can persist the file's new size without its data,
        // which reads back as zeros up to the end.
        Some(0) => return log.is_zero_from(pos),
        // No append ever writes this length, not even partially.
        Some(len) if len as usize > MAX_FRAME_LEN => return Ok(false),
        Some(_) | None => {}
    }
    // An older version appended after a torn tail, and a damaged length can
    // point past the end of the file: both look torn from here, and an intact
    // frame further on is what tells them apart.
    Ok(next_intact_frame(log, pos, cipher, aad)?.is_none())
}

/// The least a disk writes at once; file systems use this or a multiple.
const SECTOR_LEN: usize = 512;

/// Whether some of the last frame of `log`, which starts at `at`, was
/// never written: a whole sector of zeros, or zeros at its very end. Sealed
/// data is indistinguishable from random, so it holds neither -- which is not
/// true of a log with encryption disabled.
///
/// Read in parts, as nothing has vouched for the frame's length.
fn has_unwritten_part(log: &mut LogReader, at: u64) -> Result<bool> {
    // As long as an authentication tag, which is what a frame ends with.
    const ZEROS: [u8; 16] = [0; 16];
    let end_at = log.len().saturating_sub(ZEROS.len() as u64).max(at);
    if log.peek(end_at, ZEROS.len())? == ZEROS {
        return Ok(true);
    }
    let mut at = at.next_multiple_of(SECTOR_LEN as u64);
    while at < log.len() {
        let part = log.get(at, READ_LEN as usize)?;
        let (sectors, _) = part.as_chunks::<SECTOR_LEN>();
        if sectors.contains(&[0; SECTOR_LEN]) {
            return Ok(true);
        }
        at += part.len() as u64;
    }
    Ok(false)
}

/// Where a sealed record has its header byte, right after the nonce. Both are
/// part of the stored format, so neither can move.
const SEALED_HEADER_AT: usize = 24;
/// The length of the tag that sealing adds, part of the stored format too.
const SEAL_TAG_LEN: usize = 16;

/// Whether `sealed` can be what [`Wal::append_put`] or [`Wal::append_delete`]
/// sealed: they never compress, which the header's low half says.
fn has_record_header(sealed: &[u8]) -> bool {
    sealed.get(SEALED_HEADER_AT).is_some_and(|header| header & 0x0F == 0)
}

/// The header's high half in a record sealed with encryption disabled.
const UNENCRYPTED_SEALER: u8 = 0xF;

/// Whether `sealed` can be a record an encrypting cipher sealed. In one that
/// isn't encrypted, zeros are just as likely to be the row's own. A header that
/// was never written reads as zero, which names an encrypting sealer too.
fn has_encrypted_header(sealed: &[u8]) -> bool {
    has_record_header(sealed)
        && sealed
            .get(SEALED_HEADER_AT)
            .is_some_and(|header| header >> 4 != UNENCRYPTED_SEALER)
}

/// How many places are looked at before asking for more of the log.
const SEARCHED_AT_ONCE: usize = 64 * 1024;
/// How much of what looks like a frame is looked into at first. It has the lengths of a record with a key of up to some
/// hundred bytes; past a longer one, only the length there is read.
const PEEKED_LEN: usize = 512;

/// Where the first whole frame of this log starts after `from`.
///
/// Sealed data read as a length is a possible one every few hundred bytes, and reading and authenticating what each
/// claims to cover adds up to the cube of the tail's size, and takes the memory of the largest record. So a frame
/// is only read whole if the lengths in it are those of a record that fills it, see [`may_be_frame`].
fn next_intact_frame(log: &mut LogReader, from: u64, cipher: &Cipher, aad: &str) -> Result<Option<u64>> {
    let mut from = from + 1;
    while from < log.len() {
        let left = log.len() - from;
        // With enough after the last place to tell what is there.
        let part = log.get(from, SEARCHED_AT_ONCE + 4 + SEALED_HEADER_AT + 1)?;
        let places = part.len().min(SEARCHED_AT_ONCE);
        let candidate = (0..places).find_map(|at| {
            let len = frame_len(&part[at..])?;
            (at as u64 + 4 + len as u64 <= left && has_record_header(&part[at + 4..])).then_some((at, len))
        });
        let Some((at, len)) = candidate else {
            from += places as u64;
            continue;
        };
        let at = from + at as u64;
        if is_intact_frame(log, at, len, cipher, aad)? {
            return Ok(Some(at));
        }
        from = at + 1;
    }
    Ok(None)
}

/// Whether what looks like a frame of `len` bytes at `at` is one.
fn is_intact_frame(log: &mut LogReader, at: u64, len: usize, cipher: &Cipher, aad: &str) -> Result<bool> {
    if !may_be_frame(log, at + 4, len, cipher)? {
        return Ok(false);
    }
    // From its first byte on, as the search goes on from the next one.
    let opened = cipher.open(aad, &log.get(at, 4 + len)?[4..]);
    // Without copying the record, which may be large.
    match opened {
        Ok(record) => is_whole_record(&record, record.len(), |_| Ok(None)),
        Err(_) => Ok(false),
    }
}

/// Whether the sealed part of a frame, `len` bytes from `at` on, can hold a record. It never says no to one that does:
/// it goes by the length that sealing gives, and by the lengths in the record, read without authenticating them.
///
/// All of them have to be right, also one far from the start. Noise that is let through because its key seems to reach
/// past what was looked at is rare, but in a large log it is there now and then, and it is read whole.
fn may_be_frame(log: &LogReader, at: u64, len: usize, cipher: &Cipher) -> Result<bool> {
    const RECORD_AT: usize = SEALED_HEADER_AT + 1;
    let tag_len = match cipher.mode() {
        EncryptionMode::Disabled => 0,
        _ => SEAL_TAG_LEN,
    };
    // The header may be a byte of what comes after a shorter frame.
    let Some(record_len) = len.checked_sub(RECORD_AT + tag_len) else {
        return Ok(false);
    };
    let start = log.peek(at, (RECORD_AT + record_len).min(PEEKED_LEN))?;
    let Some((sealed_start, record)) = start.split_at_checked(RECORD_AT) else {
        return Ok(false);
    };
    if !has_record_header(sealed_start) {
        return Ok(false);
    }
    for (key, record) in cipher.unauthenticated_part(sealed_start, 0, record).iter().enumerate() {
        let far = |place: usize| {
            let sealed = log.peek(at + (RECORD_AT + place) as u64, 4)?;
            let parts = cipher.unauthenticated_part(sealed_start, place as u64, &sealed);
            Ok(parts.get(key).and_then(|part| u32_in(part, 0)))
        };
        if is_whole_record(record, record_len, far)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the opened frame of `len` bytes that starts with `start` is all one record, as [`parse_whole_record`]
/// tells with all of it. `far` reads the number at a place of the frame that `start` doesn't reach.
fn is_whole_record(start: &[u8], len: usize, far: impl FnOnce(usize) -> Result<Option<usize>>) -> Result<bool> {
    let (number, record) = split_number(start);
    let record_at = if number.is_some() { NUMBER_LEN } else { 0 };
    let len = len - record_at;
    Ok(match record.first() {
        Some(&TAG_MARK) => len == MARK_LEN,
        Some(&TAG_HEADER) => len == HEADER_LEN,
        Some(&TAG_DELETE) => u32_in(record, 1).and_then(|key| key.checked_add(5)) == Some(len),
        Some(&TAG_PUT) => {
            let before_value = u32_in(record, 1).and_then(|key| key.checked_add(9));
            let Some(before_value) = before_value.filter(|&before_value| before_value <= len) else {
                return Ok(false);
            };
            let value = match u32_in(record, before_value - 4) {
                Some(value) => Some(value),
                None => far(record_at + before_value - 4)?,
            };
            value.and_then(|value| before_value.checked_add(value)) == Some(len)
        }
        _ => false,
    })
}

/// The number that `bytes` has at `at`, if it is all there.
fn u32_in(bytes: &[u8], at: usize) -> Option<usize> {
    Some(u32::from_le_bytes(*bytes.get(at..)?.first_chunk::<4>()?) as usize)
}

/// One complete frame.
struct Frame {
    /// What was sealed in it, or why it doesn't open.
    opened: Result<Vec<u8>>,
    consumed: u64,
}

/// The length of the sealed part of the frame that `buf` starts with, if it is one a frame can have.
fn frame_len(buf: &[u8]) -> Option<usize> {
    let len = u32::from_le_bytes(*buf.first_chunk::<4>()?) as usize;
    (1..=MAX_FRAME_LEN).contains(&len).then_some(len)
}

/// Reads and opens the frame at `at` — `None` when there isn't
/// a complete one (a torn tail, or damage: see [`is_torn_tail`]). The
/// declared length is bounded before anything is read: it is the one
/// number here that is read before anything is authenticated.
///
/// Damage can still make it any length up to that bound, so a frame longer than what is read of a log at once anyway
/// is only read whole if it can be a record, see [`may_be_frame`]. Looking into the others first would save nothing,
/// and cost each small row of a log one more read of the file.
fn next_frame(log: &mut LogReader, at: u64, cipher: &Cipher, aad: &str) -> Result<Option<Frame>> {
    let Some(len) = frame_len(log.get(at, 4)?) else {
        return Ok(None);
    };
    let consumed = 4 + len as u64;
    if at + consumed > log.len() {
        return Ok(None);
    }
    let opened = if len as u64 <= READ_LEN || may_be_frame(log, at + 4, len, cipher)? {
        cipher.open(aad, &log.get(at, 4 + len)?[4..])
    } else {
        // Its start doesn't open either, and says why if it is the header that this cipher refuses. Without encryption
        // any start opens.
        cipher.open(aad, &log.peek(at + 4, PEEKED_LEN)?).and_then(|_| {
            Err(anyhow::anyhow!(
                "its lengths aren't those of a record of {len} bytes sealed"
            ))
        })
    };
    Ok(Some(Frame { opened, consumed }))
}

enum Record {
    Row(LsmKey, MemValue),
    Mark(Generation),
    Header(Header),
}

/// The number of an opened record, `None` if it has none, and the record itself.
fn split_number(opened: &[u8]) -> (Option<u64>, &[u8]) {
    match opened.split_first_chunk::<NUMBER_LEN>() {
        Some(([TAG_NUMBERED, number @ ..], record)) => (Some(u64::from_le_bytes(*number)), record),
        _ => (None, opened),
    }
}

/// What an opened frame holds, numbered or not, if it is all one record.
fn parse_whole_record(opened: &[u8]) -> Option<Record> {
    let (_, record) = split_number(opened);
    let (consumed, parsed) = parse_record(record)?;
    (consumed == record.len()).then_some(parsed)
}

/// Parses one record from the start of `buf`, returning it and the bytes it
/// takes — `None` if `buf` doesn't hold a complete record (the
/// truncation case [`Wal::recover`]'s doc describes).
fn parse_record(buf: &[u8]) -> Option<(usize, Record)> {
    let (&tag, rest) = buf.split_first()?;
    if tag == TAG_MARK {
        let (flushes, rest) = rest.split_first_chunk::<8>()?;
        let (flush_id, rest) = rest.split_first_chunk::<16>()?;
        let generation = Generation {
            flushes: u64::from_le_bytes(*flushes),
            flush_id: *flush_id,
            writer: u64::from_le_bytes(*rest.first_chunk::<8>()?),
        };
        return Some((MARK_LEN, Record::Mark(generation)));
    }
    if tag == TAG_HEADER {
        let (carried, rest) = rest.split_first_chunk::<8>()?;
        let header = Header {
            carried: u64::from_le_bytes(*carried),
            numbered: u64::from_le_bytes(*rest.first_chunk::<8>()?),
        };
        return Some((HEADER_LEN, Record::Header(header)));
    }
    let key_len = u32::from_le_bytes(rest.get(0..4)?.try_into().ok()?) as usize;
    let rest = &rest[4..];
    let key = rest.get(0..key_len)?.to_vec();
    let rest = &rest[key_len..];
    match tag {
        TAG_PUT => {
            let value_len = u32::from_le_bytes(rest.get(0..4)?.try_into().ok()?) as usize;
            // The stored length is not vouched for, and near `u32::MAX` the end of
            // the value overflows a 32-bit `usize`.
            let value = rest.get(4..4usize.checked_add(value_len)?)?.to_vec();
            Some((1 + 4 + key_len + 4 + value_len, Record::Row(key, MemValue::Put(value))))
        }
        TAG_DELETE => Some((1 + 4 + key_len, Record::Row(key, MemValue::Tombstone))),
        _ => None, // unrecognized tag: same as truncation, stop replaying here
    }
}

#[cfg(test)]
#[path = "../../tests/unit/lsm/wal.rs"]
mod tests;
