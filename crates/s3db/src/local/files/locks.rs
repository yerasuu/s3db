//! Waiting for the `flock` on a key's lock file without keeping a thread.
//!
//! Waiting in the system call takes a thread, on a runtime worker or on the blocking pool.
//! Whoever has the lock needs one of either to get on and let go of it, so enough calls
//! waiting that way leave it none, and nothing ends any more: not even the calls of other
//! keys. [`crate::collection::Collection::update`]'s retries and the lock of the floor, one
//! for the whole bucket, both bring many calls to one lock. It could happen between two
//! processes as well, each full of calls that wait for a key of the other.
//!
//! So the calls of one backend queue up for a key without a thread, in the order they came,
//! and only the first in line deals with the file. Another process, or another backend in
//! this one, can have locked that: it is tried again and again, with a nap in between.
//!
//! The place in that queue keeps nobody safe. It goes to the next if its call stops, see
//! [`crate::permits`], and that may be with a job of it still under way. The lock on the file
//! does, which only jobs have: they get to their end, whatever becomes of the call.
//!
//! The lock file also says whether the files of its key may not be on disk for good. Who
//! changes them holds the lock until they are, but a process that dies in between lets go
//! of it, and what it left can be read and then lost with the power. So [`KeyLock::change`]
//! leaves [`UNSYNCED`] in the file while it runs, and [`KeyLock::settle`] makes up for the
//! sync if that is still there. It needs no sync of its own: a dead process leaves it to
//! the others all the same, and after a power loss all there is to read is on disk.

use crate::permits::{Permit, Permits, Places};
use crate::pulse::Pulse;
use crate::{blocking, durable_dir};
use anyhow::{Context, Result};
use std::collections::HashMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{ErrorKind, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

/// All the permits of a queue, which a writer takes. A reader takes one.
const WHOLE: usize = 1 << 20;
/// How many queues there can be before looking for those that nobody is in any more.
const QUEUES: usize = 1024;
/// How often a job that waits for a lock tries it.
const RETRY: Duration = Duration::from_millis(1);
/// All there is in the lock file of a key whose last change may not be on disk. A zero, as
/// that is also what some file systems leave of a file that the power went during.
const UNSYNCED: &[u8] = &[0];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    Shared,
    Exclusive,
}

/// The lock of one key, let go of when dropped. For jobs, see the module doc.
#[derive(Debug)]
pub(super) struct KeyLock {
    file: File,
    mode: Mode,
}

/// The error of a job that found somebody else at a lock, for its call to wait where that takes no thread.
#[derive(Debug)]
pub(super) enum Busy {
    Key(TakenLock),
    Floor,
}

impl std::fmt::Display for Busy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Busy::Key(_) => "the lock of a key is taken",
            Busy::Floor => "the lock of the bucket is taken",
        })
    }
}

impl std::error::Error for Busy {}

/// A lock file that somebody else has locked.
#[derive(Debug)]
pub(super) struct TakenLock {
    file: File,
    mode: Mode,
}

impl TakenLock {
    /// Waits until it may be free, without taking it.
    pub(super) async fn wait(&self) -> Result<()> {
        nap().await?;
        while !lock(&self.file, self.mode)? {
            nap().await?;
        }
        self.file.unlock().context("letting go of a lock")
    }
}

pub(super) async fn nap() -> Result<()> {
    blocking::nap()
        .await
        .context("starting a thread to time the wait for a lock")
}

impl KeyLock {
    /// Runs `change`, which has to sync what it does to the files of the key, and lets go of
    /// the lock. Needs the exclusive one.
    pub(super) fn change(self, change: impl FnOnce() -> Result<()>) -> Result<()> {
        // Anything else in there is an object that an old release stored under that name.
        if self.file.metadata().context("checking a lock file")?.len() == 0 {
            // `settle` may have read it to the end, and this would leave a hole before.
            let mut file = &self.file;
            match file.rewind().and_then(|()| file.write_all(UNSYNCED)) {
                // Deleting has to work on a full disk.
                Err(e) if matches!(e.kind(), ErrorKind::StorageFull | ErrorKind::QuotaExceeded) => {}
                marked => marked.context("marking a lock file")?,
            }
        }
        change()?;
        // Done either way: if it stays, all it costs is a sync.
        let _ = clear(&self.file);
        Ok(())
    }

    /// Whether whoever changed the files of the key last may not have got to sync them.
    pub(super) fn is_unsynced(&self) -> Result<bool> {
        is_unsynced(&self.file).context("checking a lock file")
    }

    /// Syncs the directory of `lock_path`, the file of this lock, and with it what was left
    /// unsynced there.
    pub(super) fn settle(&self, lock_path: &Path) -> Result<()> {
        let dir = lock_path.parent().context("lock file has no parent directory")?;
        durable_dir::sync_if_possible(dir).with_context(|| {
            format!(
                "syncing {}, where a write that didn't get to its end may not be on disk",
                dir.display()
            )
        })?;
        // Only a process that may write there can spare the next one the sync. Readers
        // that share the lock can do this at once: each has synced by then.
        let _ = match self.mode {
            Mode::Exclusive => clear(&self.file),
            Mode::Shared => OpenOptions::new()
                .read(true)
                .write(true)
                .open(lock_path)
                .and_then(|file| clear(&file)),
        };
        Ok(())
    }
}

fn is_unsynced(mut file: &File) -> std::io::Result<bool> {
    if file.metadata()?.len() != UNSYNCED.len() as u64 {
        return Ok(false);
    }
    let mut found = Vec::with_capacity(UNSYNCED.len());
    file.rewind()?;
    file.read_to_end(&mut found)?;
    Ok(found == UNSYNCED)
}

fn clear(file: &File) -> std::io::Result<()> {
    if is_unsynced(file)? { file.set_len(0) } else { Ok(()) }
}

/// [`KeyLock::is_unsynced`] for a listing, which takes no locks. One that can't be told is
/// not: a listing says what is there, whatever becomes of the lock files.
pub(super) fn looks_unsynced(lock_path: &Path) -> bool {
    std::fs::metadata(lock_path).is_ok_and(|found| found.is_file() && found.len() == UNSYNCED.len() as u64)
}

/// The calls of one backend that have a lock or wait for it, by lock file.
#[derive(Debug, Default)]
pub(super) struct Queues(Mutex<HashMap<PathBuf, Weak<Places>>>);

impl Queues {
    /// Waits for the turn of the call that `pulse` follows to lock the file at `lock_path`. Before opening that, so that
    /// those who wait don't use up the open files the process may have.
    pub(super) async fn turn(&self, pulse: &Arc<Pulse>, lock_path: &Path, mode: Mode) -> Permit {
        let wanted = match mode {
            Mode::Shared => 1,
            Mode::Exclusive => WHOLE,
        };
        // First come, first served: a writer isn't kept waiting by the readers after it.
        self.queue(lock_path).acquire_many(pulse, wanted).await
    }

    fn queue(&self, lock_path: &Path) -> Permits {
        let mut queues = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(queue) = queues.get(lock_path).and_then(Permits::upgrade) {
            return queue;
        }
        // Only when it would grow, so that going over all of them stays rare.
        if queues.len() >= QUEUES && queues.len() == queues.capacity() {
            queues.retain(|_, queue| queue.strong_count() > 0);
        }
        let queue = Permits::new(WHOLE);
        queues.insert(lock_path.to_path_buf(), queue.downgrade());
        queue
    }
}

/// Locks `file`, or gives it back if somebody else has.
pub(super) fn try_lock(file: File, mode: Mode) -> Result<Result<KeyLock, TakenLock>> {
    Ok(if lock(&file, mode)? {
        Ok(KeyLock { file, mode })
    } else {
        Err(TakenLock { file, mode })
    })
}

/// Locks `file`, in a job, where only jobs keep that locked and so not for long. `None` if it wasn't free
/// before `patience` was over.
pub(super) fn lock_within(patience: Duration, file: File, mode: Mode) -> Result<Option<KeyLock>> {
    let begun = Instant::now();
    while !lock(&file, mode)? {
        if begun.elapsed() >= patience {
            return Ok(None);
        }
        std::thread::sleep(RETRY);
    }
    Ok(Some(KeyLock { file, mode }))
}

fn lock(file: &File, mode: Mode) -> Result<bool> {
    let (tried, what) = match mode {
        Mode::Shared => (file.try_lock_shared(), "taking a shared lock"),
        Mode::Exclusive => (file.try_lock(), "taking an exclusive lock"),
    };
    match tried {
        Ok(()) => Ok(true),
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(e)) => Err(e).context(what),
    }
}
