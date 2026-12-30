//! Calls that have the lock of a log and may be left halfway with it: [`super::Table::open`] until it has a table to hand
//! it to, and those that read a log.
//!
//! One in a runtime that isn't driven any more is neither dropped nor goes on, so nobody else could open that log for as
//! long as it is kept. Its future is therefore here and not only with its caller, and whoever needs the lock drops it,
//! once its [`Pulse`] says that it has stopped. That is all it takes, as they can be dropped wherever they are, and
//! what they still have in a job of [`crate::blocking`] ends by itself and has a share of the lock. If its caller goes on
//! with it later there is nothing left of it, so it can't get in the way of the one that came after.

use crate::error::fail;
use crate::pulse::Pulse;
use anyhow::Result;
use std::fs::{self, File};
use std::future::poll_fn;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError, TryLockError, Weak};
use std::task::{Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

/// How long to look at a call, which is more than it takes its [`Pulse`] to tell that it has stopped.
const LOOK_FOR: Duration = Duration::from_secs(1);
/// How long to wait for the jobs of a call that was dropped. They read the log, or sync a file.
const JOBS_END_IN: Duration = Duration::from_secs(5);
const LOOK_EVERY: Duration = Duration::from_millis(25);

type Work<T> = Pin<Box<dyn Future<Output = Result<T>> + Send>>;

struct Call<T> {
    pulse: Arc<Pulse>,
    /// `None` once it ends, or is dropped by another. Locked while it is polled, so that nobody takes it from under that.
    left: Mutex<Option<Work<T>>>,
}

trait Halfway: Send + Sync {
    /// Drops what is left of the call if it has stopped, which takes a few looks to tell.
    fn look(&self) -> Look;
}

#[derive(PartialEq)]
enum Look {
    GoesOn,
    Dropped,
    /// It has no lock any more, or a table has it now.
    Ended,
}

impl<T> Halfway for Call<T> {
    fn look(&self) -> Look {
        let mut wakers = Vec::new();
        let mut left = match self.left.try_lock() {
            Ok(left) => left,
            Err(TryLockError::Poisoned(left)) => left.into_inner(),
            Err(TryLockError::WouldBlock) => return Look::GoesOn,
        };
        if left.is_none() {
            return Look::Ended;
        }
        let stopped = if self.pulse.has_stopped(&mut wakers) {
            left.take()
        } else {
            None
        };
        // Neither is done with anything locked: they may run what others have to do.
        drop(left);
        wakers.into_iter().for_each(Waker::wake);
        if stopped.is_some() { Look::Dropped } else { Look::GoesOn }
    }
}

/// The calls that have a lock, by the device and inode of its file: a path can have several names.
static HOLDERS: Mutex<Vec<(FileId, Weak<dyn Halfway>)>> = Mutex::new(Vec::new());

type FileId = (u64, u64);

/// The call that is to have a lock.
#[derive(Clone)]
pub(super) struct Holder(Weak<dyn Halfway>);

/// Runs the call that `begin` returns, which any other may drop once nobody goes on with it. See [`Holder::lock`].
pub(super) async fn run<T, F>(begin: impl FnOnce(Holder) -> F) -> Result<T>
where
    T: 'static,
    F: Future<Output = Result<T>> + Send + 'static,
{
    let call = Arc::new_cyclic(|own: &Weak<Call<T>>| {
        let own: Weak<dyn Halfway> = own.clone();
        Call {
            pulse: Pulse::new(),
            left: Mutex::new(Some(Box::pin(begin(Holder(own))))),
        }
    });
    let polls = poll_fn(|context| {
        let mut left = call.left.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(work) = left.as_mut() else {
            return Poll::Ready(taken_over());
        };
        let polled = work.as_mut().poll(context);
        let ended = if polled.is_ready() { left.take() } else { None };
        drop(left);
        drop(ended);
        polled
    });
    call.pulse.follow(polls).await
}

fn taken_over<T>() -> Result<T> {
    fail!(
        Conflict,
        "nobody went on with this call for a while, and another one took the log over from it: try again"
    )
}

impl Holder {
    /// Locks `file`, that of `log`, for this call, without waiting for whoever has it. `false` if somebody does.
    pub(super) fn lock(&self, file: &File, log: &Path) -> io::Result<bool> {
        match file.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => return Ok(false),
            // A filesystem without locks is no reason to stop working on it: it only loses this check.
            Err(fs::TryLockError::Error(error)) if error.kind() == io::ErrorKind::Unsupported => {
                tracing::warn!(
                    target: "s3db::lsm",
                    path = %log.display(),
                    "this filesystem has no file locks, so nothing prevents a second handle on this WAL"
                );
                return Ok(true);
            }
            Err(fs::TryLockError::Error(error)) => return Err(error),
        }
        let id = id_of(file)?;
        let mut holders = HOLDERS.lock().unwrap_or_else(PoisonError::into_inner);
        holders.retain(|(_, holder)| holder.strong_count() > 0);
        holders.push((id, self.0.clone()));
        Ok(true)
    }

    /// [`Self::lock`] for a file that others have, if they are calls of this process that may have stopped. Blocks for as
    /// long as it takes to tell, and to have them let go of it.
    pub(super) fn take_over(&self, file: &File, log: &Path) -> io::Result<bool> {
        let id = id_of(file)?;
        let mut until = Instant::now() + LOOK_FOR;
        let mut has_dropped = false;
        loop {
            let looks: Vec<Look> = holders_of(id).iter().map(|holder| holder.look()).collect();
            if looks.contains(&Look::Dropped) {
                has_dropped = true;
                until = Instant::now() + JOBS_END_IN;
            }
            if self.lock(file, log)? {
                return Ok(true);
            }
            // Somebody has it who won't let go of it: a table, or another process.
            let is_held = !has_dropped && !looks.contains(&Look::GoesOn);
            if is_held || Instant::now() >= until {
                return Ok(false);
            }
            thread::sleep(LOOK_EVERY);
        }
    }
}

/// Whether [`Holder::take_over`] is worth a try.
pub(super) fn is_held_by_a_call(file: &File) -> io::Result<bool> {
    Ok(!holders_of(id_of(file)?).is_empty())
}

fn holders_of(id: FileId) -> Vec<Arc<dyn Halfway>> {
    let holders = HOLDERS.lock().unwrap_or_else(PoisonError::into_inner);
    let of_file = holders.iter().filter(|(other, _)| *other == id);
    of_file.filter_map(|(_, holder)| holder.upgrade()).collect()
}

fn id_of(file: &File) -> io::Result<FileId> {
    let metadata = file.metadata()?;
    Ok((metadata.dev(), metadata.ino()))
}
