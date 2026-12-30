//! Work that blocks: on tokio's threads for that or, when none gets to it, on one of our own.
//!
//! Callers may take up that whole pool themselves, each waiting there with
//! [`tokio::runtime::Handle::block_on`] for a call to this crate. What the call needs done on the
//! pool then never begins, and nobody ever returns. So a job that hasn't begun after
//! `PATIENCE` is run on a rescue thread instead, exactly once either way, whether or not
//! anybody still waits for it: it may own a lock that others wait for.
//!
//! `std` threads time that, and not the runtime: it may have no timer, or one that a test has
//! paused. The one that watches is there only while some job hasn't begun, `PATIENCE` longer
//! at most, and the rescue threads only while there are jobs to rescue.
//!
//! The pool still has its turn with a rescued job, and spends it waiting for the job to end.
//! That keeps what follows from a job of the pool under way: a paused clock doesn't move on by
//! itself, and a runtime that shuts down waits for it.
//!
//! Here because `s3db` needs it as well and has to share the threads. Not part of what this crate offers: it changes
//! with any version.

mod files;
mod nap;

pub use files::{FileReader, FileWriter, PART, create, read_part};
pub use nap::nap;

use std::cell::Cell;
use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

/// How long the pool has to begin a job. Far above what it takes when it has a thread to
/// spare, and little enough for calls that take many jobs, each of which waits this long.
const PATIENCE: Duration = Duration::from_millis(20);
/// How many jobs are rescued at once. More would seldom be faster, as they share the disk. A
/// job must not wait for another one to begin, nor for somebody else to do something, or this many
/// of them could wait for good: [`run`] sees to the first, [`nap`] is for the second.
const RESCUERS: usize = 16;

static WATCH: Mutex<Watch> = Mutex::new(Watch {
    queued: VecDeque::new(),
    is_watched: false,
    rescuers: 0,
});

thread_local! {
    /// Whether this thread is running a job.
    static IS_IN_JOB: Cell<bool> = const { Cell::new(false) };
}

/// Runs `work`, a job, on this thread.
fn run_here<T>(work: impl FnOnce() -> T) -> T {
    /// Also if it panics: the threads of the pool live on.
    struct Ends;
    impl Drop for Ends {
        fn drop(&mut self) {
            IS_IN_JOB.set(false);
        }
    }
    IS_IN_JOB.set(true);
    let _ends = Ends;
    work()
}

/// Runs `work` where it may block. An error means that it panicked, or that the runtime shut
/// down before it began.
///
/// Once polled, it goes on to its end if this future is dropped.
///
/// A job that waits for a future with another one in it runs that itself. Its thread may block, and
/// were it to wait for a second one, jobs that have all the threads would wait for each other.
pub async fn run<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> io::Result<T> {
    if IS_IN_JOB.get() {
        return Ok(work());
    }
    let (answer, mut rescued) = oneshot::channel();
    let job = Arc::new(Job {
        step: Mutex::new(Step::Queued(work, answer)),
        ended: Condvar::new(),
    });
    let turn = Turn(Arc::clone(&job));
    let mut pooled = tokio::task::spawn_blocking(move || turn.take());
    watch(job);
    let joined = tokio::select! {
        biased;
        joined = &mut pooled => joined,
        // Closed without an answer if the pool has the job.
        Ok(done) = &mut rescued => return done,
    };
    let lost = match joined {
        Ok(Some(done)) => return Ok(done),
        Ok(None) => io::Error::other("a rescued job left no answer"),
        Err(error) => io::Error::other(error),
    };
    // Rescued, then: the pool is done with such a job, or drops it, once the answer is there.
    rescued.try_recv().unwrap_or(Err(lost))
}

/// [`run`] for what fails with an [`io::Error`] itself.
pub async fn run_io<T: Send + 'static>(work: impl FnOnce() -> io::Result<T> + Send + 'static) -> io::Result<T> {
    run(work).await.flatten()
}

/// Runs `work` on `path`, as the functions of `tokio::fs` do.
pub async fn on_path<T: Send + 'static>(
    path: &Path,
    work: impl FnOnce(PathBuf) -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    let path = path.to_path_buf();
    run_io(move || work(path)).await
}

/// `tokio::fs::read`.
pub async fn read(path: &Path) -> io::Result<Vec<u8>> {
    on_path(path, std::fs::read).await
}

/// `None` if the file at `path` has more than `limit` bytes.
pub async fn read_up_to(path: &Path, limit: u64) -> io::Result<Option<Vec<u8>>> {
    on_path(path, move |path| read_up_to_here(&path, limit)).await
}

/// [`read_up_to`], for a job of its own.
pub fn read_up_to_here(path: &Path, limit: u64) -> io::Result<Option<Vec<u8>>> {
    let file = File::open(path)?;
    let found = file.metadata()?;
    // Reading a directory is an error, whatever its size.
    if found.is_file() && found.len() > limit {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    // Exact, since callers keep what they read. A failure to allocate is an error and not the end of the process.
    let exact = if found.is_file() { found.len() } else { 0 };
    bytes.try_reserve_exact(exact.try_into().unwrap_or(usize::MAX))?;
    // It can have grown since, or be something else than a file.
    file.take(limit.saturating_add(1)).read_to_end(&mut bytes)?;
    Ok((bytes.len() as u64 <= limit).then_some(bytes))
}

struct Job<F, T> {
    step: Mutex<Step<F, T>>,
    ended: Condvar,
}

enum Step<F, T> {
    /// Nobody has begun it.
    Queued(F, oneshot::Sender<io::Result<T>>),
    /// Under way on a rescue thread.
    Rescued,
    /// Nobody has to wait for it, nor may begin it: the pool has it, or it has ended.
    Settled,
}

impl<F, T> Job<F, T> {
    fn step(&self) -> MutexGuard<'_, Step<F, T>> {
        self.step.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes the work out if nobody else has, for whoever leaves it at `next`.
    fn begin(&self, next: Step<F, T>) -> Option<(F, oneshot::Sender<io::Result<T>>)> {
        let mut step = self.step();
        if !matches!(*step, Step::Queued(..)) {
            return None;
        }
        match std::mem::replace(&mut *step, next) {
            Step::Queued(work, answer) => Some((work, answer)),
            Step::Rescued | Step::Settled => None,
        }
    }
}

/// The place of a job in the queue of the pool.
struct Turn<F, T>(Arc<Job<F, T>>);

impl<F: FnOnce() -> T, T> Turn<F, T> {
    /// `None` if the job was rescued, which has ended by then.
    fn take(self) -> Option<T> {
        // Not let go of before the end, or it would wake up the caller for nothing.
        let (work, _answer) = self.0.begin(Step::Settled)?;
        Some(run_here(work))
    }
}

impl<F, T> Drop for Turn<F, T> {
    fn drop(&mut self) {
        // Still queued if the runtime shuts down, which has never run what hadn't begun.
        drop(self.0.begin(Step::Settled));
        let mut step = self.0.step();
        while matches!(*step, Step::Rescued) {
            step = self.0.ended.wait(step).unwrap_or_else(PoisonError::into_inner);
        }
    }
}

/// A [`Job`] of any type.
trait Rescue: Send + Sync {
    fn is_queued(&self) -> bool;

    /// Runs it here, unless somebody has begun it.
    fn rescue(&self);
}

impl<F: FnOnce() -> T + Send, T: Send> Rescue for Job<F, T> {
    fn is_queued(&self) -> bool {
        matches!(*self.step(), Step::Queued(..))
    }

    fn rescue(&self) {
        let Some((work, answer)) = self.begin(Step::Rescued) else {
            return;
        };
        let mut ending = Ending {
            job: self,
            answer: Some(answer),
        };
        let done = run_here(work);
        if let Some(answer) = ending.answer.take() {
            // Fails if nobody waits for it any more.
            let _ = answer.send(Ok(done));
        }
    }
}

/// Settles a rescued job, also if it panics.
struct Ending<'a, F, T> {
    job: &'a Job<F, T>,
    answer: Option<oneshot::Sender<io::Result<T>>>,
}

impl<F, T> Drop for Ending<'_, F, T> {
    fn drop(&mut self) {
        // Before settling it, which may let the clock of the caller move on.
        if let Some(answer) = self.answer.take() {
            let _ = answer.send(Err(io::Error::other("a rescued job panicked")));
        }
        *self.job.step() = Step::Settled;
        self.job.ended.notify_all();
    }
}

struct Watch {
    /// Those of all runtimes since the last look, and since when, oldest first.
    queued: VecDeque<(Instant, Arc<dyn Rescue>)>,
    is_watched: bool,
    rescuers: usize,
}

fn lock_watch() -> MutexGuard<'static, Watch> {
    WATCH.lock().unwrap_or_else(PoisonError::into_inner)
}

fn watch(job: Arc<dyn Rescue>) {
    let mut watch = lock_watch();
    if !watch.is_watched {
        let watcher = thread::Builder::new().name("s3db-watch".into()).spawn(keep_watch);
        // Without it there is only the pool, and nobody to empty the queue.
        if watcher.is_err() {
            return;
        }
        watch.is_watched = true;
    }
    watch.queued.push_back((Instant::now(), job));
}

fn keep_watch() {
    loop {
        thread::sleep(PATIENCE);
        let mut watch = lock_watch();
        watch.queued.retain(|(_, job)| job.is_queued());
        if watch.queued.is_empty() {
            watch.is_watched = false;
            return;
        }
        let overdue = watch.queued.iter().take_while(|(since, _)| is_overdue(*since)).count();
        for _ in 0..overdue.min(RESCUERS.saturating_sub(watch.rescuers)) {
            // Tried again at the next look if there can't be another thread now.
            if thread::Builder::new()
                .name("s3db-rescue".into())
                .spawn(rescue_overdue)
                .is_err()
            {
                break;
            }
            watch.rescuers += 1;
        }
    }
}

fn is_overdue(since: Instant) -> bool {
    since.elapsed() >= PATIENCE
}

fn rescue_overdue() {
    let _leaves = Leaves;
    while let Some(job) = next_overdue() {
        job.rescue();
    }
}

fn next_overdue() -> Option<Arc<dyn Rescue>> {
    let (_, job) = lock_watch().queued.pop_front_if(|(since, _)| is_overdue(*since))?;
    Some(job)
}

/// Makes room for another rescue thread, also after a job that panicked.
struct Leaves;

impl Drop for Leaves {
    fn drop(&mut self) {
        lock_watch().rescuers -= 1;
    }
}
