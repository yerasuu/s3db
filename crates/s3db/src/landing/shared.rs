//! Notes of requests without an answer, on this machine's disk: for the other processes that share a spool directory, and
//! for those that come after this one.
//!
//! They are in the `unanswered` directory of the spool, which is only there while there are any: as long as every request
//! gets its answer, looking for them takes one `stat` that finds nothing, and nothing is ever written. Each driver object has a file
//! of its own, `<store>-<random>.log`, with a line of JSON for each note, so that nobody has to wait for anybody else's
//! lock. A file is only added to by whoever made it, for as long as a request may take to land and no longer. Once its last note
//! is past that too, whoever sees it deletes it.
//!
//! **What is not here:** a request that was on its way when its process was killed, as by `SIGKILL` or for lack of
//! memory. To know of it, each would have to be noted before it is sent.
//!
//! A note that can't be written or read is only logged. Failing the request over it would help nobody, and refusing all
//! the others would be worse than what it is there to prevent.

use super::{MAY_STILL_LAND, REPEATED_AFTER, time_left};
use crate::backend::Backend;
use crate::blocking;
use crate::clock;
use crate::durable_dir;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fs::{File, Metadata};
use std::io::{self, BufRead, BufReader, ErrorKind, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant, SystemTime};

const DIR: &str = "unanswered";
const EXTENSION: &str = "log";
/// Far above what a line takes, as a key has 1024 bytes at most in S3.
const MAX_LINE_LEN: u64 = 1024 * 1024;
/// How often somebody else may delete the directory or the file that is about to be written to.
const MAX_ATTEMPTS: u32 = 5;
/// A file that wasn't written to for this long goes whatever it has, also if it is of a store that the configuration
/// doesn't name any more. Far above [`MAY_STILL_LAND`], as this goes by the clock of the machine alone.
const ABANDONED_AFTER: Duration = Duration::from_secs(24 * 60 * 60);

tokio::task_local! {
    /// The root of the spool that is being put over a backend, and the stores of the drivers that have taken it.
    static OFFERED: RefCell<(PathBuf, Vec<String>)>;
}

/// Tells the driver under `backend` that it can leave its notes in the spool directory `root`. What it gives back is the
/// store that the driver writes to, and it is empty if it has no notes to leave, or doesn't hear of it. There are several
/// if `backend` has several drivers under it.
///
/// By way of [`Backend::max_list_bytes`], as [`crate::store_clock`] does, and for the same reasons: it gets through the
/// decorators, which can't run it in another task.
pub(crate) fn offer(root: &Path, backend: &dyn Backend) -> Vec<String> {
    OFFERED.sync_scope(RefCell::new((root.to_path_buf(), Vec::new())), || {
        let _ = backend.max_list_bytes();
        OFFERED.with(|offered| std::mem::take(&mut offered.borrow_mut().1))
    })
}

/// For a driver of `store` to call in [`Backend::max_list_bytes`]: the directory of [`offer`], if it comes from there.
pub(crate) fn take(store: &str) -> Option<PathBuf> {
    let taken = OFFERED.try_with(|offered| {
        let (root, takers) = &mut *offered.borrow_mut();
        if !takers.iter().any(|taker| taker == store) {
            takers.push(store.to_string());
        }
        root.clone()
    });
    taken.ok()
}

/// That a request got no answer.
#[derive(Debug, Clone)]
pub(crate) struct Note<K> {
    /// `None` where it doesn't matter, or if it may be any.
    pub(crate) key: Option<String>,
    pub(crate) kind: K,
    pub(crate) at: Instant,
}

#[derive(Serialize, Deserialize)]
struct Line<K> {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key: Option<String>,
    kind: K,
    #[serde(flatten)]
    at: Moment,
}

/// A point in time for other processes, by two clocks. Neither is enough: that of the machine may be set meanwhile, and
/// the other starts again with it, and may be of a container alone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Moment {
    /// In milliseconds since 1970.
    at: u64,
    /// Which start of the machine it was in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    boot: Option<String>,
    /// How many milliseconds after that.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    up: Option<u64>,
}

impl Moment {
    fn now() -> Self {
        static BOOT: OnceLock<Option<String>> = OnceLock::new();
        let boot = BOOT.get_or_init(|| {
            let id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
            Some(id.trim().to_string())
        });
        Moment {
            at: clock::now_ms(),
            boot: boot.clone(),
            up: up_ms(),
        }
    }

    fn before(&self, age: Duration) -> Self {
        let age = u64::try_from(age.as_millis()).unwrap_or(u64::MAX);
        Moment {
            at: self.at.saturating_sub(age),
            boot: self.boot.clone(),
            // Before the machine started if it is less, which this can't say.
            up: self.up.and_then(|up| up.checked_sub(age)),
        }
    }

    /// How long ago it was `now`, the shorter if the clocks don't agree. `None` if it can't be told: it is in the future.
    fn age(&self, now: &Moment) -> Option<Duration> {
        let by_wall = now.at.checked_sub(self.at);
        let is_same_boot = self.boot.is_some() && self.boot == now.boot;
        let by_boot = match (self.up, now.up) {
            (Some(up), Some(now)) if is_same_boot => now.checked_sub(up),
            _ => None,
        };
        by_wall.into_iter().chain(by_boot).min().map(Duration::from_millis)
    }
}

fn up_ms() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/uptime").ok()?;
    let seconds = text.split_whitespace().next()?.parse().ok()?;
    let up = Duration::try_from_secs_f64(seconds).ok()?;
    u64::try_from(up.as_millis()).ok()
}

/// The notes of one driver object, and its look at those of others with the same store. Everything here blocks, though what
/// [`Self::write`] does takes no longer than a copy to memory, as it doesn't wait for the disk.
#[derive(Debug)]
pub(crate) struct Shared<K> {
    dir: PathBuf,
    /// What the names of its files start with.
    owner: String,
    own: Mutex<Option<Own>>,
    /// The files of others.
    seen: Mutex<HashMap<PathBuf, Seen>>,
    is_syncing: Arc<AtomicBool>,
    has_warned: AtomicBool,
    kind: std::marker::PhantomData<fn() -> K>,
}

#[derive(Debug)]
struct Own {
    file: Arc<File>,
    path: PathBuf,
    /// When it was made.
    since: Instant,
    /// When its last note was written.
    last: Instant,
}

#[derive(Debug, Default)]
struct Seen {
    /// How much of it was read.
    len: u64,
    /// When the last request noted there was.
    last: Option<Instant>,
}

impl Seen {
    fn is_over(&self, found: &Metadata) -> bool {
        // Whoever made it can't be adding to it any more: that ends before its last note is over.
        let is_past = self.last.is_some_and(|last| time_left(last).is_none());
        let modified = found.modified().ok();
        let is_abandoned = modified.and_then(|modified| SystemTime::now().duration_since(modified).ok());
        is_past || is_abandoned.is_some_and(|age| age > ABANDONED_AFTER)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<K: Serialize + DeserializeOwned + Copy + Send + 'static> Shared<K> {
    pub(crate) fn new(root: &Path, owner: &str) -> Self {
        Shared {
            dir: root.join(DIR),
            owner: owner.to_string(),
            own: Mutex::default(),
            seen: Mutex::default(),
            is_syncing: Arc::default(),
            has_warned: AtomicBool::new(false),
            kind: std::marker::PhantomData,
        }
    }

    pub(crate) fn is_at(&self, root: &Path) -> bool {
        self.dir.parent() == Some(root)
    }

    /// Leaves `notes` for others. They are there for them at once, but a power cut right after it can take them.
    pub(crate) fn write(&self, notes: &[Note<K>]) {
        if notes.is_empty() {
            return;
        }
        let now = Moment::now();
        let mut text = Vec::new();
        for note in notes {
            let line = Line {
                key: note.key.clone(),
                kind: note.kind,
                at: now.before(note.at.elapsed()),
            };
            // Nothing in it can fail to be written to memory.
            if serde_json::to_writer(&mut text, &line).is_ok() {
                text.push(b'\n');
            }
        }
        let mut own = lock(&self.own);
        if let Err(error) = self.append(&mut own, &text) {
            // It may end halfway through a line.
            *own = None;
            self.warn(
                &error,
                "couldn't note on disk that a request got no answer: only this backend knows",
            );
        }
    }

    fn append(&self, own: &mut Option<Own>, text: &[u8]) -> io::Result<()> {
        for _ in 0..MAX_ATTEMPTS {
            if own.as_ref().is_some_and(|own| time_left(own.since).is_none()) {
                *own = None;
            }
            let own_file = match &mut *own {
                Some(own) => own,
                none => none.insert(self.create()?),
            };
            (&*own_file.file).write_all(text)?;
            // Deleted by hand, or by somebody for whom more time has passed.
            if own_file.file.metadata()?.nlink() > 0 {
                own_file.last = Instant::now();
                self.sync_later(&own_file.file);
                return Ok(());
            }
            *own = None;
        }
        Err(io::Error::other("somebody keeps deleting it"))
    }

    fn create(&self) -> io::Result<Own> {
        let id = crate::spool::random_op_id().map_err(io::Error::other)?;
        let path = self.dir.join(format!("{}-{id}.{EXTENSION}", self.owner));
        let mut attempts_left = MAX_ATTEMPTS;
        loop {
            std::fs::create_dir_all(&self.dir)?;
            attempts_left -= 1;
            // It has names of keys, so only its owner may read it.
            let created = File::options().append(true).create_new(true).mode(0o600).open(&path);
            match created {
                // Somebody found the directory empty and deleted it.
                Err(e) if e.kind() == ErrorKind::NotFound && attempts_left > 0 => {}
                created => {
                    let now = Instant::now();
                    return Ok(Own {
                        file: Arc::new(created?),
                        path,
                        since: now,
                        last: now,
                    });
                }
            }
        }
    }

    /// Has what was written so far outlive a power cut, on another thread: this is called where a request ends, and
    /// thousands can at once. Without a runtime, or in one that is ending, it is left to the system.
    fn sync_later(&self, file: &Arc<File>) {
        /// Also if the job never runs.
        struct Ends(Arc<AtomicBool>);
        impl Drop for Ends {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if self.is_syncing.swap(true, Ordering::SeqCst) {
            return;
        }
        let ends = Ends(Arc::clone(&self.is_syncing));
        let (file, dir) = (Arc::clone(file), self.dir.clone());
        runtime.spawn_blocking(move || {
            // Before the sync: what is written during it needs another one.
            drop(ends);
            let synced = file.sync_data().and_then(|()| {
                // The spool may have been made for this too.
                dir.ancestors().take(3).try_for_each(durable_dir::sync_found)
            });
            if let Err(error) = synced {
                tracing::debug!(target: "s3db::landing", dir = %dir.display(), %error, "couldn't sync the notes of requests without an answer");
            }
        });
    }

    /// Runs `each` with every note of others that this hasn't read yet and that still counts.
    pub(crate) async fn read_new(self: &Arc<Self>, each: impl FnMut(Note<K>) + Send + 'static) {
        // Without another thread, as this is all there is to it for as long as requests get their answers.
        if matches!(std::fs::metadata(&self.dir), Err(e) if e.kind() == ErrorKind::NotFound) {
            return;
        }
        let shared = Arc::clone(self);
        let looked = blocking::run(move || shared.look(each)).await.flatten();
        if let Err(error) = looked {
            self.warn(
                &error,
                "couldn't look for what other processes noted of requests without an answer",
            );
        }
    }

    fn look(&self, mut each: impl FnMut(Note<K>)) -> io::Result<()> {
        let mut seen = lock(&self.seen);
        let own = self.own_path();
        let entries = match std::fs::read_dir(&self.dir) {
            Err(e) if e.kind() == ErrorKind::NotFound => {
                seen.clear();
                return Ok(());
            }
            entries => entries?,
        };
        let now = Moment::now();
        let mut there = HashSet::new();
        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            let found = match entry.metadata() {
                // Deleted since it was listed.
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                found => found?,
            };
            let is_log = found.is_file() && path.extension().is_some_and(|extension| extension == EXTENSION);
            if !is_log || Some(&path) == own.as_ref() {
                there.insert(path);
                continue;
            }
            let mut file = seen.remove(&path).unwrap_or_default();
            if self.is_of_owner(&path)
                && found.len() > file.len
                && let Err(error) = self.read(&path, &mut file, &now, &mut each)
            {
                self.warn(
                    &error,
                    "couldn't read what another process noted of requests without an answer",
                );
            }
            if file.is_over(&found) {
                match std::fs::remove_file(&path) {
                    Err(e) if e.kind() != ErrorKind::NotFound => {
                        tracing::debug!(target: "s3db::landing", path = %path.display(), error = %e, "couldn't delete old notes");
                    }
                    _ => continue,
                }
            }
            there.insert(path.clone());
            seen.insert(path, file);
        }
        seen.retain(|path, _| there.contains(path));
        if there.is_empty() {
            // Fails if somebody has just left something there.
            let _ = std::fs::remove_dir(&self.dir);
        }
        Ok(())
    }

    /// The file of this one, which it deletes if that is over.
    fn own_path(&self) -> Option<PathBuf> {
        let mut own = lock(&self.own);
        if let Some(over) = own.take_if(|own| time_left(own.last).is_none()) {
            let _ = std::fs::remove_file(over.path);
        }
        own.as_ref().map(|own| own.path.clone())
    }

    fn is_of_owner(&self, path: &Path) -> bool {
        let name = path.file_name().and_then(|name| name.to_str()).unwrap_or_default();
        name.strip_prefix(&self.owner).is_some_and(|rest| rest.starts_with('-'))
    }

    /// Reads what is new in the file at `path`, up to its last whole line.
    fn read(&self, path: &Path, seen: &mut Seen, now: &Moment, mut each: impl FnMut(Note<K>)) -> io::Result<()> {
        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(seen.len))?;
        let mut file = BufReader::new(file);
        let mut line = Vec::new();
        // Of before the machine started again, and whether the clock was set back then. They would count until it gets
        // there again, which could be never.
        let (mut of_other_boots, mut is_unplaced) = (Vec::new(), false);
        loop {
            line.clear();
            let mut len = (&mut file).take(MAX_LINE_LEN).read_until(b'\n', &mut line)? as u64;
            if !line.ends_with(b"\n") {
                if len < MAX_LINE_LEN {
                    break;
                }
                len += file.skip_until(b'\n')? as u64;
            }
            seen.len += len;
            // One that isn't whole, or of a newer version, says nothing.
            let Ok(Line { key, kind, at }) = serde_json::from_slice::<Line<K>>(&line) else {
                continue;
            };
            let age = at.age(now);
            let here = Instant::now();
            let at_here = here.checked_sub(age.unwrap_or_default()).unwrap_or(here);
            let note = Note {
                key,
                kind,
                // As if noted when a repetition of it could last have been left out.
                at: at_here + REPEATED_AFTER,
            };
            seen.last = seen.last.max(Some(note.at));
            if time_left(note.at).is_none() {
                continue;
            }
            if at.boot != now.boot {
                is_unplaced |= age.is_none();
                of_other_boots.push(Note {
                    at: at_here,
                    ..note.clone()
                });
            }
            each(note);
        }
        if is_unplaced {
            self.write(&of_other_boots);
            std::fs::remove_file(path)?;
        }
        Ok(())
    }

    fn warn(&self, error: &io::Error, what: &str) {
        tracing::debug!(target: "s3db::detail", dir = %self.dir.display(), "the directory of the next warning");
        // Once: the disk may stay full for as long as the network is down.
        if !self.has_warned.swap(true, Ordering::Relaxed) {
            tracing::warn!(target: "s3db::landing", cause = %error, "{what}");
        }
    }
}

// Or a file could go while a note of it still counts for somebody.
const _: () = assert!(ABANDONED_AFTER.as_secs() > 2 * (MAY_STILL_LAND.as_secs() + REPEATED_AFTER.as_secs()));
