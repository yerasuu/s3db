//! [`Backend`] over a plain local filesystem directory, one real file per
//! key — the original `local` driver, still the default
//! ([`LocalEngine::Files`][crate::config::LocalEngine::Files]) and the only
//! format any pre-existing deployment has on disk. **Deprecated**: migrate
//! an existing directory with `s3db-local-migrate` and point new
//! deployments at [`crate::local::redb_backend`] instead — see that
//! module's doc for what it replaces this with.
//!
//! Unlike every other driver, a local filesystem has no native
//! compare-and-swap primitive to build [`Backend::put_cas`] on. This
//! backend adds one: a version-counter sidecar (`<key>.s3dbrev`) next to
//! each object, updated under an exclusive `flock` on a second sidecar
//! (`<key>.s3dblock`) so the read-compare-write sequence is atomic. That
//! gives real CAS semantics, but only **within one machine**: `flock` has
//! no meaning across a network filesystem shared by two different hosts,
//! so this driver is scoped to "one deployment, one machine", not a
//! shared/clustered setup. Don't point two separate machines at the same
//! NFS-mounted root and expect the same safety S3/R2 give.
//!
//! `put_cas` writes the body and the counter as two *separate* files, not in one
//! transaction. No read or write sees the state in between, since they all take the
//! `<key>.s3dblock`. A process that dies there does leave it, and so the counter goes
//! first: what is left is the old body under a version that nobody has seen, never a new
//! body under the version of the old one (see [`FilesBackend::store`]). Releases up to
//! 0.7.1 wrote the body first, and nothing tells an object that one of them left like that.
//!
//! Nor is anything read that a power loss could still take back. A write holds the lock
//! until its files and their directory are synced, and the next call on the key makes up for
//! one that died before that, or couldn't: see [`locks`]. Only then does a read sync. A
//! listing does the same for the objects it gives, but doesn't notice one that is missing
//! because of a delete that ended that way.
//!
//! No call is cut in the middle of a change by dropping its future either, nor does one that
//! nobody goes on with keep a lock: see [`FilesBackend::attempt`].
//!
//! Deleting a key removes its counter with it, so the version it had is
//! first folded into one bucket-wide floor ([`FLOOR_KEY`]) that every later
//! create starts above: see [`super::next_version`]. One floor rather than a
//! counter left behind per deleted key, because an older version reads such a
//! leftover as "this key exists" and would refuse to create it ever again.
//!
//! An object can also be there without a counter: a process of a release up to 0.7.1 died
//! between creating the one and the other, or the counter was lost, or not copied along
//! with the directory. Its etag is then made from its body (see [`unnumbered_etag`]). With
//! none it would read as absent, and be created over, left out of a backup or taken for
//! deleted. The next write gives it a counter. After a crash that makes it what any store
//! has when the answer to a create is lost: an object that whoever was creating it may not
//! know of.
//!
//! Sharing one tree between objects and bookkeeping means not every string can
//! be a key here: one that names a sidecar or a temporary file, or that spells
//! another key's path differently (`a//b`), is refused when it would create an
//! object. Releases up to 0.6.3 accepted those, so what they stored under such
//! a key stays readable and conditionally writable: see [`refuse_reserved`]
//! and [`refuse_alias`].
//!
//! No symbolic link below the root is followed: a call that comes to one fails. What it leads to
//! would be reached by another name too, which nothing that keeps downloads out of the bucket
//! knows of, and a listing that passed a linked directory by would leave its keys out without a
//! sign. The root itself may be a link.
//!
//! A path is a file or a directory, never both, so `a` and `a/b` can't both be
//! objects. Between a [`crate::run_update`] committing and writing its keys, a
//! directory holds the place of `a/b`, and the transaction's lock that of `a`,
//! which every writer looks at before making a directory: see
//! [`FilesBackend::reserve`] and [`FilesBackend::create_parents`].
//!
//! A file whose name isn't UTF-8 is no object: this engine never makes one, and no key can
//! name it. A copy that changed the encoding of the names leaves such files, though, and then
//! it is data. So a listing that comes to one fails: see [`listing`].

mod attempt;
mod listing;
mod locks;
mod repair;

use super::{DB_FILENAME, MAX_VERSION, UNNUMBERED_PREFIX, clock_version, redb_backend, version_at};
use crate::backend::{
    Backend, Cas, DeleteOutcome, ListPage, at_second_key, clash, clash_for_good, displaced, get_limit, is_refused,
    over_the_limit, permanent, refused, second_key_of,
};
#[cfg(feature = "streaming")]
use crate::backend::{download_refused, open_upload, upload_changed};
use crate::blocking::{self, Reach};
#[cfg(feature = "streaming")]
use crate::blocking::{FileId, Replacement};
use crate::bootstrap::ENCRYPTION_META_KEY;
use crate::config::{LocalParams, MIN_MAX_GET_BYTES, MIN_MAX_LIST_BYTES};
use crate::durable_dir::{self, SyncingFileSystems};
use crate::error::ErrorKind;
use crate::error::is_corrupt;
use crate::migrate::{digest, digest_of};
use crate::pulse::{GivenUp, Pulse};
use crate::redb_file;
use anyhow::{Context, Result};
use attempt::Attempt;
use locks::{Busy, Mode, Queues};
use redb::DatabaseError;
use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::ops::ControlFlow;
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};
#[cfg(feature = "streaming")]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

pub use repair::{CounterFailure, CounterReport};

const REV_SUFFIX: &str = ".s3dbrev";
const LOCK_SUFFIX: &str = ".s3dblock";
/// Prefix of the file a write fills before renaming it into place. A crash in
/// between leaves it behind.
pub(super) const TMP_PREFIX: &str = ".s3db-tmp-";
/// Far more than a number takes. Whatever is longer isn't read.
const MAX_COUNTER_BYTES: u64 = 1024;
/// How many random characters follow [`TMP_PREFIX`].
const TMP_RANDOM_LEN: usize = 6;
/// Names the floor's counter and lock files (`.s3db-etag-floor.s3dbrev`,
/// `.s3db-etag-floor.s3dblock`) at the bucket root. Built from the sidecar
/// suffixes so that listings, an older version's included, already skip them.
const FLOOR_KEY: &str = ".s3db-etag-floor";
/// How much earlier than a file was written its time may say: some file systems keep it
/// in steps of two seconds, rounded down.
const FILE_TIME_STEP: Duration = Duration::from_secs(2);
/// How many keys [`FilesBackend::delete_many`] deletes at once — each
/// delete takes its own `flock`, so a bit of overlap is still worth
/// something even though this is all local disk (no network round trip to
/// hide behind).
const DELETE_CONCURRENCY: usize = 8;
/// How long a job waits for the lock of the floor: several times what one who has it takes, and little enough to spare
/// a thread for.
const FLOOR_PATIENCE: Duration = Duration::from_millis(100);
/// How many directories [`DurableDirs`] remembers: some keys have one each.
const DURABLE_DIRS: usize = 1024;

/// The first bytes of every `redb` database file.
const REDB_MAGIC: &[u8] = b"redb\x1a\x0a\xa9\x0d\x0a";

/// Whether `root` has an object this engine wrote, told by its version counter or, as
/// that can be lost, by its lock file. The floor's alone don't count: nothing is left to
/// show.
///
/// A directory copied without either is told by the encryption config, which every
/// bucket opened through [`crate::bootstrap`] or [`crate::key_rotation`] has. Any other
/// file may be a stray one, and refusing those would keep `redb` out of a directory that
/// was never a bucket.
///
/// # Errors
///
/// If there is no such object, but one may be behind a symbolic link: it leads to a directory, which isn't followed,
/// or to nothing that is there now. One to a file counts as a file.
pub(super) fn holds_data(root: &Path) -> Result<bool> {
    if root.join(ENCRYPTION_META_KEY).is_file() {
        return Ok(true);
    }
    let database = root.join(DB_FILENAME);
    let mut blind = None;
    let found = visit_files(root, Links::Visited, |path| {
        let name = path.to_str();
        let counted = name.and_then(|name| name.strip_suffix(REV_SUFFIX));
        // Not the database itself, which without a counter is no object.
        let locked = name.and_then(|name| name.strip_suffix(LOCK_SUFFIX));
        let locked = locked.filter(|object| Path::new(object) != database);
        if counted.or(locked).is_some_and(|object| Path::new(object).is_file()) {
            return ControlFlow::Break(());
        }
        if blind.is_none() && path != database && path.is_symlink() && !path.is_file() {
            blind = Some(path.to_path_buf());
        }
        ControlFlow::Continue(())
    })?;
    match blind {
        Some(link) if found.is_continue() => Err(ErrorKind::Config.tag(permanent(anyhow::anyhow!(
            "{link:?} is a symbolic link, and there may be objects of the `files` engine behind it: opening {} with \
             engine = \"redb\", which has no data there, could show an empty bucket. Take the link out, or put what it \
             leads to in its place",
            root.display()
        )))),
        _ => Ok(found.is_break()),
    }
}

/// The highest version that a counter under `root` has, `0` if there is none. One that
/// can't be read says nothing.
fn highest_counter(root: &Path) -> Result<u64> {
    let mut highest = 0;
    let _ = visit_files(root, Links::Refused, |path| {
        if path.to_str().is_some_and(|path| path.ends_with(REV_SUFFIX))
            && let Ok(counter) = read_counter(path)
            && let Ok(version) = counter.trim().parse::<u64>()
            && version <= MAX_VERSION
        {
            highest = highest.max(version);
        }
        ControlFlow::Continue(())
    })?;
    Ok(highest)
}

/// A version no lower than those that the objects under `root` without a counter, or with
/// one above [`MAX_VERSION`], had from the clock, `0` if there are none.
fn highest_lost(root: &Path) -> Result<u64> {
    let mut highest = 0;
    let _ = visit_files(root, Links::Refused, |path| {
        if !path.file_name().and_then(|name| name.to_str()).is_some_and(is_reserved)
            && lost_its_version(path)
            && let Ok(found) = std::fs::metadata(path)
        {
            highest = highest.max(version_by_time_of(&found));
        }
        ControlFlow::Continue(())
    })?;
    Ok(highest)
}

/// Whether the object at `path` has no counter, or one above [`MAX_VERSION`].
fn lost_its_version(path: &Path) -> bool {
    match read_counter(&with_suffix(path, REV_SUFFIX)) {
        Ok(counter) => counter.trim().parse::<u64>().is_ok_and(|version| version > MAX_VERSION),
        Err(e) => e.kind() == std::io::ErrorKind::NotFound,
    }
}

/// The text of the version counter at `path`. One that is too long for a number is an error of
/// the same kind as one that isn't text.
fn read_counter(path: &Path) -> std::io::Result<String> {
    let bytes = blocking::read_up_to_here(path, MAX_COUNTER_BYTES)?;
    let text = bytes.and_then(|bytes| String::from_utf8(bytes).ok());
    text.ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "not a number"))
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut path = path.as_os_str().to_os_string();
    path.push(suffix);
    PathBuf::from(path)
}

/// What [`visit_files`] does with a symbolic link.
#[derive(Clone, Copy, PartialEq)]
enum Links {
    /// An error: whoever needs all that the bucket holds must not pass by what is behind it.
    Refused,
    /// Visited as a file, for who only asks what kind of bucket this is.
    Visited,
}

/// Calls `visit` with every file under `root`, in no order, until it breaks.
///
/// A directory stays open while the ones in it are gone over, rather than have those still to do
/// in a list: there may be any number of them side by side, but the length of a path bounds how
/// deep they go. One deeper than the process has file descriptors for is an error.
fn visit_files(root: &Path, links: Links, mut visit: impl FnMut(&Path) -> ControlFlow<()>) -> Result<ControlFlow<()>> {
    let open = |dir: PathBuf| match std::fs::read_dir(&dir) {
        Ok(entries) => Ok(Some((dir, entries))),
        // `lost+found` on a bucket that is a mount point, say.
        Err(e) if dir != root && e.kind() == std::io::ErrorKind::PermissionDenied => Ok(None),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("listing {}", dir.display())),
    };
    let mut under_way: Vec<_> = open(root.to_path_buf())?.into_iter().collect();
    while let Some((dir, entries)) = under_way.last_mut() {
        let Some(entry) = entries.next() else {
            under_way.pop();
            continue;
        };
        let entry = entry.with_context(|| format!("listing {}", dir.display()))?;
        let file_type = entry
            .file_type()
            .with_context(|| format!("checking type of {}", entry.path().display()))?;
        if file_type.is_symlink() && links == Links::Refused {
            return Err(link_in_bucket(&entry.path()));
        }
        if file_type.is_dir() {
            under_way.extend(open(entry.path())?);
        } else if visit(&entry.path()).is_break() {
            return Ok(ControlFlow::Break(()));
        }
    }
    Ok(ControlFlow::Continue(()))
}

fn link_in_bucket(path: &Path) -> anyhow::Error {
    // Not `refused`, as in `refuse_redb_data`: mending the directory lets what is queued through.
    ErrorKind::Config.tag(permanent(anyhow::anyhow!(
        "{path:?} is a symbolic link, and the `files` engine follows none inside its bucket. Put what it leads to \
         in its place (a directory on another disk can be bind mounted there)"
    )))
}

/// Fails if anything on the way from `root` down to `path`, which is below it, is a symbolic
/// link, `path` included. What isn't there, or can't be looked at, is left for the call itself.
fn refuse_links_below(root: &Path, path: &Path) -> Result<()> {
    let below = path.strip_prefix(root).unwrap_or(path);
    let mut at = root.to_path_buf();
    for part in below.components().filter(|part| matches!(part, Component::Normal(_))) {
        at.push(part);
        match std::fs::symlink_metadata(&at) {
            Ok(found) if found.is_symlink() => return Err(link_in_bucket(&at)),
            Ok(_) => {}
            Err(_) => break,
        }
    }
    Ok(())
}

/// Refuses `root` if the `redb` engine has stored anything there: its objects
/// are not visible here, and what is would be what a migration left behind.
fn refuse_redb_data(root: &Path) -> Result<()> {
    let path = root.join(DB_FILENAME);
    // With a counter it is an object an older version stored under that name.
    if root.join(format!("{DB_FILENAME}{REV_SUFFIX}")).exists() || !is_redb_file(&path)? {
        return Ok(());
    }
    let why = match redb_file::open_read_only(&path) {
        Ok(db) => {
            if !redb_backend::has_table(&db)? {
                return Ok(());
            }
            "holds data".to_string()
        }
        Err(DatabaseError::DatabaseAlreadyOpen) => "is open by the `redb` engine".to_string(),
        Err(e) => format!("can't be checked ({e})"),
    };
    // Not `refused`: changing the configuration fixes it, so what is queued or
    // half done for these keys must be kept.
    // `Config`: the store turned nothing down, the engine setting is what
    // doesn't match the directory.
    Err(ErrorKind::Config.tag(permanent(anyhow::anyhow!(
        "{} {why}: engine = \"files\" would miss what is in it. Set engine = \"redb\", or move the file out of \
         the directory to go back to the files as they were before migrating",
        path.display()
    ))))
}

fn is_redb_file(path: &Path) -> Result<bool> {
    // Anything but a file (a directory holding keys, say) is no database.
    if !path.is_file() {
        return Ok(false);
    }
    let mut magic = Vec::with_capacity(REDB_MAGIC.len());
    std::fs::File::open(path)
        .and_then(|file| file.take(REDB_MAGIC.len() as u64).read_to_end(&mut magic))
        .with_context(|| format!("reading {}", path.display()))?;
    Ok(magic == REDB_MAGIC)
}

#[derive(Debug)]
pub struct FilesBackend {
    files: Arc<Files>,
    queues: Queues,
    max_get_bytes: u64,
    max_list_bytes: u64,
}

/// The bucket as a job sees it: everything in here blocks.
#[derive(Debug)]
struct Files {
    root: PathBuf,
    durable_dirs: DurableDirs,
    syncing: SyncingFileSystems,
}

impl FilesBackend {
    pub fn new(cfg: &LocalParams) -> Self {
        tracing::warn!(
            target: "s3db::local::files",
            bucket = cfg.bucket,
            "local storage is using the deprecated `files` engine (one file plus two CAS \
             sidecars per key) -- migrate with `s3db-local-migrate` to `redb` (a single file, \
             real ACID CAS)"
        );
        blocking::keep_out(Path::new(&cfg.bucket), Reach::Below);
        FilesBackend {
            files: Arc::new(Files {
                root: PathBuf::from(&cfg.bucket),
                durable_dirs: DurableDirs::default(),
                syncing: SyncingFileSystems::default(),
            }),
            queues: Queues::default(),
            max_get_bytes: cfg.max_get_bytes.max(MIN_MAX_GET_BYTES),
            max_list_bytes: cfg.max_list_bytes.max(MIN_MAX_LIST_BYTES),
        }
    }

    /// Run by every operation, not once: a migration can happen under a
    /// running process, whose writes would then go to the stale tree.
    async fn check_directory(&self) -> Result<()> {
        self.run(|files| refuse_redb_data(&files.root)).await
    }

    fn lock_path(&self, key: &str) -> PathBuf {
        self.files.lock_path(key)
    }

    async fn run<T: Send + 'static>(&self, work: impl FnOnce(&Files) -> Result<T> + Send + 'static) -> Result<T> {
        let files = Arc::clone(&self.files);
        in_one_step(move || work(&files)).await
    }

    /// Runs `work`, all that a call does with the files of a key, as one job, once it is the call's turn for `key` in the
    /// way that `mode` says. `None` if it is for the floor alone.
    ///
    /// Every lock is taken in the job and is gone by its end. A future may be left halfway for good, by a runtime that
    /// nobody drives any more, and one that had a lock would keep everybody out. What a future has is only its turn, which
    /// others may lose patience with, see [`crate::permits`]. The locks are what sees to it that nothing is torn.
    ///
    /// A job can't wait long for a lock, see [`locks`]. It ends in [`Busy`] instead, before it has changed anything of the
    /// key, and `work` is run again from the start: what the call went by may be different by then.
    async fn attempt<T: Send + 'static>(
        &self,
        turn: Option<(&str, Mode)>,
        work: impl FnMut(&Attempt) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let pulse = Pulse::new();
        pulse.follow(self.insist(&pulse, turn, work)).await
    }

    async fn insist<T: Send + 'static>(
        &self,
        pulse: &Arc<Pulse>,
        turn: Option<(&str, Mode)>,
        mut work: impl FnMut(&Attempt) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let _turn = match turn {
            Some((key, mode)) => Some(self.queues.turn(pulse, &self.lock_path(key), mode).await),
            None => None,
        };
        let given_up = GivenUp::default();
        let _caller = given_up.unless_kept();
        let mut floor_turn = None;
        loop {
            let attempt = Attempt {
                files: Arc::clone(&self.files),
                given_up: given_up.clone(),
                has_floor_turn: floor_turn.is_some(),
            };
            let done;
            (work, done) = in_one_step(move || {
                let done = work(&attempt);
                Ok((work, done))
            })
            .await?;
            let error = match done {
                Ok(done) => return Ok(done),
                Err(error) => error,
            };
            match error.downcast::<Busy>()? {
                Busy::Key(lock) => {
                    // Others may get by meanwhile: they wait for the floor, and this for somebody else.
                    floor_turn = None;
                    lock.wait().await?;
                }
                Busy::Floor if floor_turn.is_some() => locks::nap().await?,
                Busy::Floor => {
                    let lock_path = self.lock_path(FLOOR_KEY);
                    floor_turn = Some(self.queues.turn(pulse, &lock_path, Mode::Exclusive).await);
                }
            }
        }
    }

    /// What [`Backend::get`] reads, without looking for `redb` data first: the migration
    /// reads each object while the database it is filling is open, which that check can
    /// take for one already in use. An object of more than `limit` bytes is an error.
    pub(super) async fn read_object(&self, key: &str, limit: u64) -> Result<(Vec<u8>, Option<String>)> {
        self.read(key, limit, |_| Ok(())).await
    }

    async fn read(
        &self,
        key: &str,
        limit: u64,
        check: impl Fn(&Files) -> Result<()> + Send + 'static,
    ) -> Result<(Vec<u8>, Option<String>)> {
        validate_key(key)?;
        let key_owned = key.to_string();
        // Not known in a job.
        let is_before_creating = crate::backend::is_before_creating();
        let committing = crate::backend::committing();
        let second = second_key_of(key);
        self.attempt(Some((key, Mode::Shared)), move |attempt| {
            check(attempt)?;
            let key = &key_owned;
            // Even if something is there: under an alias it is another key's object,
            // which must not be taken for this one's.
            if is_before_creating {
                ensure_creatable(key)?;
            }
            if let Some(batch) = &committing {
                attempt.refuse_no_room(key)?;
                attempt.refuse_clash(key, batch)?;
            }
            attempt.refuse_at_second_key(key, second.as_deref())?;
            let Some(_lock_file) = attempt.lock_existing(key, Mode::Shared)? else {
                return Ok((Vec::new(), None));
            };
            let data_path = attempt.data_path(key);
            let bytes = match blocking::read_up_to_here(&data_path, limit) {
                Ok(Some(bytes)) => bytes,
                Ok(None) => return Err(over_the_limit(key, limit, "read it by ranges or as a stream")),
                // A directory holds other keys: this one was deleted, or its
                // creation failed on it, which leaves the lock file read above.
                Err(e) if is_absent(&e) || e.kind() == std::io::ErrorKind::IsADirectory => {
                    return Ok((Vec::new(), None));
                }
                Err(e) => return Err(e).with_context(|| format!("reading {}", data_path.display())),
            };
            let etag = match read_rev(&attempt.rev_path(key))? {
                Some(version) => version.to_string(),
                None => unnumbered_etag(&bytes),
            };
            Ok((bytes, Some(etag)))
        })
        .await
    }

    /// The file of `key`, open. Whoever reads it needs no lock: a write replaces it rather than changing it, so an open
    /// handle keeps one version whole. And they may go at the pace of somebody else.
    #[cfg(feature = "streaming")]
    async fn open_object(&self, key: &str) -> Result<File> {
        validate_key(key)?;
        let key_owned = key.to_string();
        self.attempt(Some((key, Mode::Shared)), move |attempt| {
            refuse_redb_data(&attempt.root)?;
            let key = &key_owned;
            let Some(_lock_file) = attempt.lock_existing(key, Mode::Shared)? else {
                crate::error::fail!(NotFound, "{key} doesn't exist in local storage");
            };
            let data_path = attempt.data_path(key);
            match File::open(&data_path) {
                Ok(file) => Ok(file),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    crate::error::fail!(NotFound, "{key} doesn't exist in local storage")
                }
                Err(e) => Err(e).with_context(|| format!("opening {}", data_path.display())),
            }
        })
        .await
    }

    /// The version that a new engine has to start above, `0` if any will do. Public for
    /// `s3db-local-migrate`: no less than the highest version that a delete in this
    /// bucket has recorded, nor than those of the objects that have lost their counter,
    /// as far as the time of their files tells. Goes through the whole bucket.
    ///
    /// If the record of the deletes is damaged, what is left of the bucket stands in for
    /// it. The next create or delete stores that.
    pub async fn etag_floor(&self) -> Result<u64> {
        self.run(|files| {
            let floor = match files.recorded_floor()? {
                Some(floor) => floor,
                None => files.floor_from_the_rest()?,
            };
            Ok(floor.max(highest_lost(&files.root)?))
        })
        .await
    }
}

impl Files {
    /// [`FilesBackend::check_directory`] for a call that is about to change the files of `key`. Also
    /// fails where no directory can be synced, which would only come out once they are changed.
    fn check_writable(&self, key: &str) -> Result<()> {
        self.refuse_links(key)?;
        refuse_redb_data(&self.root)?;
        // The root for the floor. A directory below it can be on another file system.
        self.syncing.require(&self.root)?;
        self.data_path(key)
            .parent()
            .map_or(Ok(()), |dir| self.syncing.require(dir))
    }

    /// [`refuse_links_below`] for all the files of `key`, which has been validated.
    fn refuse_links(&self, key: &str) -> Result<()> {
        let paths = [self.data_path(key), self.rev_path(key), self.lock_path(key)];
        paths.iter().try_for_each(|path| refuse_links_below(&self.root, path))
    }

    fn data_path(&self, key: &str) -> PathBuf {
        self.root.join(key)
    }

    fn rev_path(&self, key: &str) -> PathBuf {
        with_suffix(&self.data_path(key), REV_SUFFIX)
    }

    fn lock_path(&self, key: &str) -> PathBuf {
        with_suffix(&self.data_path(key), LOCK_SUFFIX)
    }

    /// Whether anything of `key` is on disk, its lock file aside.
    fn has_files(&self, key: &str) -> Result<bool> {
        Ok(holds_object(&self.data_path(key))? || exists(&self.rev_path(key))?)
    }

    /// Fails, refused, if the file system can't hold the path of the temporary file
    /// that a write of `key` fills. For who can't turn back by the time it writes.
    fn refuse_no_room(&self, key: &str) -> Result<()> {
        if let Some(dir) = self.data_path(key).parent() {
            // Of the length `tempfile` gives it, which makes the path absolute first.
            // Too long a path is told before looking for it, so nothing has to be there.
            let name = format!("{TMP_PREFIX}{}", "x".repeat(TMP_RANDOM_LEN));
            let dir = if dir.is_absolute() {
                dir.to_path_buf()
            } else {
                std::env::current_dir()
                    .context("finding the current directory")?
                    .join(dir)
            };
            metadata(&dir.join(name))?;
        }
        Ok(())
    }

    /// Fails if `key` can't be created because a path is either a file or a
    /// directory: `a` and `a/b` can't both be objects, whether the other one is
    /// stored or about to be, in `batch` (sorted). A directory outlives the
    /// objects in it, so its name stays taken after they are deleted.
    fn refuse_clash(&self, key: &str, batch: &[String]) -> Result<()> {
        // Looking only upwards is enough within the batch: of two keys that
        // clash, the longer one finds the other.
        for (end, _) in key.match_indices('/') {
            let parent = &key[..end];
            if batch.binary_search_by(|other| other.as_str().cmp(parent)).is_ok()
                || holds_object(&self.data_path(parent))?
            {
                return Err(clash(object_in_the_way(key, parent)));
            }
        }
        if self.is_directory(key)? {
            return Err(clash_for_good(directory_in_the_way(key)));
        }
        Ok(())
    }

    /// Fails if nothing is at `key` and what it is for is at `second`, its second key: see
    /// [`crate::backend::or_at_second_key`].
    fn refuse_at_second_key(&self, key: &str, second: Option<&str>) -> Result<()> {
        if let Some(second) = second
            && holds_object(&self.data_path(second))?
            && !holds_object(&self.data_path(key))?
        {
            return Err(at_second_key(key, second));
        }
        Ok(())
    }

    /// Fails if `key`, of a committed `batch` (sorted), can't be created and
    /// never will: nothing removes a directory, and a key of its own batch above
    /// it is there to stay as much as this one would be. Below somebody else's
    /// key it can still wait for a delete.
    ///
    /// Only goes by what is stored, unlike [`Self::refuse_clash`]: the other key
    /// of the batch may be the one that is never written.
    fn refuse_displaced(&self, key: &str, batch: &[String]) -> Result<()> {
        for (end, _) in key.match_indices('/') {
            let parent = &key[..end];
            if batch.binary_search_by(|other| other.as_str().cmp(parent)).is_ok()
                && holds_object(&self.data_path(parent))?
            {
                return Err(displaced(anyhow::anyhow!(
                    "can't create {key:?}: the `files` engine can't hold it together with {parent:?}, of the same batch"
                )));
            }
        }
        if self.is_directory(key)? {
            return Err(displaced(directory_in_the_way(key)));
        }
        Ok(())
    }

    /// Fails if a transaction is about to write a key that `key` would be below,
    /// told by its lock. Not one in `batch` (sorted), whose locks are the caller's.
    fn refuse_locked_above(&self, key: &str, batch: &[String]) -> Result<()> {
        for (end, _) in key.match_indices('/') {
            let parent = &key[..end];
            // With a directory there it is too late for that key.
            if batch.binary_search_by(|other| other.as_str().cmp(parent)).is_err()
                && !self.is_directory(parent)?
                && self.is_locked_by_transaction(parent)?
            {
                return Err(clash(anyhow::anyhow!(
                    "can't create {key:?}: the `files` engine can't hold it together with {parent:?}, which a transaction is writing"
                )));
            }
        }
        Ok(())
    }

    fn is_locked_by_transaction(&self, key: &str) -> Result<bool> {
        let lock = crate::txn_update::lock_key(key)?;
        match exists(&self.data_path(&lock)) {
            Ok(found) => Ok(found),
            // A name too long for a lock, so `key` can't have one.
            Err(error) if is_refused(&error) => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn is_directory(&self, key: &str) -> Result<bool> {
        Ok(metadata(&self.data_path(key))?.is_some_and(|found| found.is_dir()))
    }

    /// Whether `key` names one of this engine's own files instead of an
    /// object. An object stored under such a name by an older version is told
    /// apart by its counter, which the engine's own files never have.
    fn is_internal(&self, key: &str) -> Result<bool> {
        let path = Path::new(key);
        if path == Path::new(FLOOR_KEY) {
            // The one name whose counter isn't an object's.
            return Ok(true);
        }
        let reserved =
            path == Path::new(DB_FILENAME) || path.file_name().and_then(|name| name.to_str()).is_some_and(is_reserved);
        Ok(reserved && !exists(&self.rev_path(key))?)
    }

    /// The [`unnumbered_etag`] of what is stored at `key`, `None` if nothing is. For a
    /// key known to have no counter, with its lock held.
    fn stored_unnumbered_etag(&self, key: &str) -> Result<Option<String>> {
        let path = self.data_path(key);
        // Not limited as a read is, or an object over the limit couldn't be replaced or deleted.
        match File::open(&path).and_then(digest_of) {
            Ok(digest) => Ok(Some(unnumbered(&digest))),
            Err(e) if is_absent(&e) || e.kind() == std::io::ErrorKind::IsADirectory => Ok(None),
            Err(e) => Err(path_error(e, &path, "reading")),
        }
    }

    /// The highest version a delete in this bucket has recorded, `0` if none has, or
    /// `None` if that record is damaged. Every key created from now on gets a version
    /// above it.
    fn recorded_floor(&self) -> Result<Option<u64>> {
        match read_rev(&self.rev_path(FLOOR_KEY)) {
            Ok(floor) => Ok(Some(floor.unwrap_or(0)).filter(|floor| *floor <= MAX_VERSION)),
            Err(e) if is_corrupt(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// What stands in for a damaged floor. A deleted version was given by the clock
    /// before the floor was written with it, or counted on from another that was ahead
    /// of the clock. After those, all there is to go by is the versions still stored.
    fn floor_from_the_rest(&self) -> Result<u64> {
        let highest = highest_counter(&self.root)?;
        let written = version_when_written(&self.rev_path(FLOOR_KEY))?;
        Ok(highest.max(written).max(clock_version()))
    }

    /// A version no lower than the one that `key`, whose counter is lost or damaged, got
    /// from the clock, `0` if nothing of it is stored. Its files were written right after
    /// that, by the same clock.
    fn lost_version(&self, key: &str) -> Result<u64> {
        let body = version_when_written(&self.data_path(key))?;
        let counter = version_when_written(&self.rev_path(key))?;
        Ok(body.max(counter))
    }
}

/// The directories known to be durable, as seen by one backend: syncing the one above them
/// for every new key would cost another fsync each time.
#[derive(Debug, Default)]
struct DurableDirs(Mutex<HashSet<PathBuf>>);

impl DurableDirs {
    /// `create_dir_all`, but durable, and owner-only.
    ///
    /// Object *keys* are not secret in the way object bodies are, but they are
    /// not nothing either: this crate's callers put real names in them
    /// (`repos/acme/private-thing`), and the default `0755` hands that map to
    /// every account on the machine. The bodies stay sealed regardless; this
    /// closes the one part of a local bucket that was readable without the
    /// passphrase.
    ///
    /// Applies to directories this driver creates from here on — a bucket
    /// directory that already exists keeps whatever mode it was made with.
    fn create(&self, dir: &Path) -> Result<()> {
        if self.known().contains(dir) && dir.is_dir() {
            return Ok(());
        }
        durable_dir::create_dir(dir, &super::owner_only()).map_err(|e| path_error(e, dir, "creating"))?;
        let mut known = self.known();
        if known.len() >= DURABLE_DIRS {
            known.clear();
        }
        known.insert(dir.to_path_buf());
        Ok(())
    }

    fn known(&self) -> MutexGuard<'_, HashSet<PathBuf>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Refused, because the key will be just as invalid on the next attempt:
/// retrying it, or counting it as storage failing, would let one caller's bad
/// input slow down or cut off everybody else's requests, and a transaction
/// naming it could never be recovered.
fn invalid_key(message: String) -> anyhow::Error {
    refused(anyhow::anyhow!(message))
}

/// Rejects a key/prefix that could escape `root` once joined onto it — an
/// absolute path or any `..` component would otherwise let a caller-
/// controlled key read/write/delete/list arbitrary paths on disk.
fn validate_key(key: &str) -> Result<()> {
    // Allow-list rather than deny-list, so that no kind of component that replaces or escapes
    // `root` when joined onto it gets through for not having been named here.
    let path = Path::new(key);
    if path.is_absolute()
        || !path
            .components()
            .all(|c| matches!(c, Component::Normal(_) | Component::CurDir))
    {
        return Err(invalid_key(format!(
            "invalid key {key:?}: must be a relative path with no \"..\" segments"
        )));
    }
    Ok(())
}

/// Whether a file or directory called `name` could be taken for, or take the
/// place of, one of this engine's own.
fn is_reserved(name: &str) -> bool {
    is_reserved_name(OsStr::new(name))
}

/// [`is_reserved`] for a name that may not be UTF-8.
fn is_reserved_name(name: &OsStr) -> bool {
    let name = name.as_bytes();
    name.ends_with(REV_SUFFIX.as_bytes())
        || name.ends_with(LOCK_SUFFIX.as_bytes())
        || name.starts_with(TMP_PREFIX.as_bytes())
}

/// Refuses a key whose object would overwrite this engine's own files or be
/// mistaken for one. Only for creating it: see the module doc.
fn refuse_reserved(key: &str) -> Result<()> {
    if key.is_empty() || key == FLOOR_KEY || key == DB_FILENAME || key.split('/').any(is_reserved) {
        return Err(invalid_key(format!(
            "invalid key {key:?}: the `files` engine uses this name for its own files"
        )));
    }
    Ok(())
}

/// Refuses a key that isn't the canonical spelling of its path. `a//b` and
/// `a/./b` both land on the file of `a/b`, a different key everywhere else, so
/// an unconditional write or delete through one would hit an object it doesn't
/// name. Reads and etag-conditional operations stay allowed for the sake of
/// data an older version stored that way.
fn refuse_alias(key: &str) -> Result<()> {
    let canonical = Path::new(key)
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .filter(|component| component != ".")
        .collect::<Vec<_>>()
        .join("/");
    if canonical != key {
        return Err(invalid_key(format!(
            "invalid key {key:?}: it names the same file as {canonical:?}"
        )));
    }
    Ok(())
}

/// The names a write that doesn't replace a known version may use.
fn ensure_creatable(key: &str) -> Result<()> {
    refuse_alias(key)?;
    refuse_reserved(key)
}

fn object_in_the_way(key: &str, parent: &str) -> anyhow::Error {
    anyhow::anyhow!("can't create {key:?}: the `files` engine can't hold it together with {parent:?}")
}

fn directory_in_the_way(key: &str) -> anyhow::Error {
    anyhow::anyhow!("can't create {key:?}: the `files` engine has a directory of that name, for the keys under it")
}

fn exists(path: &Path) -> Result<bool> {
    Ok(metadata(path)?.is_some())
}

/// Whether the body of a key is at `path`, and not the directory of others.
fn holds_object(path: &Path) -> Result<bool> {
    Ok(metadata(path)?.is_some_and(|found| !found.is_dir()))
}

/// Whether `error` says that nothing is at a path: no such name, or a file in
/// the place of one of its directories.
fn is_absent(error: &std::io::Error) -> bool {
    use std::io::ErrorKind::{NotADirectory, NotFound};
    matches!(error.kind(), NotFound | NotADirectory)
}

/// What is at `path`, `None` if nothing is, see [`is_absent`].
fn metadata(path: &Path) -> Result<Option<std::fs::Metadata>> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(e) if is_absent(&e) => Ok(None),
        Err(e) => Err(path_error(e, path, "checking")),
    }
}

/// The error of a call on `path`, refused if no file can have that name: one
/// too long (255 bytes at most on nearly every file system, a sidecar's suffix
/// included) or with a NUL. The limit is the file system's, so it is learnt from
/// its answer. Nothing of the key is stored by then: the first of its files that a
/// write opens is its lock, whose name is longer than those of its body and counter,
/// and the next the temporary one of the body, see [`create_temp`].
fn path_error(error: std::io::Error, path: &Path, doing: &str) -> anyhow::Error {
    let impossible =
        error.kind() == std::io::ErrorKind::InvalidFilename || path.as_os_str().as_encoded_bytes().contains(&0);
    let error = anyhow::Error::new(error).context(format!("{doing} {}", path.display()));
    if impossible { refused(error) } else { error }
}

/// Reads the decimal counter in `path`, or `None` if it doesn't exist yet. One
/// that isn't a number is damage, not a failure of the disk: no retry reads it.
fn read_rev(path: &Path) -> Result<Option<u64>> {
    let invalid = |error: anyhow::Error| {
        let error = error.context(format!("{}: invalid version counter", path.display()));
        ErrorKind::Corrupt.tag(error)
    };
    match read_counter(path) {
        Ok(digits) => digits
            .trim()
            .parse()
            .map(Some)
            .map_err(|e| invalid(anyhow::Error::new(e))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) if e.kind() == std::io::ErrorKind::InvalidData => Err(invalid(anyhow::Error::new(e))),
        Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
    }
}

/// A version no lower than any that the clock had given when the file at `path` was
/// written, `0` if there is none.
fn version_when_written(path: &Path) -> Result<u64> {
    Ok(metadata(path)?.map_or(0, |found| version_by_time_of(&found)))
}

fn version_by_time_of(file: &std::fs::Metadata) -> u64 {
    let written = file.modified().ok();
    let version = written.and_then(|at| version_at(at.checked_add(FILE_TIME_STEP)?));
    version.filter(|version| *version <= MAX_VERSION).unwrap_or(0)
}

/// The etag of an object that has no version counter. Made from the body, so that it
/// stays the same until somebody writes there and is never that of another value.
fn unnumbered_etag(body: &[u8]) -> String {
    unnumbered(&digest(body))
}

fn unnumbered(digest: &str) -> String {
    format!("{UNNUMBERED_PREFIX}{digest}")
}

fn remove_if_present(path: &Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e).with_context(|| format!("removing {}", path.display())),
    }
}

/// The rename that lands a new name in a directory is only as durable as the
/// directory entry that points at it: without this, power loss right after a
/// successful [`replace_file`]/[`Backend::put_cas`] can still lose the rename on
/// some filesystems even though the file's own bytes were fsynced first.
fn fsync_dir(dir: &Path) -> Result<()> {
    durable_dir::sync_dir(dir).with_context(|| format!("syncing {}", dir.display()))
}

/// Runs `change`, which has to take the lock it is made under, whole or not at all,
/// whatever becomes of the caller: a job in [`blocking`] goes on after its future is dropped.
async fn in_one_step<T: Send + 'static>(change: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    blocking::run(change)
        .await
        .context("a change to the files didn't get to its end")?
}

/// Creates the file in `dir` that a write fills. Its path can be too long where that
/// of the key's lock is not: its name has 16 bytes, and that of the lock fewer if the
/// key ends in a part of less than 7.
fn create_temp(dir: &Path) -> Result<tempfile::NamedTempFile> {
    tempfile::Builder::new()
        .prefix(TMP_PREFIX)
        .rand_bytes(TMP_RANDOM_LEN)
        .tempfile_in(dir)
        .map_err(|e| path_error(e, dir, "creating temp file in"))
}

/// Renames a finished temporary file to `path`. With a directory there no retry will:
/// nothing removes one, and it is for the keys under it.
fn move_into_place(file: tempfile::TempPath, path: &Path) -> Result<()> {
    file.persist(path).map_err(|e| {
        let is_taken = e.error.kind() == std::io::ErrorKind::IsADirectory;
        let error = anyhow::Error::new(e).context(format!("moving temp file -> {}", path.display()));
        if is_taken { clash_for_good(error) } else { error }
    })
}

/// Fills a temporary file next to `path`, for [`put_in_place`].
fn stage(path: &Path, fill: impl FnOnce(&mut File) -> std::io::Result<()>) -> Result<tempfile::TempPath> {
    let dir = path.parent().context("local storage path has no parent directory")?;
    let mut file = create_temp(dir)?;
    // fsync before the rename: a cut halfway through must not leave a valid
    // name pointing at half-written content.
    fill(file.as_file_mut())
        .and_then(|()| file.as_file().sync_all())
        .with_context(|| format!("writing {}", file.path().display()))?;
    Ok(file.into_temp_path())
}

/// Renames what [`stage`] filled to `path`, for good.
fn put_in_place(staged: tempfile::TempPath, path: &Path) -> Result<()> {
    move_into_place(staged, path)?;
    fsync_dir(path.parent().context("local storage path has no parent directory")?)
}

/// Writes `bytes` to `path` via a temp-file-then-rename so a reader never
/// sees a half-written file.
fn replace_file(path: &Path, bytes: &[u8]) -> Result<()> {
    put_in_place(stage(path, |file| file.write_all(bytes))?, path)
}

#[async_trait::async_trait]
impl Backend for FilesBackend {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn max_list_bytes(&self) -> u64 {
        self.max_list_bytes
    }

    /// It refuses the second of them.
    async fn hides_nested_keys(&self) -> Result<bool> {
        Ok(false)
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        if crate::backend::is_for_database() {
            // As in `refuse_redb_data`: it is the configuration that has to change.
            return Err(ErrorKind::Config.tag(permanent(anyhow::anyhow!(
                "engine = \"files\" can't hold a database of s3db::db: move this bucket to `redb` with \
                 s3db-local-migrate, and set engine = \"redb\""
            ))));
        }
        let limit = get_limit(self.max_get_bytes);
        self.read(key, limit, |files| refuse_redb_data(&files.root)).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        validate_key(key)?;
        let key_owned = key.to_string();
        self.attempt(Some((key, Mode::Shared)), move |attempt| {
            refuse_redb_data(&attempt.root)?;
            let key = &key_owned;
            let Some(_lock_file) = attempt.lock_existing(key, Mode::Shared)? else {
                crate::error::fail!(NotFound, "{key} doesn't exist in local storage");
            };
            let data_path = attempt.data_path(key);
            let mut file = File::open(&data_path).with_context(|| format!("opening {}", data_path.display()))?;
            let size = file
                .metadata()
                .with_context(|| format!("checking the size of {}", data_path.display()))?
                .len();
            // Before allocating: an absurd `len` would abort the process.
            if offset.checked_add(len).is_none_or(|end| end > size) {
                crate::error::fail!(
                    InvalidInput,
                    "{key}: {len} bytes at offset {offset} are past the end of its {size} bytes"
                );
            }
            file.seek(SeekFrom::Start(offset))
                .with_context(|| format!("seeking {} to offset {offset}", data_path.display()))?;
            let mut buf = vec![0u8; usize::try_from(len).context("range too large for this platform")?];
            file.read_exact(&mut buf)
                .with_context(|| format!("reading {len} bytes at offset {offset} of {}", data_path.display()))?;
            Ok(buf)
        })
        .await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        validate_key(key)?;
        let (key_owned, expected_etag) = (key.to_string(), expected_etag.map(str::to_string));
        // Not known in a job.
        let finishing = crate::backend::finishing_batch();
        let committing = crate::backend::committing();
        let second = second_key_of(key);
        self.attempt(Some((key, Mode::Exclusive)), move |attempt| {
            let key = &key_owned;
            attempt.check_writable(key)?;
            let lock_file = if expected_etag.is_none() {
                ensure_creatable(key)?;
                attempt.refuse_at_second_key(key, second.as_deref())?;
                if let Some(batch) = &finishing {
                    attempt.refuse_displaced(key, batch)?;
                }
                attempt.create_parents(key, finishing.as_deref().unwrap_or_default())?;
                attempt.lock_key(key)?
            } else {
                // Not there, so it doesn't have that version. Its directory must not
                // be created to find out: it could take the place of another key.
                match attempt.lock_existing(key, Mode::Exclusive)? {
                    Some(lock_file) => lock_file,
                    None => return Ok(Cas::Conflict),
                }
            };
            let counter = read_rev(&attempt.rev_path(key))?;
            // A delete or a creation that died halfway leaves a counter with no body. `get`
            // reports that key as missing, so it has to be possible to create it.
            let current_etag = match counter {
                Some(version) => exists(&attempt.data_path(key))?.then(|| version.to_string()),
                None => attempt.stored_unnumbered_etag(key)?,
            };
            if expected_etag != current_etag {
                return Ok(Cas::Conflict);
            }
            if let Some(batch) = &committing {
                attempt.reserve(batch)?;
            }
            let next = attempt.version_after(key, counter)?;
            attempt.store(key, |file| file.write_all(&body), next, lock_file)?;
            Ok(Cas::Ok)
        })
        .await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        validate_key(key)?;
        let key_owned = key.to_string();
        let deleted = self.attempt(Some((key, Mode::Exclusive)), move |attempt| {
            let key = &key_owned;
            attempt.check_writable(key)?;
            refuse_alias(key)?;
            let deleted = attempt
                .lock_existing(key, Mode::Exclusive)
                .and_then(|lock_file| lock_file.map_or(Ok(()), |lock_file| attempt.remove(key, lock_file)));
            match deleted {
                Err(e) if e.is::<Busy>() => Err(e),
                deleted => Ok(deleted),
            }
        });
        let confirmed = match deleted.await? {
            Ok(()) => 1,
            Err(e) => {
                tracing::warn!(target: "s3db::local::files", key = %crate::redact::key(key), cause = %crate::redact::cause(e.as_ref()), "couldn't delete key");
                0
            }
        };
        Ok(DeleteOutcome {
            attempted: 1,
            confirmed,
        })
    }

    /// Same exclusive lock as [`Self::put_cas`], so the version check and the
    /// removal are one step for every writer on this machine.
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        if crate::backend::is_reaching_own_driver() {
            return Ok(Cas::Conflict);
        }
        validate_key(key)?;
        let (key_owned, expected_etag) = (key.to_string(), expected_etag.to_string());
        self.attempt(Some((key, Mode::Exclusive)), move |attempt| {
            let key = &key_owned;
            attempt.check_writable(key)?;
            let Some(lock_file) = attempt.lock_existing(key, Mode::Exclusive)? else {
                return Ok(Cas::Conflict);
            };
            let current_etag = match read_rev(&attempt.rev_path(key))? {
                Some(version) => exists(&attempt.data_path(key))?.then(|| version.to_string()),
                None => attempt.stored_unnumbered_etag(key)?,
            };
            if current_etag.as_ref() != Some(&expected_etag) {
                return Ok(Cas::Conflict);
            }
            attempt.remove(key, lock_file)?;
            Ok(Cas::Ok)
        })
        .await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let mut outcome = DeleteOutcome::default();
        for chunk in keys.chunks(DELETE_CONCURRENCY) {
            let results: Vec<DeleteOutcome> =
                futures::future::try_join_all(chunk.iter().map(|key| self.delete(key))).await?;
            outcome = DeleteOutcome::combine([outcome].into_iter().chain(results));
        }
        Ok(outcome)
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.list_all(prefix).await
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        // One key past the page proves that more remain.
        let mut entries = self.list_first(prefix, after, limit).await?;
        let more = entries.len() > limit;
        entries.truncate(limit);
        let next_after = entries.last().filter(|_| more).map(|(key, _)| key.clone());
        Ok(ListPage { entries, next_after })
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        validate_key(key)?;
        let (file, len) = open_upload(key, source).await?;
        let checked = Arc::clone(&file);
        if !blocking::run_io(move || blocking::ends_at(&checked, len)).await? {
            return Err(upload_changed(key, source));
        }
        let changed = Arc::new(AtomicBool::new(false));
        let found_changed = Arc::clone(&changed);
        let key_owned = key.to_string();
        let stored = self.attempt(Some((key, Mode::Exclusive)), move |attempt| {
            let key = &key_owned;
            attempt.check_writable(key)?;
            ensure_creatable(key)?;
            attempt.create_parents(key, &[])?;
            let lock_file = attempt.lock_key(key)?;
            let next = attempt.version_after(key, read_rev(&attempt.rev_path(key))?)?;
            let copy = |staged: &mut File| {
                // One byte more than it had, to notice that it grew.
                let copied = std::io::copy(&mut Read::take(file.as_ref(), len.saturating_add(1)), staged)?;
                if copied == len && blocking::ends_at(&file, len)? {
                    return Ok(());
                }
                found_changed.store(true, Ordering::Relaxed);
                Err(std::io::Error::other("the source changed while it was copied"))
            };
            attempt.store(key, copy, next, lock_file)
        });
        let stored = stored.await;
        match changed.load(Ordering::Relaxed) {
            true => Err(upload_changed(key, source)),
            false => stored,
        }
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        let mut source = self.open_object(key).await?;
        let writing = || format!("writing {}", dest.display());
        // A missing destination directory has always been `NotFound` from this driver, and
        // callers may branch on it.
        let failed = |e: std::io::Error| match e.kind() {
            std::io::ErrorKind::NotFound => ErrorKind::NotFound.tag(anyhow::Error::new(e).context(writing())),
            _ => download_refused(e, writing()),
        };
        let found = source
            .metadata()
            .with_context(|| format!("reading the permissions of {key}"))?;
        let download = Replacement::begin(dest, Some(found.permissions()), Some(FileId::of(&found)))
            .await
            .map_err(failed)?;
        let mut file = download.file().map_err(failed)?;
        if download.is_staged() {
            in_one_step(move || std::io::copy(&mut source, &mut file).context("copying the body"))
                .await
                .with_context(writing)?;
        } else {
            blocking::copy_to(source, &mut blocking::FileWriter::new(file))
                .await
                .with_context(writing)?;
        }
        download.finish().await.map_err(failed)
    }

    #[cfg(feature = "streaming")]
    async fn get_stream_to(&self, key: &str, dest: &mut (dyn tokio::io::AsyncWrite + Send + Unpin)) -> Result<()> {
        let file = self.open_object(key).await?;
        blocking::copy_to(file, dest)
            .await
            .with_context(|| format!("passing on the body of {key}"))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/local/files.rs"]
#[allow(deprecated)] // this is FilesBackend's own dedicated test file
mod tests;
