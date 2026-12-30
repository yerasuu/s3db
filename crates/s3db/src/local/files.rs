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
//! No call is cut in the middle of a change by dropping its future either: see
//! [`in_one_step`].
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
//! A path is a file or a directory, never both, so `a` and `a/b` can't both be
//! objects. Between a [`crate::run_update`] committing and writing its keys, a
//! directory holds the place of `a/b`, and the transaction's lock that of `a`,
//! which every writer looks at before making a directory: see
//! [`FilesBackend::reserve`] and [`FilesBackend::create_parents`].
//!
//! A file whose name isn't UTF-8 is no object: this engine never makes one, and no key can
//! name it. A copy that changed the encoding of the names leaves such files, though, and then
//! it is data. So a listing that comes to one fails: see [`unnameable`].

mod locks;
mod repair;

use super::{DB_FILENAME, MAX_VERSION, UNNUMBERED_PREFIX, clock_version, next_version, redb_backend, version_at};
use crate::backend::{
    Backend, Cas, DeleteOutcome, ListPage, at_second_key, clash, clash_for_good, displaced, get_limit, is_refused,
    over_the_limit, permanent, refused, second_key_of,
};
use crate::blocking;
use crate::bootstrap::ENCRYPTION_META_KEY;
use crate::config::{LocalParams, MIN_MAX_GET_BYTES};
#[cfg(feature = "streaming")]
use crate::download::Download;
use crate::durable_dir::{self, SyncingFileSystems};
use crate::error::ErrorKind;
use crate::error::is_corrupt;
use crate::migrate::{digest, digest_of};
use crate::redb_file;
use anyhow::{Context, Result};
use locks::{KeyLock, Mode, Queues, Turn};
use redb::DatabaseError;
use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::ops::ControlFlow;
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};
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
pub(super) fn holds_data(root: &Path) -> Result<bool> {
    if root.join(ENCRYPTION_META_KEY).is_file() {
        return Ok(true);
    }
    let database = root.join(DB_FILENAME);
    let found = visit_files(root, |path| {
        let name = path.to_str();
        let counted = name.and_then(|name| name.strip_suffix(REV_SUFFIX));
        // Not the database itself, which without a counter is no object.
        let locked = name.and_then(|name| name.strip_suffix(LOCK_SUFFIX));
        let locked = locked.filter(|object| Path::new(object) != database);
        if counted.or(locked).is_some_and(|object| Path::new(object).is_file()) {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    })?;
    Ok(found.is_break())
}

/// The highest version that a counter under `root` has, `0` if there is none. One that
/// can't be read says nothing.
fn highest_counter(root: &Path) -> Result<u64> {
    let mut highest = 0;
    let _ = visit_files(root, |path| {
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
    let _ = visit_files(root, |path| {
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

/// Calls `visit` with every file under `root`, in no order, until it breaks.
fn visit_files(root: &Path, mut visit: impl FnMut(&Path) -> ControlFlow<()>) -> Result<ControlFlow<()>> {
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            // `lost+found` on a bucket that is a mount point, say.
            Err(e) if dir != root && e.kind() == std::io::ErrorKind::PermissionDenied => continue,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e).with_context(|| format!("listing {}", dir.display())),
        };
        for entry in entries {
            let entry = entry.with_context(|| format!("listing {}", dir.display()))?;
            let file_type = entry
                .file_type()
                .with_context(|| format!("checking type of {}", entry.path().display()))?;
            if file_type.is_dir() {
                dirs.push(entry.path());
                continue;
            }
            if visit(&entry.path()).is_break() {
                return Ok(ControlFlow::Break(()));
            }
        }
    }
    Ok(ControlFlow::Continue(()))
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
    root: PathBuf,
    durable_dirs: DurableDirs,
    syncing: Arc<SyncingFileSystems>,
    queues: Queues,
    max_get_bytes: u64,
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
        FilesBackend {
            root: PathBuf::from(&cfg.bucket),
            durable_dirs: DurableDirs::default(),
            syncing: Arc::default(),
            queues: Queues::default(),
            max_get_bytes: cfg.max_get_bytes.max(MIN_MAX_GET_BYTES),
        }
    }

    /// Run by every operation, not once: a migration can happen under a
    /// running process, whose writes would then go to the stale tree.
    async fn check_directory(&self) -> Result<()> {
        let root = self.root.clone();
        blocking::run(move || refuse_redb_data(&root))
            .await
            .context("directory check task panicked")?
    }

    /// [`Self::check_directory`] for a call that is about to change the files of `key`. Also
    /// fails where no directory can be synced, which would only come out once they are changed.
    async fn check_writable(&self, key: &str) -> Result<()> {
        let root = self.root.clone();
        let data_path = self.data_path(key);
        let syncing = self.syncing.clone();
        blocking::run(move || {
            refuse_redb_data(&root)?;
            // The root for the floor. A directory below it can be on another file system.
            syncing.require(&root)?;
            data_path.parent().map_or(Ok(()), |dir| syncing.require(dir))
        })
        .await
        .context("directory check task panicked")?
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

    /// What [`Backend::get`] reads, without looking for `redb` data first: the migration
    /// reads each object while the database it is filling is open, which that check can
    /// take for one already in use. `key` must have been validated. An object of more than
    /// `limit` bytes is an error.
    pub(super) async fn read_object(&self, key: &str, limit: u64) -> Result<(Vec<u8>, Option<String>)> {
        validate_key(key)?;
        // Even if something is there: under an alias it is another key's object,
        // which must not be taken for this one's.
        if crate::backend::is_before_creating() {
            ensure_creatable(key)?;
        }
        if let Some(batch) = crate::backend::committing() {
            self.refuse_no_room(key).await?;
            self.refuse_clash(key, &batch).await?;
        }
        self.refuse_at_second_key(key).await?;
        let Some(lock_file) = self.lock_existing(key, Mode::Shared).await? else {
            return Ok((Vec::new(), None));
        };
        let data_path = self.data_path(key);
        let bytes = match blocking::read_up_to(&data_path, limit).await {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return Err(over_the_limit(key, limit, "read it by ranges or as a stream")),
            // A directory holds other keys: this one was deleted, or its
            // creation failed on it, which leaves the lock file read above.
            Err(e) if is_absent(&e) || e.kind() == std::io::ErrorKind::IsADirectory => {
                drop(lock_file);
                return Ok((Vec::new(), None));
            }
            Err(e) => return Err(e).with_context(|| format!("reading {}", data_path.display())),
        };
        let etag = match read_rev(&self.rev_path(key)).await? {
            Some(version) => version.to_string(),
            None => unnumbered_etag(&bytes),
        };
        drop(lock_file);
        Ok((bytes, Some(etag)))
    }

    /// The first `cap` objects under `prefix` that sort after `after`.
    async fn scan(&self, prefix: &str, after: Option<&str>, cap: usize) -> Result<Vec<(String, u64)>> {
        validate_key(prefix)?;
        self.check_directory().await?;
        // A prefix is a plain string on every other engine, so `work/1` also
        // selects `work/10/...`: only what precedes its last `/` is a
        // directory, the rest is a filter over what is in there.
        let dir = prefix.rfind('/').map_or("", |end| &prefix[..end]);
        // No key is listed with a `.` or empty directory in it, but the file system
        // reads through both, and would hand a stored file back under that spelling.
        if prefix.contains('/') && dir.split('/').any(|part| part == "." || part.is_empty()) {
            return Ok(Vec::new());
        }
        let scan = Scan {
            root: &self.root,
            prefix,
            after,
            cap,
        };
        let mut out = Vec::new();
        walk_dir(&self.root.join(dir), &scan, &mut out).await?;
        Ok(out)
    }

    /// Whether anything of `key` is on disk, its lock file aside.
    async fn has_files(&self, key: &str) -> Result<bool> {
        Ok(holds_object(&self.data_path(key)).await? || exists(&self.rev_path(key)).await?)
    }

    /// Fails, refused, if the file system can't hold the path of the temporary file
    /// that a write of `key` fills. For who can't turn back by the time it writes.
    async fn refuse_no_room(&self, key: &str) -> Result<()> {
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
            metadata(&dir.join(name)).await?;
        }
        Ok(())
    }

    /// Fails if `key` can't be created because a path is either a file or a
    /// directory: `a` and `a/b` can't both be objects, whether the other one is
    /// stored or about to be, in `batch` (sorted). A directory outlives the
    /// objects in it, so its name stays taken after they are deleted.
    async fn refuse_clash(&self, key: &str, batch: &[String]) -> Result<()> {
        // Looking only upwards is enough within the batch: of two keys that
        // clash, the longer one finds the other.
        for (end, _) in key.match_indices('/') {
            let parent = &key[..end];
            if batch.binary_search_by(|other| other.as_str().cmp(parent)).is_ok()
                || holds_object(&self.data_path(parent)).await?
            {
                return Err(clash(object_in_the_way(key, parent)));
            }
        }
        if self.is_directory(key).await? {
            return Err(clash_for_good(directory_in_the_way(key)));
        }
        Ok(())
    }

    /// Fails if nothing is at `key` and what it is for is at its second key, see
    /// [`crate::backend::or_at_second_key`].
    async fn refuse_at_second_key(&self, key: &str) -> Result<()> {
        if let Some(second) = second_key_of(key)
            && holds_object(&self.data_path(&second)).await?
            && !holds_object(&self.data_path(key)).await?
        {
            return Err(at_second_key(key, &second));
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
    async fn refuse_displaced(&self, key: &str, batch: &[String]) -> Result<()> {
        for (end, _) in key.match_indices('/') {
            let parent = &key[..end];
            if batch.binary_search_by(|other| other.as_str().cmp(parent)).is_ok()
                && holds_object(&self.data_path(parent)).await?
            {
                return Err(displaced(anyhow::anyhow!(
                    "can't create {key:?}: the `files` engine can't hold it together with {parent:?}, of the same batch"
                )));
            }
        }
        if self.is_directory(key).await? {
            return Err(displaced(directory_in_the_way(key)));
        }
        Ok(())
    }

    /// Fails if a transaction is about to write a key that `key` would be below,
    /// told by its lock. Not one in `batch` (sorted), whose locks are the caller's.
    async fn refuse_locked_above(&self, key: &str, batch: &[String]) -> Result<()> {
        for (end, _) in key.match_indices('/') {
            let parent = &key[..end];
            // With a directory there it is too late for that key.
            if batch.binary_search_by(|other| other.as_str().cmp(parent)).is_err()
                && !self.is_directory(parent).await?
                && self.is_locked_by_transaction(parent).await?
            {
                return Err(clash(anyhow::anyhow!(
                    "can't create {key:?}: the `files` engine can't hold it together with {parent:?}, which a transaction is writing"
                )));
            }
        }
        Ok(())
    }

    async fn is_locked_by_transaction(&self, key: &str) -> Result<bool> {
        let lock = crate::txn_update::lock_key(key)?;
        match exists(&self.data_path(&lock)).await {
            Ok(found) => Ok(found),
            // A name too long for a lock, so `key` can't have one.
            Err(error) if is_refused(&error) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Creates the directory of `key`, unless that takes the place of a key that
    /// a transaction other than `batch`'s has locked.
    ///
    /// Before the key's own lock is taken: that one is in the directory, and
    /// [`Self::raise_floor`] takes the floor's while holding a key's.
    async fn create_parents(&self, key: &str, batch: &[String]) -> Result<()> {
        let Some((parent, _)) = key.rsplit_once('/') else {
            return Ok(());
        };
        if self.is_directory(parent).await? {
            return Ok(());
        }
        // Looking for the lock and creating the directory have to be one step
        // for `reserve`. The floor's lock because the bucket has no other.
        let lock_file = self.lock_key(&self.lock_path(FLOOR_KEY), Mode::Exclusive).await?;
        self.refuse_locked_above(key, batch).await?;
        let dir = self.data_path(parent);
        // Under the lock to its end: a directory that came up later could take the place of
        // a key that a transaction has committed since.
        let durable_dirs = self.durable_dirs.clone();
        let (lock_file, created) = in_one_step(move || {
            let created = durable_dirs.create(&dir);
            Ok((lock_file, created))
        })
        .await?;
        if let Err(error) = created {
            // Not a failure of the disk, and no retry helps while that object is there.
            for (end, _) in key.match_indices('/') {
                if holds_object(&self.data_path(&key[..end])).await? {
                    return Err(clash(object_in_the_way(key, &key[..end])));
                }
            }
            return Err(error);
        }
        drop(lock_file);
        Ok(())
    }

    /// Makes sure that no other key takes the place of those of `batch` (sorted
    /// and locked), which is about to be committed, or fails if one has.
    ///
    /// Of two transactions that clash, the one with the lower key gives way to the
    /// lock of the other, unless it was here first and left its directory.
    async fn reserve(&self, batch: &[String]) -> Result<()> {
        // Whoever creates a directory after this has seen the locks of `batch`,
        // and what was created before is seen here.
        let lock_file = self.lock_key(&self.lock_path(FLOOR_KEY), Mode::Exclusive).await?;
        for key in batch {
            self.refuse_no_room(key).await?;
            self.refuse_clash(key, batch).await?;
            self.refuse_locked_above(key, batch).await?;
        }
        // Once all of them are known to fit: a directory is never removed.
        let parents = batch.iter().filter_map(|key| key.rsplit_once('/'));
        let dirs: Vec<PathBuf> = parents.map(|(parent, _)| self.data_path(parent)).collect();
        let durable_dirs = self.durable_dirs.clone();
        in_one_step(move || {
            for dir in &dirs {
                durable_dirs.create(dir)?;
            }
            drop(lock_file);
            Ok(())
        })
        .await
    }

    async fn is_directory(&self, key: &str) -> Result<bool> {
        Ok(metadata(&self.data_path(key))
            .await?
            .is_some_and(|found| found.is_dir()))
    }

    /// Whether `key` names one of this engine's own files instead of an
    /// object. An object stored under such a name by an older version is told
    /// apart by its counter, which the engine's own files never have.
    async fn is_internal(&self, key: &str) -> Result<bool> {
        let path = Path::new(key);
        if path == Path::new(FLOOR_KEY) {
            // The one name whose counter isn't an object's.
            return Ok(true);
        }
        let reserved =
            path == Path::new(DB_FILENAME) || path.file_name().and_then(|name| name.to_str()).is_some_and(is_reserved);
        Ok(reserved && !exists(&self.rev_path(key)).await?)
    }

    /// Opens (creating if missing) and locks `<key>.s3dblock`, serializing
    /// access to this one key — across processes on this machine (see module
    /// doc), and across tasks within this one. A
    /// writer needs [`Backend::put_cas`]/[`Backend::delete`] to be the only
    /// one touching the key, a reader ([`Backend::get`] and friends) only needs
    /// to keep a writer from being mid-way through its own two-file update —
    /// concurrent readers don't conflict with each other, so they take the
    /// shared lock instead and never wait on one another.
    ///
    /// Waits for it without a thread: see [`locks`].
    async fn lock_key(&self, lock_path: &Path, mode: Mode) -> Result<KeyLock> {
        let turn = self.queues.turn(lock_path, mode).await?;
        self.create_lock(lock_path, turn).await
    }

    async fn create_lock(&self, lock_path: &Path, turn: Turn) -> Result<KeyLock> {
        if let Some(dir) = lock_path.parent() {
            let dir = dir.to_path_buf();
            let durable_dirs = self.durable_dirs.clone();
            in_one_step(move || durable_dirs.create(&dir)).await?;
        }
        let mut options = OpenOptions::new();
        options.create(true).truncate(false).read(true).write(true);
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let file = options
            .open(lock_path)
            .map_err(|e| path_error(e, lock_path, "opening"))?;
        lock_settled(turn, file, lock_path).await
    }

    /// Locks `key` for an operation that has nothing to do when it isn't
    /// there, which is what `None` means. Only an attempt to write may
    /// leave a lock file (and its directories) behind: they are never removed,
    /// so creating them here would let anyone probing for names grow the
    /// bucket, and would make reading need write access.
    async fn lock_existing(&self, key: &str, mode: Mode) -> Result<Option<KeyLock>> {
        if self.is_internal(key).await? {
            return Ok(None);
        }
        let lock_path = self.lock_path(key);
        let turn = self.queues.turn(&lock_path, mode).await?;
        let mut options = OpenOptions::new();
        match mode {
            Mode::Exclusive => options.read(true).write(true),
            Mode::Shared => options.read(true),
        };
        match options.open(&lock_path) {
            Ok(file) => lock_settled(turn, file, &lock_path).await.map(Some),
            // Every write creates the lock file first, so without one the key
            // was either never written or was copied here without it. Below
            // another key's file there is nothing either.
            Err(e) if is_absent(&e) => {
                if self.has_files(key).await? {
                    self.create_lock(&lock_path, turn).await.map(Some)
                } else {
                    Ok(None)
                }
            }
            Err(e) => Err(path_error(e, &lock_path, "opening")),
        }
    }

    /// The [`unnumbered_etag`] of what is stored at `key`, `None` if nothing is. For a
    /// key known to have no counter, with its lock held.
    async fn stored_unnumbered_etag(&self, key: &str) -> Result<Option<String>> {
        let path = self.data_path(key);
        // Not limited as a read is, or an object over the limit couldn't be replaced or deleted.
        match blocking::on_path(&path, |path| digest_of(File::open(path)?)).await {
            Ok(digest) => Ok(Some(unnumbered(&digest))),
            Err(e) if is_absent(&e) || e.kind() == std::io::ErrorKind::IsADirectory => Ok(None),
            Err(e) => Err(path_error(e, &path, "reading")),
        }
    }

    /// Stores what `fill` writes as the body of `key`, under `version`, and lets go of its
    /// lock.
    ///
    /// The counter goes first. Whatever ends the process in between, or fails, then leaves
    /// the old body under a new version, which only costs whoever read it a conflict. The
    /// other way round it would be the new body under the old version, and a writer who
    /// had read the old one would replace the new one without knowing.
    async fn store(
        &self,
        key: &str,
        fill: impl FnOnce(&mut File) -> std::io::Result<()> + Send + 'static,
        version: u64,
        lock_file: KeyLock,
    ) -> Result<()> {
        let data_path = self.data_path(key);
        let rev_path = self.rev_path(key);
        let staged = {
            let data_path = data_path.clone();
            // A step of its own, so that a dropped call stores nothing it was still copying:
            // the caller may go on to change the file that comes from.
            in_one_step(move || stage(&data_path, fill)).await?
        };
        let in_the_way = directory_in_the_way(key);
        in_one_step(move || {
            // Would only fail once the counter is there.
            if data_path.is_dir() {
                return Err(clash_for_good(in_the_way));
            }
            lock_file.change(|| {
                replace_file(&rev_path, version.to_string().as_bytes())?;
                put_in_place(staged, &data_path)
            })
        })
        .await
    }

    /// Removes a key's body and counter, body first (see [`Self::delete_cas`]), and lets go
    /// of its lock.
    async fn remove_files(&self, key: &str, lock_file: KeyLock) -> Result<()> {
        let data_path = self.data_path(key);
        let rev_path = self.rev_path(key);
        in_one_step(move || {
            lock_file.change(|| {
                remove_if_present(&data_path)?;
                remove_if_present(&rev_path)?;
                // Without this a power loss can bring a confirmed delete back.
                data_path.parent().map_or(Ok(()), fsync_dir)
            })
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
        let floor = match self.recorded_floor().await? {
            Some(floor) => floor,
            None => self.floor_from_the_rest().await?,
        };
        let root = self.root.clone();
        let lost = blocking::run(move || highest_lost(&root))
            .await
            .context("lost version scan panicked")??;
        Ok(floor.max(lost))
    }

    /// The highest version a delete in this bucket has recorded, `0` if none has, or
    /// `None` if that record is damaged. Every key created from now on gets a version
    /// above it.
    async fn recorded_floor(&self) -> Result<Option<u64>> {
        match read_rev(&self.rev_path(FLOOR_KEY)).await {
            Ok(floor) => Ok(Some(floor.unwrap_or(0)).filter(|floor| *floor <= MAX_VERSION)),
            Err(e) if is_corrupt(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// What stands in for a damaged floor. A deleted version was given by the clock
    /// before the floor was written with it, or counted on from another that was ahead
    /// of the clock. After those, all there is to go by is the versions still stored.
    async fn floor_from_the_rest(&self) -> Result<u64> {
        let root = self.root.clone();
        let highest = blocking::run(move || highest_counter(&root))
            .await
            .context("version counter scan panicked")??;
        let written = version_when_written(&self.rev_path(FLOOR_KEY)).await?;
        Ok(highest.max(written).max(clock_version()))
    }

    /// The version the next write of a key gets, `current` being the one it
    /// has now. The caller holds the key's exclusive lock, which is all the
    /// floor read needs: a delete of this same key can't be half recorded,
    /// and the floor file itself is only ever replaced whole.
    ///
    /// A `current` above [`MAX_VERSION`] is taken for lost. What it was before the damage
    /// is covered by [`Self::lost_version`] or, if it was ahead of the clock, the floor.
    ///
    /// The floor goes up with every version that is ahead of the clock, as they are after
    /// that was set back. Should this key lose its counter, neither the clock nor
    /// [`Self::lost_version`] would tell that it had them.
    async fn version_after(&self, key: &str, current: Option<u64>) -> Result<u64> {
        let previous = match current.filter(|version| *version <= MAX_VERSION) {
            Some(version) => version,
            None => {
                let floor = match self.recorded_floor().await? {
                    Some(floor) => floor,
                    // Stored, since finding it out again takes going through the whole
                    // bucket.
                    None => self.raise_floor(0).await?,
                };
                floor.max(self.lost_version(key).await?)
            }
        };
        let next = next_version(previous)?;
        if next > clock_version() {
            self.raise_floor(next).await?;
        }
        Ok(next)
    }

    /// A version no lower than the one that `key`, whose counter is lost or damaged, got
    /// from the clock, `0` if nothing of it is stored. Its files were written right after
    /// that, by the same clock.
    async fn lost_version(&self, key: &str) -> Result<u64> {
        let body = version_when_written(&self.data_path(key)).await?;
        let counter = version_when_written(&self.rev_path(key)).await?;
        Ok(body.max(counter))
    }

    /// Records `version`, one deleted or about to be stored, in the floor and returns
    /// what that is then. Runs before the counter is removed or written, so a crash in
    /// between leaves a floor that is too high, never too low. The floor has its own lock
    /// because different keys share it; always taken after a key's lock, never before one.
    ///
    /// A damaged floor is replaced: it is one for the whole bucket, where nothing could
    /// be created or deleted any more.
    async fn raise_floor(&self, version: u64) -> Result<u64> {
        let lock_file = self.lock_key(&self.lock_path(FLOOR_KEY), Mode::Exclusive).await?;
        let recorded = self.recorded_floor().await?;
        let floor = match recorded {
            Some(floor) => floor.max(version),
            None => {
                let floor = self.floor_from_the_rest().await?.max(version);
                tracing::warn!(target: "s3db::local::files", floor, "the record of the highest version deleted was damaged, it was made again from the rest of the bucket");
                floor
            }
        };
        if recorded != Some(floor) {
            let floor_path = self.rev_path(FLOOR_KEY);
            in_one_step(move || lock_file.change(|| replace_file(&floor_path, floor.to_string().as_bytes()))).await?;
        }
        Ok(floor)
    }

    /// [`Self::raise_floor`] with whatever version `key` has, or [`Self::lost_version`].
    /// An unreadable counter doesn't stop the delete, which is the only way to recover
    /// that key. One above [`MAX_VERSION`] would leave no version for the keys created later.
    async fn record_deleted_version(&self, key: &str) -> Result<()> {
        let version = match read_rev(&self.rev_path(key)).await {
            Ok(Some(version)) if version <= MAX_VERSION => version,
            Ok(_) => self.lost_version(key).await?,
            Err(e) => {
                tracing::warn!(target: "s3db::local::files", key = %crate::redact::key(key), cause = %crate::redact::cause(e.as_ref()), "deleting a key with an unreadable version counter");
                self.lost_version(key).await?
            }
        };
        if version > 0 {
            self.raise_floor(version).await?;
        }
        Ok(())
    }
}

/// The directories known to be durable, as seen by one backend: syncing the one above them
/// for every new key would cost another fsync each time.
#[derive(Debug, Clone, Default)]
struct DurableDirs(Arc<Mutex<HashSet<PathBuf>>>);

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

async fn exists(path: &Path) -> Result<bool> {
    Ok(metadata(path).await?.is_some())
}

/// Whether the body of a key is at `path`, and not the directory of others.
async fn holds_object(path: &Path) -> Result<bool> {
    Ok(metadata(path).await?.is_some_and(|found| !found.is_dir()))
}

/// Whether `error` says that nothing is at a path: no such name, or a file in
/// the place of one of its directories.
fn is_absent(error: &std::io::Error) -> bool {
    use std::io::ErrorKind::{NotADirectory, NotFound};
    matches!(error.kind(), NotFound | NotADirectory)
}

/// What is at `path`, `None` if nothing is, see [`is_absent`].
async fn metadata(path: &Path) -> Result<Option<std::fs::Metadata>> {
    match blocking::on_path(path, std::fs::metadata).await {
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
async fn read_rev(path: &Path) -> Result<Option<u64>> {
    let invalid = |error: anyhow::Error| {
        let error = error.context(format!("{}: invalid version counter", path.display()));
        ErrorKind::Corrupt.tag(error)
    };
    match blocking::on_path(path, |path| read_counter(&path)).await {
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
async fn version_when_written(path: &Path) -> Result<u64> {
    Ok(metadata(path).await?.map_or(0, |found| version_by_time_of(&found)))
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

/// Runs `change`, which has to own the lock it is made under, whole or not at all,
/// whatever becomes of the caller.
///
/// A job in [`blocking`] goes on after its future is dropped. Were the lock the future's,
/// dropping that would let go of it with the job still to come, and a file could be
/// removed that somebody else had just stored under the lock.
async fn in_one_step<T: Send + 'static>(change: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    blocking::run(change)
        .await
        .context("a change to the files didn't get to its end")?
}

/// Locks `file`, the one at `lock_path`, and makes sure that what is there of its key stays
/// there, whatever became of the last write.
async fn lock_settled(turn: Turn, file: File, lock_path: &Path) -> Result<KeyLock> {
    let lock_file = turn
        .lock(file)
        .await
        .with_context(|| format!("locking {}", lock_path.display()))?;
    if !lock_file.is_unsynced()? {
        return Ok(lock_file);
    }
    let lock_path = lock_path.to_path_buf();
    in_one_step(move || lock_file.settle(&lock_path).map(|()| lock_file)).await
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

    /// It refuses the second of them.
    fn max_list_bytes(&self) -> u64 {
        u64::MAX
    }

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
        validate_key(key)?;
        self.check_directory().await?;
        self.read_object(key, get_limit(self.max_get_bytes)).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        validate_key(key)?;
        self.check_directory().await?;
        let Some(lock_file) = self.lock_existing(key, Mode::Shared).await? else {
            crate::error::fail!(NotFound, "{key} doesn't exist in local storage");
        };
        let data_path = self.data_path(key);
        let key = key.to_string();
        let buf = blocking::run(move || {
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
        .context("reading a range panicked")??;
        drop(lock_file);
        Ok(buf)
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        validate_key(key)?;
        self.check_writable(key).await?;
        let lock_file = if expected_etag.is_none() {
            ensure_creatable(key)?;
            self.refuse_at_second_key(key).await?;
            let batch = crate::backend::finishing_batch();
            if let Some(batch) = &batch {
                self.refuse_displaced(key, batch).await?;
            }
            self.create_parents(key, batch.as_deref().unwrap_or_default()).await?;
            self.lock_key(&self.lock_path(key), Mode::Exclusive).await?
        } else {
            // Not there, so it doesn't have that version. Its directory must not
            // be created to find out: it could take the place of another key.
            match self.lock_existing(key, Mode::Exclusive).await? {
                Some(lock_file) => lock_file,
                None => return Ok(Cas::Conflict),
            }
        };
        let counter = read_rev(&self.rev_path(key)).await?;
        // A delete or a creation that died halfway leaves a counter with no body. `get`
        // reports that key as missing, so it has to be possible to create it.
        let current_etag = match counter {
            Some(version) => exists(&self.data_path(key)).await?.then(|| version.to_string()),
            None => self.stored_unnumbered_etag(key).await?,
        };
        if expected_etag != current_etag.as_deref() {
            return Ok(Cas::Conflict);
        }
        if let Some(batch) = crate::backend::committing() {
            self.reserve(&batch).await?;
        }
        let next = self.version_after(key, counter).await?;
        self.store(key, move |file| file.write_all(&body), next, lock_file)
            .await?;
        Ok(Cas::Ok)
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        validate_key(key)?;
        self.check_writable(key).await?;
        refuse_alias(key)?;
        let lock_file = match self.lock_existing(key, Mode::Exclusive).await {
            Ok(Some(f)) => f,
            Ok(None) => {
                return Ok(DeleteOutcome {
                    attempted: 1,
                    confirmed: 1,
                });
            }
            Err(e) => {
                tracing::warn!(target: "s3db::local::files", key = %crate::redact::key(key), cause = %crate::redact::cause(e.as_ref()), "couldn't delete key");
                return Ok(DeleteOutcome {
                    attempted: 1,
                    confirmed: 0,
                });
            }
        };
        if let Err(e) = self.record_deleted_version(key).await {
            tracing::warn!(target: "s3db::local::files", key = %crate::redact::key(key), cause = %crate::redact::cause(e.as_ref()), "couldn't record the version being deleted, key kept");
            return Ok(DeleteOutcome {
                attempted: 1,
                confirmed: 0,
            });
        }
        if let Err(e) = self.remove_files(key, lock_file).await {
            tracing::warn!(target: "s3db::local::files", key = %crate::redact::key(key), cause = %crate::redact::cause(e.as_ref()), "couldn't delete key");
            return Ok(DeleteOutcome {
                attempted: 1,
                confirmed: 0,
            });
        }
        Ok(DeleteOutcome {
            attempted: 1,
            confirmed: 1,
        })
    }

    /// Same exclusive lock as [`Self::put_cas`], so the version check and the
    /// removal are one step for every writer on this machine. Body before
    /// version, in [`Self::delete`]'s order: a crash between the two leaves a
    /// key [`Self::get`] already reports as missing.
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        validate_key(key)?;
        self.check_writable(key).await?;
        let Some(lock_file) = self.lock_existing(key, Mode::Exclusive).await? else {
            return Ok(Cas::Conflict);
        };
        let Some(current) = read_rev(&self.rev_path(key)).await? else {
            if self.stored_unnumbered_etag(key).await?.as_deref() != Some(expected_etag) {
                return Ok(Cas::Conflict);
            }
            self.record_deleted_version(key).await?;
            self.remove_files(key, lock_file).await?;
            return Ok(Cas::Ok);
        };
        if current.to_string() != expected_etag {
            return Ok(Cas::Conflict);
        }
        if !exists(&self.data_path(key)).await? {
            return Ok(Cas::Conflict);
        }
        self.record_deleted_version(key).await?;
        self.remove_files(key, lock_file).await?;
        Ok(Cas::Ok)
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
        self.scan(prefix, None, usize::MAX).await
    }

    /// Stops at the page's end: see `walk_dir`.
    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        // One key past the page proves that more remain.
        let cap = if limit == 0 { 0 } else { limit.saturating_add(1) };
        let mut entries = self.scan(prefix, after, cap).await?;
        let more = entries.len() > limit;
        entries.truncate(limit);
        let next_after = entries.last().filter(|_| more).map(|(key, _)| key.clone());
        Ok(ListPage { entries, next_after })
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        validate_key(key)?;
        self.check_writable(key).await?;
        ensure_creatable(key)?;
        self.create_parents(key, &[]).await?;
        let lock_file = self.lock_key(&self.lock_path(key), Mode::Exclusive).await?;
        let next = self.version_after(key, read_rev(&self.rev_path(key)).await?).await?;
        let mut source = File::open(source).with_context(|| format!("opening {}", source.display()))?;
        let copy = move |file: &mut File| std::io::copy(&mut source, file).map(|_| ());
        self.store(key, copy, next, lock_file).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        validate_key(key)?;
        self.check_directory().await?;
        let Some(lock_file) = self.lock_existing(key, Mode::Shared).await? else {
            crate::error::fail!(NotFound, "{key} doesn't exist in local storage");
        };
        let data_path = self.data_path(key);
        let mut source = match blocking::on_path(&data_path, File::open).await {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                crate::error::fail!(NotFound, "{key} doesn't exist in local storage")
            }
            Err(e) => return Err(e).with_context(|| format!("reading {}", data_path.display())),
        };
        // As in `get_stream_to`: the open handle keeps one version whole.
        drop(lock_file);
        let writing = || format!("writing {}", dest.display());
        // A missing destination directory has always been `NotFound` from this driver, and
        // callers may branch on it.
        let failed = |e: std::io::Error| {
            let missing = e.kind() == std::io::ErrorKind::NotFound;
            let error = anyhow::Error::new(e).context(writing());
            if missing { ErrorKind::NotFound.tag(error) } else { error }
        };
        let permissions = source
            .metadata()
            .with_context(|| format!("reading the permissions of {}", data_path.display()))?
            .permissions();
        let download = Download::begin(dest, Some(permissions)).await.map_err(failed)?;
        let mut file = download.file().map_err(failed)?;
        in_one_step(move || std::io::copy(&mut source, &mut file).context("copying the body"))
            .await
            .with_context(writing)?;
        download.finish().map_err(failed)
    }

    #[cfg(feature = "streaming")]
    async fn get_stream_to(&self, key: &str, dest: &mut (dyn tokio::io::AsyncWrite + Send + Unpin)) -> Result<()> {
        validate_key(key)?;
        self.check_directory().await?;
        let Some(lock_file) = self.lock_existing(key, Mode::Shared).await? else {
            crate::error::fail!(NotFound, "{key} doesn't exist in local storage");
        };
        let data_path = self.data_path(key);
        let file = match blocking::on_path(&data_path, File::open).await {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                crate::error::fail!(NotFound, "{key} doesn't exist in local storage")
            }
            Err(e) => return Err(e).with_context(|| format!("opening {}", data_path.display())),
        };
        // Not held while copying: `dest` goes at its consumer's pace, which
        // would block every writer of this key. A write replaces the file
        // rather than changing it, so the open handle keeps one version whole.
        drop(lock_file);
        blocking::copy_to(file, dest)
            .await
            .with_context(|| format!("passing on the body of {key}"))
    }
}

/// The error of a listing that comes to the file at `path`, whose name isn't UTF-8.
///
/// Under the name it would be shown as, a caller would read, delete or expire another key, or
/// none. Left out, it would be missing from backups and migrations without a sign, and
/// [`crate::key_rotation::forget_key`] could drop the key that it still needs.
fn unnameable(path: &Path) -> anyhow::Error {
    permanent(anyhow::anyhow!(
        "listing {path:?}: its name isn't UTF-8, so no key can name it, and a listing without it wouldn't be complete. \
         Rename the file, or move it out of the bucket"
    ))
}

fn relative_key(path: &Path, root: &Path) -> String {
    path.strip_prefix(root).unwrap_or(path).to_string_lossy().into_owned()
}

/// What one listing is after.
struct Scan<'a> {
    root: &'a Path,
    prefix: &'a str,
    /// Only keys sorting after this one.
    after: Option<&'a str>,
    /// How many keys are enough.
    cap: usize,
}

impl Scan<'_> {
    fn wants_key(&self, key: &[u8]) -> bool {
        key.starts_with(self.prefix.as_bytes()) && self.after.is_none_or(|after| key > after.as_bytes())
    }

    /// Whether some key starting with `below`, a directory's path and its `/`,
    /// could be wanted.
    fn wants_dir(&self, below: &[u8]) -> bool {
        let prefix = self.prefix.as_bytes();
        let is_ahead = |after: &str| below > after.as_bytes() || after.as_bytes().starts_with(below);
        (below.starts_with(prefix) || prefix.starts_with(below)) && self.after.is_none_or(is_ahead)
    }
}

/// Appends `(key, size)` for the objects under `dir` that `scan` wants, in key
/// order, until there are enough: no directory beyond that point, or wholly
/// behind the cursor, is read. Boxed because an async fn can't call itself
/// directly (the resulting future would have unbounded size).
fn walk_dir<'a>(
    dir: &'a Path,
    scan: &'a Scan<'a>,
    out: &'a mut Vec<(String, u64)>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
    use std::io::ErrorKind::{NotADirectory, NotFound};
    Box::pin(async move {
        if out.len() >= scan.cap {
            return Ok(());
        }
        let entries = blocking::on_path(dir, |dir| {
            let entries = match std::fs::read_dir(dir) {
                // No key has this directory's path in front of it.
                Err(e) if matches!(e.kind(), NotFound | NotADirectory) => return Ok(Vec::new()),
                entries => entries?,
            };
            entries
                .map(|entry| {
                    let entry = entry?;
                    Ok((entry.path(), entry.file_type()?))
                })
                .collect()
        });
        let entries = entries.await.with_context(|| format!("listing {}", dir.display()))?;
        let mut counters = HashSet::new();
        // A directory sorts by its path and a `/`, the start of every key in
        // it: that puts `a.json` before what is in `a/`, as in a flat namespace.
        let mut found = Vec::new();
        for (path, file_type) in entries {
            // In bytes: a name that isn't UTF-8 has to be told from the one it would be shown as.
            let mut key = path
                .strip_prefix(scan.root)
                .unwrap_or(&path)
                .as_os_str()
                .as_bytes()
                .to_vec();
            if file_type.is_dir() {
                key.push(b'/');
                let below = key;
                if scan.wants_dir(&below) {
                    found.push((below, true, path));
                }
                continue;
            }
            if let Some(counted) = key.strip_suffix(REV_SUFFIX.as_bytes()) {
                counters.insert(counted.to_vec());
            }
            if scan.wants_key(&key) {
                found.push((key, false, path));
            }
        }
        found.sort_unstable_by(|(a, ..), (b, ..)| a.cmp(b));
        let mut unsynced = false;
        for (key, is_dir, path) in found {
            if out.len() >= scan.cap {
                break;
            }
            if is_dir {
                walk_dir(&path, scan, out).await?;
                continue;
            }
            // An object an older version stored under a reserved name has a
            // counter, unlike a sidecar or a crashed write's temp file.
            let reserved = key == DB_FILENAME.as_bytes() || path.file_name().is_some_and(is_reserved_name);
            if reserved && !counters.contains(&key) {
                continue;
            }
            let key = String::from_utf8(key).map_err(|_| unnameable(&path))?;
            // Together, since most of the time goes in getting to a thread that may block.
            let (size, looks_unsynced) = blocking::run(move || {
                let size = std::fs::symlink_metadata(&path).map_or(0, |found| found.len());
                (size, locks::looks_unsynced(&with_suffix(&path, LOCK_SUFFIX)))
            })
            .await
            .context("checking a listed file panicked")?;
            unsynced |= looks_unsynced;
            out.push((key, size));
        }
        if unsynced {
            // After reading the directory, so that this covers every name found in it.
            let dir = dir.to_path_buf();
            in_one_step(move || {
                durable_dir::sync_if_possible(&dir).with_context(|| format!("syncing {}", dir.display()))
            })
            .await?;
        }
        Ok(())
    })
}

#[cfg(test)]
#[path = "../../tests/unit/local/files.rs"]
#[allow(deprecated)] // this is FilesBackend's own dedicated test file
mod tests;
