//! What one job does under the locks of a `files` bucket, all of which are gone by its end: see
//! [`FilesBackend::attempt`](super::FilesBackend).

use super::locks::{self, Busy, KeyLock, Mode};
use super::{
    FLOOR_KEY, FLOOR_PATIENCE, Files, directory_in_the_way, fsync_dir, holds_object, is_absent, object_in_the_way,
    path_error, put_in_place, read_rev, refuse_links_below, remove_if_present, replace_file, stage,
};
use crate::backend::{clash, clash_for_good};
use crate::local::{MAX_VERSION, clock_version, next_version};
use crate::pulse::GivenUp;
use anyhow::{Context, Result};
use std::fs::{File, OpenOptions};
use std::ops::Deref;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// What one job does of a call, and where locks are taken. See [`FilesBackend::attempt`](super::FilesBackend::attempt).
pub(super) struct Attempt {
    pub(super) files: Arc<Files>,
    pub(super) given_up: GivenUp,
    /// Whether the call is first in line for the floor.
    pub(super) has_floor_turn: bool,
}

impl Deref for Attempt {
    type Target = Files;

    fn deref(&self) -> &Files {
        &self.files
    }
}

impl Attempt {
    /// Creates the directory of `key`, unless that takes the place of a key that
    /// a transaction other than `batch`'s has locked.
    ///
    /// Before the key's own lock is taken: that one is in the directory, and
    /// [`Self::raise_floor`] takes the floor's while holding a key's.
    pub(super) fn create_parents(&self, key: &str, batch: &[String]) -> Result<()> {
        let Some((parent, _)) = key.rsplit_once('/') else {
            return Ok(());
        };
        if self.is_directory(parent)? {
            return Ok(());
        }
        // Looking for the lock and creating the directory have to be one step
        // for `reserve`. The floor's lock because the bucket has no other.
        let _lock_file = self.lock_floor()?;
        self.refuse_locked_above(key, batch)?;
        if let Err(error) = self.durable_dirs.create(&self.data_path(parent)) {
            // Not a failure of the disk, and no retry helps while that object is there.
            for (end, _) in key.match_indices('/') {
                if holds_object(&self.data_path(&key[..end]))? {
                    return Err(clash(object_in_the_way(key, &key[..end])));
                }
            }
            return Err(error);
        }
        Ok(())
    }

    /// Makes sure that no other key takes the place of those of `batch` (sorted
    /// and locked), which is about to be committed, or fails if one has.
    ///
    /// Of two transactions that clash, the one with the lower key gives way to the
    /// lock of the other, unless it was here first and left its directory.
    pub(super) fn reserve(&self, batch: &[String]) -> Result<()> {
        // Whoever creates a directory after this has seen the locks of `batch`,
        // and what was created before is seen here.
        let _lock_file = self.lock_floor()?;
        for key in batch {
            self.refuse_no_room(key)?;
            self.refuse_clash(key, batch)?;
            self.refuse_locked_above(key, batch)?;
        }
        // Once all of them are known to fit: a directory is never removed.
        let mut parents = batch.iter().filter_map(|key| key.rsplit_once('/'));
        parents.try_for_each(|(parent, _)| self.durable_dirs.create(&self.data_path(parent)))
    }

    /// Locks `<key>.s3dblock`, creating it if missing, for the only one touching the key —
    /// across processes on this machine (see module doc), and across jobs within this one.
    pub(super) fn lock_key(&self, key: &str) -> Result<KeyLock> {
        let lock_path = self.lock_path(key);
        let file = self.create_lock(&lock_path)?;
        self.lock_settled(file, &lock_path, Mode::Exclusive)
    }

    fn create_lock(&self, lock_path: &Path) -> Result<File> {
        // Before anything is created, which a link would let happen outside the bucket.
        refuse_links_below(&self.root, lock_path)?;
        if let Some(dir) = lock_path.parent() {
            self.durable_dirs.create(dir)?;
        }
        let mut options = OpenOptions::new();
        options.create(true).truncate(false).read(true).write(true);
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        options.open(lock_path).map_err(|e| path_error(e, lock_path, "opening"))
    }

    /// Locks `key` for an operation that has nothing to do when it isn't
    /// there, which is what `None` means. Only an attempt to write may
    /// leave a lock file (and its directories) behind: they are never removed,
    /// so creating them here would let anyone probing for names grow the
    /// bucket, and would make reading need write access.
    ///
    /// A reader only needs to keep a writer from being mid-way through its own two-file
    /// update, so readers share the lock and never wait on one another.
    pub(super) fn lock_existing(&self, key: &str, mode: Mode) -> Result<Option<KeyLock>> {
        // Also where the answer would be that nothing is there, as behind a link to a disk
        // that isn't mounted.
        self.refuse_links(key)?;
        if self.is_internal(key)? {
            return Ok(None);
        }
        let lock_path = self.lock_path(key);
        let mut options = OpenOptions::new();
        match mode {
            Mode::Exclusive => options.read(true).write(true),
            Mode::Shared => options.read(true),
        };
        let file = match options.open(&lock_path) {
            Ok(file) => file,
            // Every write creates the lock file first, so without one the key
            // was either never written or was copied here without it. Below
            // another key's file there is nothing either.
            Err(e) if is_absent(&e) => {
                if !self.has_files(key)? {
                    return Ok(None);
                }
                self.create_lock(&lock_path)?
            }
            Err(e) => return Err(path_error(e, &lock_path, "opening")),
        };
        self.lock_settled(file, &lock_path, mode).map(Some)
    }

    /// The lock of the floor, which many keys share and nobody keeps for longer than a job: always taken after a key's,
    /// never before one. Who is in line for it waits a bit here, rather than do it all again for having come between two
    /// others.
    fn lock_floor(&self) -> Result<KeyLock> {
        let lock_path = self.lock_path(FLOOR_KEY);
        let file = self.create_lock(&lock_path)?;
        let patience = if self.has_floor_turn {
            FLOOR_PATIENCE
        } else {
            Duration::ZERO
        };
        let locked = locks::lock_within(patience, file, Mode::Exclusive);
        let lock = locked.with_context(|| format!("locking {}", lock_path.display()))?;
        self.settled(lock.ok_or(Busy::Floor)?, &lock_path)
    }

    /// Locks `file`, the one at `lock_path`.
    fn lock_settled(&self, file: File, lock_path: &Path, mode: Mode) -> Result<KeyLock> {
        let locked = locks::try_lock(file, mode).with_context(|| format!("locking {}", lock_path.display()))?;
        self.settled(locked.map_err(Busy::Key)?, lock_path)
    }

    /// Makes sure that what is there of the key of `lock` stays there, whatever became of the last write.
    fn settled(&self, lock: KeyLock, lock_path: &Path) -> Result<KeyLock> {
        self.given_up.refuse()?;
        if lock.is_unsynced()? {
            lock.settle(lock_path)?;
        }
        Ok(lock)
    }

    /// Stores what `fill` writes as the body of `key`, under `version`, and lets go of its
    /// lock.
    ///
    /// The counter goes first. Whatever ends the process in between, or fails, then leaves
    /// the old body under a new version, which only costs whoever read it a conflict. The
    /// other way round it would be the new body under the old version, and a writer who
    /// had read the old one would replace the new one without knowing.
    pub(super) fn store(
        &self,
        key: &str,
        fill: impl FnOnce(&mut File) -> std::io::Result<()>,
        version: u64,
        lock_file: KeyLock,
    ) -> Result<()> {
        let data_path = self.data_path(key);
        let staged = stage(&data_path, fill)?;
        // A dropped call stores nothing it was still copying: the caller may have gone on to
        // change the file that comes from.
        self.given_up.refuse()?;
        // Would only fail once the counter is there.
        if data_path.is_dir() {
            return Err(clash_for_good(directory_in_the_way(key)));
        }
        lock_file.change(|| {
            replace_file(&self.rev_path(key), version.to_string().as_bytes())?;
            put_in_place(staged, &data_path)
        })
    }

    /// Removes what is at `key` and lets go of its lock. The body goes before the counter: a crash
    /// between the two leaves a key that [`Backend::get`](crate::backend::Backend::get) already reports as missing.
    pub(super) fn remove(&self, key: &str, lock_file: KeyLock) -> Result<()> {
        self.record_deleted_version(key)
            .context("recording the version being deleted")?;
        let data_path = self.data_path(key);
        lock_file.change(|| {
            remove_if_present(&data_path)?;
            remove_if_present(&self.rev_path(key))?;
            // Without this a power loss can bring a confirmed delete back.
            data_path.parent().map_or(Ok(()), fsync_dir)
        })
    }

    /// The version the next write of a key gets, `current` being the one it
    /// has now. The caller holds the key's exclusive lock, which is all the
    /// floor read needs: a delete of this same key can't be half recorded,
    /// and the floor file itself is only ever replaced whole.
    ///
    /// A `current` above [`MAX_VERSION`] is taken for lost. What it was before the damage
    /// is covered by [`Files::lost_version`] or, if it was ahead of the clock, the floor.
    ///
    /// The floor goes up with every version that is ahead of the clock, as they are after
    /// that was set back. Should this key lose its counter, neither the clock nor
    /// [`Files::lost_version`] would tell that it had them.
    pub(super) fn version_after(&self, key: &str, current: Option<u64>) -> Result<u64> {
        let previous = match current.filter(|version| *version <= MAX_VERSION) {
            Some(version) => version,
            None => {
                let floor = match self.recorded_floor()? {
                    Some(floor) => floor,
                    // Stored, since finding it out again takes going through the whole
                    // bucket.
                    None => self.raise_floor(0)?,
                };
                floor.max(self.lost_version(key)?)
            }
        };
        let next = next_version(previous)?;
        if next > clock_version() {
            self.raise_floor(next)?;
        }
        Ok(next)
    }

    /// Records `version`, one deleted or about to be stored, in the floor and returns
    /// what that is then. Runs before the counter is removed or written, so a crash in
    /// between leaves a floor that is too high, never too low. The floor has its own lock
    /// because different keys share it; always taken after a key's lock, never before one.
    ///
    /// A damaged floor is replaced: it is one for the whole bucket, where nothing could
    /// be created or deleted any more.
    pub(super) fn raise_floor(&self, version: u64) -> Result<u64> {
        let lock_file = self.lock_floor()?;
        let recorded = self.recorded_floor()?;
        let floor = match recorded {
            Some(floor) => floor.max(version),
            None => {
                let floor = self.floor_from_the_rest()?.max(version);
                tracing::warn!(target: "s3db::local::files", floor, "the record of the highest version deleted was damaged, it was made again from the rest of the bucket");
                floor
            }
        };
        if recorded != Some(floor) {
            let floor_path = self.rev_path(FLOOR_KEY);
            lock_file.change(|| replace_file(&floor_path, floor.to_string().as_bytes()))?;
        }
        Ok(floor)
    }

    /// [`Self::raise_floor`] with whatever version `key` has, or [`Files::lost_version`].
    /// An unreadable counter doesn't stop the delete, which is the only way to recover
    /// that key. One above [`MAX_VERSION`] would leave no version for the keys created later.
    fn record_deleted_version(&self, key: &str) -> Result<()> {
        let version = match read_rev(&self.rev_path(key)) {
            Ok(Some(version)) if version <= MAX_VERSION => version,
            Ok(_) => self.lost_version(key)?,
            Err(e) => {
                tracing::warn!(target: "s3db::local::files", key = %crate::redact::key(key), cause = %crate::redact::cause(e.as_ref()), "deleting a key with an unreadable version counter");
                self.lost_version(key)?
            }
        };
        if version > 0 {
            self.raise_floor(version)?;
        }
        Ok(())
    }
}
