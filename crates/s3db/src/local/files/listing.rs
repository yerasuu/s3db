//! Lists what is under a prefix by going over its directories.
//!
//! A directory is read in no order, so all its names have to be looked at to find those that come
//! first. They aren't all kept: a pass over it takes the first ones that there is room for, and
//! another pass those after them. A page then takes no more memory in a directory with millions of
//! names, and a listing whole no more than its limit.

use super::{
    DB_FILENAME, FilesBackend, LOCK_SUFFIX, REV_SUFFIX, in_one_step, is_absent, is_reserved_name, link_in_bucket,
    locks, refuse_links_below, validate_key, with_suffix,
};
use crate::backend::permanent;
use crate::gathered::{Gathered, taken_by};
use crate::{blocking, durable_dir};
use anyhow::{Context, Result};
use std::collections::BinaryHeap;
use std::ffi::OsStr;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// How much memory the names that one pass over a directory takes may have, whatever else is
/// kept: some 30000 of 100 bytes. Another pass costs as much as the first one.
const PASS_BYTES: u64 = 4 * 1024 * 1024;

/// What one listing is after. In bytes: a name that isn't UTF-8 has to be told from the one that
/// it would be shown as.
struct Scan {
    root: PathBuf,
    prefix: Vec<u8>,
    /// Only keys sorting after this one.
    after: Option<Vec<u8>>,
}

/// One listing under way.
struct Walk {
    scan: Arc<Scan>,
    /// How many keys are enough.
    cap: usize,
    listed: Vec<(String, u64)>,
    /// What limits `listed`, unless `cap` does.
    gathered: Option<Gathered>,
    /// What the names take that the passes under way have still to get to.
    waiting: u64,
}

/// What one pass over a directory takes from it.
struct Pass {
    /// Sorted. Those of directories end in a `/`, which no other name can.
    names: Vec<Vec<u8>>,
    /// Whether there are others after them.
    has_more: bool,
    /// A symbolic link among what is wanted, which fails the listing.
    link: Option<PathBuf>,
}

impl FilesBackend {
    /// The first `limit` objects under `prefix` that sort after `after`, and one more if there are
    /// others.
    pub(super) async fn list_first(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, u64)>> {
        let cap = if limit == 0 { 0 } else { limit.saturating_add(1) };
        self.list(prefix, after, cap, None).await
    }

    /// Every object under `prefix`, or an error if their keys take more than `max_list_bytes`.
    pub(super) async fn list_all(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let gathered = Gathered::up_to(self.max_list_bytes, "the keys of a listing");
        self.list(prefix, None, usize::MAX, Some(gathered)).await
    }

    async fn list(
        &self,
        prefix: &str,
        after: Option<&str>,
        cap: usize,
        gathered: Option<Gathered>,
    ) -> Result<Vec<(String, u64)>> {
        validate_key(prefix)?;
        self.check_directory().await?;
        // A prefix is a plain string on every other engine, so `work/1` also
        // selects `work/10/...`: only what precedes its last `/` is a
        // directory, the rest is a filter over what is in there.
        let dir = prefix.rfind('/').map_or("", |end| &prefix[..=end]);
        // No key is listed with a `.` or empty directory in it, but the file system
        // reads through both, and would hand a stored file back under that spelling.
        let mut parts = dir.strip_suffix('/').into_iter().flat_map(|dir| dir.split('/'));
        if parts.any(|part| part == "." || part.is_empty()) {
            return Ok(Vec::new());
        }
        let mut walk = Walk {
            scan: Arc::new(Scan {
                root: self.files.root.clone(),
                prefix: prefix.as_bytes().to_vec(),
                after: after.map(|after| after.as_bytes().to_vec()),
            }),
            cap,
            listed: Vec::new(),
            gathered,
            waiting: 0,
        };
        // The walk refuses the links it comes to, but it starts below those of the prefix.
        let (root, start) = (self.files.root.clone(), self.files.root.join(dir));
        blocking::run(move || refuse_links_below(&root, &start))
            .await
            .context("symbolic link check task panicked")??;
        walk.go_into(dir.as_bytes().to_vec()).await?;
        Ok(walk.listed)
    }
}

impl Walk {
    fn is_full(&self) -> bool {
        self.listed.len() >= self.cap
    }

    /// How much memory the names of the next pass may take. With all that is left to the listing,
    /// one that is within its limit goes over nearly every directory once.
    fn room(&self) -> u64 {
        let left = self.gathered.as_ref().map_or(0, Gathered::left);
        left.saturating_sub(self.waiting).max(PASS_BYTES)
    }

    /// Lists the objects under `dir`, a path from the root that is empty or ends in `/`, in key
    /// order, until there are enough: no directory beyond that point, or wholly behind the cursor,
    /// is read. Boxed because an async fn can't call itself directly (the resulting future would
    /// have unbounded size).
    fn go_into(&mut self, dir: Vec<u8>) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move {
            let mut unsynced = false;
            let mut last = None;
            while !self.is_full() {
                let (scan, room) = (Arc::clone(&self.scan), self.room());
                let below = dir.clone();
                let pass = blocking::run_io(move || scan.pass(&below, last.as_deref(), room)).await;
                let Pass { names, has_more, link } =
                    pass.with_context(|| format!("listing {}", self.scan.path(&dir).display()))?;
                if let Some(link) = link {
                    return Err(link_in_bucket(&link));
                }
                last = names.last().filter(|_| has_more).cloned();
                self.waiting += names.iter().map(|name| taken_by(name)).sum::<u64>();
                for name in names {
                    if self.is_full() {
                        break;
                    }
                    self.waiting -= taken_by(&name);
                    if name.ends_with(b"/") {
                        self.go_into(name).await?;
                    } else {
                        unsynced |= self.list_object(name).await?;
                    }
                }
                if last.is_none() {
                    break;
                }
            }
            if unsynced {
                // After reading the directory, so that this covers every name found in it.
                let dir = self.scan.path(&dir);
                in_one_step(move || {
                    durable_dir::sync_if_possible(&dir).with_context(|| format!("syncing {}", dir.display()))
                })
                .await?;
            }
            Ok(())
        })
    }

    /// Adds the object at `key`. `true` if its last change may not have got to disk.
    async fn list_object(&mut self, key: Vec<u8>) -> Result<bool> {
        let path = self.scan.path(&key);
        let key = String::from_utf8(key).map_err(|_| unnameable(&path))?;
        if let Some(gathered) = &mut self.gathered {
            gathered.take(&key)?;
        }
        // Together, since most of the time goes in getting to a thread that may block.
        let (size, looks_unsynced) = blocking::run(move || {
            let size = std::fs::symlink_metadata(&path).map_or(0, |found| found.len());
            (size, locks::looks_unsynced(&with_suffix(&path, LOCK_SUFFIX)))
        })
        .await
        .context("checking a listed file panicked")?;
        self.listed.push((key, size));
        Ok(looks_unsynced)
    }
}

impl Scan {
    fn path(&self, name: &[u8]) -> PathBuf {
        self.root.join(OsStr::from_bytes(name))
    }

    fn wants_key(&self, key: &[u8]) -> bool {
        key.starts_with(&self.prefix) && self.after.as_deref().is_none_or(|after| key > after)
    }

    /// Whether some key starting with `below`, a directory's path and its `/`,
    /// could be wanted.
    fn wants_dir(&self, below: &[u8]) -> bool {
        (below.starts_with(&self.prefix) || self.prefix.starts_with(below))
            && self
                .after
                .as_deref()
                .is_none_or(|after| below > after || after.starts_with(below))
    }

    /// The first names in `dir` after `last` that may be, or have, objects that are wanted: as
    /// many as fit in `room`, and one at least.
    fn pass(&self, dir: &[u8], last: Option<&[u8]>, room: u64) -> io::Result<Pass> {
        use io::ErrorKind::{NotADirectory, NotFound};
        let mut names = BinaryHeap::new();
        let mut has_more = false;
        let mut link = None;
        let mut taken = 0;
        let mut keep = |name: Vec<u8>| {
            if last.is_some_and(|last| *name <= *last) {
                return;
            }
            taken += taken_by(&name);
            names.push(name);
            while taken > room && names.len() > 1 {
                taken -= names.pop().map_or(0, |name| taken_by(&name));
                has_more = true;
            }
        };
        let entries = match std::fs::read_dir(self.path(dir)) {
            // No key has this directory's path in front of it.
            Err(e) if matches!(e.kind(), NotFound | NotADirectory) => None,
            entries => Some(entries?),
        };
        for entry in entries.into_iter().flatten() {
            let entry = entry?;
            let mut name = [dir, entry.file_name().as_bytes()].concat();
            let file_type = entry.file_type()?;
            // Whether it leads to a directory can't be told where its target is away, so it
            // counts as one too.
            if file_type.is_symlink() && (self.wants_key(&name) || self.wants_dir(&[&name[..], b"/"].concat())) {
                link = Some(entry.path());
                continue;
            }
            if file_type.is_dir() {
                // A directory sorts by its path and a `/`, the start of every key in
                // it: that puts `a.json` before what is in `a/`, as in a flat namespace.
                name.push(b'/');
                if self.wants_dir(&name) {
                    keep(name);
                }
                continue;
            }
            // An object an older version stored under a reserved name has a
            // counter, unlike a sidecar or a crashed write's temp file.
            let counted = name.strip_suffix(REV_SUFFIX.as_bytes());
            if let Some(counted) = counted.filter(|key| is_own(key) && self.wants_key(key))
                && is_there(&self.path(counted))?
            {
                keep(counted.to_vec());
            }
            if self.wants_key(&name) && !is_own(&name) {
                keep(name);
            }
        }
        Ok(Pass {
            names: names.into_sorted_vec(),
            has_more,
            link,
        })
    }
}

/// Whether the engine has files of its own under a name such as that of `key`.
fn is_own(key: &[u8]) -> bool {
    key == DB_FILENAME.as_bytes()
        || Path::new(OsStr::from_bytes(key))
            .file_name()
            .is_some_and(is_reserved_name)
}

/// Whether something other than a directory is at `path`.
fn is_there(path: &Path) -> io::Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(found) => Ok(!found.is_dir()),
        Err(e) if is_absent(&e) => Ok(false),
        Err(e) => Err(e),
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
