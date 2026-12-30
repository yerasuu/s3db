//! The directories that the process keeps data in, which no destination may be in: the bucket of a
//! local store, where any file is an object, its counter, a lock or the database; a spool, with the
//! writes not sent yet; a cache. And the files of a log.
//!
//! One list for the whole process, as a download of any store can reach the data of another, and so
//! can what `Cipher` writes, which knows of no store. What another process keeps isn't in it.
//!
//! Nothing here goes by the text of a path alone. Other names lead into the same directory:
//! symlinks, `..`, a bind mount of it or of something below it. So a directory is asked what
//! it is, and each of those above it, and the mount table says which part of which file
//! system each mount shows. All of it blocks.

use std::collections::BTreeSet;
use std::ffi::{OsStr, OsString};
use std::fs::{self, File, Metadata};
use std::io::{self, ErrorKind};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use super::FileId;

/// How much of a directory is the library's.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reach {
    /// All that is below it.
    Below,
    /// The file of this name in it, and those named after it with a `.` and more: a log and what
    /// goes with it, in a directory that is the caller's and may hold anything else.
    Named(OsString),
}

/// Whether `name` is `file` or one of those that go with it.
fn goes_with(name: Option<&OsStr>, file: &OsStr) -> bool {
    name.and_then(|name| name.as_encoded_bytes().strip_prefix(file.as_encoded_bytes()))
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(b"."))
}

/// Never shortened: what a store leaves behind it, unsent writes and unflushed rows, is data
/// after the store is gone.
static KEPT: Mutex<BTreeSet<(PathBuf, Reach)>> = Mutex::new(BTreeSet::new());

/// From now on no destination of this process may be in `dir`, which need not exist yet.
pub fn keep_out(dir: &Path, reach: Reach) {
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    let mut kept = KEPT.lock().unwrap_or_else(PoisonError::into_inner);
    // Both: a store goes on using a relative path wherever the process moves to, and the files
    // it left behind stay where they are.
    if let Ok(absolute) = std::path::absolute(dir) {
        kept.insert((absolute, reach.clone()));
    }
    kept.insert((dir.to_path_buf(), reach));
}

/// A directory of a file system, whatever it is mounted as.
struct Place {
    device: Vec<u8>,
    path: PathBuf,
}

/// What of a file system is kept.
enum Covers {
    /// The place and all below it.
    Below,
    /// The files of [`Reach::Named`] in the place.
    Named(OsString),
    /// A single file, mounted under one of those names.
    Itself,
}

struct Mount {
    id: u64,
    /// What of the file system it shows.
    shows: Place,
    at: PathBuf,
}

/// The directories of [`keep_out`], as they are now.
pub struct Trees {
    roots: Vec<(FileId, Reach)>,
    /// The directories themselves and whatever is mounted in them.
    places: Vec<(Place, Covers)>,
}

fn inside() -> io::Error {
    io::Error::new(
        ErrorKind::InvalidInput,
        "the destination is inside a directory that s3db keeps data in",
    )
}

fn untold(why: &str) -> io::Error {
    io::Error::new(
        ErrorKind::InvalidInput,
        format!("the destination may be inside a directory that s3db keeps data in: {why}"),
    )
}

impl Trees {
    /// `None` if the process keeps no directory that is there.
    pub fn current() -> io::Result<Option<Self>> {
        let kept: Vec<(PathBuf, Reach)> = KEPT
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .cloned()
            .collect();
        if kept.is_empty() {
            return Ok(None);
        }
        let mounts = mounts()?;
        let mut trees = Trees {
            roots: Vec::new(),
            places: Vec::new(),
        };
        for (dir, reach) in kept {
            // One that can't be looked into may hold anything: nothing is written then.
            trees
                .add(&dir, reach, &mounts)
                .map_err(|e| untold(&format!("one of those can't be looked at: {e}")))?;
        }
        Ok((!trees.roots.is_empty()).then_some(trees))
    }

    fn add(&mut self, root: &Path, reach: Reach, mounts: &[Mount]) -> io::Result<()> {
        // Looked at first, as opening a pipe would wait for its other end. Without a directory
        // there is nothing to be inside of.
        match fs::metadata(root) {
            Ok(found) if found.is_dir() => {}
            Ok(_) => return Ok(()),
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => return Ok(()),
            Err(e) => return Err(e),
        }
        let dir = match File::open(root) {
            Ok(dir) => dir,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        let found = dir.metadata()?;
        // Removed by now.
        if found.nlink() == 0 {
            return Ok(());
        }
        let path = path_of(&dir)?;
        let covers = match &reach {
            Reach::Below => Covers::Below,
            Reach::Named(file) => Covers::Named(file.clone()),
        };
        self.places.push((place_of(mounts, &dir, &path)?, covers));
        for mount in mounts.iter().filter(|mount| mount.at != path) {
            let covers = match &reach {
                Reach::Below if mount.at.starts_with(&path) => Covers::Below,
                Reach::Named(file) if mount.at.parent() == Some(&path) && goes_with(mount.at.file_name(), file) => {
                    Covers::Itself
                }
                _ => continue,
            };
            let shows = Place {
                device: mount.shows.device.clone(),
                path: mount.shows.path.clone(),
            };
            self.places.push((shows, covers));
        }
        self.roots.push((FileId::of(&found), reach));
        Ok(())
    }

    /// Whether `found`, a directory `depth` levels above a destination called `name`, is one
    /// that keeps it.
    fn keeps(&self, found: &Metadata, depth: usize, name: Option<&OsStr>) -> bool {
        let found = FileId::of(found);
        self.roots.iter().any(|(root, reach)| {
            *root == found
                && match reach {
                    Reach::Below => true,
                    Reach::Named(file) => depth == 0 && goes_with(name, file),
                }
        })
    }

    /// Refuses a `dest` that is named through one of the directories, also where a link in it
    /// leads out: what is read by that name would be written over.
    pub fn keep_name_out(&self, dest: &Path) -> io::Result<()> {
        for (depth, above) in dest.ancestors().skip(1).enumerate() {
            let rest = dest.strip_prefix(above).unwrap_or(dest);
            // After a `..` the name no longer says where it is. The directory it opens does.
            if rest.components().any(|part| part == Component::ParentDir) {
                continue;
            }
            let above = if above.as_os_str().is_empty() {
                Path::new(".")
            } else {
                above
            };
            if fs::metadata(above).is_ok_and(|found| self.keeps(&found, depth, dest.file_name())) {
                return Err(inside());
            }
        }
        Ok(())
    }

    /// Refuses a destination called `name` in the open `dir`.
    pub fn keep_dir_out(&self, dir: &File, name: Option<&OsStr>) -> io::Result<()> {
        // Up from what is open, which no renaming or relinking of its path changes.
        let mut above = PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd()));
        let mut found = dir.metadata()?;
        for depth in 0.. {
            if self.keeps(&found, depth, name) {
                return Err(inside());
            }
            above.push("..");
            let parent = fs::metadata(&above)?;
            // Only the top is its own parent.
            if FileId::of(&parent) == FileId::of(&found) {
                break;
            }
            found = parent;
        }
        // A bind mount of something below shows none of the directories up to this one.
        let mounts = mounts()?;
        let place = place_of(&mounts, dir, &path_of(dir)?)?;
        self.keep_place_out(&place, |kept, covers| match covers {
            Covers::Below => place.path.starts_with(kept),
            Covers::Named(file) => place.path == *kept && goes_with(name, file),
            Covers::Itself => false,
        })
    }

    /// Refuses a file that is about to be written in place, `found` of the open `file`.
    pub fn keep_file_out(&self, file: &File, found: &Metadata) -> io::Result<()> {
        // What isn't a regular file holds no object, and a file without a name is none.
        if !found.is_file() || found.nlink() == 0 {
            return Ok(());
        }
        if found.nlink() > 1 {
            return Err(untold("it has several names"));
        }
        let path = path_of(file)?;
        if !fs::metadata(&path).is_ok_and(|named| FileId::of(&named) == FileId::of(found)) {
            return Err(untold("where it is can't be told"));
        }
        let dir = path.parent().ok_or_else(|| untold("where it is can't be told"))?;
        self.keep_dir_out(&File::open(dir)?, path.file_name())?;
        // The file itself may be what is mounted.
        let place = place_of(&mounts()?, file, &path)?;
        self.keep_place_out(&place, |kept, covers| match covers {
            Covers::Below => place.path.starts_with(kept),
            Covers::Named(file) => place.path.parent() == Some(kept) && goes_with(place.path.file_name(), file),
            Covers::Itself => place.path == *kept,
        })
    }

    fn keep_place_out(&self, place: &Place, holds: impl Fn(&PathBuf, &Covers) -> bool) -> io::Result<()> {
        let held = |(kept, covers): &(Place, Covers)| kept.device == place.device && holds(&kept.path, covers);
        if self.places.iter().any(held) {
            return Err(inside());
        }
        Ok(())
    }
}

/// Where the kernel says that `file` is by now.
fn path_of(file: &File) -> io::Result<PathBuf> {
    fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

/// The place of the open `file`, which is at `path`.
fn place_of(mounts: &[Mount], file: &File, path: &Path) -> io::Result<Place> {
    let info = fs::read_to_string(format!("/proc/self/fdinfo/{}", file.as_raw_fd()))?;
    let mount = info
        .lines()
        .find_map(|line| line.strip_prefix("mnt_id:")?.trim().parse::<u64>().ok())
        .and_then(|id| mounts.iter().find(|mount| mount.id == id))
        .ok_or_else(|| untold("its mount isn't known"))?;
    let below = path
        .strip_prefix(&mount.at)
        .map_err(|_| untold("where it is can't be told"))?;
    Ok(Place {
        device: mount.shows.device.clone(),
        path: mount.shows.path.join(below),
    })
}

fn mounts() -> io::Result<Vec<Mount>> {
    let table = fs::read("/proc/self/mountinfo")?;
    let mount = |line: &[u8]| {
        let mut fields = line.split(|&byte| byte == b' ');
        let id = std::str::from_utf8(fields.next()?).ok()?.parse().ok()?;
        let device = fields.nth(1)?.to_vec();
        let (shown, at) = (unescape(fields.next()?), unescape(fields.next()?));
        Some(Mount {
            id,
            shows: Place { device, path: shown },
            at,
        })
    };
    Ok(table.split(|&byte| byte == b'\n').filter_map(mount).collect())
}

/// A path of the mount table, which has space, tab, newline and backslash as `\ooo`.
fn unescape(field: &[u8]) -> PathBuf {
    let mut bytes = Vec::with_capacity(field.len());
    let mut rest = field;
    while let Some((&first, tail)) = rest.split_first() {
        let octal = (first == b'\\')
            .then(|| tail.get(..3))
            .flatten()
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 8).ok());
        match octal {
            Some(byte) => {
                bytes.push(byte);
                rest = &tail[3..];
            }
            None => {
                bytes.push(first);
                rest = tail;
            }
        }
    }
    PathBuf::from(OsString::from_vec(bytes))
}
