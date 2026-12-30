//! A directory that no destination may be in: the bucket of a local store, where any file is
//! an object, its counter, a lock or the database.
//!
//! Nothing here goes by the text of a path alone. Other names lead into the same directory:
//! symlinks, `..`, a bind mount of it or of something below it. So a directory is asked what
//! it is, and each of those above it, and the mount table says which part of which file
//! system each mount shows. All of it blocks.

use std::ffi::OsString;
use std::fs::{self, File, Metadata};
use std::io::{self, ErrorKind};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};

use super::FileId;

/// A directory of a file system, whatever it is mounted as.
struct Place {
    device: Vec<u8>,
    path: PathBuf,
}

impl Place {
    fn holds(&self, other: &Place) -> bool {
        self.device == other.device && other.path.starts_with(&self.path)
    }
}

struct Mount {
    id: u64,
    /// What of the file system it shows.
    shows: Place,
    at: PathBuf,
}

pub struct Tree {
    root: FileId,
    /// The directory itself and whatever is mounted below it.
    places: Vec<Place>,
}

fn inside() -> io::Error {
    io::Error::new(
        ErrorKind::InvalidInput,
        "the destination is inside the bucket directory",
    )
}

fn untold(why: &str) -> io::Error {
    io::Error::new(
        ErrorKind::InvalidInput,
        format!("the destination may be inside the bucket directory: {why}"),
    )
}

impl Tree {
    pub fn of(root: &Path) -> io::Result<Self> {
        let dir = File::open(root)?;
        let found = dir.metadata()?;
        let mounts = mounts()?;
        let path = path_of(&dir)?;
        let mut places = vec![place_of(&mounts, &dir, &path)?];
        places.extend(
            mounts
                .into_iter()
                .filter(|mount| mount.at != path && mount.at.starts_with(&path))
                .map(|mount| mount.shows),
        );
        Ok(Tree {
            root: FileId::of(&found),
            places,
        })
    }

    /// Refuses a `dest` that is named through the directory, also where a link in it leads out:
    /// what is read by that name would be written over.
    pub fn keep_name_out(&self, dest: &Path) -> io::Result<()> {
        for above in dest.ancestors().skip(1) {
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
            if fs::metadata(above).is_ok_and(|found| FileId::of(&found) == self.root) {
                return Err(inside());
            }
        }
        Ok(())
    }

    /// Refuses a directory that is this one or is below it.
    pub fn keep_dir_out(&self, dir: &File) -> io::Result<()> {
        // Up from what is open, which no renaming or relinking of its path changes.
        let mut above = PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd()));
        let mut found = dir.metadata()?;
        loop {
            if FileId::of(&found) == self.root {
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
        self.keep_place_out(&place_of(&mounts, dir, &path_of(dir)?)?)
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
        self.keep_dir_out(&File::open(dir)?)?;
        // The file itself may be what is mounted.
        self.keep_place_out(&place_of(&mounts()?, file, &path)?)
    }

    fn keep_place_out(&self, place: &Place) -> io::Result<()> {
        if self.places.iter().any(|kept| kept.holds(place)) {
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
