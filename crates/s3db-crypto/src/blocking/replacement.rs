//! A file written elsewhere and put at its destination once it is whole, which leaves what
//! was there alone until then: a download of `s3db`, and what `Cipher::seal_stream` and
//! `Cipher::open_stream` write.
//!
//! A job of this module's parent goes on after its future is dropped. Were the destination the
//! one opened or written, a call that timed out could still truncate or overwrite what a retry
//! had put there. So the body goes to a new file next to it, and the only thing that ever
//! touches the destination is a rename made from the future itself, which a dropped call
//! can't reach.
//!
//! What a rename can't replace is written to directly by [`Replacement::begin`], without any of
//! that: a pipe, a device, an open descriptor under its `/proc` name, a file that is a mount
//! point. [`Replacement::begin_whole`] refuses those.
//!
//! What the body is read from is never the destination, whatever name leads to it: writing
//! it would destroy what is being read, or the only copy of it. Nor is anything inside a
//! directory that the caller keeps out, see [`Tree`].
//!
//! The body is synced before it takes its name, and the directory after: a name that outlived
//! a power cut would otherwise lead to an empty file.

use super::files::create;
use super::tree::Tree;
use super::{on_path, run_io};
use std::fs::{File, Metadata, Permissions};
use std::io::{self, ErrorKind};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempPath;

const PREFIX: &str = ".s3db-download-";
/// As many links as Linux follows in one path.
const MAX_LINKS: usize = 40;

/// Which file a handle or a path leads to: the same for every name it has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileId(u64, u64);

impl FileId {
    pub fn of(found: &Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        FileId(found.dev(), found.ino())
    }

    /// An [`ErrorKind::InvalidInput`] if `found` is this file.
    fn keep_from(self, found: &Metadata) -> io::Result<()> {
        if Self::of(found) == self {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "the destination is the file being read, by this name or another",
            ));
        }
        Ok(())
    }
}

pub struct Replacement {
    file: File,
    /// `None` when writing straight to a destination that a rename can't replace.
    staged: Option<Staged>,
    /// The file being replaced, as it was found.
    replaced: Option<Metadata>,
    /// What `finish` gives the file. Until then only its owner has access.
    permissions: Option<Permissions>,
}

/// The new file, in the order in which they are dropped: the path of `temp` goes through `dir`.
struct Staged {
    temp: TempPath,
    /// What `temp` replaces.
    target: PathBuf,
    /// Held so that the paths above keep leading to the directory that was looked at, and to
    /// sync it.
    dir: File,
}

impl Replacement {
    /// `permissions` are those the finished file gets instead of the ones it would
    /// otherwise have. They are asked for here because the new file must never be open to
    /// more than the finished one: the body is in it long before it is finished, and stays
    /// there if the process is killed.
    ///
    /// `source` is the file the body comes from, if it comes from one: a `dest` that leads
    /// to it is an [`ErrorKind::InvalidInput`], with nothing written.
    ///
    /// A file system that can't sync the directory of `dest` is an [`ErrorKind::Unsupported`].
    pub async fn begin(dest: &Path, permissions: Option<Permissions>, source: Option<FileId>) -> io::Result<Self> {
        Self::open(dest, permissions, source, None).await
    }

    /// [`Self::begin`] for a `dest` that must not be inside the directory `root` either, by any
    /// name that leads there: an [`ErrorKind::InvalidInput`], with nothing written.
    pub async fn begin_outside(
        dest: &Path,
        permissions: Option<Permissions>,
        source: Option<FileId>,
        root: &Path,
    ) -> io::Result<Self> {
        let tree = on_path(root, |root| Tree::of(&root)).await?;
        Self::open(dest, permissions, source, Some(Arc::new(tree))).await
    }

    async fn open(
        dest: &Path,
        permissions: Option<Permissions>,
        source: Option<FileId>,
        tree: Option<Arc<Tree>>,
    ) -> io::Result<Self> {
        let (wanted, kept) = (permissions.clone(), tree.clone());
        match on_path(dest, move |dest| Self::staged(&dest, wanted, source, kept.as_deref())).await? {
            Some(staged) => Ok(staged),
            None => Self::straight_to(dest, permissions, source, tree).await,
        }
    }

    /// [`Self::begin`] for what must not be found in part at `dest`: where only writing to
    /// `dest` itself would do, it is an [`ErrorKind::InvalidInput`] and nothing is written.
    pub async fn begin_whole(dest: &Path, source: FileId) -> io::Result<Self> {
        on_path(dest, move |dest| Self::staged(&dest, None, Some(source), None))
            .await?
            .ok_or_else(|| {
                io::Error::new(
                    ErrorKind::InvalidInput,
                    "can't be replaced as a whole: not a regular file, an open descriptor by name or a mount point",
                )
            })
    }

    /// `None` if `dest` can only be written to itself. Blocks.
    fn staged(
        dest: &Path,
        permissions: Option<Permissions>,
        source: Option<FileId>,
        tree: Option<&Tree>,
    ) -> io::Result<Option<Self>> {
        if let Some(tree) = tree {
            tree.keep_name_out(dest)?;
        }
        let Some(target) = follow_links(dest) else {
            return Ok(None);
        };
        // Also before what is written in place: a mount point in the directory shows as an
        // object of it, wherever it is mounted from.
        let kept_out = match tree {
            Some(tree) => {
                tree.keep_name_out(&target)?;
                let dir = File::open(directory_of(&target))?;
                tree.keep_dir_out(&dir)?;
                Some(dir)
            }
            None => None,
        };
        // Before looking at `target`: a file that another download puts there in between is
        // then taken for what it is, and not for one that only `dest` leads to.
        let reachable = target != dest && std::fs::metadata(dest).is_ok();
        let found = match std::fs::metadata(&target) {
            Ok(found) => Some(found),
            Err(e) if e.kind() == ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        if let (Some(source), Some(found)) = (source, &found) {
            source.keep_from(found)?;
        }
        match &found {
            // The text of a link wasn't where it leads, as in a procfs mounted elsewhere.
            None if reachable => return Ok(None),
            None => {}
            Some(found) if !found.is_file() => return Ok(None),
            Some(_) => {
                // A rename would replace a file that its owner made read-only.
                let old = std::fs::OpenOptions::new().write(true).open(&target)?;
                if is_mount_point(&old, &target) {
                    return Ok(None);
                }
            }
        }
        // A name that ends in `..` is left for the kernel to turn down.
        let Some(name) = target.file_name() else {
            return Ok(None);
        };
        let dir = match kept_out {
            Some(dir) => dir,
            None => File::open(directory_of(&target))?,
        };
        // Now, while there is nothing to undo: nothing could be confirmed where this fails.
        sync_dir(&dir)?;
        // The directory that was looked at, whatever its path leads to by now.
        let within = through(&dir, directory_of(&target), tree.is_some())?;
        let target = within.join(name);
        let mut builder = tempfile::Builder::new();
        builder.prefix(PREFIX);
        // What creating the destination itself would give, under the umask. Otherwise it is
        // left at `tempfile`'s owner only: a mode taken back after creation is too late for
        // whoever opened the file in between.
        if found.is_none() && permissions.is_none() {
            builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o666));
        }
        let (file, temp) = builder.tempfile_in(&within)?.into_parts();
        if let Some(found) = &found {
            // First, or what the mode gives the old file's group would go to this process's.
            keep_group(&file, found)?;
            if permissions.is_none() {
                file.set_permissions(found.permissions())?;
            }
        }
        Ok(Some(Replacement {
            file,
            staged: Some(Staged { temp, target, dir }),
            replaced: found,
            permissions,
        }))
    }

    /// Opens `dest` itself, so that it is the kernel that finds where it leads. A dropped
    /// call may still truncate it or go on writing, and a failed one leaves part of a body.
    async fn straight_to(
        dest: &Path,
        permissions: Option<Permissions>,
        source: Option<FileId>,
        tree: Option<Arc<Tree>>,
    ) -> io::Result<Self> {
        // Emptied only once it is known not to be the source: by what was opened, as the
        // name may lead elsewhere by now.
        let file = create(dest, move |file, found| {
            source.map_or(Ok(()), |source| source.keep_from(found))?;
            tree.as_ref().map_or(Ok(()), |tree| tree.keep_file_out(file, found))
        })
        .await?;
        // Before the body is in it. Those of a pipe or a device aren't the object's to set.
        if let Some(permissions) = permissions
            && file.metadata()?.is_file()
        {
            file.set_permissions(permissions)?;
        }
        Ok(Replacement {
            file,
            staged: None,
            replaced: None,
            permissions: None,
        })
    }

    /// A handle to write the body with. Unless [`Self::is_staged`], only by [`super::FileWriter`],
    /// since it may be a pipe that is full for as long as its reader likes. What it writes after this is dropped goes to a
    /// file that no longer has a name.
    pub fn file(&self) -> io::Result<File> {
        self.file.try_clone()
    }

    /// Whether the destination hasn't been touched yet, so that dropping this leaves it as it was.
    pub fn is_staged(&self) -> bool {
        self.staged.is_some()
    }

    /// How long the body is by now.
    pub fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    /// Whether nothing has been written yet.
    pub fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }

    /// Puts the body at the destination, for good. Only once every write has landed.
    ///
    /// An error leaves a staged destination as it was, but for one: if its directory can't be
    /// synced after the rename, the whole body is there and a power cut may still bring back
    /// what was there before. The error says so.
    pub async fn finish(self) -> io::Result<()> {
        let file = self.file;
        let Some(staged) = self.staged else {
            // In place, what was there is gone already. A pipe or a character device has
            // nothing to sync.
            return run_io(move || {
                use std::os::unix::fs::FileTypeExt;
                let kind = file.metadata()?.file_type();
                if kind.is_file() || kind.is_block_device() {
                    file.sync_all()?;
                }
                Ok(())
            })
            .await;
        };
        let (permissions, replaced) = (self.permissions, self.replaced);
        run_io(move || {
            if let Some(permissions) = permissions {
                file.set_permissions(permissions)?;
            }
            // After the permissions, which only the owner may change.
            if let Some(replaced) = &replaced {
                keep_owner(&file, replaced)?;
            }
            file.sync_all()
        })
        .await?;
        // From the future itself: a call that was dropped meanwhile never gets here.
        staged.temp.persist(&staged.target).map_err(|e| e.error)?;
        let dir = staged.dir;
        run_io(move || sync_dir(&dir)).await.map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("the new file is at the destination, but a power cut may undo that: {e}"),
            )
        })
    }
}

/// Makes the names in `dir` durable.
fn sync_dir(dir: &File) -> io::Result<()> {
    dir.sync_all().map_err(|e| match e.kind() {
        // What a file system says that syncs no directory, as SMB shares do.
        ErrorKind::InvalidInput | ErrorKind::Unsupported => io::Error::new(
            ErrorKind::Unsupported,
            "the file system of the destination refuses to sync a directory, so a power cut could take away \
             what is written there",
        ),
        _ => e,
    })
}

/// A path to the open `dir` that no change of `path` turns elsewhere. Without `/proc` there
/// is only `path`, which `must` not do where a directory is kept out.
fn through(dir: &File, path: &Path, must: bool) -> io::Result<PathBuf> {
    let open = PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd()));
    let id = FileId::of(&dir.metadata()?);
    if std::fs::metadata(&open).is_ok_and(|found| FileId::of(&found) == id) {
        Ok(open)
    } else if must {
        Err(io::Error::new(
            ErrorKind::Unsupported,
            "/proc isn't there to hold on to the directory of the destination",
        ))
    } else {
        Ok(path.to_path_buf())
    }
}

/// Gives `file` the group of `old`, as far as this process may.
fn keep_group(file: &File, old: &Metadata) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt, fchown};
    // Some file systems refuse any change of it.
    if file.metadata()?.gid() != old.gid() {
        let _ = fchown(file, None, Some(old.gid()));
    }
    Ok(())
}

/// Gives `file` the owner and group of `old`, which writing into `old` would have left
/// alone, as far as this process may. Where it may not, the download still goes ahead.
fn keep_owner(file: &File, old: &Metadata) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt, fchown};
    let owners = |of: &Metadata| (of.uid(), of.gid());
    // Only what differs: some file systems refuse any change of these.
    if owners(&file.metadata()?) == owners(old) {
        return Ok(());
    }
    // Only a privileged process may give a file away, but its owner may move it to a group
    // that it belongs to.
    if fchown(file, Some(old.uid()), Some(old.gid())).is_err() {
        let _ = fchown(file, None, Some(old.gid()));
    }
    let new = file.metadata()?;
    // Set-id bits must not come to stand for somebody else than they did.
    if owners(&new) != owners(old) && new.mode() & 0o6000 != 0 {
        file.set_permissions(Permissions::from_mode(new.mode() & 0o1777))?;
    }
    Ok(())
}

fn directory_of(path: &Path) -> &Path {
    match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    }
}

/// Where writing to `path` would end up, also through a link to a file that isn't there:
/// the link stays and what it points to is replaced. `None` if it goes through the name of
/// an open descriptor, which only the kernel can follow.
fn follow_links(path: &Path) -> Option<PathBuf> {
    let mut target = path.to_path_buf();
    for _ in 0..MAX_LINKS {
        let Ok(found) = std::fs::symlink_metadata(&target) else {
            break;
        };
        if names_a_descriptor(&target, &found) {
            return None;
        }
        let Ok(link) = std::fs::read_link(&target) else {
            break;
        };
        target = target.parent().unwrap_or(Path::new("")).join(link);
    }
    Some(target)
}

/// The text of a link in procfs only describes what it leads to: `pipe:[7]`, or a path with
/// ` (deleted)` after it. Even where it is the path of a file, whoever gave the descriptor
/// goes on using that file and not one that takes its name.
fn names_a_descriptor(_path: &Path, found: &Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    // By device, as `/dev/fd/7` gets there without `/proc` in it. `self` because it is
    // missing where `/proc` is just a directory, on the same device as other files.
    std::fs::symlink_metadata("/proc/self").is_ok_and(|procfs| procfs.is_symlink() && procfs.dev() == found.dev())
}

/// Whether `file`, open from `path`, is mounted there by itself, as containers do with a
/// single file: the kernel refuses to rename over it. `false` where that can't be told.
fn is_mount_point(file: &File, path: &Path) -> bool {
    let mount_of = |file: &File| {
        let info = std::fs::read_to_string(format!("/proc/self/fdinfo/{}", file.as_raw_fd())).ok()?;
        let id = info.lines().find_map(|line| line.strip_prefix("mnt_id:"))?;
        id.trim().parse::<u64>().ok()
    };
    // Not by device: a file can be mounted over another one of its own file system.
    let dir = File::open(directory_of(path)).ok();
    match (mount_of(file), dir.as_ref().and_then(mount_of)) {
        (Some(file), Some(dir)) => file != dir,
        _ => false,
    }
}
