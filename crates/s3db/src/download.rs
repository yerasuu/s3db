//! A download into a file that leaves it alone until the whole object is there.
//!
//! A `tokio::fs` call goes on after its future is dropped. Were the destination the one
//! opened or written, a call that timed out could still truncate or overwrite what a retry
//! had put there. So the body goes to a new file next to it, and the only thing that ever
//! touches the destination is a rename made from the future itself, which a dropped call
//! can't reach.

use std::fs::{File, Metadata, Permissions};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use tempfile::TempPath;

const PREFIX: &str = ".s3db-download-";
/// As many links as Linux follows in one path.
const MAX_LINKS: usize = 40;

pub(crate) struct Download {
    file: File,
    /// The new file and what it replaces. `None` when writing straight to a destination
    /// that isn't a regular file.
    staged: Option<(TempPath, PathBuf)>,
    /// The file being replaced, as it was found.
    replaced: Option<Metadata>,
    /// What `finish` gives the file. Until then only its owner has access.
    permissions: Option<Permissions>,
}

impl Download {
    /// `permissions` are those the finished file gets instead of the ones it would
    /// otherwise have. They are asked for here because the new file must never be open to
    /// more than the finished one: the body is in it long before it is finished, and stays
    /// there if the process is killed.
    pub(crate) async fn begin(dest: &Path, permissions: Option<Permissions>) -> io::Result<Self> {
        let target = follow_links(dest);
        let found = match std::fs::metadata(&target) {
            Ok(found) => Some(found),
            Err(e) if e.kind() == ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        if found.as_ref().is_some_and(|found| !found.is_file()) {
            // A pipe or a device can't be replaced. Opening one can block, hence `tokio`.
            let file = tokio::fs::File::create(&target).await?.into_std().await;
            return Ok(Download {
                file,
                staged: None,
                replaced: None,
                permissions: None,
            });
        }
        if found.is_some() {
            // A rename would replace a file that its owner made read-only.
            std::fs::OpenOptions::new().write(true).open(&target)?;
        }
        let dir = match target.parent() {
            Some(dir) if !dir.as_os_str().is_empty() => dir,
            _ => Path::new("."),
        };
        let mut builder = tempfile::Builder::new();
        builder.prefix(PREFIX);
        // What creating the destination itself would give, under the umask. Otherwise it is
        // left at `tempfile`'s owner only: a mode taken back after creation is too late for
        // whoever opened the file in between.
        #[cfg(unix)]
        if found.is_none() && permissions.is_none() {
            builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o666));
        }
        let (file, temp) = builder.tempfile_in(dir)?.into_parts();
        if let Some(found) = &found {
            // First, or what the mode gives the old file's group would go to this process's.
            keep_group(&file, found)?;
            if permissions.is_none() {
                file.set_permissions(found.permissions())?;
            }
        }
        Ok(Download {
            file,
            staged: Some((temp, target)),
            replaced: found,
            permissions,
        })
    }

    /// A handle to write the body with. What it writes after this is dropped goes to a
    /// file that no longer has a name.
    pub(crate) fn file(&self) -> io::Result<File> {
        self.file.try_clone()
    }

    /// Puts the body at the destination. Only once every write has landed.
    pub(crate) fn finish(self) -> io::Result<()> {
        let Some((temp, target)) = self.staged else {
            return Ok(());
        };
        if let Some(permissions) = self.permissions {
            self.file.set_permissions(permissions)?;
        }
        // After the permissions, which only the owner may change.
        if let Some(replaced) = &self.replaced {
            keep_owner(&self.file, replaced)?;
        }
        drop(self.file);
        temp.persist(target).map_err(|e| e.error)
    }
}

/// Gives `file` the group of `old`, as far as this process may.
#[cfg(unix)]
fn keep_group(file: &File, old: &Metadata) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt, fchown};
    // Some file systems refuse any change of it.
    if file.metadata()?.gid() != old.gid() {
        let _ = fchown(file, None, Some(old.gid()));
    }
    Ok(())
}

#[cfg(not(unix))]
fn keep_group(_file: &File, _old: &Metadata) -> io::Result<()> {
    Ok(())
}

/// Gives `file` the owner and group of `old`, which writing into `old` would have left
/// alone, as far as this process may. Where it may not, the download still goes ahead.
#[cfg(unix)]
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

#[cfg(not(unix))]
fn keep_owner(_file: &File, _old: &Metadata) -> io::Result<()> {
    Ok(())
}

/// Where writing to `path` would end up, also through a link to a file that isn't there:
/// the link stays and what it points to is replaced.
fn follow_links(path: &Path) -> PathBuf {
    let mut target = path.to_path_buf();
    for _ in 0..MAX_LINKS {
        let Ok(link) = std::fs::read_link(&target) else {
            break;
        };
        target = target.parent().unwrap_or(Path::new("")).join(link);
    }
    target
}
