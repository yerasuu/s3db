//! The `rejected` directory of a spool: writes that no sweep will deliver, each in a JSON
//! file of its own, waiting for a person. See the notes of [`super`].

use super::file::remove_half_made;
use super::{Claim, MIN_ORPHAN_AGE, OP_ID_LEN, SpooledBackend, WriteSpool};
use crate::blocking;
use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, VecDeque};
use std::fs::{File, Metadata};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Directory under the spool's root for the writes that no sweep will deliver.
const REJECTED_DIR: &str = "rejected";
const EXTENSION: &str = "json";
/// Around the random part of the name a file has until it is whole. Of this crate
/// alone, so that nothing a person or their editor left there is taken for one.
const UNFINISHED: (&str, &str) = (".s3db-rejected-", ".tmp");

/// How much of a file is enough to tell that it may be a write: more than what comes
/// before the body in one, as a key takes 1024 bytes at most, 6 for each if escaped.
const START_LEN: u64 = 8 * 1024;
/// What a file may have besides the body: far above what this crate writes, for whatever a person adds.
const MAX_FIELDS_LEN: u64 = 1024 * 1024;
/// How much of a file is in memory at a time while it is gone over.
const PART_LEN: usize = 64 * 1024;

/// A [`super::PendingWrite`] as it is set aside, for a person to read.
#[derive(Serialize, Deserialize)]
struct RejectedWrite {
    /// Whose write it is, if the backend can name its store. The name of the file says
    /// so too, but a person may change that.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    store: Option<String>,
    key: String,
    expected_etag: Option<String>,
    /// Base64.
    body: String,
    /// See [`super::PendingWrite::order`]: of several files for a key, which came later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    order: Option<u64>,
    /// Whatever a person added to the file, which isn't this crate's to drop.
    #[serde(flatten)]
    other: serde_json::Map<String, serde_json::Value>,
}

/// One file of the directory, as it was read.
pub(crate) struct RejectedFile {
    path: PathBuf,
    /// Of the whole file, to know it again.
    sum: Sum,
    /// Without its body, which is below.
    write: RejectedWrite,
    body: Vec<u8>,
}

/// What is in a file of the directory.
pub(crate) enum Rejected {
    /// No write of this store: another's, something else a person keeps there, or gone
    /// since it was listed.
    Nothing,
    /// Not in the form this crate gives them, but named as it does, or with what is left
    /// of a write in it.
    Damaged,
    /// It has more than the queue can hold in one write, so it isn't read. It may be one from when the limit of
    /// the queue was higher.
    TooLarge,
    File(Box<RejectedFile>),
}

impl RejectedFile {
    pub(crate) fn key(&self) -> &str {
        &self.write.key
    }

    pub(crate) fn body(&self) -> &[u8] {
        &self.body
    }

    /// Stores the same write with another body in place of the file, whole or not
    /// at all. `false`, with nothing done, if the file is no longer what was read: a
    /// person may be at it, and one they removed must not come back.
    ///
    /// The new file is owned as the old one was, or this fails with the old one as
    /// it was: whoever runs the rewrite may not be who has to read the file.
    pub(crate) async fn replace_body(mut self, body: &[u8]) -> Result<bool> {
        self.write.body = BASE64.encode(body);
        blocking::run(move || {
            let unchanged = || match File::open(&self.path).and_then(|file| Sum::of_file(file, self.sum.len)) {
                Ok(sum) => Ok(sum == self.sum),
                Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
                Err(e) => Err(e).with_context(|| format!("reading {}", self.path.display())),
            };
            // Of a link itself, as it is the link that gets replaced.
            let old = match std::fs::symlink_metadata(&self.path) {
                Ok(metadata) => metadata,
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
                Err(e) => return Err(e).with_context(|| format!("reading {}", self.path.display())),
            };
            store(&self.path, &self.write, Some(&old), unchanged)
        })
        .await
        .context("rewriting a rejected write panicked")?
    }
}

/// Tells one content from another.
#[derive(PartialEq, Eq)]
struct Sum {
    len: u64,
    sha256: Vec<u8>,
}

impl Sum {
    fn of(contents: &[u8]) -> Self {
        Sum {
            len: contents.len() as u64,
            sha256: Sha256::digest(contents).to_vec(),
        }
    }

    /// Reads no further than one byte after `len`, which is enough to tell that it isn't of that length.
    fn of_file(file: File, len: u64) -> std::io::Result<Self> {
        let mut hasher = Sha256::new();
        let mut read = 0;
        for_each_part(file.take(len.saturating_add(1)), |part| {
            hasher.update(part);
            read += part.len() as u64;
        })?;
        Ok(Sum {
            len: read,
            sha256: hasher.finalize().to_vec(),
        })
    }
}

fn for_each_part(mut from: impl Read, mut each: impl FnMut(&[u8])) -> std::io::Result<()> {
    let mut part = vec![0; PART_LEN];
    loop {
        match from.read(&mut part) {
            Ok(0) => return Ok(()),
            Ok(len) => each(&part[..len]),
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
}

/// Puts `write` at `path` in one step, if `still_wanted` says so once the new
/// contents are on disk. It is there for good when this returns `true`. `replaced` is the
/// file it takes the place of, if any, whose owner it gets.
fn store(
    path: &Path,
    write: &RejectedWrite,
    replaced: Option<&Metadata>,
    still_wanted: impl FnOnce() -> Result<bool>,
) -> Result<bool> {
    let dir = path.parent().context("a rejected write with no directory")?;
    let json = serde_json::to_vec(write).context("serializing a rejected write")?;
    // Created readable by its owner only, like the spool files.
    let mut file = tempfile::Builder::new()
        .prefix(UNFINISHED.0)
        .suffix(UNFINISHED.1)
        .tempfile_in(dir)
        .with_context(|| format!("creating a file in {}", dir.display()))?;
    // Until it has its name, for `remove_unfinished`. Where the file system has no
    // locks that one can't take it either, and leaves the file.
    if let Err(e) = file.as_file().try_lock() {
        tracing::debug!(target: "s3db::spool", path = %file.path().display(), error = %e, "couldn't lock an unfinished file");
    }
    file.write_all(&json)
        .with_context(|| format!("writing {}", file.path().display()))?;
    if let Some(replaced) = replaced {
        keep_access(file.as_file(), replaced).with_context(|| {
            format!(
                "keeping the owner of {}, which is left as it was: run this as the user of the application",
                path.display()
            )
        })?;
    }
    file.as_file()
        .sync_all()
        .with_context(|| format!("syncing {}", file.path().display()))?;
    if !still_wanted()? {
        return Ok(false);
    }
    file.persist(path)
        .with_context(|| format!("moving a file to {}", path.display()))?;
    // The name has to survive a power cut too.
    sync_dir(dir)?;
    Ok(true)
}

/// Gives `file` the owner, group and owner's permissions of `old`. Group and others get
/// nothing even if `old` let them: with an ACL, the group bits say more than the group
/// may do, and the ACL isn't copied.
fn keep_access(file: &File, old: &Metadata) -> std::io::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt, fchown};
    let new = file.metadata()?;
    // Only what differs: some file systems refuse any change of these.
    if (new.uid(), new.gid()) != (old.uid(), old.gid()) {
        fchown(file, Some(old.uid()), Some(old.gid()))?;
    }
    let mode = old.mode() & 0o600;
    if new.mode() & 0o777 != mode {
        file.set_permissions(std::fs::Permissions::from_mode(mode))?;
    }
    Ok(())
}

/// Deletes from `dir` the files with a `prefix` and `suffix` that a process which died left there. Those of
/// [`store`] are never the only copy: until the file has its name, the intent is still queued or the
/// file it was to replace is still there.
pub(super) fn remove_unfinished(dir: &Path, (prefix, suffix): (&str, &str)) -> std::io::Result<()> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        let name = path.file_name().and_then(|name| name.to_str()).unwrap_or_default();
        if !name.starts_with(prefix) || !name.ends_with(suffix) {
            continue;
        }
        if let Err(e) = remove_if_abandoned(&entry)
            && e.kind() != ErrorKind::NotFound
        {
            tracing::warn!(target: "s3db::spool", path = %path.display(), error = %e, "couldn't remove an unfinished file");
        }
    }
    Ok(())
}

fn is_unfinished(path: &Path) -> bool {
    let name = path.file_name().and_then(|name| name.to_str()).unwrap_or_default();
    name.starts_with(UNFINISHED.0) && name.ends_with(UNFINISHED.1)
}

fn remove_if_abandoned(entry: &std::fs::DirEntry) -> std::io::Result<()> {
    let metadata = entry.metadata()?;
    // A younger one may belong to a writer that hasn't locked it yet.
    let old_enough = metadata.modified()?.elapsed().is_ok_and(|age| age >= MIN_ORPHAN_AGE);
    if !metadata.is_file() || !old_enough {
        return Ok(());
    }
    let path = entry.path();
    let file = std::fs::File::options().write(true).open(&path)?;
    match file.try_lock() {
        // Removed with the lock held, so no other sweep is at it.
        Ok(()) => std::fs::remove_file(&path)?,
        Err(std::fs::TryLockError::WouldBlock) => return Ok(()),
        Err(std::fs::TryLockError::Error(e)) => return Err(e),
    }
    tracing::info!(target: "s3db::spool", path = %path.display(), "removed a file that a process left unfinished");
    Ok(())
}

fn sync_dir(dir: &Path) -> Result<()> {
    std::fs::File::open(dir)
        .and_then(|handle| handle.sync_all())
        .with_context(|| format!("syncing {}", dir.display()))
}

impl WriteSpool {
    /// Stores `pending` in a file of its own, and returns its path. It is on
    /// disk for good by then, so the intent, maybe the only copy left, can be
    /// cleared. Doing it again after a crash in between replaces the file.
    pub(super) async fn set_aside(&self, claim: &Arc<Claim>, pending: super::PendingWrite) -> Result<PathBuf> {
        let root = self.root.clone();
        let dir = root.join(REJECTED_DIR);
        let path = dir.join(format!("{}.{EXTENSION}", self.owned_name(&claim.op_id)));
        let store_name = self.owner.clone();
        let claim = Arc::clone(claim);
        blocking::run(move || -> Result<PathBuf> {
            let write = RejectedWrite {
                store: store_name,
                key: pending.key,
                expected_etag: pending.expected_etag,
                body: BASE64.encode(&pending.body),
                order: (pending.order > 0).then_some(pending.order),
                other: serde_json::Map::new(),
            };
            crate::durable_dir::require_sync(&dir)?;
            std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
            store(&path, &write, None, || Ok(true))?;
            // The directory's own name included.
            sync_dir(&root)?;
            // Not before: see `Claim`.
            drop(claim);
            Ok(path)
        })
        .await
        .context("setting a rejected write aside panicked")?
    }
}

impl SpooledBackend {
    /// Deletes the files that processes which died while creating the file of their queue, setting a write
    /// aside, or sealing one again, left half written: nothing reads them, and they may hold a
    /// value under a key that is due to go. A failure is only logged, since no write
    /// depends on this.
    pub(crate) async fn remove_unfinished_files(&self) {
        let root = self.spool.root.clone();
        let removed =
            blocking::run(move || remove_unfinished(&root.join(REJECTED_DIR), UNFINISHED).and(remove_half_made(&root)))
                .await;
        if let Err(e) = removed.flatten() {
            tracing::warn!(target: "s3db::spool", error = %e, "couldn't look for unfinished files");
        }
    }

    /// The files that may hold a write set aside for this backend's store, each with
    /// its length, in the order of their names, whatever a person has renamed them to:
    /// [`Self::read_rejected`] tells what is in one. Only those named for another store
    /// are left out, as they are sealed under keys that say nothing about this bucket's.
    ///
    /// A batch at a time, as nothing bounds how many there are.
    pub(crate) fn rejected_files(&self) -> RejectedFiles {
        RejectedFiles {
            dir: self.spool.root.join(REJECTED_DIR),
            owner: self.spool.owner.clone(),
            held: VecDeque::new(),
            after: None,
            is_done: false,
        }
    }

    /// What is in one of [`Self::rejected_files`]. As with the spool's own files, a
    /// write that names no store counts as this one's.
    ///
    /// No more is taken into memory than the largest write that the queue accepts, whatever is in the
    /// directory. A limit set lower than the default doesn't count, as the file may be from before.
    pub(crate) async fn read_rejected(&self, path: &Path) -> Result<Rejected> {
        let largest_body = self.max_queued_bytes.max(super::DEFAULT_MAX_QUEUED_BYTES).get();
        let limit = largest_body
            .div_ceil(3)
            .saturating_mul(4)
            .saturating_add(MAX_FIELDS_LEN);
        let (owned, owner) = (path.to_path_buf(), self.spool.owner.clone());
        match blocking::run(move || read_here(owned, owner.as_deref(), limit))
            .await
            .flatten()
        {
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(Rejected::Nothing),
            read => read.with_context(|| format!("reading {}", path.display())),
        }
    }
}

/// See [`SpooledBackend::read_rejected`].
fn read_here(path: PathBuf, owner: Option<&str>, limit: u64) -> std::io::Result<Rejected> {
    let Some(raw) = blocking::read_up_to_here(&path, limit)? else {
        if has_extension(&path) || has_op_id(&path) || file_holds_part_of_write(&path)? {
            tracing::warn!(target: "s3db::spool", path = %path.display(), limit, "a file of the writes set aside is too large to be read: raise max_queued_bytes if it holds one");
            return Ok(Rejected::TooLarge);
        }
        not_a_write(&path);
        return Ok(Rejected::Nothing);
    };
    let Ok(mut write) = serde_json::from_slice::<RejectedWrite>(&raw) else {
        return Ok(not_whole(&path, &raw));
    };
    let encoded = std::mem::take(&mut write.body);
    let Ok(body) = BASE64.decode(&encoded) else {
        return Ok(not_whole(&path, &raw));
    };
    if write.store.is_some() && write.store.as_deref() != owner {
        return Ok(Rejected::Nothing);
    }
    Ok(Rejected::File(Box::new(RejectedFile {
        sum: Sum::of(&raw),
        path,
        write,
        body,
    })))
}

/// What a file is that can't be read as a write.
fn not_whole(path: &Path, raw: &[u8]) -> Rejected {
    if has_extension(path) || has_op_id(path) || holds_part_of_write(raw) {
        return Rejected::Damaged;
    }
    not_a_write(path);
    Rejected::Nothing
}

/// How many files [`RejectedFiles::next`] gives at once.
const BATCH: usize = 1000;
/// How many names one look at the directory keeps. A look goes over all of it, so with one for each [`BATCH`]
/// the work grew with the square of the number of files. Some megabytes at most.
const HELD: usize = 64 * BATCH;

/// See [`SpooledBackend::rejected_files`].
pub(crate) struct RejectedFiles {
    dir: PathBuf,
    owner: Option<String>,
    /// Those of the last look that weren't given yet.
    held: VecDeque<PathBuf>,
    /// The last name of that look, if there may be more after it.
    after: Option<PathBuf>,
    is_done: bool,
}

impl RejectedFiles {
    /// The next ones, or `None` once all of them were given. A batch may be empty.
    pub(crate) async fn next(&mut self) -> Result<Option<Vec<(PathBuf, u64)>>> {
        if self.held.is_empty() {
            if self.is_done {
                return Ok(None);
            }
            let (dir, owner, after) = (self.dir.clone(), self.owner.clone(), self.after.take());
            let names = blocking::run(move || list_rejected(&dir, owner.as_deref(), after.as_deref()))
                .await
                .context("listing the writes set aside panicked")??;
            self.is_done = names.len() < HELD;
            self.after = (!self.is_done).then(|| names.last().cloned()).flatten();
            self.held = names.into();
        }
        let batch: Vec<PathBuf> = self.held.drain(..self.held.len().min(BATCH)).collect();
        let files = blocking::run(move || look_at(batch))
            .await
            .context("looking at the writes set aside panicked")??;
        Ok(Some(files))
    }
}

/// The first [`HELD`] names after `after`, in order.
fn list_rejected(dir: &Path, owner: Option<&str>, after: Option<&Path>) -> Result<Vec<PathBuf>> {
    let listing = || format!("listing {}", dir.display());
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e).with_context(listing),
    };
    let mut first = BTreeSet::new();
    for entry in entries {
        let path = entry.with_context(listing)?.path();
        if after.is_some_and(|after| path.as_path() <= after)
            || is_unfinished(&path)
            || is_named_for_another(owner, &path)
        {
            continue;
        }
        first.insert(path);
        if first.len() > HELD {
            first.pop_last();
        }
    }
    Ok(first.into_iter().collect())
}

/// Those of `paths` that may hold a write, each with its length.
fn look_at(paths: Vec<PathBuf>) -> Result<Vec<(PathBuf, u64)>> {
    let mut files = Vec::new();
    for path in paths {
        let looked = || {
            // Not the entry's own, which is the link's if it is one.
            let metadata = std::fs::metadata(&path)?;
            let may_be_one =
                metadata.is_file() && (has_extension(&path) || has_op_id(&path) || starts_as_write(&path)?);
            std::io::Result::Ok(may_be_one.then_some(metadata.len()))
        };
        match looked() {
            Ok(Some(size)) => files.push((path, size)),
            Ok(None) => not_a_write(&path),
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        }
    }
    Ok(files)
}

fn is_named_for_another(owner: Option<&str>, path: &Path) -> bool {
    let name = path.file_name().and_then(|name| name.to_str()).unwrap_or_default();
    crate::s3::spool_owner_in(name).is_some_and(|named| owner != Some(named))
}

fn has_extension(path: &Path) -> bool {
    path.extension()
        .is_some_and(|extension| extension.eq_ignore_ascii_case(EXTENSION))
}

/// Whether the file may be a write, whole or not, so that a large one that isn't,
/// whatever it is, doesn't get read whole.
fn starts_as_write(path: &Path) -> std::io::Result<bool> {
    let mut start = Vec::new();
    File::open(path)?.take(START_LEN).read_to_end(&mut start)?;
    Ok(start.trim_ascii_start().starts_with(b"{") || holds_part_of_write(&start))
}

/// Whether a file that can't be read as a write starts as one does, or has the names of
/// the last fields of one. Somebody else's may have the other names, but not at the start
/// and written like this.
fn holds_part_of_write(contents: &[u8]) -> bool {
    let starts: [&[u8]; 2] = [b"{\"store\":\"", b"{\"key\":\""];
    starts.iter().any(|start| contents.starts_with(start)) || holds_field_of_write(contents)
}

fn holds_field_of_write(contents: &[u8]) -> bool {
    let fields: [&[u8]; 2] = [b"\"body\"", b"\"expected_etag\""];
    // Asked first because it is much faster, and whatever a person keeps there may be large.
    contents.contains(&b'"')
        && fields
            .iter()
            .any(|field| contents.windows(field.len()).any(|window| window == *field))
}

/// [`holds_part_of_write`] of a file of any size.
fn file_holds_part_of_write(path: &Path) -> std::io::Result<bool> {
    // The longest thing looked for may be cut by the end of a part.
    const OVERLAP: usize = 16;
    let mut seen = Vec::with_capacity(PART_LEN + OVERLAP);
    let (mut found, mut is_start) = (false, true);
    for_each_part(File::open(path)?, |part| {
        if found {
            return;
        }
        // Only the start of the file counts as one, and not that of a part.
        let kept = seen.len().saturating_sub(OVERLAP);
        seen.drain(..kept);
        seen.extend_from_slice(part);
        found = if is_start {
            holds_part_of_write(&seen)
        } else {
            holds_field_of_write(&seen)
        };
        is_start = false;
    })?;
    Ok(found)
}

/// Whether the name still has the id that [`WriteSpool::set_aside`] gave it, whatever has
/// been put around it: the contents may be too damaged to tell.
fn has_op_id(path: &Path) -> bool {
    let name = path.file_name().and_then(|name| name.to_str()).unwrap_or_default();
    name.split(|c: char| !c.is_ascii_alphanumeric())
        .any(|part| part.len() == OP_ID_LEN && part.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// A person may keep anything there, so it stops nothing, but if it was a write once,
/// nobody else says that it no longer counts.
fn not_a_write(path: &Path) {
    tracing::warn!(target: "s3db::spool", path = %path.display(), "not taken for a write set aside by the spool");
}
