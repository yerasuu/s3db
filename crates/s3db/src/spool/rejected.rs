//! The `rejected` directory of a spool: writes that the store can never hold, each
//! in a JSON file of its own, waiting for a person. See the notes of [`super`].

use super::{SpooledBackend, WriteSpool};
use crate::backend::Backend;
use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Serialize};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

/// Directory under the spool's root for the writes the store can never hold.
const REJECTED_DIR: &str = "rejected";
const EXTENSION: &str = "json";

/// A [`super::PendingWrite`] as it is set aside, for a person to read.
#[derive(Serialize, Deserialize)]
struct RejectedWrite {
    key: String,
    expected_etag: Option<String>,
    /// Base64.
    body: String,
    /// Whatever a person added to the file, which isn't this crate's to drop.
    #[serde(flatten)]
    other: serde_json::Map<String, serde_json::Value>,
}

/// One file of the directory, as it was read.
pub(crate) struct RejectedFile {
    path: PathBuf,
    raw: Vec<u8>,
    write: RejectedWrite,
    body: Vec<u8>,
}

/// What is in a file of the directory.
pub(crate) enum Rejected {
    /// Removed since it was listed, by whoever dealt with it.
    Gone,
    /// Not in the form this crate gives it.
    Damaged,
    File(RejectedFile),
}

impl RejectedFile {
    pub(crate) async fn read(path: &Path) -> Result<Rejected> {
        let raw = match tokio::fs::read(path).await {
            Ok(raw) => raw,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Rejected::Gone),
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        };
        let Ok(write) = serde_json::from_slice::<RejectedWrite>(&raw) else {
            return Ok(Rejected::Damaged);
        };
        let Ok(body) = BASE64.decode(&write.body) else {
            return Ok(Rejected::Damaged);
        };
        Ok(Rejected::File(RejectedFile {
            path: path.to_path_buf(),
            raw,
            write,
            body,
        }))
    }

    pub(crate) fn key(&self) -> &str {
        &self.write.key
    }

    pub(crate) fn body(&self) -> &[u8] {
        &self.body
    }

    /// Stores the same write with another body in place of the file, whole or not
    /// at all. `false`, with nothing done, if the file is no longer what was read: a
    /// person may be at it, and one they removed must not come back.
    pub(crate) async fn replace_body(mut self, body: &[u8]) -> Result<bool> {
        self.write.body = BASE64.encode(body);
        tokio::task::spawn_blocking(move || {
            let unchanged = || match std::fs::read(&self.path) {
                Ok(raw) => Ok(raw == self.raw),
                Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
                Err(e) => Err(e).with_context(|| format!("reading {}", self.path.display())),
            };
            store(&self.path, &self.write, unchanged)
        })
        .await
        .context("rewriting a rejected write panicked")?
    }
}

/// Puts `write` at `path` in one step, if `still_wanted` says so once the new
/// contents are on disk. It is there for good when this returns `true`.
fn store(path: &Path, write: &RejectedWrite, still_wanted: impl FnOnce() -> Result<bool>) -> Result<bool> {
    let dir = path.parent().context("a rejected write with no directory")?;
    let json = serde_json::to_vec(write).context("serializing a rejected write")?;
    // Created readable by its owner only, like the spool files.
    let mut file =
        tempfile::NamedTempFile::new_in(dir).with_context(|| format!("creating a file in {}", dir.display()))?;
    file.write_all(&json)
        .and_then(|()| file.as_file().sync_all())
        .with_context(|| format!("writing {}", file.path().display()))?;
    if !still_wanted()? {
        return Ok(false);
    }
    file.persist(path)
        .with_context(|| format!("moving a file to {}", path.display()))?;
    // The name has to survive a power cut too.
    sync_dir(dir)?;
    Ok(true)
}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> Result<()> {
    std::fs::File::open(dir)
        .and_then(|handle| handle.sync_all())
        .with_context(|| format!("syncing {}", dir.display()))
}

#[cfg(not(unix))]
fn sync_dir(_dir: &Path) -> Result<()> {
    Ok(())
}

impl WriteSpool {
    /// Stores `pending` in a file of its own, and returns its path. It is on
    /// disk for good by then, so the intent, maybe the only copy left, can be
    /// cleared. Doing it again after a crash in between replaces the file.
    pub(super) async fn set_aside(&self, op_id: &str, pending: super::PendingWrite) -> Result<PathBuf> {
        let root = self.root.clone();
        let dir = root.join(REJECTED_DIR);
        let path = dir.join(format!("{}.{EXTENSION}", self.owned_name(op_id)));
        tokio::task::spawn_blocking(move || -> Result<PathBuf> {
            let write = RejectedWrite {
                key: pending.key,
                expected_etag: pending.expected_etag,
                body: BASE64.encode(&pending.body),
                other: serde_json::Map::new(),
            };
            std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
            store(&path, &write, || Ok(true))?;
            // The directory's own name included.
            sync_dir(&root)?;
            Ok(path)
        })
        .await
        .context("setting a rejected write aside panicked")?
    }
}

impl SpooledBackend {
    /// The files with the writes set aside for this backend's store, each with its
    /// length, in the order of their names. As with the spool's own files, one that
    /// names no store counts as this one's, and another store's is left out: it is
    /// sealed under keys that say nothing about this bucket's.
    pub(crate) async fn rejected_files(&self) -> Result<Vec<(PathBuf, u64)>> {
        let dir = self.spool.root.join(REJECTED_DIR);
        let listing = || format!("listing {}", dir.display());
        let mut entries = match tokio::fs::read_dir(&dir).await {
            Ok(entries) => entries,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e).with_context(listing),
        };
        let mut files = Vec::new();
        while let Some(entry) = entries.next_entry().await.with_context(listing)? {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some(EXTENSION) || !self.spool.may_adopt(&path) {
                continue;
            }
            match entry.metadata().await {
                Ok(metadata) => files.push((path, metadata.len())),
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
            }
        }
        files.sort();
        Ok(files)
    }
}

/// The spool that writes through `backend` go to, under any of this crate's own
/// layers. A decorator from outside this crate can't be seen through.
pub(crate) fn spool_of(backend: &dyn Backend) -> Option<&SpooledBackend> {
    let mut layer = backend;
    loop {
        let any = layer.as_any();
        if let Some(spooled) = any.downcast_ref::<SpooledBackend>() {
            return Some(spooled);
        }
        layer = crate::resilience::inner_of(any)
            .or_else(|| any.downcast_ref::<crate::cache::CachedBackend>().map(|b| b.inner()))
            .or_else(|| {
                any.downcast_ref::<crate::request_cache::RequestCache>()
                    .map(|b| b.inner())
            })?;
    }
}
