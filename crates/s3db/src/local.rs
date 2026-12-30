//! [`Backend`] over local storage, no external provider at all — two
//! interchangeable on-disk representations selected by
//! [`LocalParams::engine`], everything above [`Backend`] blind to which one
//! is in play (same "swapping drivers changes nothing above this line"
//! guarantee every other backend gives).
//!
//! - [`files`] — one real file per key, CAS emulated with `flock` +
//!   a version-counter sidecar. The long-standing default; every directory
//!   that predates [`LocalEngine`] is one of these.
//! - [`redb_backend`] — a single `redb` database file, real ACID
//!   transactions instead of hand-rolled locking. See
//!   `docs/s3db-local-mode.md` for why local mode gets a second engine at
//!   all: none of the constraints that justify the S3-compatible drivers'
//!   design (per-request billing, no byte-range, no native transaction)
//!   apply to a filesystem this process already owns outright.
//!
//! Not additive: a directory is entirely one engine or the other. Changing
//! it on a directory that already has data needs an explicit migration
//! tool, not just flipping the config field — see `s3db-local-migrate`.
//! Each engine refuses a directory that holds the other's data, since it
//! would otherwise open as an empty (or stale) bucket.

mod files;
mod redb_backend;
mod shared_database;

use crate::backend::{Backend, Cas, DeleteOutcome};
use crate::config::{LocalEngine, LocalParams};
use anyhow::{Context, Result};
#[cfg(feature = "streaming")]
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

pub use files::{CounterFailure, CounterReport, FilesBackend};
pub use redb_backend::RedbBackend;

/// The `redb` engine's database, directly under the bucket directory.
const DB_FILENAME: &str = "s3db.redb";

/// Starts the etag of an object of the `files` engine that has no version counter. No
/// version number does.
const UNNUMBERED_PREFIX: &str = "unnumbered-";

/// The highest version there can be. No clock gives it, so a number above it is damage:
/// counting on from one would use up those of the whole bucket.
const MAX_VERSION: u64 = 1 << 62;

/// What makes the directories of either engine.
fn owner_only() -> std::fs::DirBuilder {
    let mut builder = std::fs::DirBuilder::new();
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder
}

/// Whether `etag` is of an object whose version number is lost, or was never stored.
/// What names a version of that object by its number can't be told to mean this one or
/// another.
pub(crate) fn is_unnumbered(etag: &str) -> bool {
    etag.starts_with(UNNUMBERED_PREFIX)
}

/// Whether `etag` is one that a local engine gives. Those of other stores are hashes in
/// hexadecimal, too long for a number even without a letter.
pub(crate) fn is_version_number(etag: &str) -> bool {
    etag.parse::<u64>().is_ok()
}

/// The version a write stamps, for either engine: above `previous` and never
/// below the clock, in microseconds. `previous` is the key's own version, or
/// for a key being created the bucket's floor, the highest version any delete
/// has recorded.
///
/// A counter restarting at 1 would hand a deleted generation's etag to the
/// next one, so a writer still holding it would pass its CAS against data it
/// never read, and `.history/{name}/{etag}.json` would name two values.
///
/// The floor alone rules that out for deletes that recorded it. The clock
/// covers the ones that didn't: releases up to 0.6.3 delete without leaving a
/// trace, before an upgrade or after a rollback, and no key is written once
/// per microsecond. That is also why updates use it: a key such a release
/// recreated would otherwise count up through its predecessor's versions. The
/// result is still the plain `u64` those releases read.
fn next_version(previous: u64) -> Result<u64> {
    let next = previous.checked_add(1).context("version counter exhausted")?;
    Ok(next.max(clock_version()))
}

/// The lowest version that [`next_version`] gives now. A clock that can't be read as a
/// `u64` only loses what that has from it.
fn clock_version() -> u64 {
    version_at(SystemTime::now()).unwrap_or(0)
}

/// The version that a clock at `time` stands for.
fn version_at(time: SystemTime) -> Option<u64> {
    let elapsed = time.duration_since(UNIX_EPOCH).ok()?;
    u64::try_from(elapsed.as_micros()).ok()
}

/// Picks [`LocalParams::engine`]'s implementation and forwards every
/// [`Backend`] call to it. A thin dispatcher, not a third implementation —
/// all the real logic lives in `files`/`redb_backend`.
#[derive(Debug)]
#[non_exhaustive]
pub enum LocalBackend {
    Files(FilesBackend),
    Redb(RedbBackend),
}

impl LocalBackend {
    #[allow(deprecated)] // still has to construct the deprecated engine until it's removed
    pub fn new(cfg: &LocalParams) -> Self {
        match cfg.engine {
            LocalEngine::Files => LocalBackend::Files(FilesBackend::new(cfg)),
            LocalEngine::Redb => LocalBackend::Redb(RedbBackend::new(cfg)),
        }
    }

    /// [`FilesBackend::check_counters`]. An error with the `redb` engine, which has no such
    /// files.
    pub async fn check_counters(&self) -> Result<CounterReport> {
        self.files()?.check_counters().await
    }

    /// [`FilesBackend::repair_counters`]. An error with the `redb` engine, which has no such
    /// files.
    pub async fn repair_counters(&self) -> Result<CounterReport> {
        self.files()?.repair_counters().await
    }

    fn files(&self) -> Result<&FilesBackend> {
        match self {
            LocalBackend::Files(b) => Ok(b),
            LocalBackend::Redb(_) => {
                crate::error::fail!(InvalidInput, "engine = \"redb\" has no version counters to repair")
            }
        }
    }

    fn inner(&self) -> &dyn Backend {
        match self {
            LocalBackend::Files(b) => b,
            LocalBackend::Redb(b) => b,
        }
    }
}

#[async_trait::async_trait]
impl Backend for LocalBackend {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn max_list_bytes(&self) -> u64 {
        self.inner().max_list_bytes()
    }

    async fn hides_nested_keys(&self) -> Result<bool> {
        Ok(false)
    }

    /// Forwards to the selected engine, so the answer depends on which one
    /// this directory uses rather than on `local` being in play at all --
    /// only [`RedbBackend`] has a native transaction, [`FilesBackend`] has
    /// hand-rolled `flock` CAS and honestly can't offer one.
    fn as_atomic(&self) -> Option<&dyn crate::atomic::AtomicBackend> {
        self.inner().as_atomic()
    }

    fn as_range(&self) -> Option<&dyn crate::range::RangeBackend> {
        self.inner().as_range()
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner().get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.inner().put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner().delete(key).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner().delete_many(keys).await
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.inner().delete_cas(key, expected_etag).await
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<crate::backend::ListPage> {
        self.inner().list_page(prefix, after, limit).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner().list_prefix(prefix).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner().get_range(key, offset, len).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.inner().put_stream(key, source).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner().get_stream(key, dest).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream_to(&self, key: &str, dest: &mut (dyn tokio::io::AsyncWrite + Send + Unpin)) -> Result<()> {
        self.inner().get_stream_to(key, dest).await
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use crate::config::LocalParams;

    /// Every test that just needs *a* working local backend uses this --
    /// still on the deprecated `Files` engine until a test file has a real
    /// reason to run on `Redb` instead. One `#[allow(deprecated)]` here
    /// instead of one at every call site.
    #[allow(deprecated)]
    pub(crate) fn files_backend(root: &std::path::Path) -> LocalBackend {
        LocalBackend::new(&LocalParams::new(
            root.to_string_lossy().to_string(),
            LocalEngine::Files,
        ))
    }
}
