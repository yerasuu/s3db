//! An opt-in capability beyond [`Backend`]'s minimal surface: a genuine
//! ordered range scan over stored keys, not a full [`Backend::list_prefix`]
//! listing filtered and sorted afterward. Only a backend with a real
//! ordered structure underneath can honestly give this — see
//! `docs/s3db-local-mode.md` for why that's [`crate::local::RedbBackend`]
//! (a B-tree, ordered by construction) and nothing else today. `S3`/`R2`/
//! `Files` have no such structure to lean on; the LSM design
//! in `docs/s3db-fulldb-roadmap.md` is what gives S3-compatible
//! backends a real range primitive of their own (`Backend::get_range` over
//! sorted SSTable blocks), a different mechanism for a different substrate.
//!
//! Discovered the same way as [`crate::atomic::AtomicBackend`]: by asking
//! the backend chain ([`Backend::as_range`]), so a driver behind a decorator
//! keeps the capability instead of silently losing it.

use crate::backend::Backend;
use anyhow::Result;

/// See the module doc for which backends can honestly implement this.
#[async_trait::async_trait]
pub trait RangeBackend: Backend {
    /// Every `(key, body)` pair with `start_key <= key < end_key`, in
    /// ascending key order. `body` is whatever [`Backend::get`] would
    /// return for that key — already-sealed ciphertext, this trait doesn't
    /// know about [`crate::cipher::Cipher`] any more than [`Backend`] itself
    /// does.
    ///
    /// All of them or an error, never a part. They are held in memory together, so
    /// [`crate::local::RedbBackend`] fails with [`crate::ErrorKind::Refused`] if they have more
    /// than its [`max_get_bytes`](crate::LocalParams::max_get_bytes) in all, their keys
    /// and some 50 bytes for each included: ask for shorter ranges, one after another.
    async fn range(&self, start_key: &str, end_key: &str) -> Result<Vec<(String, Vec<u8>)>>;

    /// How many bytes one [`Self::range`] may return in all, counted as there. For whoever adds
    /// other objects to those of a range, as [`crate::SecondaryIndex::resolve_range`] does, which
    /// fails over it. The provided body gives 256 MiB.
    fn max_range_bytes(&self) -> u64 {
        crate::config::DEFAULT_MAX_GET_BYTES
    }
}

/// What an object with a body of `length` bytes takes of [`RangeBackend::max_range_bytes`].
pub(crate) fn taken_by(key: &str, length: u64) -> u64 {
    ((size_of::<(String, Vec<u8>)>() + key.len()) as u64).saturating_add(length)
}

/// This backend chain's [`RangeBackend`], if any — a thin wrapper over
/// [`Backend::as_range`], see there.
pub(crate) fn as_range(backend: &dyn Backend) -> Option<&dyn RangeBackend> {
    backend.as_range()
}
