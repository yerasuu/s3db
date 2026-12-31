#[cfg(doc)]
use super::{BackupManifest, RestoreReport, backup_blobs, backup_collection, restore_blobs, restore_collection};
use crate::backend::Backend;
use crate::cipher::Cipher;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Where a copy is read from: the live bucket for [`backup_collection`], the one
/// that holds the backup for [`restore_collection`].
#[derive(Debug, Clone, Copy)]
pub struct Source<'a> {
    pub(super) backend: &'a dyn Backend,
    pub(super) cipher: &'a Cipher,
}

impl<'a> Source<'a> {
    pub fn new(backend: &'a dyn Backend, cipher: &'a Cipher) -> Self {
        Source { backend, cipher }
    }
}

/// [`Source`] for [`backup_blobs`] and [`restore_blobs`]. The parts of a blob are
/// read by several tasks at once, as in [`crate::Blob::get`], and those need shared
/// ownership.
#[derive(Debug, Clone, Copy)]
pub struct BlobSource<'a> {
    pub(super) backend: &'a Arc<dyn Backend>,
    pub(super) cipher: &'a Arc<Cipher>,
}

impl<'a> BlobSource<'a> {
    pub fn new(backend: &'a Arc<dyn Backend>, cipher: &'a Arc<Cipher>) -> Self {
        BlobSource { backend, cipher }
    }
}

/// Where a copy is written to: the bucket that will hold the backup, or the one
/// being restored. It may be the same one it is read from.
#[derive(Debug, Clone, Copy)]
pub struct Destination<'a> {
    pub(super) backend: &'a dyn Backend,
    pub(super) cipher: &'a Cipher,
}

impl<'a> Destination<'a> {
    pub fn new(backend: &'a dyn Backend, cipher: &'a Cipher) -> Self {
        Destination { backend, cipher }
    }
}

/// What [`backup_collection`] copies. By default, everything it can.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct BackupOptions {
    pub(super) omit_tombstones: bool,
}

impl BackupOptions {
    /// Leaves the tombstones out, and with them the record of what was deleted and
    /// when. [`BackupManifest::includes_tombstones`] says so.
    #[must_use]
    pub const fn without_tombstones(mut self) -> Self {
        self.omit_tombstones = true;
        self
    }
}

/// How [`restore_collection`] and [`restore_blobs`] treat their destination.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RestoreOptions {
    pub(super) on_existing: OnExisting,
}

impl RestoreOptions {
    #[must_use]
    pub const fn on_existing(mut self, on_existing: OnExisting) -> Self {
        self.on_existing = on_existing;
        self
    }
}

/// What a restore does if its destination already holds entries, or blobs.
///
/// It also decides about an entry that the application writes while the restore runs, or between
/// one that was interrupted and the run that finishes it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum OnExisting {
    /// Fail before anything is written. A restore that was interrupted can still be
    /// run again to finish it.
    ///
    /// Once it has begun, an entry with another value than in the backup is the application's: it stays,
    /// and is in [`RestoreReport::kept`].
    #[default]
    Refuse,
    /// Replace those the backup also has with another value, and leave the others alone. The
    /// value they had is archived first, as [`crate::Collection::put`] does. Where it can't be, it is lost, and the
    /// name is in [`RestoreReport::replaced_unarchived`].
    Overwrite,
}
