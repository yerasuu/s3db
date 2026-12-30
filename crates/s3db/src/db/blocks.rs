//! The blocks of SSTs that a handle keeps in memory, section 7.4 of `docs/s3db-commit-log.md`.
//!
//! Nothing here goes stale: an object never changes under its name, and a block only gets here once it
//! was found to be what the log says. What is in the store now can't be known from it, so only looking for
//! rows goes by this, and never what copies an object before giving it up.

use super::Version;
use super::bin::Digest;
use super::record::SstName;
use super::sst::Row;
use lru::LruCache;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// Of all the blocks of a handle. Some 500 full ones, or fewer if their rows are tiny, and half of
/// what the queue of a handle may take by default.
const MAX_BYTES: usize = 32 * 1024 * 1024;
/// What an allocation takes besides what was asked for, more or less.
const ALLOCATION_BYTES: usize = 16;
/// What a block takes besides its rows. Without it, a great many of a row each would go far over the
/// limit.
const BLOCK_OVERHEAD: usize = 256;

/// Which block of which object.
#[derive(PartialEq, Eq, Hash)]
pub(super) struct BlockId {
    pub(super) name: SstName,
    /// Of the footer, and so of the block too. The state forgets the names that it retired, and a
    /// record that breaks the rules could then give one to other rows, or these another version.
    pub(super) footer: Digest,
    /// The version that its rows were given, if they are those of a transaction.
    pub(super) written: Option<Version>,
    /// The versions that its rows were checked to be between. They come from the log and not from the
    /// object, so a checkpoint that breaks the rules could give the same one others.
    pub(super) oldest: (u64, u32),
    pub(super) newest: (u64, u32),
    pub(super) number: usize,
}

pub(super) struct Blocks(Mutex<Kept>);

struct Kept {
    blocks: LruCache<BlockId, Arc<[Row]>>,
    /// What all of them take.
    bytes: usize,
}

impl Default for Blocks {
    fn default() -> Self {
        Blocks(Mutex::new(Kept {
            blocks: LruCache::unbounded(),
            bytes: 0,
        }))
    }
}

/// What the rows of a block take in memory, which for small ones is several times what they take in
/// the store.
fn weight(rows: &[Row]) -> usize {
    let bytes = rows.iter().map(|row| {
        let value = row.value.as_ref().map_or(0, |value| value.0.capacity());
        size_of::<Row>() + row.key.0.capacity() + value + 2 * ALLOCATION_BYTES
    });
    BLOCK_OVERHEAD + bytes.sum::<usize>()
}

impl Blocks {
    fn lock(&self) -> MutexGuard<'_, Kept> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn get(&self, id: &BlockId) -> Option<Arc<[Row]>> {
        self.lock().blocks.get(id).cloned()
    }

    /// Keeps `rows`, which were checked, instead of those that nobody has used for longest.
    pub(super) fn keep(&self, id: BlockId, rows: Arc<[Row]>) {
        let bytes = weight(&rows);
        // It would leave room for no other. This version writes none that comes near.
        if bytes > MAX_BYTES {
            return;
        }
        // Before the lock, so that it is freed after it: a block may have thousands of rows.
        let mut dropped = Vec::new();
        let mut kept = self.lock();
        kept.bytes += bytes;
        // Two that missed it at once both bring it.
        if let Some(same) = kept.blocks.put(id, rows) {
            kept.bytes = kept.bytes.saturating_sub(weight(&same));
            dropped.push(same);
        }
        while kept.bytes > MAX_BYTES
            && let Some((_, oldest)) = kept.blocks.pop_lru()
        {
            kept.bytes = kept.bytes.saturating_sub(weight(&oldest));
            dropped.push(oldest);
        }
    }
}
