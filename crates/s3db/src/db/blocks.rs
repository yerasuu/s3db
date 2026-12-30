//! The blocks and the footers of SSTs that a handle keeps in memory, section 7.4 of `docs/s3db-commit-log.md`.
//!
//! Nothing here goes stale: an object never changes under its name, and a block only gets here once it
//! was found to be what the log says. What is in the store now can't be known from it, so only looking for
//! rows goes by this, and never what copies an object before giving it up.

use super::Version;
use super::bin::Digest;
use super::record::SstName;
use super::sst::{Footer, Row};
use lru::LruCache;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// What an allocation takes besides what was asked for, more or less.
pub(super) const ALLOCATION_BYTES: usize = 16;
/// What a block takes besides its rows. Without it, a great many of a row each would go far over the
/// limit.
const BLOCK_OVERHEAD: usize = 256;

/// Which block of which object.
#[derive(Clone, PartialEq, Eq, Hash)]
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

/// Blocks and footers together, as either is of no use without room for the other.
pub(super) struct Blocks {
    /// What all of them may take.
    max_bytes: usize,
    kept: Mutex<Kept>,
}

#[derive(PartialEq, Eq, Hash)]
enum PartId {
    Block(BlockId),
    /// By the number of its [`Live`](super::sst::Live), for which it was checked.
    Footer(u64),
}

enum Part {
    Block(Arc<[Row]>),
    Footer(Arc<Footer>),
}

struct Kept {
    /// With what each takes.
    parts: LruCache<PartId, (Part, usize)>,
    /// What all of them take.
    bytes: usize,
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
    pub(super) fn new(max_bytes: usize) -> Self {
        Blocks {
            max_bytes,
            kept: Mutex::new(Kept {
                parts: LruCache::unbounded(),
                bytes: 0,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn get(&self, id: &BlockId) -> Option<Arc<[Row]>> {
        match self.lock().parts.get(&PartId::Block(id.clone())) {
            Some((Part::Block(rows), _)) => Some(Arc::clone(rows)),
            _ => None,
        }
    }

    /// Of the [`Live`](super::sst::Live) with this `number`.
    pub(super) fn footer(&self, number: u64) -> Option<Arc<Footer>> {
        match self.lock().parts.get(&PartId::Footer(number)) {
            Some((Part::Footer(footer), _)) => Some(Arc::clone(footer)),
            _ => None,
        }
    }

    /// Keeps `rows`, which were checked, instead of what nobody has used for longest.
    pub(super) fn keep(&self, id: BlockId, rows: Arc<[Row]>) {
        let bytes = weight(&rows);
        self.keep_part(PartId::Block(id), Part::Block(rows), bytes);
    }

    /// The same with a footer. One is looked at before any block of its object, so it never goes before them.
    pub(super) fn keep_footer(&self, number: u64, footer: Arc<Footer>) {
        let bytes = BLOCK_OVERHEAD + footer.bytes();
        self.keep_part(PartId::Footer(number), Part::Footer(footer), bytes);
    }

    fn keep_part(&self, id: PartId, part: Part, bytes: usize) {
        // It would leave room for no other. With a limit of 0, none is kept.
        if bytes > self.max_bytes {
            return;
        }
        // Before the lock, so that it is freed after it: a block may have thousands of rows.
        let mut dropped = Vec::new();
        let mut kept = self.lock();
        kept.bytes += bytes;
        // Two that missed it at once both bring it.
        if let Some((same, bytes)) = kept.parts.put(id, (part, bytes)) {
            kept.bytes = kept.bytes.saturating_sub(bytes);
            dropped.push(same);
        }
        while kept.bytes > self.max_bytes
            && let Some((_, (oldest, bytes))) = kept.parts.pop_lru()
        {
            kept.bytes = kept.bytes.saturating_sub(bytes);
            dropped.push(oldest);
        }
    }
}
