//! `rehash`: giving every entry of a hashed index its name under the secret of the
//! rehash under way, from the value that the entry holds.

use super::clear::{Held, Layout};
use super::{Copied, PAGE_KEYS, Shape, write_entry};
use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::index::{SecondaryIndex, Segment};
use crate::index_hash::IndexHasher;
use crate::multi_index::MultiIndex;
use crate::nesting::ensure_index_listed;
use crate::sharded_index::{self, ShardedIndex};
use anyhow::Result;

/// What one `rehash` did.
///
/// Whatever its lists name is where it was, and answers until
/// [`IndexHasher::complete_rehash`]. After that it is no longer found, unless it
/// was claimed under the new secret, so look at them before.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "entries that weren't moved are only reported here"]
pub struct RehashReport {
    /// Entries of the secret in use looked at.
    pub checked: u64,
    /// Entries this run wrote under the new secret. The rest of [`Self::checked`]
    /// already were, or are in one of the lists below.
    pub copied: u64,
    /// Keys of entries that don't say their value, so that nothing can name them
    /// under the new secret: see [`crate::index_hash`] for how they come about. The
    /// application has to claim those values in this index, with `reindex` or one
    /// by one. They stay in this list afterwards, because there is no telling
    /// which ones it claimed.
    pub without_value: Vec<String>,
    /// Keys of entries whose value this index already has under the new secret
    /// with something else stored for it. Both are left as they are.
    pub conflicts: Vec<String>,
    /// Keys that aren't entries of this index, or don't open, or are where no lookup
    /// gets to.
    pub skipped: Vec<String>,
}

impl RehashReport {
    /// `true` when this index has every entry under the new secret. With only
    /// [`Self::without_value`] left, it has them once those were claimed.
    pub fn is_complete(&self) -> bool {
        self.without_value.is_empty() && self.conflicts.is_empty() && self.skipped.is_empty()
    }
}

impl SecondaryIndex {
    /// Copies every entry this index has under the bucket's secret to its name
    /// under the one of the rehash under way. `self` is the index as it will be,
    /// with the [`IndexHasher`] that [`IndexHasher::begin_rehash`] returned.
    ///
    /// It takes nothing from the application: each entry holds its value. One that
    /// doesn't is reported and stays, see [`RehashReport::without_value`].
    ///
    /// The old entries are only read, and go on answering. Run it with writers
    /// stopped, again after an interruption, and until the report is complete:
    /// what is claimed in the meantime may be missed, and what is released stays
    /// claimed here. If writers did run between two runs,
    /// [`IndexHasher::abandon_rehash`] and begin another, which starts from
    /// nothing.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::InvalidInput`] when this index isn't hashed.
    /// [`crate::ErrorKind::Conflict`] when its hasher isn't the one of the rehash
    /// under way, also if that was completed or abandoned while this ran. And when
    /// the bucket can't be read or written: what was copied stays copied.
    /// [`crate::ErrorKind::Refused`], copying nothing, where the store may leave entries of
    /// this index out of its listings: see [`Self::put_raw`]. To change the secret then,
    /// claim its values in an index with another root.
    pub async fn rehash(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<RehashReport> {
        let next = hasher_of(&self.segment, self.root, self.kind)?;
        let index = Rehash::new(backend, cipher, (self.root, self.kind), next).await?;
        index.run(Layout::Flat(Shape::Pointers), To::Flat).await
    }
}

impl MultiIndex {
    /// [`SecondaryIndex::rehash`] for the memberships of this index, payloads
    /// included.
    ///
    /// # Errors
    ///
    /// As [`SecondaryIndex::rehash`].
    pub async fn rehash(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<RehashReport> {
        let next = hasher_of(&self.segment, &self.root, &self.kind)?;
        let index = Rehash::new(backend, cipher, (&self.root, &self.kind), next).await?;
        index.run(Layout::Flat(Shape::Memberships), To::Flat).await
    }
}

pub(crate) fn hasher_of<'a>(segment: &'a Segment, root: &str, kind: &str) -> Result<&'a IndexHasher> {
    let Segment::Hashed(hasher) = segment else {
        crate::error::fail!(
            InvalidInput,
            "rehash: {root}/{kind} isn't a hashed index, no secret names its entries"
        );
    };
    Ok(hasher)
}

/// Where the entries go.
#[derive(Clone, Copy)]
pub(crate) enum To<'a> {
    /// To the key that a flat index gives them.
    Flat,
    /// Claimed one by one, in whatever layout the index has.
    Sharded(&'a ShardedIndex),
}

/// One index being moved to the secret of a rehash.
pub(crate) struct Rehash<'a> {
    backend: &'a dyn Backend,
    cipher: &'a Cipher,
    root: &'a str,
    kind: &'a str,
    next: &'a IndexHasher,
    current: IndexHasher,
}

impl<'a> Rehash<'a> {
    pub(crate) async fn new(
        backend: &'a dyn Backend,
        cipher: &'a Cipher,
        (root, kind): (&'a str, &'a str),
        next: &'a IndexHasher,
    ) -> Result<Self> {
        Ok(Rehash {
            current: next.replaced_by_this(backend, cipher).await?,
            backend,
            cipher,
            root,
            kind,
            next,
        })
    }

    /// The segment that the entries have now.
    pub(crate) fn current(&self) -> Segment {
        Segment::Hashed(self.current.clone())
    }

    /// Goes over the entries in use, laid out as `from`.
    pub(crate) async fn run(&self, from: Layout<'_>, to: To<'_>) -> Result<RehashReport> {
        ensure_index_listed(self.backend, self.root, self.kind).await?;
        let old = self.current().directory(self.root, self.kind);
        let mut report = RehashReport::default();
        let mut after: Option<String> = None;
        loop {
            let page = self.backend.list_page(&old, after.as_deref(), PAGE_KEYS).await?;
            for (key, _size) in page.entries {
                let Some(name) = key.strip_prefix(&old) else { continue };
                if from.is_epoch(name) {
                    continue;
                }
                let (indexed, stored) = match from.read(self.backend, self.cipher, &key).await? {
                    // Released since the listing, or never held by anybody.
                    Held::Nothing | Held::Reservation { .. } => continue,
                    Held::Entry { indexed, stored, .. } => (indexed, stored),
                    Held::Unreadable => {
                        report.checked += 1;
                        report.skipped.push(key);
                        continue;
                    }
                };
                report.checked += 1;
                let Some((hash, rest)) = from.split(name).filter(|(hash, _)| from.reaches(hash, &key)) else {
                    report.skipped.push(key);
                    continue;
                };
                let Some(value) = indexed else {
                    report.without_value.push(key);
                    continue;
                };
                // No lookup of the value finds this one, which was made for another
                // name or index: moved, it would answer for it.
                if self.current.segment(self.root, self.kind, &value) != hash {
                    report.skipped.push(key);
                    continue;
                }
                match self.copy(to, &value, rest, &stored).await? {
                    Copied::Written => report.copied += 1,
                    Copied::AlreadyThere => {}
                    Copied::Conflict => report.conflicts.push(key),
                    Copied::Unreadable => report.skipped.push(key),
                }
            }
            match page.next_after {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        // Completed meanwhile, the index is already read without what was copied
        // last, and abandoned, all of it is for nothing.
        self.next.replaced_by_this(self.backend, self.cipher).await?;
        Ok(report)
    }

    async fn copy(&self, to: To<'_>, value: &[u8], rest: &str, stored: &[u8]) -> Result<Copied> {
        match to {
            To::Flat => {
                let directory = Segment::Hashed(self.next.clone()).directory(self.root, self.kind);
                let key = format!("{directory}{}{rest}", self.next.segment(self.root, self.kind, value));
                write_entry(self.backend, self.cipher, &key, value, stored).await
            }
            To::Sharded(index) => {
                // It only takes text, so nothing else is an entry of it.
                let Ok(raw) = std::str::from_utf8(value) else {
                    return Ok(Copied::Unreadable);
                };
                let held = index
                    .claim_or_compare(self.backend, self.cipher, raw, stored, |_key, held| Ok(held == stored))
                    .await?;
                Ok(match held {
                    sharded_index::Held::Now => Copied::Written,
                    sharded_index::Held::Before => Copied::AlreadyThere,
                    sharded_index::Held::ByAnother => Copied::Conflict,
                })
            }
        }
    }
}
