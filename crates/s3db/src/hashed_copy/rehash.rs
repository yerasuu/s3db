//! `rehash`: giving every entry of a hashed index its name under the secret of the
//! rehash under way, from the value that the entry holds.

use super::clear::{Held, Layout};
use super::{Copied, Shape, entry_may_nest, write_entry};
use crate::backend::{Backend, ListPage};
use crate::capped::Capped;
use crate::cipher::Cipher;
use crate::gathered::Gathered;
use crate::index::{SecondaryIndex, Segment};
use crate::index_hash::IndexHasher;
use crate::multi_index::MultiIndex;
use crate::nesting::{
    ensure_index_listed, is_empty, is_witness, left_out, list_shown_page, may_create, warn_if_hidden,
};
use crate::sharded_index::{self, ShardedIndex};
use anyhow::Result;
use std::collections::HashSet;

/// What the errors call it.
const WHAT: &str = "this rehash of an index";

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
    pub without_value: Capped<String>,
    /// Keys of entries whose value this index already has under the new secret
    /// with something else stored for it. Both are left as they are.
    pub conflicts: Capped<String>,
    /// Keys that aren't entries of this index, or don't open, or are where no lookup
    /// gets to.
    pub skipped: Capped<String>,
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
    /// Also [`crate::ErrorKind::Refused`] if it does leave some out, as MinIO while there is an
    /// object at the key of the directory of the old names, or of a shard, or what is left of a
    /// deleted one. Delete it and run this again; what was copied stays copied. As
    /// [`Self::copy_to_hashed`], it may write a small object there to find out, and removes it.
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
    /// As [`SecondaryIndex::rehash`]. [`crate::ErrorKind::Refused`], copying nothing, also
    /// for a member that [`Self::copy_to_hashed`] refuses to copy. Those that it can't see are
    /// missed here too, and the same warning is logged.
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

/// What a key under the secret in use is to a rehash.
enum Found<'k> {
    /// Released since the listing, or never held by anybody.
    Nothing,
    Skipped,
    WithoutValue,
    Entry {
        value: Vec<u8>,
        /// What follows the hash in the key.
        rest: &'k str,
        stored: Vec<u8>,
    },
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
        if matches!(from, Layout::Flat(Shape::Memberships)) && warn_if_hidden(self.backend, WHAT).await {
            self.ensure_copies_listed(from, &old).await?;
        }
        let mut report = RehashReport::default();
        let mut shown = HashSet::new();
        let mut gathered = Gathered::new(self.backend, "the names of the shards of this index");
        let mut after: Option<String> = None;
        loop {
            let page = self.old_page(from, &old, after.as_deref()).await?;
            for (key, _size) in page.entries {
                let Some(name) = key.strip_prefix(&old) else { continue };
                if from.is_epoch(name) || is_witness(&key) {
                    continue;
                }
                if let (Layout::Sharded(..), Some((shard, _))) = (from, name.split_once('/'))
                    && !shown.contains(shard)
                {
                    gathered.take(shard)?;
                    shown.insert(shard.to_string());
                }
                let found = self.find(from, &key, name).await?;
                report.checked += u64::from(!matches!(found, Found::Nothing));
                let (value, rest, stored) = match found {
                    Found::Nothing => continue,
                    Found::Skipped => {
                        report.skipped.push(key);
                        continue;
                    }
                    Found::WithoutValue => {
                        report.without_value.push(key);
                        continue;
                    }
                    Found::Entry { value, rest, stored } => (value, rest, stored),
                };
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
        self.ensure_shards_shown(from, &old, &shown).await?;
        // Completed meanwhile, the index is already read without what was copied
        // last, and abandoned, all of it is for nothing.
        self.next.replaced_by_this(self.backend, self.cipher).await?;
        Ok(report)
    }

    /// A page of what is in `old`, or the error that says that some of it isn't listed.
    async fn old_page(&self, from: Layout<'_>, old: &str, after: Option<&str>) -> Result<ListPage> {
        let has_directories = !matches!(from, Layout::Flat(Shape::Pointers));
        list_shown_page(self.backend, old, after, WHAT, |_| has_directories).await
    }

    /// Fails if some shard in `old` that isn't in `shown`, those of which the listing had something,
    /// isn't as empty as it looks. What is left of a deleted object at its directory hides all of
    /// it and isn't listed itself.
    async fn ensure_shards_shown(&self, from: Layout<'_>, old: &str, shown: &HashSet<String>) -> Result<()> {
        let Layout::Sharded(index, bits) = from else {
            return Ok(());
        };
        let unseen = index.shards(bits).filter(|shard| {
            let name = shard.strip_prefix(old).and_then(|name| name.strip_suffix('/'));
            !name.is_some_and(|name| shown.contains(name))
        });
        let mut hides = None;
        for shard in unseen {
            // Asked for once, since a backend from outside this crate may not remember it.
            if hides.is_none() {
                hides = Some(!matches!(self.backend.hides_nested_keys().await, Ok(false)));
            }
            if hides == Some(false) {
                break;
            }
            if !is_empty(self.backend, &shard).await? {
                return Err(left_out(WHAT, &shard));
            }
        }
        Ok(())
    }

    /// What `key` has, whose `name` follows the directory of the secret in use.
    async fn find<'k>(&self, from: Layout<'_>, key: &str, name: &'k str) -> Result<Found<'k>> {
        let (indexed, stored) = match from.read(self.backend, self.cipher, key).await? {
            Held::Nothing | Held::Reservation { .. } => return Ok(Found::Nothing),
            Held::Entry { indexed, stored, .. } => (indexed, stored),
            Held::Unreadable => return Ok(Found::Skipped),
        };
        let Some((hash, rest)) = from.split(name).filter(|(hash, _)| from.reaches(hash, key)) else {
            return Ok(Found::Skipped);
        };
        let Some(value) = indexed else {
            return Ok(Found::WithoutValue);
        };
        // No lookup of the value finds this one, which was made for another
        // name or index: moved, it would answer for it.
        if self.current.segment(self.root, self.kind, &value) != hash {
            return Ok(Found::Skipped);
        }
        Ok(Found::Entry { value, rest, stored })
    }

    /// As that of [`super::HashedCopy`], for the entries under `old`.
    async fn ensure_copies_listed(&self, from: Layout<'_>, old: &str) -> Result<()> {
        let mut after: Option<String> = None;
        loop {
            let page = self.old_page(from, old, after.as_deref()).await?;
            for (key, _size) in &page.entries {
                let Some(name) = key.strip_prefix(old) else { continue };
                // By its name first: hardly any does, and the rest needn't be read twice.
                let nests = from
                    .split(name)
                    .is_some_and(|(_, rest)| entry_may_nest(self.root, self.kind, rest));
                if !nests {
                    continue;
                }
                // A copy that is there already only gets compared.
                if let Found::Entry { value, rest, .. } = self.find(from, key, name).await? {
                    let _ = may_create(self.backend, &self.new_key(&value, rest)).await?;
                }
            }
            match page.next_after {
                Some(next) => after = Some(next),
                None => return Ok(()),
            }
        }
    }

    /// The key that a flat index gives the entry.
    fn new_key(&self, value: &[u8], rest: &str) -> String {
        let directory = Segment::Hashed(self.next.clone()).directory(self.root, self.kind);
        format!("{directory}{}{rest}", self.next.segment(self.root, self.kind, value))
    }

    async fn copy(&self, to: To<'_>, value: &[u8], rest: &str, stored: &[u8]) -> Result<Copied> {
        match to {
            To::Flat => {
                let nests = entry_may_nest(self.root, self.kind, rest);
                let key = self.new_key(value, rest);
                write_entry(self.backend, self.cipher, (&key, nests), value, stored).await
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
