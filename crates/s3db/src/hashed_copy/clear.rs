//! `clear_unhashed`: deleting what an index holds outside its hashed names, one
//! entry at a time and only what the hashed index is seen to have too.

use super::{HashedCopy, PAGE_KEYS, Shape, indexed_value, other_segment};
use crate::backend::{Backend, Cas, creations_ended, delete_marking, is_replaced};
use crate::capped::Capped;
use crate::cipher::Cipher;
use crate::collection::MAX_UPDATE_ATTEMPTS;
use crate::gathered::Gathered;
use crate::index::Segment;
use crate::index_hash::{HashedEntry, IndexHasher, generation_of};
use crate::nesting::{hidden_from_page, is_empty, is_witness, warn_if_hidden};
use crate::payload::{StoredObject, read_object};
use crate::sharded_index::{ShardedIndex, open_claim, shard_directories};
use crate::spool::Wanted;
use anyhow::Result;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};

/// What one `clear_unhashed` did.
///
/// Every key in its lists was left where it is. The application may well have
/// released or changed those values since it uses the hashed index: once it is
/// sure that none is needed, [`Backend::delete_many`] takes the [`kept`](Capped::kept) keys of each
/// list. Run it again for those that a list omits.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "entries that weren't deleted are only reported here"]
pub struct UnhashedClearReport {
    /// Keys looked at outside the hashed names in use.
    pub checked: u64,
    /// Deletes the backend confirmed.
    pub deleted: u64,
    /// Deletes it didn't, and entries left because they changed meanwhile or are
    /// of a rehash begun meanwhile: those keys may still be there. Also each directory of the
    /// index with entries that the store stopped listing meanwhile, as MinIO does once there is an
    /// object at its key, or what is left of a deleted one. Run it again, without that object.
    ///
    /// Also the writes [queued](crate::SpooledBackend::enqueue) when it began that would create a key outside the hashed
    /// names, by this backend or by a process that is gone. Deliver them with
    /// [`crate::SpooledBackend::recover_pending`] and run it again. Those of a process that is running can't be seen: a
    /// warning is logged where there may be any.
    pub unconfirmed: u64,
    /// Keys of entries the hashed index doesn't have. Of an earlier secret, also all
    /// those that hold the same as one that doesn't say its value and may be missing: where
    /// [`Backend::hides_nested_keys`], as on MinIO, that is every one that doesn't say it.
    /// [`crate::index_hash::HashedEntry`] has the value of those that say it.
    pub missing: Capped<String>,
    /// Keys of entries whose value the hashed index has with something else
    /// stored for it.
    pub conflicts: Capped<String>,
    /// Keys that aren't entries of this index as described, or don't open, and
    /// those whose name is that of two values, one of them typed, unless the
    /// hashed index has both. Also the entries of a hash secret newer than any
    /// the bucket knows of, as when an older copy of [`crate::INDEX_HASH_KEY`]
    /// was put back. And the epoch record of a sharded index while claims are left next to
    /// it, or may be: also when the store stopped listing them meanwhile, as MinIO does once
    /// there is an object above them. Run it again without that object.
    pub skipped: Capped<String>,
}

impl UnhashedClearReport {
    /// `true` when only the hashed names in use are left, as far as the store lists them.
    ///
    /// Where [`Backend::hides_nested_keys`], as on MinIO, a member of a [`crate::MultiIndex`] below the
    /// key of another, such as `a.json/b` once there is `a`, was hidden before this began,
    /// and so is what is below a deleted object that left a marker, see
    /// [`crate::delete_object_cas`]. Nothing tells of those here; for the first a warning is logged.
    pub fn is_complete(&self) -> bool {
        self.unconfirmed == 0 && self.missing.is_empty() && self.conflicts.is_empty() && self.skipped.is_empty()
    }

    fn left(&self) -> u64 {
        self.unconfirmed + self.missing.total() + self.conflicts.total() + self.skipped.total()
    }

    /// Deletes `key` as it was when `etag` was read. One whose delete fails is
    /// counted and doesn't stop the rest.
    async fn delete(&mut self, backend: &dyn Backend, key: &str, etag: &str) -> Deletion {
        match delete_marking(backend, key, etag).await {
            Ok(Cas::Ok) => {
                self.deleted += 1;
                Deletion::Confirmed
            }
            Ok(Cas::Conflict) => Deletion::Changed,
            // What is there now is only deleted if it is looked at anew.
            Err(error) if is_replaced(&error) => Deletion::Changed,
            Err(error) => {
                tracing::warn!(target: "s3db::hashed_copy", key = %crate::redact::key(key), cause = %crate::redact::cause(error.as_ref()), "couldn't delete an old index entry");
                self.unconfirmed += 1;
                Deletion::Unconfirmed
            }
        }
    }
}

/// What became of a key that was to be deleted.
#[derive(PartialEq, Eq)]
enum Deletion {
    Confirmed,
    Unconfirmed,
    /// Written again or gone since it was read, and left alone.
    Changed,
}

/// How the index keeps its entries, in each of its directories.
#[derive(Clone, Copy)]
pub(crate) enum Layout<'a> {
    Flat(Shape),
    /// With the shard bits its hashed names have now.
    Sharded(&'a ShardedIndex, u8),
}

/// The record a sharded index keeps in each of its directories. Without it the
/// claims next to it can't be found, so it goes after the last of them.
const EPOCH: &str = ".shard-epoch.json";

impl Layout<'_> {
    /// The encoded value in `name`, what follows an index's directory in a key,
    /// and what tells apart the entries of one value.
    pub(super) fn split(self, name: &str) -> Option<(&str, &str)> {
        match self {
            Layout::Flat(shape) => shape.split(name),
            Layout::Sharded(..) => {
                let (_shard, file) = name.split_once('/')?;
                let value = file.strip_suffix(".json").filter(|value| !value.contains('/'))?;
                Some((value, ".json"))
            }
        }
    }

    /// Whether `key` is where a lookup gets to for the hashed entry named `hash`.
    pub(super) fn reaches(self, hash: &str, key: &str) -> bool {
        match self {
            Layout::Flat(_) => true,
            Layout::Sharded(index, bits) => index.key_named(hash, hash, bits) == key,
        }
    }

    pub(super) fn is_epoch(self, name: &str) -> bool {
        matches!(self, Layout::Sharded(..)) && name == EPOCH
    }

    pub(super) async fn read(self, backend: &dyn Backend, cipher: &Cipher, key: &str) -> Result<Held> {
        let (sealed, etag) = match read_object(backend, key).await? {
            StoredObject::Gone => return Ok(Held::Nothing),
            StoredObject::Found { sealed, etag } => (sealed, etag),
            StoredObject::Damaged => return Ok(Held::Unreadable),
        };
        let opened = match self {
            Layout::Flat(_) => open_flat(cipher, key, &sealed).map(Some),
            Layout::Sharded(..) => {
                open_claim(cipher, key, &sealed).map(|claim| claim.map(|claim| (claim.indexed, claim.value)))
            }
        };
        Ok(match opened {
            Ok(Some((indexed, stored))) => Held::Entry { indexed, stored, etag },
            Ok(None) => Held::Reservation { etag },
            Err(_) => Held::Unreadable,
        })
    }
}

fn open_flat(cipher: &Cipher, key: &str, sealed: &[u8]) -> Result<(Option<Vec<u8>>, Vec<u8>)> {
    let plain = cipher.open(key, sealed)?;
    let entry = HashedEntry::parse(&plain)?;
    Ok((entry.indexed.map(<[u8]>::to_vec), entry.stored.to_vec()))
}

/// What a key holds.
pub(super) enum Held {
    Nothing,
    /// Left by a rebalance, for nobody.
    Reservation {
        etag: String,
    },
    Entry {
        /// The value it is of, if it says so. Only a hashed one does.
        indexed: Option<Vec<u8>>,
        /// What the caller stored, serialized.
        stored: Vec<u8>,
        etag: String,
    },
    Unreadable,
}

/// The entries of one secret that is no longer in use.
#[derive(Default)]
struct Earlier {
    entries: Vec<EarlierEntry>,
    /// Deleted once nothing else is left.
    epoch: Option<String>,
    /// Entries kept or not confirmed as deleted.
    left: bool,
    /// Entries that don't open: each may hold the same as any other.
    unreadable: i64,
    /// How many more entries it has of each kind than the hashed index. Only for
    /// the kinds with some entry that doesn't say its value: the others can be
    /// looked for, without counting.
    excess: HashMap<Fingerprint, i64>,
}

impl Earlier {
    /// Counts the entries that have to be compared by their number.
    fn count(&mut self) {
        for entry in self.entries.iter().filter(|entry| entry.hashed_key.is_none()) {
            self.excess.insert(entry.print, self.unreadable);
        }
        for entry in &self.entries {
            if let Some(excess) = self.excess.get_mut(&entry.print) {
                *excess += 1;
            }
        }
    }
}

struct EarlierEntry {
    key: String,
    etag: String,
    print: Fingerprint,
    /// Where the hashed index has it, if the entry says its value.
    hashed_key: Option<String>,
}

type Fingerprint = [u8; 32];

/// Tells entries apart by all that two secrets have in common without the value: what
/// they hold and, in a [`crate::MultiIndex`], the member.
fn fingerprint(rest: &str, stored: &[u8]) -> Fingerprint {
    let mut hash = Sha256::new();
    // With its length, so that no member can pass for the start of a payload.
    hash.update((rest.len() as u64).to_be_bytes());
    hash.update(rest.as_bytes());
    hash.update(stored);
    hash.finalize().into()
}

/// One index whose old entries are being deleted.
pub(crate) struct Clear<'a> {
    root: &'a str,
    kind: &'a str,
    segment: &'a Segment,
    hasher: &'a IndexHasher,
    /// The newest secret there was when this began, see [`IndexHasher::settled`].
    newest: u32,
    from: &'a Segment,
    layout: Layout<'a>,
    /// Whether the index can have had typed keys next to text.
    may_be_typed: bool,
    backend: &'a dyn Backend,
    cipher: &'a Cipher,
}

/// Whether the name of an old entry says which value it is of.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Names {
    /// It is of the one `from` gives it to.
    Certain,
    /// Typed keys are base64 in an index of [`Segment::Raw`] too, so a name that
    /// decodes can be the text or the encoded bytes.
    Mixed,
}

impl<'a> Clear<'a> {
    /// Fails unless `segment` is the bucket's current hashed one.
    pub(crate) async fn new(
        backend: &'a dyn Backend,
        cipher: &'a Cipher,
        (root, kind, segment): (&'a str, &'a str, &'a Segment),
        from: &'a Segment,
        layout: Layout<'a>,
    ) -> Result<Self> {
        let Segment::Hashed(hasher) = segment else {
            crate::error::fail!(
                InvalidInput,
                "clear_unhashed: {root}/{kind} isn't a hashed index, this would delete all of it"
            );
        };
        if matches!(from, Segment::Hashed(_)) {
            crate::error::fail!(
                InvalidInput,
                "clear_unhashed: takes the segment {root}/{kind} had before it was hashed, Segment::Raw or \
                 Segment::Base64"
            );
        }
        // With a secret that was replaced, or one not in use yet, the entries the
        // application reads are the ones this would delete.
        let newest = hasher.settled(backend, cipher).await?;
        Ok(Clear {
            root,
            kind,
            segment,
            hasher,
            newest,
            from,
            // Only a `SecondaryIndex` takes them.
            may_be_typed: matches!(layout, Layout::Flat(Shape::Pointers)),
            layout,
            backend,
            cipher,
        })
    }

    /// On the caller's word that the index never had any.
    pub(super) fn without_typed_keys(mut self) -> Self {
        self.may_be_typed = false;
        self
    }

    pub(crate) async fn run(&self, known: &[u8]) -> Result<UnhashedClearReport> {
        self.require_known(known).await?;
        if matches!(self.layout, Layout::Flat(Shape::Memberships)) {
            warn_if_hidden(self.backend, "clearing this index").await;
        }
        let mut report = UnhashedClearReport::default();
        self.nothing_on_its_way(&mut report).await?;
        let names = self.names().await?;
        let mut earlier = self.clear_plain(names, &mut report).await?;
        if !earlier.is_empty() {
            earlier.values_mut().for_each(Earlier::count);
            // One that isn't listed isn't counted either, and another that is missing would
            // pass for present. Looking for what hides it now wouldn't tell: it can have come
            // and gone during the listing. Not compared, all of them count as missing.
            if earlier.values().any(|secret| !secret.excess.is_empty())
                && !warn_if_hidden(self.backend, "clearing this index").await
            {
                self.compare_with_current(&mut earlier).await?;
            }
            for (directory, secret) in earlier {
                self.clear_earlier(&directory, secret, &mut report).await?;
            }
        }
        Ok(report)
    }

    /// Waits for the creations outside the hashed names that were given up, which the listing would miss, and counts
    /// those that are queued. They aren't dropped: the hashed index may not have what they claim, and that is for the
    /// report to say once they are there.
    ///
    /// The hashed names in use, and those of a rehash begun meanwhile, are written all the time: nothing waits for them.
    ///
    /// # Errors
    ///
    /// Those of [`creations_ended`].
    async fn nothing_on_its_way(&self, report: &mut UnhashedClearReport) -> Result<()> {
        let all = format!("{}/{}/", self.root, self.kind);
        let keep = self.segment.directory(self.root, self.kind);
        let is_cleared = |key: &str| {
            let name = key.strip_prefix(&all).unwrap_or_default();
            let is_newer = split_secret(name).is_some_and(|(_, generation, _)| generation > self.newest);
            !key.starts_with(&keep) && !is_newer && !is_witness(key)
        };
        // In this order: one that is delivered in between is there for the listing.
        if let Some(spool) = self.backend.as_spool() {
            let mut queued = spool.queued_under(&all, Wanted::Creations).await?;
            queued.retain(|key| is_cleared(key));
            if !queued.is_empty() {
                tracing::warn!(target: "s3db::hashed_copy", queued = queued.len(), "there are queued writes that would create old index entries: deliver them with recover_pending and run this again");
                report.unconfirmed += queued.len() as u64;
            }
        }
        creations_ended(self.backend, &all, is_cleared).await
    }

    /// Fails unless the hashed index has `known`.
    async fn require_known(&self, known: &[u8]) -> Result<()> {
        let (root, kind, from) = (self.root, self.kind, self.from);
        // The value stays out of the messages, which may be logged.
        if known.is_empty() || !self.is_hashed(known).await? {
            crate::error::fail!(
                InvalidInput,
                "clear_unhashed: the hashed index {root}/{kind} has no entry that opens for the known value. Nothing \
                 was deleted. If the application finds it in the old index, the hashed one was never made or was \
                 made wrong: use copy_to_hashed, or reindex, first"
            );
        }
        // The copy of an index described wrong has every name hashed as if it
        // were the value, and compares equal: only `known` tells. It can be in
        // the hashed index all the same, claimed there since.
        let Layout::Flat(shape) = self.layout else {
            return Ok(());
        };
        let copy = HashedCopy {
            root,
            kind,
            hasher: self.hasher,
            from,
            shape,
        };
        let old = from.directory(root, kind);
        let other = other_segment(from);
        if !copy.has_entry(self.backend, self.cipher, &old, from, known).await?
            && copy.has_entry(self.backend, self.cipher, &old, &other, known).await?
        {
            crate::error::fail!(
                InvalidInput,
                "clear_unhashed: {root}/{kind} has the known value under the name Segment::{other:?} gives it, not \
                 Segment::{from:?}. Nothing was deleted. Pass Segment::{other:?}, and check that the copy was made \
                 with it"
            );
        }
        Ok(())
    }

    /// Whether the index can hold text and typed keys side by side. Always when
    /// it is said to be raw and not without them, since nothing stored tells the two apart; when it is
    /// said to be base64, if an entry has a name that isn't.
    async fn names(&self) -> Result<Names> {
        if !self.may_be_typed {
            return Ok(Names::Certain);
        }
        if matches!(self.from, Segment::Raw) {
            return Ok(Names::Mixed);
        }
        let old = self.from.directory(self.root, self.kind);
        let mut after: Option<String> = None;
        loop {
            let page = self.backend.list_page(&old, after.as_deref(), PAGE_KEYS).await?;
            for (key, _size) in &page.entries {
                let is_text = key
                    .strip_prefix(&old)
                    .filter(|name| !name.starts_with('.'))
                    .and_then(|name| self.layout.split(name))
                    .is_some_and(|(encoded, _)| indexed_value(self.from, encoded).is_none());
                // It has to open: anybody who can write to the bucket can add a name.
                if is_text && matches!(self.read(key).await?, Held::Entry { .. }) {
                    return Ok(Names::Mixed);
                }
            }
            match page.next_after {
                Some(next) => after = Some(next),
                None if after.is_some() && page.entries.is_empty() => break,
                None => return Ok(Names::Certain),
            }
        }
        // There was more after the page before. Released meanwhile, or hidden by an object
        // created above the index, and a text among it would have made the names uncertain.
        Ok(match self.backend.hides_nested_keys().await {
            Ok(false) => Names::Certain,
            Ok(true) | Err(_) => Names::Mixed,
        })
    }

    /// Whether the hashed index has an entry of `value`.
    async fn is_hashed(&self, value: &[u8]) -> Result<bool> {
        if !matches!(self.layout, Layout::Flat(Shape::Memberships)) {
            let held = self.read(&self.hashed_key(value, ".json")).await?;
            return Ok(matches!(held, Held::Entry { .. }));
        }
        let members = self.hashed_key(value, "/");
        let mut after: Option<String> = None;
        loop {
            let page = self.backend.list_page(&members, after.as_deref(), PAGE_KEYS).await?;
            for (key, _size) in &page.entries {
                if key.ends_with(".json") && matches!(self.read(key).await?, Held::Entry { .. }) {
                    return Ok(true);
                }
            }
            match page.next_after {
                Some(next) => after = Some(next),
                None => return Ok(false),
            }
        }
    }

    async fn read(&self, key: &str) -> Result<Held> {
        self.layout.read(self.backend, self.cipher, key).await
    }

    /// Where the hashed index has the entry of `value` that ends in `rest`.
    fn hashed_key(&self, value: &[u8], rest: &str) -> String {
        let name = self.hasher.segment(self.root, self.kind, value);
        match self.layout {
            Layout::Flat(_) => format!("{}{name}{rest}", self.segment.directory(self.root, self.kind)),
            Layout::Sharded(index, bits) => index.key_named(&name, &name, bits),
        }
    }

    /// Deletes the entries that aren't hashed and have their hashed twin, each
    /// right after looking.
    /// Returns those of other secrets, which say nothing of their value.
    async fn clear_plain(&self, names: Names, report: &mut UnhashedClearReport) -> Result<BTreeMap<String, Earlier>> {
        let all = format!("{}/{}/", self.root, self.kind);
        let keep = self.segment.directory(self.root, self.kind);
        let mut earlier = BTreeMap::<String, Earlier>::new();
        let mut gathered = Gathered::new(self.backend, "the entries of earlier secrets in this index");
        let mut epoch = None;
        // What `report` lists of the entries that aren't hashed: the ones of
        // other secrets don't need the epoch record of these.
        let mut left_by_others = 0;
        let mut newest = self.newest;
        let mut after: Option<String> = None;
        loop {
            let page = self.backend.list_page(&all, after.as_deref(), PAGE_KEYS).await?;
            // What is in the hashed names in use isn't cleared.
            let is_cleared = |directory: &str| !directory.starts_with(&keep);
            let hidden = hidden_from_page(self.backend, &all, after.as_deref(), &page, is_cleared).await?;
            report.unconfirmed += hidden.len() as u64;
            for (key, _size) in page.entries {
                let Some(name) = key.strip_prefix(&all).filter(|_| !key.starts_with(&keep)) else {
                    continue;
                };
                if is_witness(&key) {
                    continue;
                }
                report.checked += 1;
                if let Some((directory, generation, name)) = split_secret(name) {
                    let before = report.left();
                    if generation <= self.newest {
                        if !earlier.contains_key(directory) {
                            gathered.take(directory)?;
                        }
                        let secret = earlier.entry(directory.to_string()).or_default();
                        self.note_earlier(&key, name, secret, report, &mut gathered).await?;
                    } else {
                        // Of a rehash begun since the check, which may be the
                        // one in use by now.
                        if generation > newest {
                            newest = IndexHasher::newest_generation(self.backend, self.cipher).await?;
                        }
                        if generation > newest {
                            report.skipped.push(key);
                        } else {
                            report.unconfirmed += 1;
                        }
                    }
                    left_by_others += report.left() - before;
                } else if self.layout.is_epoch(name) {
                    epoch = Some(key);
                } else {
                    self.clear_entry(&key, name, names, report).await?;
                }
            }
            match page.next_after {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        if let Some(epoch) = epoch {
            if report.left() == left_by_others {
                self.clear_epoch(epoch, &all, report).await?;
            } else {
                report.skipped.push(epoch);
            }
        }
        Ok(earlier)
    }

    /// Deletes `key` if the hashed index has the same, or reports it. Compares
    /// again what was written since it was read: a claim or a release made in
    /// the old layout is not in the hashed one.
    async fn clear_entry(&self, key: &str, name: &str, names: Names, report: &mut UnhashedClearReport) -> Result<()> {
        for _ in 0..MAX_UPDATE_ATTEMPTS {
            let etag = match self.twin(key, name, names).await? {
                Twin::Same { etag } => etag,
                Twin::Gone => return Ok(()),
                Twin::Missing => {
                    report.missing.push(key.to_string());
                    return Ok(());
                }
                Twin::Different => {
                    report.conflicts.push(key.to_string());
                    return Ok(());
                }
                Twin::Unknown => {
                    report.skipped.push(key.to_string());
                    return Ok(());
                }
            };
            if report.delete(self.backend, key, &etag).await != Deletion::Changed {
                return Ok(());
            }
        }
        report.unconfirmed += 1;
        Ok(())
    }

    /// Deletes the epoch record of `directory`, whose claims were all deleted,
    /// unless one was made there after the listing had gone past it.
    async fn clear_epoch(&self, epoch: String, directory: &str, report: &mut UnhashedClearReport) -> Result<()> {
        // Read before looking for claims, so that a rebalance begun since then
        // makes the delete fail.
        let (sealed, etag) = match read_object(self.backend, &epoch).await? {
            StoredObject::Gone => return Ok(()),
            StoredObject::Found { sealed, etag } => (sealed, etag),
            StoredObject::Damaged => {
                report.skipped.push(epoch);
                return Ok(());
            }
        };
        // Sorts after the directories of the hashed names and before every shard, and before
        // an object called as one, which would keep its claims out of the listing.
        let before_shards = format!("{directory}/");
        let claims = self
            .backend
            .list_page(directory, Some(&before_shards), PAGE_KEYS)
            .await?;
        let is_empty = claims.next_after.is_none() && claims.entries.iter().all(|(key, _size)| is_witness(key));
        if !is_empty || !self.are_shards_empty(&epoch, &sealed, directory).await? {
            report.skipped.push(epoch);
        } else if report.delete(self.backend, &epoch, &etag).await == Deletion::Changed {
            report.unconfirmed += 1;
        }
        Ok(())
    }

    /// Whether the shards that `epoch`, the record in `directory`, says there are have no claim,
    /// after a listing that showed none. Where [`Backend::hides_nested_keys`] that says nothing,
    /// and to list something known next to it doesn't help: what hid them can have come and
    /// gone between the two.
    async fn are_shards_empty(&self, epoch: &str, sealed: &[u8], directory: &str) -> Result<bool> {
        if matches!(self.backend.hides_nested_keys().await, Ok(false)) {
            return Ok(true);
        }
        let Some(shards) = shard_directories(self.cipher, epoch, sealed, directory) else {
            return Ok(false);
        };
        for shard in shards {
            if !is_empty(self.backend, &shard).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn twin(&self, key: &str, name: &str, names: Names) -> Result<Twin> {
        let entry = self
            .layout
            .split(name)
            // No value starts with a `.`.
            .filter(|_| !name.starts_with('.'))
            .and_then(|(encoded, rest)| Some((encoded, indexed_value(self.from, encoded)?, rest)));
        let Some((encoded, value, rest)) = entry else {
            return Ok(Twin::Unknown);
        };
        let (old, etag) = match self.read(key).await? {
            Held::Entry { stored, etag, .. } => (stored, etag),
            Held::Reservation { etag } => return Ok(Twin::Same { etag }),
            Held::Nothing => return Ok(Twin::Gone),
            Held::Unreadable => return Ok(Twin::Unknown),
        };
        let twin = self.hashed_twin(&value, rest, &old, etag).await?;
        // A copy hashes the name as `from` reads it, so the twin of an entry it
        // read wrong is there and holds the same, and no lookup finds it.
        if matches!(twin, Twin::Same { .. })
            && names == Names::Mixed
            && let Some(other) = indexed_value(&other_segment(self.from), encoded)
            && !matches!(self.read(&self.hashed_key(&other, rest)).await?, Held::Entry { stored, .. } if stored == old)
        {
            return Ok(Twin::Unknown);
        }
        Ok(twin)
    }

    /// How the hashed index has the entry of `value` that ends in `rest` and holds
    /// `stored`, read with `etag`.
    async fn hashed_twin(&self, value: &[u8], rest: &str, stored: &[u8], etag: String) -> Result<Twin> {
        Ok(match self.read(&self.hashed_key(value, rest)).await? {
            Held::Entry { stored: held, .. } if held == stored => Twin::Same { etag },
            Held::Entry { .. } | Held::Unreadable => Twin::Different,
            Held::Nothing | Held::Reservation { .. } => Twin::Missing,
        })
    }

    async fn note_earlier(
        &self,
        key: &str,
        name: &str,
        secret: &mut Earlier,
        report: &mut UnhashedClearReport,
        gathered: &mut Gathered,
    ) -> Result<()> {
        if self.layout.is_epoch(name) {
            secret.epoch = Some(key.to_string());
            return Ok(());
        }
        let Some((_hash, rest)) = self.layout.split(name) else {
            report.skipped.push(key.to_string());
            secret.left = true;
            return Ok(());
        };
        match self.read(key).await? {
            Held::Entry { indexed, stored, etag } => {
                let hashed_key = indexed.map(|value| self.hashed_key(&value, rest));
                for kept in [key, &etag].into_iter().chain(hashed_key.as_deref()) {
                    gathered.take(kept)?;
                }
                secret.entries.push(EarlierEntry {
                    key: key.to_string(),
                    etag,
                    print: fingerprint(rest, &stored),
                    hashed_key,
                });
            }
            Held::Reservation { etag } => {
                secret.left |= !self.delete_or_count(key, &etag, report).await;
            }
            Held::Nothing => {}
            Held::Unreadable => {
                report.skipped.push(key.to_string());
                secret.left = true;
                secret.unreadable += 1;
            }
        }
        Ok(())
    }

    /// Takes what the hashed index has from the count of each earlier secret.
    async fn compare_with_current(&self, earlier: &mut BTreeMap<String, Earlier>) -> Result<()> {
        let current = self.segment.directory(self.root, self.kind);
        let mut after: Option<String> = None;
        loop {
            let page = self.backend.list_page(&current, after.as_deref(), PAGE_KEYS).await?;
            for (key, _size) in &page.entries {
                let Some((hash, rest)) = key.strip_prefix(&current).and_then(|name| self.layout.split(name)) else {
                    continue;
                };
                // One that a lookup wouldn't reach vouches for nothing.
                if !self.layout.reaches(hash, key) {
                    continue;
                }
                let Held::Entry { stored, .. } = self.read(key).await? else {
                    continue;
                };
                let print = fingerprint(rest, &stored);
                for secret in earlier.values_mut() {
                    if let Some(excess) = secret.excess.get_mut(&print) {
                        *excess -= 1;
                    }
                }
            }
            match page.next_after {
                Some(next) => after = Some(next),
                None => return Ok(()),
            }
        }
    }

    /// Deletes the entries of an earlier secret that the hashed index has too: the
    /// same, if they say their value, or else as many of. Of equal ones that don't
    /// say it, it can't tell which is missing, so it keeps them all, those that do
    /// included: with some of them deleted the next run would find nothing wrong.
    async fn clear_earlier(&self, directory: &str, secret: Earlier, report: &mut UnhashedClearReport) -> Result<()> {
        let mut left = secret.left;
        for entry in secret.entries {
            let is_missing = secret.excess.get(&entry.print).is_some_and(|excess| *excess > 0);
            let held = match &entry.hashed_key {
                Some(hashed_key) if !is_missing => self.print_at(hashed_key).await?,
                _ => (!is_missing).then_some(entry.print),
            };
            match held {
                Some(print) if print == entry.print => {
                    left |= !self.delete_or_count(&entry.key, &entry.etag, report).await;
                }
                Some(_) => {
                    report.conflicts.push(entry.key);
                    left = true;
                }
                None => {
                    report.missing.push(entry.key);
                    left = true;
                }
            }
        }
        if let Some(epoch) = secret.epoch {
            if left {
                report.skipped.push(epoch);
            } else {
                let directory = format!("{}/{}/{directory}/", self.root, self.kind);
                self.clear_epoch(epoch, &directory, report).await?;
            }
        }
        Ok(())
    }

    /// The fingerprint of the entry at `key`, a name of the hashed index. `None` if
    /// nobody has it, and that of nothing if it can't be read.
    async fn print_at(&self, key: &str) -> Result<Option<Fingerprint>> {
        let directory = self.segment.directory(self.root, self.kind);
        let name = key.strip_prefix(&directory).unwrap_or_default();
        let rest = self.layout.split(name).map_or("", |(_hash, rest)| rest);
        Ok(match self.read(key).await? {
            Held::Entry { stored, .. } => Some(fingerprint(rest, &stored)),
            Held::Nothing | Held::Reservation { .. } => None,
            Held::Unreadable => Some(fingerprint("", b"")),
        })
    }

    /// Whether `key` was deleted. One of an earlier secret that has changed since
    /// it was read isn't looked at again: what was counted is no longer what
    /// there is, and only another run counts it right.
    async fn delete_or_count(&self, key: &str, etag: &str, report: &mut UnhashedClearReport) -> bool {
        let deletion = report.delete(self.backend, key, etag).await;
        if deletion == Deletion::Changed {
            report.unconfirmed += 1;
        }
        deletion == Deletion::Confirmed
    }
}

/// How an old entry compares with its hashed one.
enum Twin {
    /// Also for an old key nobody holds, which needs none. With the etag of the
    /// old one.
    Same {
        etag: String,
    },
    Missing,
    Different,
    /// The old key says nothing that could be looked for, or not for sure what.
    Unknown,
    /// Deleted since the listing.
    Gone,
}

/// Splits `name` into the directory of a hash secret, with its generation, and
/// what follows it.
fn split_secret(name: &str) -> Option<(&str, u32, &str)> {
    let (directory, rest) = name.split_once('/')?;
    Some((directory, generation_of(directory)?, rest))
}
