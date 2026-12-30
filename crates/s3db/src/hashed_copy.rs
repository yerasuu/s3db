//! Moving an index that already has entries to [`Segment::Hashed`], in two
//! steps that can each be run again: `copy_to_hashed` gives every entry of the
//! old layout a hashed twin, and `clear_unhashed` deletes the old entries that
//! have theirs, once the application reads the new layout.
//!
//! Between the two, readers of either layout find every entry. Writers have to
//! be stopped from the copy until they use the hashed index: a value claimed or
//! released in one layout meanwhile is not followed in the other.
//!
//! The copy works from the entries of the index alone, so it also moves those
//! that no collection can give back: `claim_inline`, `claim_once_typed`, and
//! pointers written by hand. A [`crate::ShardedIndex`] has no copy: make it
//! again with `reindex` and clear the old layout.
//!
//! Hashing doesn't undo what the old names already gave away: they stay in the
//! storage provider's logs and in the old versions of a versioned bucket.

use crate::backend::{Backend, Cas, ListPage};
use crate::capped::Capped;
use crate::cipher::{Cipher, CompressionStrategy};
use crate::collection::MAX_UPDATE_ATTEMPTS;
use crate::error::ErrorKind;
use crate::index::{IndexKey, SecondaryIndex, Segment};
use crate::index_hash::{HashedEntry, IndexHasher};
use crate::multi_index::MultiIndex;
use crate::nesting::{ensure_index_listed, index_may_nest, is_witness, list_shown_page, may_create, warn_if_hidden};
use crate::payload::{StoredObject, read_object};
use anyhow::Result;

pub(crate) mod clear;
pub(crate) mod rehash;

pub use clear::UnhashedClearReport;
use clear::{Clear, Layout};
pub use rehash::RehashReport;

/// Keys listed at a time.
const PAGE_KEYS: usize = 1000;

/// What one `copy_to_hashed` did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "entries that weren't copied are only reported here"]
pub struct HashedCopyReport {
    /// Entries of the old layout looked at.
    pub checked: u64,
    /// Entries this run wrote under their hash, one that was there without its
    /// value included (see [`crate::index_hash`]). The rest of [`Self::checked`]
    /// already had their copy, or are in one of the lists below.
    pub copied: u64,
    /// Keys of old entries whose hashed name holds something else: the value
    /// was claimed in the hashed index while this one still had it. Both are
    /// left as they are.
    pub conflicts: Capped<String>,
    /// Keys under the index's prefix that aren't entries of the old layout as
    /// described, or don't open: not copied, and `clear_unhashed` leaves them
    /// too.
    pub skipped: Capped<String>,
}

impl HashedCopyReport {
    /// `true` when every entry of the old layout has its hashed copy.
    pub fn is_complete(&self) -> bool {
        self.conflicts.is_empty() && self.skipped.is_empty()
    }
}

impl SecondaryIndex {
    /// Copies every entry this index has under `from`, the segment it used
    /// until now, to its hashed name. `self` is the index as it will be:
    /// same `root` and `kind`, with [`Segment::Hashed`].
    ///
    /// `known` is a value this index has now, as the application passes it to
    /// [`Self::resolve`] or [`Self::resolve_typed`]. Nothing stored says how the
    /// names were made, and with the wrong `from`, or a mistyped `root` or
    /// `kind`, the copy would end without an error and find none of the values:
    /// so it starts only once it has opened the entry of `known` under the name
    /// `from` gives it. Take it from the application's own data. One read from a
    /// listing of the bucket proves nothing, since it is a name already.
    ///
    /// Nothing is deleted or changed in the old layout. Run it with writers
    /// stopped, again after an interruption, and until the report is complete;
    /// then switch the application to this index and call
    /// [`Self::clear_unhashed`]. Before that, which can't be undone, resolve in
    /// this index some more values that the application has: `known` vouches for
    /// the entries made as its own was, and for no others.
    ///
    /// Entries made with `claim_once_typed` are base64 whatever the segment
    /// was: for an index that only has those, pass [`Segment::Base64`]. In one
    /// under [`Segment::Raw`] that mixes them with `&str` values the two can't
    /// be told apart, so it takes two copies: from [`Segment::Raw`] with a text
    /// as `known`, and from [`Segment::Base64`] with a typed key, whose report
    /// has the texts that don't decode as `skipped`. Either one alone misses
    /// values that the report doesn't tell of. Each entry whose name decodes
    /// also gets a hashed one that nothing looks for.
    ///
    /// # Errors
    ///
    /// When this index isn't hashed or `from` is, and when the bucket can't be
    /// read or written. What was copied before an error stays copied.
    ///
    /// [`crate::ErrorKind::Conflict`] when its [`IndexHasher`] is neither the
    /// bucket's nor the one of the rehash under way: before anything is copied, or
    /// at the end if that changed meanwhile.
    ///
    /// [`crate::ErrorKind::Refused`], before anything is copied, where the store may leave
    /// entries of this index out of its listings: see [`Self::put_raw`]. The same if it does,
    /// as MinIO while there is an object at the key of the index's directory
    /// (`users.index/email`), or what is left of a deleted one: delete it and run this again.
    /// If that begins during the copy, what was copied before stays copied. Where
    /// [`Backend::hides_nested_keys`], and only if a page of the listing leaves it in doubt,
    /// this writes a small object in the directory to find out, and removes it.
    ///
    /// Before anything is copied, when `known` has no entry that opens under the
    /// name `from` gives it, which is also how an index with no entries, or
    /// cleared already, ends.
    ///
    /// With [`Segment::Raw`], also when every entry has a name that
    /// [`Segment::Base64`] could have given, in case `known` was one of those
    /// names and not a value.
    /// Text is always recognised, and so are bytes, 8 or more, whose length
    /// isn't a multiple of 3. An index of values that really are such names is
    /// refused too: make its hashed one with [`Self::reindex`] or by claiming
    /// them in it.
    pub async fn copy_to_hashed(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        from: Segment,
        known: &(impl IndexKey + ?Sized),
    ) -> Result<HashedCopyReport> {
        let copy = HashedCopy::new(self.root, self.kind, &self.segment, &from, Shape::Pointers)?;
        copy.run(backend, cipher, &known.key_bytes()).await
    }

    /// Deletes the entries of this index that aren't under its hashed names,
    /// each only if the hashed index has it too. Run it again until the report
    /// is complete, or until what it lists is known not to be needed.
    ///
    /// `known` is a value this index has now, as for [`Self::copy_to_hashed`],
    /// and `from` the segment the old entries were made with. Take `known` from
    /// the application's data: nothing stored tells a copy made with the wrong
    /// segment from a right one, and it would find none of the values.
    ///
    /// - An entry of [`Segment::Raw`] or [`Segment::Base64`] is deleted when its
    ///   value resolves here to the same. One released or claimed again since
    ///   the application uses this index is kept and reported: don't copy again
    ///   to make up for it, that would bring back what was released.
    /// - Under [`Segment::Raw`], a name that is also valid base64 may be a text or
    ///   the key of a `claim_once_typed`, copied wrong as if it were a text. It is
    ///   deleted only when this index has both, which takes the two copies that
    ///   [`Self::copy_to_hashed`] describes, and is otherwise in
    ///   [`UnhashedClearReport::skipped`]. That includes every UUID and
    ///   the usual hexadecimal digests: if the index never had a typed key, use
    ///   [`Self::clear_unhashed_untyped`], which deletes them.
    ///   The same goes for [`Segment::Base64`] when some entry has a name that
    ///   isn't base64. If all of them are, it can't tell a text from a typed key.
    /// - An entry of an earlier secret, after a rehash or an abandoned one, is
    ///   compared by the value it holds (`from` doesn't matter for it), and deleted
    ///   when that resolves here to the same. One without its value is deleted when
    ///   this index has at least as many entries that hold the same, so an index
    ///   made again only in part keeps them. That says that none is missing by
    ///   count, not which values they are of: resolve some more first. A
    ///   damaged one counts as one that holds the same. Where [`Backend::hides_nested_keys`],
    ///   as on MinIO, some may not be counted, so it is kept, in
    ///   [`UnhashedClearReport::missing`].
    /// - An entry of a rehash that begins while this runs is never deleted, also
    ///   when the rehash is completed meanwhile. It is left for another run, in
    ///   [`UnhashedClearReport::unconfirmed`].
    ///
    /// An old entry written again meanwhile, by a writer that hasn't left the
    /// old layout, is compared again or kept, never deleted unseen. A
    /// [`Backend`] from outside this crate without [`Backend::delete_cas`] can't promise
    /// that: there the entry is looked at right before a plain delete, and what is written in
    /// between is lost. A value claimed only in the old layout after this has
    /// listed its place stays there, and is found by the next run.
    ///
    /// # Errors
    ///
    /// Before anything is deleted: [`crate::ErrorKind::InvalidInput`] when this
    /// index isn't hashed or `from` is, when `known` has no entry here, and when
    /// it has an old one under the name of the segment that isn't `from`.
    /// Also when its [`IndexHasher`] isn't the bucket's current one (see
    /// [`IndexHasher::ensure_current`]) or a rehash is under way.
    ///
    /// Also [`crate::ErrorKind::Conflict`] while a creation of an old entry that was cut off may still land, as with
    /// [`crate::delete_prefix`]. One that its caller only gave up on is waited for. Those of hashed entries don't count.
    ///
    /// When the bucket can't be read. What was deleted before that had its
    /// hashed entry.
    pub async fn clear_unhashed(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        from: Segment,
        known: &(impl IndexKey + ?Sized),
    ) -> Result<UnhashedClearReport> {
        let index = (self.root, self.kind, &self.segment);
        let clear = Clear::new(backend, cipher, index, &from, Layout::Flat(Shape::Pointers)).await?;
        clear.run(&known.key_bytes()).await
    }

    /// [`Self::clear_unhashed`] from [`Segment::Raw`], for an index that never had a
    /// typed key: nothing was ever claimed in it with [`Self::claim_once_typed`]. That
    /// is for the caller to know, since nothing stored tells.
    ///
    /// It then deletes the entries whose name is also valid base64 like any other, as
    /// those of UUIDs and hexadecimal digests, which [`Self::clear_unhashed`] leaves in
    /// [`UnhashedClearReport::skipped`]. Everything else is as there: only what this
    /// index has with the same stored for it is deleted.
    ///
    /// If it did have typed keys and they were copied as if they were text, their old
    /// entries are deleted and [`Self::resolve_typed`] no longer finds them anywhere.
    ///
    /// # Errors
    ///
    /// As [`Self::clear_unhashed`].
    pub async fn clear_unhashed_untyped(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        known: &str,
    ) -> Result<UnhashedClearReport> {
        let index = (self.root, self.kind, &self.segment);
        let clear = Clear::new(backend, cipher, index, &Segment::Raw, Layout::Flat(Shape::Pointers)).await?;
        clear.without_typed_keys().run(known.as_bytes()).await
    }
}

impl MultiIndex {
    /// [`SecondaryIndex::copy_to_hashed`] for the memberships of this index,
    /// payloads included. `known` is a value that has members now.
    ///
    /// # Errors
    ///
    /// As [`SecondaryIndex::copy_to_hashed`]. [`crate::ErrorKind::Refused`], before anything
    /// is copied, also when the copy of some member would be an entry that [`Self::add`]
    /// refuses to create, such as that of `a.json/b` on MinIO: add it under another name
    /// and remove it first. One that the store already leaves out of its listings because of
    /// another member (`a.json/b` next to `a`), or of what is left of a deleted object at the
    /// directory of its value, can't be seen here: a warning is logged where there may be any.
    pub async fn copy_to_hashed(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        from: Segment,
        known: &(impl IndexKey + ?Sized),
    ) -> Result<HashedCopyReport> {
        let copy = HashedCopy::new(&self.root, &self.kind, &self.segment, &from, Shape::Memberships)?;
        copy.run(backend, cipher, &known.key_bytes()).await
    }

    /// [`SecondaryIndex::clear_unhashed`] for the memberships of this index.
    /// `known` is a value that has members now.
    ///
    /// # Errors
    ///
    /// As [`SecondaryIndex::clear_unhashed`].
    pub async fn clear_unhashed(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        from: Segment,
        known: &(impl IndexKey + ?Sized),
    ) -> Result<UnhashedClearReport> {
        let index = (self.root.as_ref(), self.kind.as_ref(), &self.segment);
        let clear = Clear::new(backend, cipher, index, &from, Layout::Flat(Shape::Memberships)).await?;
        clear.run(&known.key_bytes()).await
    }
}

/// How the keys of an index go on after its prefix.
#[derive(Clone, Copy)]
pub(crate) enum Shape {
    /// `<value>.json`
    Pointers,
    /// `<value>/<member>.json`
    Memberships,
}

impl Shape {
    /// The encoded value in `name`, what follows the index's prefix in a key,
    /// and whatever comes after it. `None` for a key that isn't an entry.
    fn split(self, name: &str) -> Option<(&str, &str)> {
        match self {
            Shape::Pointers => {
                let value = name.strip_suffix(".json").filter(|value| !value.contains('/'))?;
                Some((value, ".json"))
            }
            Shape::Memberships => {
                let (value, _member) = name.split_once('/')?;
                name.ends_with(".json").then(|| name.split_at(value.len()))
            }
        }
    }
}

/// One index being copied from its old layout to its hashed one.
struct HashedCopy<'a> {
    root: &'a str,
    kind: &'a str,
    hasher: &'a IndexHasher,
    from: &'a Segment,
    shape: Shape,
}

enum Copied {
    Written,
    AlreadyThere,
    Conflict,
    Unreadable,
}

impl<'a> HashedCopy<'a> {
    fn new(root: &'a str, kind: &'a str, to: &'a Segment, from: &'a Segment, shape: Shape) -> Result<Self> {
        let Segment::Hashed(hasher) = to else {
            crate::error::fail!(
                InvalidInput,
                "copy_to_hashed: {root}/{kind} isn't a hashed index, there is nowhere to copy to"
            );
        };
        if matches!(from, Segment::Hashed(_)) {
            crate::error::fail!(
                InvalidInput,
                "copy_to_hashed: copies from Segment::Raw or Segment::Base64; a hashed entry doesn't say its value"
            );
        }
        Ok(HashedCopy {
            root,
            kind,
            hasher,
            from,
            shape,
        })
    }

    async fn run(&self, backend: &dyn Backend, cipher: &Cipher, known: &[u8]) -> Result<HashedCopyReport> {
        self.hasher.ensure_in_use(backend, cipher).await?;
        ensure_index_listed(backend, self.root, self.kind).await?;
        let old = self.from.directory(self.root, self.kind);
        let new = Segment::Hashed(self.hasher.clone()).directory(self.root, self.kind);
        self.require_known(backend, cipher, &old, known).await?;
        if matches!(self.from, Segment::Raw) {
            self.refuse_encoded_names(backend, cipher, &old).await?;
        }
        if matches!(self.shape, Shape::Memberships) && warn_if_hidden(backend, "this copy of an index").await {
            self.ensure_copies_listed(backend, cipher, &old, &new).await?;
        }
        let mut report = HashedCopyReport::default();
        let mut after: Option<String> = None;
        loop {
            let page = self.old_page(backend, &old, after.as_deref()).await?;
            for (key, _size) in &page.entries {
                let Some(name) = key.strip_prefix(&old) else { continue };
                // The hashed directories and a sharded layout's epoch: no
                // value starts with a `.`.
                if name.starts_with('.') || is_witness(key) {
                    continue;
                }
                report.checked += 1;
                let Some((value, rest)) = self.entry(name) else {
                    report.skipped.push(key.clone());
                    continue;
                };
                let new_key = self.new_key(&new, &value, rest);
                let nests = entry_may_nest(self.root, self.kind, rest);
                match copy_entry(backend, cipher, key, (&new_key, nests), &value).await? {
                    Copied::Written => report.copied += 1,
                    Copied::AlreadyThere => {}
                    Copied::Conflict => report.conflicts.push(key.clone()),
                    Copied::Unreadable => report.skipped.push(key.clone()),
                }
            }
            match page.next_after {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        // Out of use meanwhile, nothing that was copied since is ever found.
        self.hasher.ensure_in_use(backend, cipher).await?;
        Ok(report)
    }

    /// A page of what is in `old`, or the error that says that some of it isn't listed.
    async fn old_page(&self, backend: &dyn Backend, old: &str, after: Option<&str>) -> Result<ListPage> {
        let hashed = format!("{old}.");
        // One of [`Shape::Pointers`] has no directories, and those of hashed names aren't copied.
        let is_copied = |directory: &str| matches!(self.shape, Shape::Memberships) && !directory.starts_with(&hashed);
        list_shown_page(backend, old, after, "this copy of an index", is_copied).await
    }

    /// The value that the old entry `name` is of, and what follows it in the key.
    fn entry<'n>(&self, name: &'n str) -> Option<(Vec<u8>, &'n str)> {
        let (encoded, rest) = self.shape.split(name)?;
        Some((indexed_value(self.from, encoded)?, rest))
    }

    fn new_key(&self, new: &str, value: &[u8], rest: &str) -> String {
        format!("{new}{}{rest}", self.hasher.segment(self.root, self.kind, value))
    }

    /// Fails if the store would leave the copy of some entry out of its listings. Of all of
    /// them before the first is written, or the index would be left half copied.
    async fn ensure_copies_listed(&self, backend: &dyn Backend, cipher: &Cipher, old: &str, new: &str) -> Result<()> {
        let mut after: Option<String> = None;
        loop {
            let page = self.old_page(backend, old, after.as_deref()).await?;
            for (key, _size) in &page.entries {
                let name = key.strip_prefix(old).filter(|name| !name.starts_with('.'));
                let Some((value, rest)) = name.and_then(|name| self.entry(name)) else {
                    continue;
                };
                // One that doesn't open isn't copied, and anybody can write its name.
                if entry_may_nest(self.root, self.kind, rest) && opens(backend, cipher, key).await? {
                    // A copy that is there already only gets compared.
                    let _ = may_create(backend, &self.new_key(new, &value, rest)).await?;
                }
            }
            match page.next_after {
                Some(next) => after = Some(next),
                None => return Ok(()),
            }
        }
    }

    /// Fails unless `known` has an entry under the name `from` gives it.
    async fn require_known(&self, backend: &dyn Backend, cipher: &Cipher, old: &str, known: &[u8]) -> Result<()> {
        if self.has_entry(backend, cipher, old, self.from, known).await? {
            return Ok(());
        }
        // Memberships are found by listing, so hidden ones look like a value that has none.
        if let (Shape::Memberships, Some(name)) = (self.shape, self.from.plain_name(known)) {
            let members = format!("{old}{name}/");
            let _ = list_shown_page(backend, &members, None, "this copy of an index", |_| false).await?;
        }
        let other = other_segment(self.from);
        // The value itself stays out of the message, which may be logged: it is
        // what a hashed index hides.
        let (root, kind, from) = (self.root, self.kind, self.from);
        if self.has_entry(backend, cipher, old, &other, known).await? {
            crate::error::fail!(
                InvalidInput,
                "copy_to_hashed: {root}/{kind} has the known value under the name Segment::{other:?} gives it, not \
                 Segment::{from:?}. Nothing was copied. Pass Segment::{other:?}"
            );
        }
        crate::error::fail!(
            InvalidInput,
            "copy_to_hashed: {root}/{kind} has no entry that opens for the known value under the name \
             Segment::{from:?} gives it. Nothing was copied. Check the root, the kind, whether it is a SecondaryIndex \
             or a MultiIndex, and that the value is in it, written as the application passes it. An index with no \
             entries, or cleared already, has nothing to copy"
        );
    }

    /// Whether `value` has an entry in `old` under the name `segment` gives it.
    /// It has to open, because anybody who can write to the bucket can add a name.
    async fn has_entry(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        old: &str,
        segment: &Segment,
        value: &[u8],
    ) -> Result<bool> {
        let Some(name) = segment.plain_name(value) else {
            return Ok(false);
        };
        let prefix = match self.shape {
            Shape::Pointers => return opens(backend, cipher, &format!("{old}{name}.json")).await,
            Shape::Memberships => format!("{old}{name}/"),
        };
        let mut after: Option<String> = None;
        loop {
            let page = backend.list_page(&prefix, after.as_deref(), PAGE_KEYS).await?;
            for (key, _size) in &page.entries {
                if key.ends_with(".json") && opens(backend, cipher, key).await? {
                    return Ok(true);
                }
            }
            match page.next_after {
                Some(next) => after = Some(next),
                None => return Ok(false),
            }
        }
    }

    /// Fails unless something under `old` shows that its names are the values
    /// themselves. Any name is a valid raw one, so a known value copied from a
    /// listing passes for one when it is an encoded name.
    async fn refuse_encoded_names(&self, backend: &dyn Backend, cipher: &Cipher, old: &str) -> Result<()> {
        let mut has_encoded = false;
        let mut after: Option<String> = None;
        loop {
            let page = self.old_page(backend, old, after.as_deref()).await?;
            for (key, _size) in &page.entries {
                let name = key.strip_prefix(old).filter(|name| !name.starts_with('.'));
                let Some((value, _)) = name
                    .and_then(|name| self.shape.split(name))
                    .filter(|(value, _)| !value.is_empty())
                else {
                    continue;
                };
                if may_be_base64(value) {
                    has_encoded = true;
                    continue;
                }
                if opens(backend, cipher, key).await? {
                    return Ok(());
                }
            }
            match page.next_after {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        if has_encoded {
            crate::error::fail!(
                InvalidInput,
                "copy_to_hashed: every entry of {}/{} has a name that Segment::Base64 could have given, and an index \
                 made from encoded names finds none of the values. Nothing was copied. Pass Segment::Base64 if they \
                 were made with it or with claim_once_typed. If the values really are these names, make the hashed \
                 index with reindex",
                self.root,
                self.kind
            );
        }
        Ok(())
    }
}

/// The one `from` can be mistaken for.
fn other_segment(from: &Segment) -> Segment {
    match from {
        Segment::Raw => Segment::Base64,
        _ => Segment::Raw,
    }
}

/// The bytes that were indexed as `encoded`, `None` if it isn't a name that
/// `from` gives.
fn indexed_value(from: &Segment, encoded: &str) -> Option<Vec<u8>> {
    if encoded.is_empty() {
        return None;
    }
    match from {
        Segment::Raw => Some(encoded.as_bytes().to_vec()),
        Segment::Base64 => {
            use base64::Engine;
            let value = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(encoded).ok()?;
            (!value.is_empty()).then_some(value)
        }
        Segment::Hashed(_) => None,
    }
}

/// Whether `name` is likely the base64 of a value and not a value.
///
/// A `&str` always encodes to something that decodes to UTF-8, which hardly any
/// plain name does. The bytes of a typed key can be anything, and there only the
/// length tells: a quarter or less of the names of 11 characters or more decode
/// when it isn't a multiple of 4. When it is, all of them do, UUIDs and
/// hexadecimal digests included, so those are taken for values.
fn may_be_base64(name: &str) -> bool {
    use base64::Engine;
    let Ok(bytes) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(name) else {
        return false;
    };
    let is_typed_key = bytes.len() >= size_of::<u64>() && bytes.len() % 3 != 0;
    is_typed_key || std::str::from_utf8(&bytes).is_ok()
}

/// Whether `key` holds something sealed for it with the key of `cipher`.
async fn opens(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Result<bool> {
    let stored = read_object(backend, key).await?;
    Ok(matches!(stored, StoredObject::Found { sealed, .. } if cipher.open(key, &sealed).is_ok()))
}

/// Whether the entry whose key goes on with `rest` after its value may be below the key of
/// another, see [`crate::nesting`].
fn entry_may_nest(root: &str, kind: &str, rest: &str) -> bool {
    index_may_nest(root, kind, rest.strip_prefix('/').unwrap_or_default())
}

/// Seals what `old_key` holds for `new_key`, the hashed name of `value`, unless
/// something is there. With `new_key` goes whether it [may nest](entry_may_nest).
async fn copy_entry(
    backend: &dyn Backend,
    cipher: &Cipher,
    old_key: &str,
    new_key: (&str, bool),
    value: &[u8],
) -> Result<Copied> {
    let sealed = match read_object(backend, old_key).await? {
        // Released since the listing: nothing to copy.
        StoredObject::Gone => return Ok(Copied::AlreadyThere),
        StoredObject::Found { sealed, .. } => sealed,
        // Nobody finds it there now, so it isn't for this to say who has the value.
        StoredObject::Damaged => return Ok(Copied::Unreadable),
    };
    // Sealed for its key by a holder of the data key, or it says nothing
    // about who has the value: a name alone can be written by anybody.
    let Ok(plain) = cipher.open(old_key, &sealed) else {
        return Ok(Copied::Unreadable);
    };
    write_entry(backend, cipher, new_key, value, &plain).await
}

/// Makes `key`, the hashed name of `value`, hold `stored`, unless it holds
/// something else. One that holds it without the value gets that. If it `nests`, it is only
/// created where the store lists it.
async fn write_entry(
    backend: &dyn Backend,
    cipher: &Cipher,
    (key, nests): (&str, bool),
    value: &[u8],
    stored: &[u8],
) -> Result<Copied> {
    let plain = HashedEntry::seal_form(value, stored)?;
    let mut expected = None;
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        let is_there = expected.is_none() && nests && may_create(backend, key).await? == Cas::Conflict;
        let sealed = cipher.seal(key, &plain, CompressionStrategy::None)?;
        if !is_there && backend.put_cas(key, sealed, expected.as_deref()).await? == Cas::Ok {
            return Ok(Copied::Written);
        }
        let (there, etag) = backend.get_uncached(key).await?;
        if etag.is_none() {
            crate::error::fail!(
                Conflict,
                "{key} was refused as existing and is gone: writers have to be stopped during the copy"
            );
        }
        let there = cipher
            .open(key, &there)
            .map_err(|e| ErrorKind::Corrupt.context(e, format!("couldn't open {key}")))?;
        let there = HashedEntry::parse(&there)?;
        if there.stored != stored {
            return Ok(Copied::Conflict);
        }
        if there.indexed.is_some() {
            return Ok(Copied::AlreadyThere);
        }
        expected = etag;
    }
    crate::error::fail!(
        Conflict,
        "{key} kept changing: writers have to be stopped during the copy"
    )
}
