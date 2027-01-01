//! A one-to-many index: `value -> every member that has it`.
//!
//! [`crate::SecondaryIndex`] answers "which entity has this unique value" —
//! one pointer per value, `claim_once` enforcing that only one entity can
//! hold it. A field that isn't unique needs the other shape: every chapter in
//! a volume, every work carrying a genre, every job in a state. There was no
//! way to express that in the `Collection` model at all, only in the `lsm`
//! engine (`SecondaryLsmIndex`), which means keeping the rows in an LSM table.
//!
//! **Membership lives in the key, not in a value.** One object per
//! `(value, member)` pair:
//!
//! ```text
//! <root>/<kind>/<encoded value>/<member>.json
//! ```
//!
//! or, with [`Segment::Hashed`], `<root>/<kind>/.h1/<hash of the value>/<member>.json`:
//! the value is hidden, the members and how many each value has are not.
//!
//! The obvious alternative — one object per value holding a list of members —
//! is worse in all three ways that matter here. It grows past
//! [`crate::MAX_OBJECT_BYTES`] on the first value with a few thousand
//! members; every add and remove serializes on one key, so a crawler writing
//! chapters would spend its life losing CAS races; and it can't be read
//! without fetching and decrypting the whole list. With the member in the
//! key, adds are independent writes and size is unbounded.
//!
//! **A key name proves nothing on its own.** Anyone who can write to the bucket
//! can create an object with any name, without holding the encryption key: that
//! would put a user in a group of administrators. So [`MultiIndex::contains`],
//! [`MultiIndex::members`] and [`MultiIndex::count`] open every entry they
//! count, which only the key's holder can have sealed, for that value and that
//! member. [`MultiIndex::members_unverified`] and
//! [`MultiIndex::count_unverified`] answer from a listing alone: far cheaper,
//! and only for what no decision depends on. None of them can notice an entry
//! that was deleted, or an old one that was put back.
//!
//! The per-entry payload is therefore optional in spirit: pass `&()` when the
//! member name is the whole answer, or a small denormalized struct when a
//! reader would otherwise have to fetch each member's entity just to display
//! a list (the same trade [`crate::SecondaryIndex::claim_inline`] makes,
//! with the same obligation to keep it fresh).

use crate::backend::{Backend, Cas, ListPage};
use crate::batch_loader::{BatchLoader, MemoryBudget};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::collection::Collection;
use crate::doubt::or_look_again;
use crate::gathered::Gathered;
use crate::index::Segment;
use crate::naming::validate_path;
use crate::nesting::{index_may_nest, may_create};
use crate::payload::{SweepReport, Unconditional, delete_whatever_is_there, encode, get_json, sweep_prefix};
use crate::reindex::{Entities, ReindexReport};
use crate::txn::TxnOp;
use crate::txn_update::UpdateOp;
use anyhow::{Context, Result};
use futures::stream::{StreamExt, TryStreamExt};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::borrow::Cow;
use std::sync::Arc;

/// Members per page while listing. Membership keys are small and a caller
/// asking for "every member of this value" wants them all, so this is about
/// bounding one request's response, not the answer.
const MEMBER_PAGE: usize = 1000;

/// Entries [`MultiIndex::members`] has in flight at once. They are small unless
/// their payload isn't, and at the limit for one these add up to 8 MiB.
const VERIFY_CONCURRENCY: usize = 32;

/// How many times [`MultiIndex::add`] retries a lost CAS race before giving
/// up. Two writers adding the *same* member to the same value is the only
/// way to collide here (different members are different keys), and both want
/// the same end state, so one retry past the initial create is already
/// generous.
const MAX_ADD_ATTEMPTS: u32 = 3;

/// A one-to-many index — see the module doc for the key layout and why
/// membership lives in the key.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MultiIndex {
    pub root: Cow<'static, str>,
    pub kind: Cow<'static, str>,
    pub segment: Segment,
}

impl MultiIndex {
    pub const fn new(root: &'static str, kind: &'static str, segment: Segment) -> Self {
        MultiIndex {
            root: Cow::Borrowed(root),
            kind: Cow::Borrowed(kind),
            segment,
        }
    }

    pub fn new_owned(root: String, kind: String, segment: Segment) -> Self {
        MultiIndex {
            root: Cow::Owned(root),
            kind: Cow::Owned(kind),
            segment,
        }
    }

    /// Key prefix holding every member of `raw`. Always ends in `/`, so it
    /// can't match a sibling value whose encoded form starts with this one
    /// (`"ab"` vs `"ab1"`).
    pub fn members_prefix(&self, raw: &str) -> Result<String> {
        Ok(format!(
            "{}{}/",
            self.segment.directory(&self.root, &self.kind),
            self.segment.name(&self.root, &self.kind, raw)?
        ))
    }

    /// Key recording that `member` has `raw`.
    ///
    /// `member` may be hierarchical (`"<lang>/<uuid>"` is a normal member
    /// name), so it's validated component-wise like a
    /// [`crate::Collection`] name rather than as a single segment — the
    /// checks that matter (no empty component, no `..`, no component
    /// starting with `.`) all still apply, so a member can't climb out of
    /// its value's prefix or reach a reserved namespace.
    pub fn entry_key(&self, raw: &str, member: &str) -> Result<String> {
        validate_path(member, "index member")?;
        Ok(format!("{}{member}.json", self.members_prefix(raw)?))
    }

    /// Whether the entry of `member` may be below the key of another, see [`crate::nesting`].
    fn may_nest(&self, member: &str) -> bool {
        index_may_nest(&self.root, &self.kind, member)
    }

    /// Records that `member` has `raw`, with `payload` alongside it.
    /// Idempotent: adding an existing membership overwrites its payload
    /// rather than failing.
    ///
    /// Tries a create first (one request in the common case, since a
    /// membership is usually new) and only pays for the read when the entry
    /// already exists.
    ///
    /// # Errors
    ///
    /// Besides a failed request, [`crate::ErrorKind::Refused`] when it would create an entry
    /// that the store may leave out of its listings, as MinIO does below the key of another
    /// object: a part of `member` before a `/`, or one of the root or the kind other than
    /// the root's first, ends in `.json`.
    pub async fn add<T: Serialize>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        member: &str,
        payload: &T,
    ) -> Result<()> {
        let key = self.entry_key(raw, member)?;
        let plain = self.segment.entry(raw.as_bytes(), encode(&key, payload)?)?;
        let mut expected: Option<String> = None;
        for attempt in 0..MAX_ADD_ATTEMPTS {
            let cas = if expected.is_none() && self.may_nest(member) {
                may_create(backend, &key).await?
            } else {
                Cas::Ok
            };
            if cas == Cas::Ok {
                let sealed = cipher.seal(&key, &plain, CompressionStrategy::None)?;
                if or_look_again(backend.put_cas(&key, sealed, expected.as_deref()).await)? == Cas::Ok {
                    return Ok(());
                }
            }
            // Someone else wrote this exact membership. Take its etag and
            // overwrite: both writers want the entry to exist, and the last
            // payload written is the one the caller asked for.
            if attempt + 1 < MAX_ADD_ATTEMPTS {
                let (_ignored, etag) = backend.get(&key).await?;
                expected = etag;
            }
        }
        crate::error::fail!(
            Conflict,
            "multi_index: too many CAS conflicts adding {key} (gave up after {MAX_ADD_ATTEMPTS} attempts)"
        )
    }

    /// [`Self::add`] for the common case where the member name is the whole
    /// answer and there's no payload worth denormalizing.
    pub async fn add_member(&self, backend: &dyn Backend, cipher: &Cipher, raw: &str, member: &str) -> Result<()> {
        self.add(backend, cipher, raw, member, &()).await
    }

    /// Builds, but doesn't send, the write of a new membership for a
    /// [`crate::txn::run`] batch, which fails if `member` already has `raw`.
    ///
    /// # Errors
    ///
    /// When `raw` or `member` aren't names this index takes, and when `payload`
    /// can't be serialized.
    pub fn add_op<T: Serialize>(&self, raw: &str, member: &str, payload: &T) -> Result<TxnOp> {
        let key = self.entry_key(raw, member)?;
        let op = match self.segment {
            Segment::Raw | Segment::Base64 => TxnOp::create(key, payload),
            Segment::Hashed(_) => TxnOp::create_entry(key, raw.as_bytes(), payload),
        }?;
        Ok(op.with_may_nest(self.may_nest(member)))
    }

    /// The write of a membership for a [`crate::run_update`] batch, over the one
    /// that `expected_etag` was read from, or a new one if `None`.
    ///
    /// # Errors
    ///
    /// As [`Self::add_op`].
    pub fn put_op<T: Serialize>(
        &self,
        raw: &str,
        member: &str,
        payload: &T,
        expected_etag: Option<&str>,
    ) -> Result<UpdateOp> {
        let key = self.entry_key(raw, member)?;
        let indexed = matches!(self.segment, Segment::Hashed(_)).then_some(raw.as_bytes());
        let op = UpdateOp::of_entry(key, indexed, payload, expected_etag)?;
        Ok(op.with_may_nest(self.may_nest(member)))
    }

    /// Adds every membership the entries of `collection` have, for an index that was
    /// lost: a backup doesn't include them, so run this after restoring into
    /// another bucket.
    ///
    /// `members` gives, for an entry and its name, each value it has with the
    /// member to record under it, usually that name, and the payload.
    ///
    /// Only adds, as [`Self::add`] does: a membership already there gets the new
    /// payload, so an interrupted run is simply run again, and one no entry has
    /// any more stays until [`Self::clear`] or [`Self::remove`]. Nothing else
    /// may write to the collection meanwhile, or a member can be added after the
    /// entry gave the value up.
    ///
    /// # Errors
    ///
    /// When the store fails, or the value of an entry isn't one this index takes. The
    /// error names the entry; those listed before it are indexed, the rest aren't.
    ///
    /// An entry that is damaged, or whose place in this index is, is no error and
    /// doesn't stop the others: it is in [`ReindexReport::unreadable`], and the report
    /// is not [complete](ReindexReport::is_complete).
    ///
    /// As [`crate::SecondaryIndex::reindex`] for the hasher of a hashed one, and for a store that
    /// leaves entries of the collection out of its listings.
    pub async fn reindex<T, P, I>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        collection: &Collection,
        members: impl Fn(&str, &T) -> I,
    ) -> Result<ReindexReport>
    where
        T: DeserializeOwned + Default,
        P: Serialize,
        I: IntoIterator<Item = (String, String, P)>,
    {
        self.segment.ensure_in_use(backend, cipher).await?;
        let mut report = ReindexReport::default();
        let mut entities = Entities::new(backend, cipher, collection);
        while let Some((name, entity)) = entities.next::<T>().await? {
            report.entities += 1;
            for (raw, member, payload) in members(&name, &entity) {
                let added = self
                    .add(backend, cipher, &raw, &member, &payload)
                    .await
                    .with_context(|| format!("reindex: couldn't index entry {name:?}"));
                match added {
                    Ok(()) => report.record(&name, raw, true),
                    Err(error) => entities.go_on_past(|| self.entry_key(&raw, &member), error)?,
                }
            }
        }
        // Out of use meanwhile, nothing that was written since is ever found.
        self.segment.ensure_in_use(backend, cipher).await?;
        Ok(entities.finish(report))
    }

    /// Drops one membership. Removing one that isn't there is not an error.
    ///
    /// It reads the entry to delete that version of it, so that `member` can be added again
    /// even if the store never answers. Not so on an endpoint without conditional deletes (R2,
    /// MinIO): that would take a marker for each member ever removed, which every listing of
    /// `raw` would go through. There it is a plain [`Backend::delete`], and after one without
    /// an answer [`Self::add`] fails with [`crate::ErrorKind::Conflict`] for up to 31 minutes.
    ///
    /// # Errors
    ///
    /// `member` may still be listed under `raw`; removing it again is safe.
    pub async fn remove(&self, backend: &dyn Backend, raw: &str, member: &str) -> Result<()> {
        delete_whatever_is_there(backend, &self.entry_key(raw, member)?, Unconditional::Delete).await
    }

    /// Every member of `raw`, in key order, each one's entry opened with
    /// `cipher` (one request per member).
    ///
    /// # Errors
    ///
    /// When an entry can't be read or doesn't open, as one written without the
    /// key doesn't. It is an error rather than one member less because the
    /// answer would look complete either way. Also as [`Self::members_unverified`].
    pub async fn members(&self, backend: &dyn Backend, cipher: &Cipher, raw: &str) -> Result<Vec<String>> {
        let members = self.members_unverified(backend, raw).await?;
        self.verified(backend, cipher, raw, members).await
    }

    /// Those of `members` that have an entry, in their order.
    async fn verified(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        members: Vec<String>,
    ) -> Result<Vec<String>> {
        futures::stream::iter(members)
            .map(|member| async move {
                let found = self.contains(backend, cipher, raw, &member).await?;
                anyhow::Ok(found.then_some(member)) // `None`: removed since the listing
            })
            .buffered(VERIFY_CONCURRENCY)
            .try_filter_map(|member| async move { Ok(member) })
            .try_collect()
            .await
    }

    /// The members of `raw` going by key names alone, in key order.
    ///
    /// **Not authenticated**: whoever can write to the bucket can add names
    /// here without the encryption key. Never decide on this who may do what;
    /// [`Self::members`] is for that. No object is fetched.
    ///
    /// # Errors
    ///
    /// Besides a failed listing, [`crate::ErrorKind::Refused`] if the names of the members take
    /// more memory than [`Backend::max_list_bytes`], never a part of them.
    /// [`Self::count_unverified`] and [`Self::clear`] hold one page, however many there are.
    pub async fn members_unverified(&self, backend: &dyn Backend, raw: &str) -> Result<Vec<String>> {
        let prefix = self.members_prefix(raw)?;
        let mut members = Vec::new();
        let mut gathered = Gathered::new(backend, "the members of this value");
        let mut after: Option<String> = None;
        loop {
            let page = backend.list_page(&prefix, after.as_deref(), MEMBER_PAGE).await?;
            for member in members_in(&page, &prefix) {
                gathered.take(member)?;
                members.push(member.to_string());
            }
            match page.next_after {
                Some(next) => after = Some(next),
                None => return Ok(members),
            }
        }
    }

    /// [`Self::members`] plus each entry's payload, fetched concurrently
    /// under `budget`. For an index whose payload is a denormalized copy the
    /// reader needs (a title, a status) rather than `()`.
    ///
    /// Fails like [`Self::members`], and also when a payload isn't a `T`. A
    /// membership removed between the listing and its read is left out.
    ///
    /// It is also [`crate::ErrorKind::Refused`] if the payloads take more memory than
    /// [`Backend::max_list_bytes`], each what it was decoded from and the size of a `T`. For more, load
    /// with [`Self::payload`] what is needed of [`Self::members`].
    pub async fn members_with<T>(
        &self,
        backend: &Arc<dyn Backend>,
        cipher: &Arc<Cipher>,
        raw: &str,
        budget: MemoryBudget,
    ) -> Result<Vec<(String, T)>>
    where
        T: DeserializeOwned + Default + Send + 'static,
    {
        let prefix = self.members_prefix(raw)?;
        let mut members = self.members_unverified(backend.as_ref(), raw).await?;
        let keys: Vec<String> = members.iter().map(|member| format!("{prefix}{member}.json")).collect();
        let loaded = BatchLoader::new(budget)
            .load_listed::<T>(backend, cipher, keys, |_| true)
            .await?;
        Ok(loaded
            .into_iter()
            .map(|(at, payload)| (std::mem::take(&mut members[at]), payload))
            .collect())
    }

    /// How many members `raw` has, each one verified: the length of
    /// [`Self::members`], at the same cost and failing the same way, but with no limit to how
    /// many, as it holds one page of them.
    pub async fn count(&self, backend: &dyn Backend, cipher: &Cipher, raw: &str) -> Result<u64> {
        let prefix = self.members_prefix(raw)?;
        let mut count = 0;
        let mut after: Option<String> = None;
        loop {
            let page = backend.list_page(&prefix, after.as_deref(), MEMBER_PAGE).await?;
            let members = members_in(&page, &prefix).map(str::to_string).collect();
            count += self.verified(backend, cipher, raw, members).await?.len() as u64;
            match page.next_after {
                Some(next) => after = Some(next),
                None => return Ok(count),
            }
        }
    }

    /// How many members `raw` has going by listings alone. **Not
    /// authenticated**, see [`Self::members_unverified`].
    pub async fn count_unverified(&self, backend: &dyn Backend, raw: &str) -> Result<u64> {
        Ok(crate::payload::count_prefix(backend, &self.members_prefix(raw)?)
            .await?
            .objects)
    }

    /// Whether `member` has `raw`, going by an entry sealed with `cipher`'s key
    /// for exactly these two.
    ///
    /// # Errors
    ///
    /// When the entry can't be read, or is there but doesn't open.
    pub async fn contains(&self, backend: &dyn Backend, cipher: &Cipher, raw: &str, member: &str) -> Result<bool> {
        let key = self.entry_key(raw, member)?;
        let (sealed, etag) = backend.get(&key).await?;
        if etag.is_none() {
            return Ok(false);
        }
        cipher
            .open(&key, &sealed)
            .map_err(|e| crate::error::ErrorKind::Corrupt.context(e, format!("couldn't open {key}")))?;
        Ok(true)
    }

    /// Drops every membership of `raw`. Resumable, like every prefix sweep —
    /// check [`SweepReport::is_complete`].
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Refused`] if there is a database of [`crate::db`] among them, as
    /// [`crate::delete_prefix`] does, and [`crate::ErrorKind::Conflict`] as there, while a membership of `raw` may
    /// still land.
    pub async fn clear(&self, backend: &dyn Backend, raw: &str) -> Result<SweepReport> {
        sweep_prefix(backend, &self.members_prefix(raw)?).await
    }

    /// Reads one membership's payload. `None` if `member` doesn't have `raw`.
    pub async fn payload<T: DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        member: &str,
    ) -> Result<Option<T>> {
        let (value, etag) = get_json::<T>(backend, &self.entry_key(raw, member)?, cipher).await?;
        Ok(etag.is_some().then_some(value))
    }
}

/// The members whose entries `page` has, a listing of `prefix`.
fn members_in<'a>(page: &'a ListPage, prefix: &'a str) -> impl Iterator<Item = &'a str> {
    let keys = page.entries.iter().map(|(key, _size)| key);
    keys.filter_map(move |key| key.strip_prefix(prefix)?.strip_suffix(".json"))
}
