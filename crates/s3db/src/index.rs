//! A generic pointer index: `{root}/{kind}/{segment(raw)}.json` -> `T`.
//! Replaces the pattern every lookup index (pubkey, email, namespace,
//! reverse-uid, repo-name, ...) used to hand-roll separately: its own key
//! builder, its own segment-encoding choice, and its own claim/conflict
//! strategy.
//!
//! With [`Segment::Hashed`] the key is `{root}/{kind}/.h1/{hash(raw)}.json`,
//! which doesn't show `raw`: see [`crate::index_hash`].
//!
//! [`SecondaryIndex::resolve_range`] is the one method here that isn't
//! backend-agnostic: it needs a real ordered range scan
//! ([`crate::range::RangeBackend`]) underneath, which today only
//! [`crate::local::RedbBackend`] gives.

use crate::backend::{Backend, Cas, delete_marking, is_overtaken, is_version_gone, permanent};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::collection::{Collection, MAX_UPDATE_ATTEMPTS, cas_backoff};
use crate::doubt::or_look_again;
use crate::error::ErrorKind;
use crate::index_hash::{HashedEntry, IndexHasher};
use crate::naming::validate_segment;
use crate::nesting::{index_may_nest, may_create};
use crate::payload::{Unconditional, decode, delete_whatever_is_there, encode, get_json, get_json_uncached};
use crate::queued_at::{Look, QueuedAt, before_removing_key};
use crate::range::{as_range, taken_by};
use crate::reindex::{Entities, ReindexReport};
use crate::txn::TxnOp;
use crate::txn_update::UpdateOp;
use anyhow::{Context, Result};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::borrow::Cow;
use std::collections::HashSet;

/// A type with a cheap, natural byte representation for use as an index
/// segment -- so a field that's already a `u64`/fixed-size id/raw bytes
/// never has to round-trip through `.to_string()` (an allocation, for a
/// value that never needed to be text) just to satisfy [`SecondaryIndex`]'s
/// `&str`-shaped API. [`Segment::Raw`]/[`Segment::Base64`] stay the right
/// choice for a field that's naturally text (an email, a namespace) --
/// this is for the common case where it isn't.
///
/// Implement this for your own id type (a uid newtype, ...) to use
/// [`SecondaryIndex::claim_once_typed`]/[`SecondaryIndex::resolve_typed`]/
/// [`SecondaryIndex::release_typed`] with it directly.
pub trait IndexKey {
    fn key_bytes(&self) -> Cow<'_, [u8]>;
}

impl IndexKey for str {
    fn key_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(self.as_bytes())
    }
}

impl IndexKey for String {
    fn key_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(self.as_bytes())
    }
}

impl IndexKey for [u8] {
    fn key_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(self)
    }
}

impl IndexKey for u64 {
    fn key_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Owned(self.to_be_bytes().to_vec())
    }
}

impl IndexKey for u128 {
    fn key_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Owned(self.to_be_bytes().to_vec())
    }
}

/// How a raw claim key becomes a safe path segment.
///
/// Not `Copy` since [`Self::Hashed`] holds a secret: clone it, which is cheap.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Segment {
    /// `raw` must already be a safe path component (no `/`, `\`, control
    /// chars, no leading `.`) — used as-is, after
    /// `crate::naming::validate_segment` checks that it really is one.
    ///
    /// The check is enforced, not assumed: this variant is what
    /// `#[derive(Entity)]` picks by default, so an index over a
    /// user-supplied field (an email, a username) lands here without the
    /// caller having chosen it, and a `raw` carrying a `/` would silently
    /// relocate the pointer object into a sibling namespace rather than
    /// producing a merely odd-looking key.
    Raw,
    /// `raw` is arbitrary bytes (a fingerprint, an email) that may contain
    /// path-unsafe characters — URL-safe base64, no padding. Reversible,
    /// not a hash: nothing here needs `raw` to stay secret. Safe by
    /// construction, so only an empty `raw` is rejected.
    Base64,
    /// `raw` is named by a keyed hash of its bytes, 43 characters whatever its
    /// length, which whoever lists the bucket can't turn back into the value
    /// without the bucket's [`IndexHasher`]. See [`crate::index_hash`] for
    /// what stays visible all the same.
    ///
    /// The entries live in a directory of their own under the index's prefix
    /// (`<root>/<kind>/.h1/`), apart from any made with another variant: an
    /// index changes to this one with `copy_to_hashed`. The hash can't be
    /// reversed, so [`SecondaryIndex::resolve_range`] refuses it.
    Hashed(IndexHasher),
}

impl Segment {
    /// The reversible encodings, for the names this crate builds itself.
    pub(crate) fn encode(&self, raw: &str) -> Result<String> {
        // An empty segment makes `root/kind//`, which the `files` engine
        // collapses to the whole index: listing or clearing "" would reach
        // every other value's entries.
        if raw.is_empty() {
            crate::error::fail!(InvalidInput, "invalid index segment: must not be empty");
        }
        match self {
            Segment::Raw => {
                validate_segment(raw, "index segment")?;
                Ok(raw.to_string())
            }
            Segment::Base64 => Ok(base64_segment(raw.as_bytes())),
            Segment::Hashed(_) => crate::error::fail!(
                InvalidInput,
                "a hashed index segment is named within its index, not on its own"
            ),
        }
    }

    /// Where the index `root`/`kind` keeps its entries, ending in `/`.
    pub(crate) fn directory(&self, root: &str, kind: &str) -> String {
        match self {
            Segment::Raw | Segment::Base64 => format!("{root}/{kind}/"),
            Segment::Hashed(hasher) => format!("{root}/{kind}/{}/", hasher.directory()),
        }
    }

    /// What `raw` is called in [`Self::directory`].
    pub(crate) fn name(&self, root: &str, kind: &str, raw: &str) -> Result<String> {
        match self {
            Segment::Raw | Segment::Base64 => self.encode(raw),
            Segment::Hashed(hasher) => {
                if raw.is_empty() {
                    crate::error::fail!(InvalidInput, "invalid index segment: must not be empty");
                }
                Ok(hasher.segment(root, kind, raw.as_bytes()))
            }
        }
    }

    /// [`Self::name`] for the bytes of an [`IndexKey`]: base64 unless hashed,
    /// since they are never already a safe path component.
    fn name_of_bytes(&self, root: &str, kind: &str, raw: &[u8]) -> String {
        match self {
            Segment::Raw | Segment::Base64 => base64_segment(raw),
            Segment::Hashed(hasher) => hasher.segment(root, kind, raw),
        }
    }

    /// [`IndexHasher::ensure_in_use`], for a hashed one.
    pub(crate) async fn ensure_in_use(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        match self {
            Segment::Hashed(hasher) => hasher.ensure_in_use(backend, cipher).await,
            Segment::Raw | Segment::Base64 => Ok(()),
        }
    }

    /// The plaintext of the entry of `raw` that holds `stored`, the caller's value
    /// as [`encode`] gives it.
    pub(crate) fn entry(&self, raw: &[u8], stored: Vec<u8>) -> Result<Vec<u8>> {
        match self {
            Segment::Raw | Segment::Base64 => Ok(stored),
            Segment::Hashed(_) => HashedEntry::seal_form(raw, &stored),
        }
    }

    /// What the entry of `value` is called in an index that isn't hashed. `None`
    /// if this segment can't name it.
    pub(crate) fn plain_name(&self, value: &[u8]) -> Option<String> {
        match self {
            Segment::Raw => self.encode(std::str::from_utf8(value).ok()?).ok(),
            Segment::Base64 => (!value.is_empty()).then(|| base64_segment(value)),
            Segment::Hashed(_) => None,
        }
    }

    /// Reverses [`Self::encode`] -- [`crate::sharded_index::ShardedIndex`]'s
    /// rebalance needs the original `raw` back from a listed key's segment
    /// to recompute which new shard it belongs in, since a shard listing
    /// only ever has the encoded segment, never the `raw` that produced it.
    pub(crate) fn decode(&self, encoded: &str) -> Result<String> {
        match self {
            Segment::Raw => Ok(encoded.to_string()),
            Segment::Base64 => {
                use base64::Engine;
                let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(encoded)
                    .map_err(crate::redact::base64)
                    .map_err(|e| ErrorKind::Corrupt.context(e, "invalid base64 segment"))?;
                // Without `utf8_error` the error holds the bytes, which its `Debug` prints.
                String::from_utf8(bytes)
                    .map_err(|e| ErrorKind::Corrupt.context(e.utf8_error(), "segment bytes aren't valid utf8"))
            }
            Segment::Hashed(_) => crate::error::fail!(
                InvalidInput,
                "a hashed index segment can't be turned back into its value"
            ),
        }
    }
}

/// Whether `plain` is a hashed entry that doesn't say which value it is of.
pub(crate) fn lacks_value(segment: &Segment, plain: &[u8]) -> Result<bool> {
    Ok(matches!(segment, Segment::Hashed(_)) && HashedEntry::parse(plain)?.indexed.is_none())
}

fn base64_segment(raw: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw)
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SecondaryIndex {
    pub root: &'static str,
    pub kind: &'static str,
    pub segment: Segment,
}

impl SecondaryIndex {
    pub const fn new(root: &'static str, kind: &'static str, segment: Segment) -> Self {
        SecondaryIndex { root, kind, segment }
    }

    pub fn key(&self, raw: &str) -> Result<String> {
        Ok(format!("{}.json", self.segment_prefix(raw)?))
    }

    /// Same prefix as [`Self::key`], deliberately *without* the `.json`
    /// suffix — used only as a range bound (see [`Self::resolve_range`]),
    /// never as an object key on its own.
    ///
    /// A bound built this way is not exact on its own, because keys carry the
    /// suffix and `raw` values don't: `"2024.json"` sorts after `"2024-01"`
    /// (`-` is below `.`) although `"2024"` sorts before it.
    /// [`Self::resolve_range`] makes up the difference.
    fn segment_prefix(&self, raw: &str) -> Result<String> {
        Ok(format!(
            "{}{}",
            self.segment.directory(self.root, self.kind),
            self.segment.name(self.root, self.kind, raw)?
        ))
    }

    /// The `raw` segment [`Self::segment_prefix`] came from, reversing
    /// [`Self::key`]'s `.json` suffix and `{root}/{kind}/` prefix so
    /// [`Self::resolve_range`] can hand a caller back the same `raw` value
    /// [`Self::key`] would have taken, not a raw storage key.
    fn raw_from_key(&self, key: &str) -> Result<String> {
        let encoded = key
            .strip_prefix(&self.segment.directory(self.root, self.kind))
            .and_then(|s| s.strip_suffix(".json"))
            .ok_or_else(|| ErrorKind::Corrupt.tag(anyhow::anyhow!("{key}: not a valid key for this index")))?;
        self.segment.decode(encoded)
    }

    /// Raw CAS write against an arbitrary `expected_etag` — the primitive
    /// [`Self::claim_once`]/[`Self::claim_self_healing`] build on. For a
    /// caller that already has an etag in hand (e.g. reclaiming after its
    /// own liveness check) and wants the real [`Cas`] outcome rather than a
    /// collapsed bool.
    ///
    /// # Errors
    ///
    /// Besides a failed write, [`ErrorKind::Refused`] when it would create an entry that
    /// the store may leave out of its listings, as MinIO does below the key of another
    /// object: the root or the kind of this index has a part, other than the root's first,
    /// that ends in `.json`. The same goes for every claim. One already stored can still be
    /// replaced and released.
    pub async fn put_raw<T: Serialize>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        value: &T,
        expected_etag: Option<&str>,
    ) -> Result<Cas> {
        self.put(backend, cipher, (&self.key(raw)?, raw.as_bytes()), value, expected_etag)
            .await
    }

    /// Whether its entries may be below the key of another one, see [`crate::nesting`].
    pub(crate) fn may_nest(&self) -> bool {
        index_may_nest(self.root, self.kind, "")
    }

    /// Writes the entry of the value `raw`, which is at `key`.
    async fn put<T: Serialize>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (key, raw): (&str, &[u8]),
        value: &T,
        expected_etag: Option<&str>,
    ) -> Result<Cas> {
        if expected_etag.is_none() && self.may_nest() && may_create(backend, key).await? == Cas::Conflict {
            return Ok(Cas::Conflict);
        }
        let sealed = self.seal(cipher, (key, raw), value)?;
        backend.put_cas(key, sealed, expected_etag).await
    }

    pub(crate) fn seal<T: Serialize>(&self, cipher: &Cipher, (key, raw): (&str, &[u8]), value: &T) -> Result<Vec<u8>> {
        let plain = self.segment.entry(raw, encode(key, value)?)?;
        cipher.seal(key, &plain, CompressionStrategy::None)
    }

    /// Builds, but doesn't send, a create-only claim of `raw` for a
    /// [`crate::txn::run`] batch: [`Self::claim_once`] as one of its writes.
    ///
    /// # Errors
    ///
    /// When `raw` isn't a value this index takes, and when `value` can't be
    /// serialized.
    pub fn claim_op<T: Serialize>(&self, raw: &str, value: &T) -> Result<TxnOp> {
        let key = self.key(raw)?;
        let op = match self.segment {
            Segment::Raw | Segment::Base64 => TxnOp::create(key, value),
            Segment::Hashed(_) => TxnOp::create_entry(key, raw.as_bytes(), value),
        }?;
        Ok(op.with_may_nest(self.may_nest()))
    }

    /// [`Self::put_raw`] as one of the writes of a [`crate::run_update`] batch.
    ///
    /// # Errors
    ///
    /// As [`Self::claim_op`].
    pub fn put_op<T: Serialize>(&self, raw: &str, value: &T, expected_etag: Option<&str>) -> Result<UpdateOp> {
        let key = self.key(raw)?;
        let indexed = matches!(self.segment, Segment::Hashed(_)).then_some(raw.as_bytes());
        Ok(UpdateOp::of_entry(key, indexed, value, expected_etag)?.with_may_nest(self.may_nest()))
    }

    pub async fn resolve<T: DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
    ) -> Result<(Option<T>, Option<String>)> {
        let (value, etag) = get_json::<T>(backend, &self.key(raw)?, cipher).await?;
        Ok((etag.is_some().then_some(value), etag))
    }

    /// Single-attempt CAS claim, no retry, no self-heal — correct when the
    /// key space can't meaningfully collide (a random uid) or the first
    /// claimant should simply win (a namespace reservation).
    ///
    /// # Errors
    ///
    /// Besides what [`Self::put_raw`] refuses, [`ErrorKind::Unconfirmed`] if `raw` may or may not be claimed. Not if somebody
    /// else is seen to have it by then, which is `false`.
    pub async fn claim_once<T: Serialize>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        value: &T,
    ) -> Result<bool> {
        self.claim(backend, cipher, (&self.key(raw)?, raw.as_bytes()), value)
            .await
    }

    /// [`Self::claim_once`] of the value `raw`, whose entry is at `key`.
    async fn claim<T: Serialize>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        (key, raw): (&str, &[u8]),
        value: &T,
    ) -> Result<bool> {
        match self.put(backend, cipher, (key, raw), value, None).await {
            // It may have been there, and been released since. But it won't be there any more, so whoever has the value now
            // has it against this claim.
            Err(error) if is_overtaken(&error) => match is_of_another(backend, cipher, key, &encode(key, value)?).await
            {
                Ok(true) => Ok(false),
                Ok(false) | Err(_) => Err(error),
            },
            claimed => Ok(claimed? == Cas::Ok),
        }
    }

    /// Fire-and-forget claim: errors are swallowed. For reverse-lookup
    /// hints whose correctness never depends on the write actually landing.
    pub async fn claim_best_effort<T: Serialize>(&self, backend: &dyn Backend, cipher: &Cipher, raw: &str, value: &T) {
        let _ = self.claim_once(backend, cipher, raw, value).await;
    }

    /// Self-healing claim: on conflict, re-fetch the existing pointer. If it
    /// already names `value`, this is an idempotent retry. Otherwise
    /// `is_genuine` (typically: look up whatever the existing pointer
    /// refers to, and check it still actually holds this claim) decides
    /// whether to refuse (still genuinely held) or reclaim a stale pointer
    /// with one more CAS attempt using the etag just read. It is only asked about
    /// a pointer that is there: if `raw` was released meanwhile, it is claimed
    /// like any free one.
    ///
    /// Until what `value` refers to holds the claim, somebody else may reclaim it in
    /// turn: settle it with [`Self::confirm_claim`] once it does.
    ///
    /// # Errors
    ///
    /// What `is_genuine` returns, and when the store fails or the pointer can't be read as a `T`.
    /// [`ErrorKind::Conflict`] if `raw` was claimed and released again and again meanwhile.
    pub async fn claim_self_healing<T, F, Fut>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        value: &T,
        is_genuine: F,
    ) -> Result<bool>
    where
        T: Serialize + DeserializeOwned + Default + PartialEq,
        F: FnOnce(T) -> Fut,
        Fut: std::future::Future<Output = Result<bool>>,
    {
        let key = self.key(raw)?;
        let mut is_genuine = Some(is_genuine);
        let mut stale = None;
        for attempt in 0..MAX_UPDATE_ATTEMPTS {
            let claimed = self.put_raw(backend, cipher, raw, value, stale.as_deref()).await;
            if or_look_again(claimed)? == Cas::Ok {
                return Ok(true);
            }
            let (existing, etag) = get_json_uncached::<T>(backend, &key, cipher).await?;
            // Released since it was refused: `existing` is then the default of `T`, which nobody claimed.
            if etag.is_none() {
                stale = None;
                cas_backoff(attempt).await;
                continue;
            }
            if &existing == value {
                return Ok(true);
            }
            // Already asked about another one: whoever wrote this came first.
            let Some(is_genuine) = is_genuine.take() else {
                return Ok(false);
            };
            if is_genuine(existing).await? {
                return Ok(false);
            }
            stale = etag;
        }
        crate::error::fail!(
            Conflict,
            "{key} was claimed and released {MAX_UPDATE_ATTEMPTS} times during one call"
        )
    }

    /// Frees `raw`, whoever holds it: see [`Self::release_if_held_by`] to check
    /// first. Releasing one nobody claimed is not an error.
    ///
    /// It reads the claim, whatever it holds, to delete that version of it. So if the store
    /// never answers, `raw` can be claimed again without waiting until the delete can't land
    /// any more, as after a plain [`Backend::delete`]. On an endpoint without
    /// conditional deletes a marker stays in its place, see [`crate::delete_object_cas`].
    ///
    /// # Errors
    ///
    /// `raw` may still be claimed, and still resolve. Releasing it again is
    /// safe unless somebody else could have claimed it since. [`ErrorKind::Unconfirmed`] too if it was released and there
    /// is a claim again by the time that this finds out: that one stays.
    pub async fn release(&self, backend: &dyn Backend, raw: &str) -> Result<()> {
        delete_whatever_is_there(backend, &self.key(raw)?, Unconditional::Mark).await
    }

    /// Frees `raw` only while it points at `holder`, so that whoever lost the
    /// claim can't free the winner's. `false` if it points at something else,
    /// which is left alone; `true` once `holder` doesn't have it, also when
    /// nobody had claimed it.
    ///
    /// A claim of `holder` still queued with [`crate::SpooledBackend::enqueue`], by any process that
    /// shares the spool directory, is dropped, and those of others stay queued. [`Self::release`]
    /// drops them all.
    ///
    /// # Errors
    ///
    /// Same as [`Self::release`], and when the pointer can't be read as a `T`.
    /// [`ErrorKind::Conflict`] if nobody has the value, and another process that is running has queued
    /// a claim of it that nothing tells the holder of: one over 4 KiB, or that 0.8.x queued.
    pub async fn release_if_held_by<T>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        holder: &T,
    ) -> Result<bool>
    where
        T: DeserializeOwned + Default + PartialEq,
    {
        self.release_if_unused(backend, cipher, raw, holder, || async { Ok(false) })
            .await
    }

    /// [`Self::release_if_held_by`], unless `holder` has a use for `raw`: `false` too if
    /// `is_used` says so, with the claim left alone.
    ///
    /// For what an index and the entries it points to say at different moments: a claim
    /// left by a crash, the old value of an entry just changed, one that somebody else
    /// may be giving the same holder right now. `is_used` typically reads the holder's
    /// entry and looks for `raw` in it. It has to go by what is stored now
    /// ([`crate::get_json_uncached`]), and may be called again if the claim changes
    /// meanwhile.
    ///
    /// The claim is read before `is_used` is called and deleted only if it hasn't been
    /// written since. So whoever stores the value in the entry and then calls
    /// [`Self::confirm_claim`] doesn't lose it to this: either `is_used` sees the entry,
    /// or the confirmation comes later, and stops this delete or makes the claim again.
    ///
    /// ```
    /// use s3db::{Backend, Cipher, Collection, SecondaryIndex, Segment, get_json_uncached};
    ///
    /// const USERS: Collection = Collection::new("users");
    /// const BY_EMAIL: SecondaryIndex = SecondaryIndex::new("index", "email", Segment::Base64);
    ///
    /// #[derive(Default, serde::Deserialize)]
    /// struct User {
    ///     emails: Vec<String>,
    /// }
    ///
    /// /// Once `email` is off the user's entry.
    /// async fn give_up(backend: &dyn Backend, cipher: &Cipher, user: &str, email: &str) -> anyhow::Result<bool> {
    ///     let has_it = || async {
    ///         let (entry, _) = get_json_uncached::<User>(backend, &USERS.key(user)?, cipher).await?;
    ///         Ok(entry.emails.iter().any(|kept| kept == email))
    ///     };
    ///     BY_EMAIL
    ///         .release_if_unused(backend, cipher, email, &user.to_string(), has_it)
    ///         .await
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// Same as [`Self::release_if_held_by`], and what `is_used` returns, with the claim
    /// left alone.
    pub async fn release_if_unused<T, F, Fut>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        holder: &T,
        mut is_used: F,
    ) -> Result<bool>
    where
        T: DeserializeOwned + Default + PartialEq,
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<bool>>,
    {
        let key = self.key(raw)?;
        let mut in_doubt = None;
        for _ in 0..MAX_UPDATE_ATTEMPTS {
            let read = get_json_uncached::<T>(backend, &key, cipher);
            let (read, queued) = before_removing_key(Look::AtValues, read).await;
            let (held, etag) = read?;
            let Some(etag) = etag else {
                let of_holder = self.queued_by(cipher, &key, &queued, holder)?;
                if of_holder.is_empty() {
                    return Ok(true);
                }
                if is_used().await? {
                    return Ok(false);
                }
                // Those alone: one queued since may be of an entry that `is_used` hasn't seen.
                if queued.drop_these(backend, of_holder).await? == Cas::Ok {
                    return Ok(true);
                }
                continue;
            };
            if held != *holder || is_used().await? {
                return Ok(false);
            }
            // `holder` may have claimed it again after this released it.
            if let Some(error) = in_doubt {
                return Err(anyhow::Error::context(
                    error,
                    format!("releasing {key}, which there is another claim of: it was kept"),
                ));
            }
            match delete_marking(backend, &key, &etag).await {
                Ok(Cas::Ok) => return Ok(true),
                // Released, confirmed, or rewritten by `reencrypt` with the same pointer.
                Ok(Cas::Conflict) => {}
                Err(error) if is_version_gone(&error) => in_doubt = Some(error),
                Err(error) => return Err(error),
            }
        }
        crate::error::fail!(Conflict, "{key}: kept changing while it was being released")
    }

    /// The op ids of the claims in `queued` that are of `holder`.
    fn queued_by<T>(&self, cipher: &Cipher, key: &str, queued: &QueuedAt, holder: &T) -> Result<HashSet<String>>
    where
        T: DeserializeOwned + PartialEq,
    {
        let mut of_holder = HashSet::new();
        for write in queued.writes() {
            let plain = cipher
                .open(key, &write.body)
                .map_err(|e| ErrorKind::Corrupt.context(e, format!("couldn't open a claim queued for {key}")))?;
            if decode::<T>(key, &plain)? == *holder {
                of_holder.insert(write.op_id.clone());
            }
        }
        Ok(of_holder)
    }

    /// Settles a claim once the entry it points to holds `raw`. `false` if somebody else
    /// has it by now: `raw` then has to leave the entry.
    ///
    /// [`Self::claim_self_healing`] comes before the entry is written, and until then its
    /// claim looks like one that a crash left behind: another one may take it over. This
    /// finds that out, and keeps it from happening afterwards: the claim is written again
    /// even if it is right, because whoever found it stale before the entry was written may
    /// be about to replace it, and only a claim that changed stops them. If it was released
    /// meanwhile it is made again.
    ///
    /// ```
    /// use s3db::{Backend, Cas, Cipher, Collection, SecondaryIndex, Segment, Update};
    ///
    /// const USERS: Collection = Collection::new("users");
    /// const BY_EMAIL: SecondaryIndex = SecondaryIndex::new("index", "email", Segment::Base64);
    ///
    /// #[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
    /// struct User {
    ///     emails: Vec<String>,
    /// }
    ///
    /// async fn add_email(backend: &dyn Backend, cipher: &Cipher, user: &str, email: &str) -> anyhow::Result<bool> {
    ///     let holder = user.to_string();
    ///     let still_has_it = |other: String| async move {
    ///         let (other, _) = USERS.get::<User>(backend, cipher, &other).await?;
    ///         Ok(other.is_some_and(|other| other.emails.iter().any(|kept| kept == email)))
    ///     };
    ///     if !BY_EMAIL.claim_self_healing(backend, cipher, email, &holder, still_has_it).await? {
    ///         return Ok(false);
    ///     }
    ///     let add = |entry: &mut User| {
    ///         entry.emails.push(email.to_string());
    ///         Ok(Update::Write)
    ///     };
    ///     USERS.update_existing(backend, cipher, user, add).await?;
    ///     if BY_EMAIL.confirm_claim(backend, cipher, email, &holder).await? {
    ///         return Ok(true);
    ///     }
    ///     let remove = |entry: &mut User| {
    ///         entry.emails.retain(|kept| kept != email);
    ///         Ok(Update::Write)
    ///     };
    ///     USERS.update_existing(backend, cipher, user, remove).await?;
    ///     Ok(false)
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// When the claim can't be read or written: whose it is isn't known then, so call this
    /// again. [`ErrorKind::Conflict`] when it kept changing.
    pub async fn confirm_claim<T>(&self, backend: &dyn Backend, cipher: &Cipher, raw: &str, holder: &T) -> Result<bool>
    where
        T: Serialize + DeserializeOwned + Default + PartialEq,
    {
        let key = self.key(raw)?;
        for attempt in 0..MAX_UPDATE_ATTEMPTS {
            let (held, etag) = get_json_uncached::<T>(backend, &key, cipher).await?;
            if etag.is_some() && held != *holder {
                return Ok(false);
            }
            match self.put_raw(backend, cipher, raw, holder, etag.as_deref()).await? {
                Cas::Ok => return Ok(true),
                Cas::Conflict => cas_backoff(attempt).await,
            }
        }
        crate::error::fail!(Conflict, "{key}: kept changing while it was being confirmed")
    }

    /// Claims what every entry of `collection` should have here, for an index that
    /// was lost: a backup doesn't include them, so run this after restoring into
    /// another bucket, before anybody can claim one of the values.
    ///
    /// `pointers` gives, for an entry and its name, each value to claim with what
    /// it points at: an `Option` if it is at most one, a `Vec` if it can be more.
    /// `#[derive(Entity)]` has `reindex_<field>`, which knows both.
    ///
    /// Only adds. What is already claimed stays as it is: with an equal pointer it
    /// counts as done, so an interrupted run is simply run again, and with another
    /// it goes to [`ReindexReport::conflicts`], for the caller to settle
    /// ([`Self::put_raw`] replaces a pointer). An equal one of a hashed index that
    /// doesn't have its value is written again with it. Of two entries with the
    /// same value, the one listed first gets it.
    ///
    /// Nothing else may write to the collection meanwhile: a value that an entry
    /// gives up between being read and being claimed here stays claimed. An entry that is
    /// [queued](crate::SpooledBackend::enqueue) isn't read, and its delivery claims nothing:
    /// run this after [`crate::SpooledBackend::recover_pending`].
    ///
    /// An index filled through [`Self::claim_once_typed`] can't be made this way.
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
    /// [`crate::ErrorKind::Conflict`] when this index is hashed and its
    /// [`IndexHasher`] is neither the bucket's nor the one of the rehash under way:
    /// before anything is written, or at the end if that changed meanwhile.
    ///
    /// [`crate::ErrorKind::Refused`] if the store leaves entries of the collection out of its
    /// listings, as MinIO while there is an object at the key of its directory (`users`), or what
    /// is left of a deleted one. Delete it and run this again. Where
    /// [`Backend::hides_nested_keys`], this may write a small object there to find out, and
    /// removes it. Not in a collection whose suffix has no dot, where that would pass for an
    /// entry. There, and for entries hidden by another one (`a.json/b` next to `a`), only a warning
    /// is logged.
    pub async fn reindex<T, P, I>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        collection: &Collection,
        pointers: impl Fn(&str, &T) -> I,
    ) -> Result<ReindexReport>
    where
        T: DeserializeOwned + Default,
        P: Serialize + DeserializeOwned + Default + PartialEq,
        I: IntoIterator<Item = (String, P)>,
    {
        self.segment.ensure_in_use(backend, cipher).await?;
        let mut report = ReindexReport::default();
        let mut entities = Entities::new(backend, cipher, collection);
        while let Some((name, entity)) = entities.next::<T>().await? {
            report.entities += 1;
            for (raw, pointer) in pointers(&name, &entity) {
                let held = self
                    .claim_or_match(backend, cipher, &raw, &pointer)
                    .await
                    .with_context(|| format!("reindex: couldn't index entry {name:?}"));
                match held {
                    Ok(held) => report.record(&name, raw, held),
                    Err(error) => entities.go_on_past(|| self.key(&raw), error)?,
                }
            }
        }
        // Out of use meanwhile, nothing that was written since is ever found.
        self.segment.ensure_in_use(backend, cipher).await?;
        Ok(entities.finish(report))
    }

    /// Whether `raw` points at `value` once this returns, claiming it if it was
    /// free.
    async fn claim_or_match<T>(&self, backend: &dyn Backend, cipher: &Cipher, raw: &str, value: &T) -> Result<bool>
    where
        T: Serialize + DeserializeOwned + Default + PartialEq,
    {
        let key = self.key(raw)?;
        for _ in 0..MAX_UPDATE_ATTEMPTS {
            let claimed = self.put_raw(backend, cipher, raw, value, None).await;
            if or_look_again(claimed)? == Cas::Ok {
                return Ok(true);
            }
            let (sealed, etag) = backend.get_uncached(&key).await?;
            // `None`: released since the claim was refused.
            let Some(etag) = etag else { continue };
            let plain = cipher
                .open(&key, &sealed)
                .map_err(|e| ErrorKind::Corrupt.context(e, format!("couldn't open {key}")))?;
            if decode::<T>(&key, &plain)? != *value {
                return Ok(false);
            }
            if !lacks_value(&self.segment, &plain)? {
                return Ok(true);
            }
            // The rest stays byte for byte, as whoever wrote it left it.
            let with_value = cipher.seal(
                &key,
                &self.segment.entry(raw.as_bytes(), plain)?,
                CompressionStrategy::None,
            )?;
            if or_look_again(backend.put_cas(&key, with_value, Some(&etag)).await)? == Cas::Ok {
                return Ok(true);
            }
        }
        crate::error::fail!(
            Conflict,
            "{key} was claimed and released {MAX_UPDATE_ATTEMPTS} times during one call"
        )
    }

    /// Same key shape as [`Self::key`], but for an [`IndexKey`] instead of
    /// an already-`&str` `raw` -- base64 of [`IndexKey::key_bytes`] under
    /// both [`Segment::Raw`] and [`Segment::Base64`] (a typed key never needed
    /// a `Segment::Raw` option in the first place, since it's never already a
    /// safe path component the way a validated `&str` can be), and their hash
    /// under [`Segment::Hashed`], where a `&str` and its bytes get the same key.
    pub fn key_typed(&self, raw: &(impl IndexKey + ?Sized)) -> String {
        format!(
            "{}{}.json",
            self.segment.directory(self.root, self.kind),
            self.segment.name_of_bytes(self.root, self.kind, &raw.key_bytes())
        )
    }

    /// [`Self::claim_once`], for an [`IndexKey`] `raw`.
    ///
    /// # Errors
    ///
    /// Refuses a `raw` with no bytes, as the `&str` methods do. One claimed by
    /// an earlier version still resolves and can be released.
    pub async fn claim_once_typed<T: Serialize>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &(impl IndexKey + ?Sized),
        value: &T,
    ) -> Result<bool> {
        if raw.key_bytes().is_empty() {
            crate::error::fail!(InvalidInput, "invalid index key: must not be empty");
        }
        let place = (self.key_typed(raw), raw.key_bytes());
        self.claim(backend, cipher, (&place.0, &place.1), value).await
    }

    /// [`Self::resolve`], for an [`IndexKey`] `raw`.
    pub async fn resolve_typed<T: DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &(impl IndexKey + ?Sized),
    ) -> Result<(Option<T>, Option<String>)> {
        let (value, etag) = get_json::<T>(backend, &self.key_typed(raw), cipher).await?;
        Ok((etag.is_some().then_some(value), etag))
    }

    /// [`Self::release`], for an [`IndexKey`] `raw`.
    ///
    /// # Errors
    ///
    /// Same as [`Self::release`].
    pub async fn release_typed(&self, backend: &dyn Backend, raw: &(impl IndexKey + ?Sized)) -> Result<()> {
        delete_whatever_is_there(backend, &self.key_typed(raw), Unconditional::Mark).await
    }

    /// Opt-in alternative to [`Self::claim_once`]: the pointer entry
    /// includes a denormalized copy of `value` itself, so
    /// [`Self::resolve_inline`] is a single `get` instead of
    /// [`Self::resolve`]'s pointer-then-fetch two round trips. Trades more
    /// writes (every update to the real entity needs a matching
    /// `claim_inline` call to keep this copy from going stale -- there's no
    /// automatic propagation) for fewer reads -- worth it only where lookup
    /// volume dominates over update volume.
    pub async fn claim_inline<P: Serialize, V: Serialize>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        pointer: &P,
        value: &V,
    ) -> Result<bool> {
        self.claim_once(backend, cipher, raw, &(pointer, value)).await
    }

    /// Reads the denormalized value straight from the pointer entry a
    /// prior [`Self::claim_inline`] wrote -- one `get`, no second fetch
    /// against the entity's own `Collection`.
    pub async fn resolve_inline<P: DeserializeOwned + Default, V: DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
    ) -> Result<Option<V>> {
        let (entry, etag) = get_json::<(P, V)>(backend, &self.key(raw)?, cipher).await?;
        Ok(etag.map(|_| entry.1))
    }

    /// Every pointer entry with `start_raw <= raw < end_raw`, ascending by
    /// `raw`, in one native range scan plus, at most, one point read per
    /// prefix of `end_raw` — see [`crate::range::RangeBackend`]'s module
    /// doc for exactly which backend can honestly give this
    /// (`docs/s3db-local-mode.md`'s whole point) and which can't. Requires
    /// [`Segment::Raw`]: [`Segment::Base64`] doesn't preserve `raw`'s own
    /// ordering, so a range bound over the encoded segment wouldn't mean
    /// what a caller thinks it means, and [`Segment::Hashed`] has no order
    /// to offer at all.
    ///
    /// Callers own picking a `raw` representation that actually sorts the
    /// way they want (zero-padded decimal, ISO-8601 timestamp, ...) — this
    /// index has no notion of "this field is really a number," it only ever
    /// compares the bytes it's given, same as [`Self::key`] always has.
    ///
    /// # Errors
    ///
    /// Besides those of the store and of an entry that doesn't open, [`ErrorKind::InvalidInput`]
    /// for another segment or backend, and [`ErrorKind::Refused`] if the entries have more than
    /// [`max_range_bytes`](crate::RangeBackend::max_range_bytes) in all, those read one by one
    /// included, either as they are stored or once opened, as one may have been stored compressed.
    pub async fn resolve_range<T: DeserializeOwned>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        start_raw: &str,
        end_raw: &str,
    ) -> Result<Vec<(String, T)>> {
        if !matches!(self.segment, Segment::Raw) {
            crate::error::fail!(
                InvalidInput,
                "resolve_range needs Segment::Raw -- Segment::Base64 and Segment::Hashed don't preserve the raw \
                 value's ordering"
            );
        }
        let range = as_range(backend).ok_or_else(|| {
            ErrorKind::InvalidInput.tag(anyhow::anyhow!(
                "this backend has no native range capability (see docs/s3db-local-mode.md)"
            ))
        })?;
        let lower = self.segment_prefix(start_raw)?;
        let upper = self.segment_prefix(end_raw)?;
        // The store may panic on an inverted range.
        if start_raw >= end_raw {
            return Ok(Vec::new());
        }
        let mut entries = range.range(&lower, &upper).await?;
        let limit = range.max_range_bytes();
        let mut taken: u64 = entries
            .iter()
            .map(|(key, sealed)| taken_by(key, sealed.len() as u64))
            .sum();

        // A proper prefix of `end_raw` is below it, but its key, `{prefix}.json`,
        // sorts at or past the upper bound when `end_raw` goes on with a byte
        // below `.`: the scan can't see those, so they are read one by one.
        for (len, _) in end_raw.char_indices().skip(1) {
            let raw = &end_raw[..len];
            if raw < start_raw {
                continue;
            }
            let key = self.key(raw)?;
            if key < upper {
                continue;
            }
            let (sealed, etag) = backend.get(&key).await?;
            if etag.is_none() {
                continue;
            }
            taken += taken_by(&key, sealed.len() as u64);
            // As in the scan, one that `get` returns is returned here as well, whatever its key adds.
            if taken > limit && !entries.is_empty() {
                return Err(self.range_too_large(limit));
            }
            entries.push((key, sealed));
        }

        let mut out = Vec::with_capacity(entries.len());
        // Again for what is opened: a sealed entry may be compressed, and hold a thousand times its size.
        let mut opened: u64 = 0;
        for (key, sealed) in entries {
            // The other side of the same mismatch: the scan includes a prefix
            // of `start_raw` whose suffix sorts it past the lower bound.
            let raw = self.raw_from_key(&key)?;
            // No value starts with a `.`: what does is the directory of this
            // index's hashed entries, there while it is being moved to them.
            if raw.as_str() < start_raw || raw.starts_with('.') {
                continue;
            }
            let plain = cipher.open(&key, &sealed).map_err(|e| ErrorKind::Corrupt.tag(e))?;
            opened += taken_by(&key, plain.len() as u64);
            if opened > limit && !out.is_empty() {
                return Err(self.range_too_large(limit));
            }
            out.push((raw, decode::<T>(&key, &plain)?));
        }
        // Key order is not raw order, again because of the suffix.
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    fn range_too_large(&self, limit: u64) -> anyhow::Error {
        permanent(anyhow::anyhow!(
            "the entries of {}/{} in this range have more than {limit} bytes with their keys, the most that is read \
             into memory: raise max_get_bytes, or ask for a shorter range",
            self.root,
            self.kind
        ))
    }
}

/// Whether the entry at `key` has anything but `value`, as it is stored. One that is gone hasn't.
async fn is_of_another(backend: &dyn Backend, cipher: &Cipher, key: &str, value: &[u8]) -> Result<bool> {
    let (sealed, etag) = backend.get_uncached(key).await?;
    if etag.is_none() {
        return Ok(false);
    }
    let plain = cipher.open(key, &sealed)?;
    Ok(HashedEntry::parse(&plain)?.stored != value)
}
