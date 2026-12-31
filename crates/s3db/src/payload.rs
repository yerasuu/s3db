//! The raw encrypted-object primitive everything else in this crate builds
//! on. Named `payload`, not `json` (its name until MessagePack replaced JSON
//! here) — the wire format for values passing through [`get_json`]/
//! [`put_json`] is MessagePack now, but the function names/signatures stay
//! the same, so nothing above this module noticed the switch.

use crate::backend::{
    Backend, Cas, DeleteOutcome, ListPage, before_creating, delete_marking, delete_or_mark, is_permanent, is_refused,
    removing_all,
};
use crate::capped::Capped;
use crate::cipher::{Cipher, CompressionStrategy};
use crate::db::{may_reach_database, refuse_deleting_databases};
use crate::error::{ErrorKind, UnreadableObject, is_corrupt, of_record, undecodable};
use crate::index_hash::HashedEntry;
use crate::record_format::{ensure_known, is_newer_record};
use anyhow::{Context, Result, bail};
use serde::Serialize;
use serde::de::{DeserializeOwned, IgnoredAny};

/// Hard ceiling on a single object's serialized-but-not-yet-sealed size.
/// This crate's own default profile assumes small, uniformly-sized objects
/// (typed entity structs -- users, groups, configs -- never a blob); without
/// this, an application bug (a field that accidentally ends up holding a
/// large blob) would balloon memory in [`Cipher::seal`] with no warning,
/// since `seal` buffers the whole plaintext before encrypting. A caller that
/// really does need large objects uses `Backend::put_stream`/`get_stream`
/// (the `streaming` feature) instead of this path entirely, so this limit
/// never has to be raised to accommodate one.
pub const MAX_OBJECT_BYTES: usize = 256 * 1024;

/// A stored value has to nest fewer arrays and maps than this. Decoding,
/// converting and dropping one all recurse, and the decoder's own limit of 1024
/// lets a few hundred stored bytes overflow a worker's stack, which aborts the
/// process. JSON parsers commonly stop at 128.
pub(crate) const MAX_DEPTH: usize = 256;

/// Reads an object from the bucket and decrypts it with `cipher` (bound to
/// `key` as AAD, see [`Cipher::open`]). Returns `(value, etag)`; if the key
/// doesn't exist yet returns the `Default` and `None` as etag, which is
/// exactly what [`put_json`] expects for a "create if not exists". A key that
/// exists but holds no bytes is an error, not a default, and so is a value that
/// nests 256 arrays or maps or more, which [`put_json`] refuses to write.
///
/// # Errors
///
/// Among others, [`ErrorKind::Corrupt`] for a value that can't be opened or isn't a `T`.
/// If `T` is one of this crate's records and a newer version wrote it,
/// [`ErrorKind::Config`]: nothing is wrong with it, read it with that version.
pub async fn get_json<T: DeserializeOwned + Default>(
    backend: &dyn Backend,
    key: &str,
    cipher: &Cipher,
) -> Result<(T, Option<String>)> {
    open_json(key, backend.get(key).await?, cipher)
}

/// [`get_json`] answered by the store itself, through [`Backend::get_uncached`]: for a
/// decision that must not rest on what a cache remembers of an object that another
/// process may have replaced since. The etag is good for [`put_json`].
///
/// ```
/// use s3db::{Backend, Cipher, Collection, get_json_uncached};
///
/// const REPOS: Collection = Collection::new("repos");
///
/// #[derive(Default, serde::Deserialize)]
/// struct Repo {
///     archived: bool,
/// }
///
/// async fn may_delete(backend: &dyn Backend, cipher: &Cipher, repo: &str) -> anyhow::Result<bool> {
///     let (repo, etag) = get_json_uncached::<Repo>(backend, &REPOS.key(repo)?, cipher).await?;
///     Ok(etag.is_some() && repo.archived)
/// }
/// ```
///
/// # Errors
///
/// As [`get_json`].
pub async fn get_json_uncached<T: DeserializeOwned + Default>(
    backend: &dyn Backend,
    key: &str,
    cipher: &Cipher,
) -> Result<(T, Option<String>)> {
    open_json(key, backend.get_uncached(key).await?, cipher)
}

/// [`get_json_uncached`] for one of this crate's own records, `None` if there is none.
///
/// # Errors
///
/// [`ErrorKind::Config`] for one a later version wrote. Decoding alone would report it
/// as damaged, and a value of the caller's can't be asked: its `format` means whatever
/// they want.
pub(crate) async fn get_record<T: DeserializeOwned>(
    backend: &dyn Backend,
    key: &str,
    cipher: &Cipher,
) -> Result<Option<(T, String)>> {
    let (sealed, Some(etag)) = backend.get_uncached(key).await? else {
        return Ok(None);
    };
    Ok(Some((decode_record(key, &open(key, &sealed, cipher)?)?, etag)))
}

/// [`get_record`] for a caller that takes an absent record for the `Default`, as
/// [`get_json`] does.
pub(crate) async fn get_record_or_default<T: DeserializeOwned + Default>(
    backend: &dyn Backend,
    key: &str,
    cipher: &Cipher,
) -> Result<(T, Option<String>)> {
    open_record(key, backend.get_uncached(key).await?, cipher)
}

/// [`get_record_or_default`], where the error for a record that is there and can't be read
/// also says which one it is: see [`crate::error::unreadable_record`].
pub(crate) async fn get_named_record_or_default<T: DeserializeOwned + Default>(
    backend: &dyn Backend,
    key: &str,
    cipher: &Cipher,
) -> Result<(T, Option<String>)> {
    let stored = backend.get_uncached(key).await.map_err(|error| {
        if is_corrupt(&error) {
            of_record(error, key)
        } else {
            error
        }
    })?;
    open_record(key, stored, cipher).map_err(|error| of_record(error, key))
}

/// [`get_record_or_default`] where an answer from a cache will do.
pub(crate) async fn get_cached_record<T: DeserializeOwned + Default>(
    backend: &dyn Backend,
    key: &str,
    cipher: &Cipher,
) -> Result<(T, Option<String>)> {
    open_record(key, backend.get(key).await?, cipher)
}

/// [`open_json`] for one of this crate's own records, with the error of
/// [`get_record`].
pub(crate) fn open_record<T: DeserializeOwned + Default>(
    key: &str,
    (sealed, etag): (Vec<u8>, Option<String>),
    cipher: &Cipher,
) -> Result<(T, Option<String>)> {
    if etag.is_none() && sealed.is_empty() {
        return Ok((T::default(), None));
    }
    Ok((decode_record(key, &open(key, &sealed, cipher)?)?, etag))
}

pub(crate) fn decode_record<T: DeserializeOwned>(key: &str, plain: &[u8]) -> Result<T> {
    ensure_known(key, plain)?;
    decode(key, plain)
}

fn open(key: &str, sealed: &[u8], cipher: &Cipher) -> Result<Vec<u8>> {
    cipher
        .open(key, sealed)
        .with_context(|| format!("couldn't open {key}"))
        .map_err(|e| ErrorKind::Corrupt.tag(e))
}

/// What [`read_object`] finds at a key.
pub(crate) enum StoredObject {
    Gone,
    Found {
        sealed: Vec<u8>,
        etag: String,
    },
    /// The store has it and can't give it, as the `files` engine if the version
    /// counter is damaged. [`damaged_body`] may still tell what it holds.
    Damaged,
}

/// [`Backend::get_uncached`] for a pass over many objects, which one that can't be
/// read must neither stop nor be left out of what the pass reports.
///
/// # Errors
///
/// When the store doesn't answer: the object may well be readable then.
pub(crate) async fn read_object(backend: &dyn Backend, key: &str) -> Result<StoredObject> {
    match backend.get_uncached(key).await {
        Ok((_, None)) => Ok(StoredObject::Gone),
        Ok((sealed, Some(etag))) => Ok(StoredObject::Found { sealed, etag }),
        Err(error) if is_corrupt(&error) => {
            tracing::warn!(target: "s3db::payload", key = %crate::redact::key(key), cause = %crate::redact::cause(error.as_ref()), "the store has an object and can't give it");
            Ok(StoredObject::Damaged)
        }
        Err(error) => Err(error),
    }
}

/// The body of a [`StoredObject::Damaged`], listed with `size` bytes, by a read that
/// doesn't ask for its version. `None` if the store can't give that either. Only for
/// finding out what depends on it: which version this is can't be told.
pub(crate) async fn damaged_body(backend: &dyn Backend, key: &str, size: u64) -> Result<Option<Vec<u8>>> {
    match backend.get_range(key, 0, size).await {
        Ok(body) => Ok(Some(body)),
        // It has changed since it was listed.
        Err(error) if matches!(ErrorKind::of(&error), ErrorKind::InvalidInput | ErrorKind::NotFound) => Ok(None),
        Err(error) if is_corrupt(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

/// The second half of [`get_json`], for a caller that may not need the value it
/// read.
pub(crate) fn open_json<T: DeserializeOwned + Default>(
    key: &str,
    (sealed, etag): (Vec<u8>, Option<String>),
    cipher: &Cipher,
) -> Result<(T, Option<String>)> {
    // Only an absent key defaults. No sealed object is ever empty, so one that
    // exists with no bytes was truncated or tampered with: `open` rejects it,
    // where a default would pass unauthenticated content off as a real value.
    if etag.is_none() && sealed.is_empty() {
        return Ok((T::default(), None));
    }
    Ok((decode(key, &open(key, &sealed, cipher)?)?, etag))
}

/// [`get_json`] for a key that was listed, and how many bytes the value was decoded from. `None`
/// for one deleted since, which only the store can say: a cache may still remember as absent a key
/// created since.
pub(crate) async fn get_listed_json<T: DeserializeOwned>(
    backend: &dyn Backend,
    key: &str,
    cipher: &Cipher,
) -> Result<Option<(T, usize)>> {
    let mut found = backend.get(key).await?;
    if found.1.is_none() {
        found = backend.get_uncached(key).await?;
    }
    let (sealed, Some(_)) = found else {
        return Ok(None);
    };
    let plain = open(key, &sealed, cipher)?;
    Ok(Some((decode(key, &plain)?, plain.len())))
}

/// Reads back what [`encode`] made of a value.
pub(crate) fn decode<T: DeserializeOwned>(key: &str, plain: &[u8]) -> Result<T> {
    // Nothing else starts as an index entry with its value does, so whoever has
    // only its key reads it like any other object.
    let plain = HashedEntry::parse(plain)
        .with_context(|| format!("{key} is invalid"))
        .map_err(undecodable)?
        .stored;
    ensure_shallow(key, plain).map_err(undecodable)?;
    crate::msgpack::from_slice(plain)
        .with_context(|| format!("{key} is invalid"))
        .or_else(|e| {
            if is_newer_record::<T>(plain) {
                ensure_known(key, plain)?;
            }
            Err(undecodable(e))
        })
}

/// Refuses a value that reaches [`MAX_DEPTH`]. A pass of its own because the
/// decoder doesn't count the levels of an enum: a recursive one would go down as
/// far as the stored bytes say, whatever its limit.
fn ensure_shallow(key: &str, plain: &[u8]) -> Result<()> {
    match crate::msgpack::from_slice_up_to::<IgnoredAny>(MAX_DEPTH, plain) {
        Err(rmp_serde::decode::Error::DepthLimitExceeded) => {
            bail!("{key}: the value nests {MAX_DEPTH} arrays or maps or more, too many to decode safely")
        }
        // Any other damage is for the caller's own decoding to report.
        Ok(_) | Err(_) => Ok(()),
    }
}

/// Compare-and-swap write of an object, encrypted before uploading.
/// `expected_etag = None` means "must not exist yet".
///
/// It takes any key. Where [`Backend::hides_nested_keys`], as on MinIO, one below another
/// object's (`a.json/b.json` next to `a.json`) is stored and left out of listings, so
/// backups and [`crate::key_rotation::reencrypt`] miss it. [`crate::Collection::put`]
/// refuses to create those.
pub async fn put_json<T: Serialize>(
    backend: &dyn Backend,
    key: &str,
    value: &T,
    expected_etag: Option<&str>,
    cipher: &Cipher,
) -> Result<Cas> {
    // Fixed to `None` for this crate's own default profile (small, uniform
    // objects -- see `MAX_OBJECT_BYTES` above): the size check `Auto` would
    // otherwise run on every write essentially never trips at this scale, so
    // the branch is skipped entirely rather than evaluated per write.
    let sealed = cipher.seal(key, &encode(key, value)?, CompressionStrategy::None)?;
    backend.put_cas(key, sealed, expected_etag).await
}

/// What [`put_json`] encrypts, for a caller that has to recognize its own write
/// afterwards: serializing the same value again may give other bytes (a
/// `HashMap` has no fixed order).
pub(crate) fn encode<T: Serialize>(key: &str, value: &T) -> Result<Vec<u8>> {
    let plain =
        rmp_serde::to_vec_named(value).map_err(|e| ErrorKind::InvalidInput.context(e, format!("serializing {key}")))?;
    ensure_storable(key, &plain)?;
    Ok(plain)
}

/// The limits of [`encode`], for a caller that serialized the value itself.
pub(crate) fn ensure_storable(key: &str, plain: &[u8]) -> Result<()> {
    // The value of an index entry has a limit of its own, so that indexing it by
    // its hash never makes what is stored too large.
    let plain = HashedEntry::parse(plain)?.stored;
    if plain.len() > MAX_OBJECT_BYTES {
        crate::error::fail!(
            InvalidInput,
            "{key}: object is {} bytes, over this crate's {MAX_OBJECT_BYTES}-byte limit for a single object",
            plain.len()
        );
    }
    // The encoder has no limit, so the entry would be stored and never read.
    ensure_shallow(key, plain).map_err(|e| ErrorKind::InvalidInput.tag(e))
}

/// Same as [`get_json`] but WITHOUT encryption, and still plain JSON (not
/// MessagePack): only for [`crate::bootstrap::get_or_create_cipher`], which
/// needs to read the derivation salt before it can build a `Cipher`, and for
/// `.conf/encryption.json` generally -- the one object in the bucket meant
/// to be inspected by hand during an incident, so it stays both unencrypted
/// (a salt isn't secret) and human-readable. Nothing else should use this.
pub(crate) async fn get_json_plain<T: DeserializeOwned + Default>(
    backend: &dyn Backend,
    key: &str,
) -> Result<(T, Option<String>)> {
    let (bytes, etag) = backend.get(key).await?;
    if bytes.is_empty() {
        // Only an absent key defaults, as in `get_json`: a default config has no
        // keys in it, which callers would report as an old format or a bad id.
        if etag.is_some() {
            crate::error::fail!(
                Corrupt,
                "{key} exists but is empty: it was truncated or overwritten, restore it from a backup"
            );
        }
        return Ok((T::default(), None));
    }
    let value = serde_json::from_slice(&bytes)
        .map_err(crate::decode_error::json)
        .with_context(|| format!("{key} is invalid"))
        .map_err(|e| ErrorKind::Corrupt.tag(e))?;
    Ok((value, etag))
}

/// Unencrypted, plain-JSON counterpart of [`put_json`], see
/// [`get_json_plain`].
pub(crate) async fn put_json_plain<T: Serialize>(
    backend: &dyn Backend,
    key: &str,
    value: &T,
    expected_etag: Option<&str>,
) -> Result<Cas> {
    let body = serde_json::to_vec_pretty(value).with_context(|| format!("serializing {key}"))?;
    backend.put_cas(key, body, expected_etag).await
}

/// [`Backend::delete`], as a free function so most call sites read the same
/// as [`get_json`]/[`put_json`] instead of needing the trait itself in
/// scope. Deleting a key that isn't there counts as confirmed.
///
/// `Ok` alone doesn't mean that `key` is gone: a driver can say that a delete
/// didn't land in the [`DeleteOutcome`], with `confirmed < attempted`, which
/// [`DeleteOutcome::ensure_complete`] makes an error.
///
/// # Errors
///
/// `key` may still be there, or not: the reply may be all that was lost.
/// Deleting it again is safe unless somebody else could have written it since.
pub async fn delete_object(backend: &dyn Backend, key: &str) -> Result<DeleteOutcome> {
    backend.delete(key).await
}

/// Deletes `key` only while its etag is still `expected_etag`, the one it was read with.
/// [`Cas::Conflict`] if it has changed or gone since, and then it is left as it is. Works
/// on R2, MinIO and other endpoints without conditional deletes too, where
/// [`Backend::delete_cas`] fails.
///
/// Where etags are a hash of the body, as on S3, the same bytes written again are the same
/// version.
///
/// ```
/// use s3db::{Backend, Cas, delete_object_cas};
///
/// /// `false` if somebody wrote it or deleted it in between: read again and decide.
/// async fn drop_if_empty(backend: &dyn Backend, key: &str) -> anyhow::Result<bool> {
///     let (body, etag) = backend.get(key).await?;
///     match etag {
///         Some(etag) if body.is_empty() => Ok(delete_object_cas(backend, key, &etag).await? == Cas::Ok),
///         _ => Ok(false),
///     }
/// }
/// ```
///
/// # What is left at the key
///
/// Nothing, where the store can delete on condition: the local engines and AWS S3. On other
/// endpoints the `s3` and `r2` drivers replace the object, with `If-Match`, by a marker:
/// the 20 bytes `s3db deleted object` and a newline. Through those drivers the key is then
/// absent: [`Backend::get`] gives no etag, [`Backend::get_range`] and the streaming reads
/// fail with [`ErrorKind::NotFound`], listings and [`object_exists`] leave it out, and a
/// [`Backend::put_cas`] that expects no object creates it again.
///
/// - The marker stays until the key is written or deleted again, or [`delete_prefix`] finds it
///   over 31 minutes old, and listings still go through it. For keys that are never used again and that nobody else can be
///   writing, [`delete_object`] leaves nothing behind.
/// - Other tools, presigned URLs and s3db 0.7.x see an object of 20 bytes.
/// - Where [`Backend::hides_nested_keys`] is `true`, a marker at `a` keeps `a/b` out of the
///   listings, as the object did.
/// - An object stored with exactly those 20 bytes counts as absent from the start.
///
/// # Backends from outside this crate
///
/// This calls [`Backend::delete_cas`], so a driver has to implement that and a decorator to
/// forward it. A decorator that forwards it from another task gets the error that
/// `delete_cas` gives by itself on those endpoints.
///
/// # Errors
///
/// [`ErrorKind::Refused`], with nothing deleted, if the backend has no conditional delete of
/// any kind. [`ErrorKind::InvalidInput`], from the `s3` and `r2` drivers, if `expected_etag`
/// can't be the etag of one version, like `*`. After a failure of the store `key` may be gone
/// or not, as the reply may be all that was lost: read it again before deciding anything. [`crate::RetryBackend`] tries
/// again and then does that by itself, and takes a key it finds gone for its own delete.
pub async fn delete_object_cas(backend: &dyn Backend, key: &str, expected_etag: &str) -> Result<Cas> {
    delete_marking(backend, key, expected_etag).await
}

/// [`delete_object`] for leftovers that something else copes with or deletes
/// later, so that one staying behind must not fail the caller's operation.
pub(crate) async fn delete_best_effort(backend: &dyn Backend, key: &str) {
    let _ = delete_object(backend, key).await;
}

/// [`delete_object`] for a caller about to report that `key` is gone, which
/// takes an unconfirmed delete for a failed one.
pub(crate) async fn delete_confirmed(backend: &dyn Backend, key: &str) -> Result<()> {
    delete_object(backend, key)
        .await
        .and_then(DeleteOutcome::ensure_complete)
        .with_context(|| format!("deleting {key}"))
}

/// Deletes `key` as it was when `etag` was read. [`Cas::Conflict`] if it has changed
/// or gone since, and then it is left alone. The `s3` and `r2` drivers keep to that
/// without conditional deletes too, see [`delete_or_mark`].
///
/// On a [`Backend`] from outside this crate that doesn't implement
/// [`Backend::delete_cas`] it is only checked just before a plain delete, so what is
/// written between those two requests is deleted instead: only for a caller that is
/// worse off leaving the key there.
pub(crate) async fn delete_unchanged(backend: &dyn Backend, key: &str, etag: &str) -> Result<Cas> {
    if let Some(outcome) = delete_or_mark(backend, key, etag).await? {
        return Ok(outcome);
    }
    if backend.get_uncached(key).await?.1.as_deref() != Some(etag) {
        return Ok(Cas::Conflict);
    }
    delete_confirmed(backend, key).await?;
    Ok(Cas::Ok)
}

/// What [`delete_whatever_is_there`] does on an endpoint without conditional deletes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unconditional {
    /// It leaves a marker, see [`delete_object_cas`]. For keys that are used again.
    Mark,
    /// It deletes the key with no condition. For keys that mostly aren't: their markers would stay for good, and every
    /// listing would go through them.
    Delete,
}

/// [`delete_confirmed`] that names the version it deletes, for a key that may be written again soon. A plain delete that
/// gets no answer may land over whatever is written next, so the `s3` and `r2` drivers refuse to write the key
/// for as long as it can. One of a version that is gone by then does nothing.
///
/// It takes one read more. The delete is a plain one all the same
/// - if there is nothing at `key`: what was queued for it in a [`crate::SpooledBackend`] has to go, and a creation without
///   an answer mustn't store it later. A plain delete sees to both;
/// - if `key` changed after it was read: a plain delete doesn't spare what others write either;
/// - if its version can't be read or deleted on condition, by an error that is for good. A plain delete may still do.
///
/// # Errors
///
/// `key` may still be there, or not.
pub(crate) async fn delete_whatever_is_there(
    backend: &dyn Backend,
    key: &str,
    unconditional: Unconditional,
) -> Result<()> {
    let etag = match backend.get_uncached(key).await {
        Ok((_, etag)) => etag,
        Err(error) if is_permanent(&error) || is_corrupt(&error) => None,
        // The store is failing now, and a plain delete would likely be the one that gets no answer.
        Err(error) => return Err(error.context(format!("reading {key} to delete it"))),
    };
    if let Some(etag) = etag {
        let deleted = match unconditional {
            Unconditional::Mark => delete_marking(backend, key, &etag).await,
            Unconditional::Delete => backend.delete_cas(key, &etag).await,
        };
        match deleted {
            Ok(Cas::Ok) => return Ok(()),
            Ok(Cas::Conflict) => {}
            Err(error) if is_permanent(&error) => {}
            Err(error) => return Err(error.context(format!("deleting {key}"))),
        }
    }
    delete_confirmed(backend, key).await
}

/// Whether something is stored at `key`. No cache answers, so what another process has just
/// written or deleted is seen.
///
/// It asks with a listing, not to read a large object whole. Only if that doesn't show a key
/// with a `/`, it reads the key as well: where [`Backend::hides_nested_keys`], as on MinIO,
/// the object may be there all the same. So an absent object can take two requests, and one
/// that listings leave out is read into memory.
///
/// ```
/// use s3db::{Backend, Collection, object_exists};
///
/// const USERS: Collection = Collection::new("users");
///
/// async fn is_taken(backend: &dyn Backend, username: &str) -> anyhow::Result<bool> {
///     object_exists(backend, &USERS.key(username)?).await
/// }
/// ```
///
/// # Errors
///
/// When the store can't be listed, or the key not read after that: whether there is an
/// object isn't known.
pub async fn object_exists(backend: &dyn Backend, key: &str) -> Result<bool> {
    // A key sorts before every other that starts with it.
    let found = backend.list_page(key, None, 1).await?;
    if found.entries.first().is_some_and(|(first, _size)| first == key) {
        return Ok(true);
    }
    // Only an object at what comes before a `/` can hide this one.
    if !key.contains('/') {
        return Ok(false);
    }
    // Read whatever the store is, because finding out whether it hides any would write to it.
    // As `before_creating`, since the `files` engine otherwise answers `a//b` with what is at
    // `a/b`.
    match before_creating(backend.get_uncached(key)).await {
        Ok((_, etag)) => Ok(etag.is_some()),
        // The store can't hold such a key.
        Err(error) if is_refused(&error) => Ok(false),
        Err(error) => Err(error.context(format!(
            "{key} isn't listed, and couldn't be read to tell whether it is there"
        ))),
    }
}

/// [`Backend::list_prefix`], keys only — what most prefix-scans need.
/// Callers that need size too call `Backend::list_prefix` directly.
pub async fn list_all_keys(backend: &dyn Backend, prefix: &str) -> Result<Vec<String>> {
    Ok(backend
        .list_prefix(prefix)
        .await?
        .into_iter()
        .map(|(key, _size)| key)
        .collect())
}

/// What one sweep did: [`delete_prefix`], or one of [`crate::Blob`] or
/// [`crate::MultiIndex`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "what the sweep couldn't read or delete is only reported here"]
pub struct SweepReport {
    /// Keys handed to [`Backend::delete_many`] across every pass. A key
    /// that needed two passes is counted twice — this measures work done,
    /// not distinct keys.
    pub attempted: usize,
    /// Deletes the backend confirmed.
    pub confirmed: usize,
    /// Keys still under the prefix when the sweep stopped. Non-zero means
    /// the sweep is unfinished, not that it failed: call it again.
    pub remaining: usize,
    /// What the orphan sweeps of [`crate::Blob`] couldn't go by, each once and sorted
    /// by key: they deleted no part that depends on it. Every such sweep has them again until
    /// they are repaired or deleted. Always empty in the reports of other calls.
    pub unreadable: Capped<UnreadableObject>,
}

impl SweepReport {
    /// `true` when nothing that was to go is left, and the sweep could read all it went
    /// by.
    pub fn is_complete(&self) -> bool {
        self.remaining == 0 && self.unreadable.is_empty()
    }

    /// Adds what another sweep did to this one.
    pub(crate) fn add(&mut self, other: SweepReport) {
        // Field by field, so that a new one can't be left out of a total.
        let SweepReport {
            attempted,
            confirmed,
            remaining,
            unreadable,
        } = other;
        self.attempted += attempted;
        self.confirmed += confirmed;
        self.remaining += remaining;
        self.unreadable.append(unreadable);
    }
}

/// How many list/delete passes one [`delete_prefix`] call makes before
/// reporting what's left instead of looping again. A pass exists because
/// [`Backend::delete`] is best-effort per key (see [`crate::DeleteOutcome`]):
/// a delete that didn't confirm has to be retried, and the honest way to
/// know what didn't land is to list again. Bounded because a writer
/// concurrently creating keys under the same prefix would otherwise keep
/// this looping forever — at which point the caller, not this function,
/// should decide whether to keep sweeping.
const MAX_SWEEP_PASSES: u32 = 8;

/// Keys per [`Backend::list_page`] call inside [`delete_prefix`] and
/// [`count_prefix`]. Matches S3's own `max-keys` ceiling, so a page is one
/// request on the driver where that matters most.
const SWEEP_PAGE_KEYS: usize = 1000;

/// Where this crate keeps the bucket's encryption config and its own records.
const CONF_PREFIX: &str = ".conf/";

/// Deletes every object under `prefix`, resumably.
///
/// This is the cascade that a relational schema gets from
/// `ON DELETE CASCADE` and that object storage has no equivalent for: the
/// children of a deleted entity are just keys sharing a prefix, and
/// somebody has to enumerate and remove them. Idempotent by construction —
/// each pass re-lists, so calling it again after a partial sweep (a crash,
/// an exhausted pass budget, a delete that didn't confirm) picks up exactly
/// what's left rather than needing a cursor persisted somewhere.
///
/// Stops early, without consuming its pass budget, if a pass confirms
/// nothing at all: that means the backend is refusing these deletes rather
/// than making slow progress, and re-listing the same keys forever won't
/// change it.
///
/// `prefix` is matched as a literal string prefix, not a path component, so
/// `"work/1"` also matches `"work/10/..."`. Pass the trailing `/` when a
/// directory-like boundary is what's meant.
///
/// # Errors
///
/// When `prefix` is empty, since it would match every object in the bucket, and
/// when it covers or lies inside `.conf/` (`"."`, `".conf"`, `".conf/txn/"`):
/// `.conf/encryption.json` holds the only copy of the wrapped data key, and
/// without it nothing in the bucket can be decrypted again. An old backup goes with
/// [`crate::backup::delete_backup`].
///
/// [`ErrorKind::Refused`] when there is a database of [`crate::db`] under `prefix`, or what is
/// left of one: without some of its objects it can't be opened, or opens without its rows. The
/// whole prefix is listed for that before the first delete, so one of more than 1000 keys is
/// listed twice. Nothing was deleted then, unless the store hid the database below another
/// object (see [`Backend::hides_nested_keys`]): that one is gone, and what was listed with it. An
/// object named `FORMAT` directly under what could be the root of a database counts as one if
/// it is encrypted, as there is no key here to tell. If it is an entry of the application,
/// delete it with [`delete_object`] first.
///
/// Also [`ErrorKind::Refused`] if the store hides all there is under `prefix` because of what is left of a deleted object
/// at the directory (`docs` for `docs/`), see [`delete_object_cas`]. Delete that key with [`delete_object`] while nobody
/// writes it, and call this again. What is left of deleted objects under `prefix` goes too, with what it hides, unless
/// it is less than 31 minutes old.
///
/// [`ErrorKind::Conflict`] when the store may still apply a creation of a key under `prefix`, which would bring it back
/// after this: for up to 31 minutes if a runtime was shut down with it on its way through a [`crate::SpooledBackend`].
/// One that its caller only gave up on is waited for. Other keys don't count.
///
/// What was [queued](crate::SpooledBackend::enqueue) before for a key under `prefix` is dropped, as with a delete of
/// that key: also what another process that shares the spool directory has queued, or one that is gone. Only once all
/// is removed, so nothing is dropped if this fails. [`ErrorKind::Unconfirmed`] if the disk of the spool
/// fails, or its counter is damaged, and there is something queued: it could still be delivered. Call this again then.
pub async fn delete_prefix(backend: &dyn Backend, prefix: &str) -> Result<SweepReport> {
    if prefix.is_empty() {
        crate::error::fail!(
            InvalidInput,
            "delete_prefix: refusing an empty prefix (it would match every object in the bucket)"
        );
    }
    if CONF_PREFIX.starts_with(prefix) || prefix.starts_with(CONF_PREFIX) {
        crate::error::fail!(
            InvalidInput,
            "delete_prefix: refusing {prefix:?}, it reaches {CONF_PREFIX} and with it the bucket's encryption key"
        );
    }
    sweep_prefix(backend, prefix).await
}

/// [`delete_prefix`] without its guard, for prefixes this crate builds itself.
/// A collection may live under `.conf/`, so its blobs and indexes can too; what
/// keeps these calls off the encryption config is that every one names a
/// directory at least one level below the caller's own root.
///
/// Once it is complete, nothing under `prefix` comes back with a write that was given up or queued before, or that got no
/// answer. [`sweep_matching`] doesn't see to that: it is for what the next sweep takes if it lands late.
pub(crate) async fn sweep_prefix(backend: &dyn Backend, prefix: &str) -> Result<SweepReport> {
    removing_all(sweep_matching(backend, prefix, |_| true)).await
}

/// [`sweep_prefix`] for the keys that `matches` takes. The report is of those alone.
pub(crate) async fn sweep_matching(
    backend: &dyn Backend,
    prefix: &str,
    matches: impl Fn(&str) -> bool,
) -> Result<SweepReport> {
    let mut report = SweepReport::default();
    let may_reach_database = may_reach_database(prefix);
    for pass in 0..MAX_SWEEP_PASSES {
        let mut listed_anything = false;
        let mut confirmed_this_pass = 0usize;
        // Paged rather than one big listing: a sweep is exactly the operation
        // most likely to run over a prefix far larger than the caller wants
        // to hold in memory, and the page cursor moves past keys already
        // deleted, so paging costs nothing here.
        let mut page = backend.list_page(prefix, None, SWEEP_PAGE_KEYS).await?;
        if may_reach_database && pass == 0 {
            // All of them before the first delete, or what comes before the database would be
            // gone by the time it is found.
            refuse_databases_from(backend, prefix, &page, &matches).await?;
        }
        while !page.entries.is_empty() {
            if may_reach_database {
                // Again, since deleting an object shows what a store hid below it.
                refuse_deleting_databases(backend, matching(&page, &matches), report.confirmed).await?;
            }
            let ListPage { entries, next_after } = page;
            let mut keys: Vec<String> = entries.into_iter().map(|(key, _size)| key).collect();
            keys.retain(|key| matches(key));
            if !keys.is_empty() {
                listed_anything = true;
                report.attempted += keys.len();
                let outcome = backend.delete_many(&keys).await?;
                report.confirmed += outcome.confirmed;
                confirmed_this_pass += outcome.confirmed;
            }
            let Some(after) = next_after else {
                break;
            };
            page = backend.list_page(prefix, Some(&after), SWEEP_PAGE_KEYS).await?;
        }
        if !listed_anything {
            report.remaining = 0;
            return Ok(report);
        }
        if confirmed_this_pass == 0 {
            report.remaining = count_matching(backend, prefix, &matches).await?.objects as usize;
            return Ok(report);
        }
    }
    report.remaining = count_matching(backend, prefix, &matches).await?.objects as usize;
    Ok(report)
}

/// Those of `page` that `matches` takes, with their sizes.
fn matching<'a>(
    page: &'a ListPage,
    matches: &'a impl Fn(&str) -> bool,
) -> impl Iterator<Item = (&'a str, u64)> + Clone {
    let listed = page.entries.iter().map(|(key, size)| (key.as_str(), *size));
    listed.filter(|(key, _)| matches(key))
}

/// [`refuse_deleting_databases`] for `first`, the first page under `prefix`, and those after it.
async fn refuse_databases_from(
    backend: &dyn Backend,
    prefix: &str,
    first: &ListPage,
    matches: &impl Fn(&str) -> bool,
) -> Result<()> {
    refuse_deleting_databases(backend, matching(first, matches), 0).await?;
    let mut after = first.next_after.clone();
    while let Some(from) = after {
        let page = backend.list_page(prefix, Some(&from), SWEEP_PAGE_KEYS).await?;
        refuse_deleting_databases(backend, matching(&page, matches), 0).await?;
        after = page.next_after;
    }
    Ok(())
}

/// What [`count_prefix`] found.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct PrefixUsage {
    pub objects: u64,
    pub bytes: u64,
}

/// How many objects live under `prefix`, and how many bytes they occupy.
///
/// A paged listing, not a read of anything — sizes come from the listing
/// itself, and the pages mean memory stays flat no matter how many keys
/// there are. The cheapest honest answer to "how many are there" without
/// maintaining a counter, and the right fallback for a count that isn't hot
/// enough to justify one. For a count that *is* hot, keep a counter with
/// [`crate::Collection::update`] instead: this is still O(number of keys) in
/// requests, every call.
pub async fn count_prefix(backend: &dyn Backend, prefix: &str) -> Result<PrefixUsage> {
    count_matching(backend, prefix, |_| true).await
}

async fn count_matching(backend: &dyn Backend, prefix: &str, matches: impl Fn(&str) -> bool) -> Result<PrefixUsage> {
    let mut usage = PrefixUsage::default();
    let mut after: Option<String> = None;
    loop {
        let page = backend.list_page(prefix, after.as_deref(), SWEEP_PAGE_KEYS).await?;
        for (_, size) in page.entries.iter().filter(|(key, _)| matches(key)) {
            usage.objects += 1;
            usage.bytes += size;
        }
        match page.next_after {
            // Paged so that counting a huge prefix costs one page of memory
            // rather than one entry per key -- the count itself is the answer,
            // there was never a reason to hold the keys to produce it.
            Some(next) => after = Some(next),
            None => return Ok(usage),
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/payload.rs"]
mod tests;
