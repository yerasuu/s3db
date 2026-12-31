//! An opt-in capability beyond [`Backend`]'s minimal surface: committing
//! several ops (including updates, not just creates) in one real
//! transaction, all-or-nothing. Only a backend with a native transaction can
//! honestly give this — see `docs/s3db-local-mode.md` for why that's
//! [`crate::local::RedbBackend`] and nothing else today. `S3`/`R2` keep
//! relying on [`crate::txn::run`]'s CAS-sequential protocol
//! (`TxnRecord` + crash recovery), which is the only way to approximate
//! atomicity without a native transaction to lean on.
//!
//! Discovered by asking the backend chain ([`Backend::as_atomic`]), whose
//! default answer is `None` — every driver keeps implementing the same small
//! required surface, and a decorator gets to either forward the capability or
//! insert itself into it (see that method for why the caches must do the
//! latter).

use crate::backend::{Backend, Cas};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::collection::Collection;
use crate::index::SecondaryIndex;
use crate::naming::ensure_creatable;
use crate::nesting::may_create;
use crate::payload::encode;
use crate::store_clock::now_ms;
use anyhow::Result;
use serde::Serialize;

/// One op inside a [`AtomicBackend::commit_batch`] call.
///
/// Built with [`BatchOp::put`] and [`BatchOp::delete`]: a later release can then
/// add a field to either without breaking the callers. An [`AtomicBackend`]
/// matches them with `..`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum BatchOp {
    /// Same CAS contract as [`Backend::put_cas`] — `expected_etag: None`
    /// means "must not exist yet" — except every op's condition is checked
    /// *before* any op in the batch is applied, not one at a time. `body` is
    /// already-sealed ciphertext, same as what [`Backend::put_cas`] takes;
    /// this trait doesn't know about [`crate::cipher::Cipher`] any more than
    /// [`Backend`] itself does.
    #[non_exhaustive]
    Put {
        key: String,
        body: Vec<u8>,
        expected_etag: Option<String>,
    },
    /// Unconditional, like [`Backend::delete`]: the batch has no conditional
    /// delete (outside a batch there is [`Backend::delete_cas`]). A caller that
    /// needs a conditional outcome puts the condition on a `Put`.
    #[non_exhaustive]
    Delete { key: String },
}

impl BatchOp {
    /// A [`BatchOp::Put`]. `expected_etag: None` means "must not exist yet".
    pub fn put(key: String, body: Vec<u8>, expected_etag: Option<String>) -> Self {
        BatchOp::Put {
            key,
            body,
            expected_etag,
        }
    }

    /// A [`BatchOp::Delete`], unconditional.
    pub fn delete(key: String) -> Self {
        BatchOp::Delete { key }
    }

    /// The key this op touches -- what a decorator needs in order to
    /// invalidate its own view of it (see [`Backend::as_atomic`]).
    pub fn key(&self) -> &str {
        match self {
            BatchOp::Put { key, .. } | BatchOp::Delete { key } => key,
        }
    }
}

/// What [`AtomicBackend::commit_batch`] did — deliberately as coarse as
/// [`crate::backend::Cas`]: a caller that needs to know *which* op
/// conflicted is asking for something this trait doesn't promise, same
/// simplification [`crate::txn::run`] already accepted for its own
/// `Cas::Conflict` (see that module's doc).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum BatchOutcome {
    /// Every op applied, all inside the same underlying transaction.
    Applied,
    /// At least one `Put`'s `expected_etag` didn't match — nothing in the
    /// batch was applied, including ops whose own condition did hold.
    Conflict,
}

/// See the module doc for which backends can honestly implement this and
/// why the rest can't.
#[async_trait::async_trait]
pub trait AtomicBackend: Backend {
    async fn commit_batch(&self, ops: Vec<BatchOp>) -> Result<BatchOutcome>;
}

/// This backend chain's [`AtomicBackend`], if any — a thin wrapper over
/// [`Backend::as_atomic`], kept so call sites inside this crate read the
/// same as they did when discovery was a downcast performed here. See that
/// method for why the backend answers instead of being downcast.
pub(crate) fn as_atomic(backend: &dyn Backend) -> Option<&dyn AtomicBackend> {
    backend.as_atomic()
}

/// The entry [`put_with_index`] writes.
///
/// Built with [`RowPut::new`]: a later release can then add a field without
/// breaking the callers.
#[non_exhaustive]
pub struct RowPut<'a, T> {
    pub collection: &'a Collection,
    pub name: &'a str,
    pub value: &'a T,
    /// As in [`Backend::put_cas`]: `None` means "must not exist yet".
    pub expected_etag: Option<&'a str>,
}

impl<'a, T> RowPut<'a, T> {
    /// The etag is an argument, not a field to set afterwards: that would need
    /// the put bound to a variable, which a `const` collection can't outlive.
    pub fn new(collection: &'a Collection, name: &'a str, value: &'a T, expected_etag: Option<&'a str>) -> Self {
        RowPut {
            collection,
            name,
            value,
            expected_etag,
        }
    }
}

/// The index pointer [`put_with_index`] writes along with the entry.
///
/// Built with [`PointerPut::new`], as [`RowPut`] is.
#[non_exhaustive]
pub struct PointerPut<'a, P> {
    pub index: &'a SecondaryIndex,
    /// The indexed value, as [`SecondaryIndex::resolve`] takes it.
    pub raw: &'a str,
    pub pointer: &'a P,
    /// As in [`Backend::put_cas`]: `None` means "must not exist yet".
    pub expected_etag: Option<&'a str>,
}

impl<'a, P> PointerPut<'a, P> {
    pub fn new(index: &'a SecondaryIndex, raw: &'a str, pointer: &'a P, expected_etag: Option<&'a str>) -> Self {
        PointerPut {
            index,
            raw,
            pointer,
            expected_etag,
        }
    }
}

/// Writes one [`Collection`] entry and claims one [`SecondaryIndex`]
/// pointer for it inside a single [`AtomicBackend::commit_batch`] call —
/// `docs/s3db-local-mode.md` phase 5: "row and index entry in the same
/// atomic transaction." Without this, a row write and its index write are
/// two separate [`Backend::put_cas`] calls with an unavoidable window
/// between them where the index points at nothing yet (if the row hasn't
/// landed) or the row exists with no index entry pointing at it yet (if the
/// order is reversed) — a reader can observe either half-applied state. One
/// transaction closes that window entirely: a reader either sees both writes
/// or neither, never one without the other.
///
/// Each side has its own `expected_etag`, so this covers both a fresh create
/// and an update of an existing row+pointer pair, unlike
/// [`crate::txn::TxnOp`]'s create-only protocol.
///
/// Only the pointer for [`PointerPut::raw`] is written. An update that changes the
/// indexed value leaves the old value's pointer in place, still resolving to
/// this row: [`SecondaryIndex::release`] it afterwards.
///
/// The row it replaces is archived just before the transaction, at the cost and
/// with the errors of [`Collection::put`], unless the collection is
/// [`Collection::without_history`]. The pointer keeps no history.
///
/// Either value has the limits of [`crate::put_json`], [`crate::MAX_OBJECT_BYTES`]
/// among them.
///
/// Returns an error if `backend` doesn't implement [`AtomicBackend`] — there
/// is no meaningful two-step fallback that would still give the atomicity
/// this function exists for; a caller on a backend without this capability
/// has to decide for itself whether a non-atomic two-write fallback is
/// acceptable for its own use case, this function won't silently offer one.
pub async fn put_with_index<T: Serialize, P: Serialize>(
    backend: &dyn Backend,
    cipher: &Cipher,
    row: RowPut<'_, T>,
    pointer: PointerPut<'_, P>,
) -> Result<BatchOutcome> {
    let atomic = as_atomic(backend).ok_or_else(|| {
        crate::error::ErrorKind::InvalidInput.tag(anyhow::anyhow!(
            "this backend has no native transaction capability (see docs/s3db-local-mode.md)"
        ))
    })?;

    let row_key = row.collection.key(row.name)?;
    if row.expected_etag.is_none() {
        ensure_creatable(backend, &row_key, row.name, "entity name").await?;
        if row.collection.may_nest(row.name) && may_create(backend, &row_key).await? == Cas::Conflict {
            return Ok(BatchOutcome::Conflict);
        }
    }
    let row_sealed = cipher.seal(&row_key, &encode(&row_key, row.value)?, CompressionStrategy::None)?;

    let index_key = pointer.index.key(pointer.raw)?;
    if pointer.expected_etag.is_none()
        && pointer.index.may_nest()
        && may_create(backend, &index_key).await? == Cas::Conflict
    {
        return Ok(BatchOutcome::Conflict);
    }
    let place = (index_key.as_str(), pointer.raw.as_bytes());
    let index_sealed = pointer.index.seal(cipher, place, pointer.pointer)?;

    // Outside the batch: an archive of a value that ends up not being replaced
    // does no harm, and it may already exist.
    if let Some(etag) = row.expected_etag
        && row
            .collection
            .archive_replaced(backend, cipher, (row.name, &row_key), etag)
            .await?
            == Cas::Conflict
    {
        return Ok(BatchOutcome::Conflict);
    }
    let written_at_ms = now_ms(backend).await;
    let outcome = atomic
        .commit_batch(vec![
            BatchOp::Put {
                key: row_key.clone(),
                body: row_sealed,
                expected_etag: row.expected_etag.map(str::to_string),
            },
            BatchOp::Put {
                key: index_key,
                body: index_sealed,
                expected_etag: pointer.expected_etag.map(str::to_string),
            },
        ])
        .await?;
    if row.expected_etag.is_none() && outcome == BatchOutcome::Applied {
        row.collection
            .record_creation(backend, cipher, (row.name, &row_key), written_at_ms)
            .await;
    }
    Ok(outcome)
}
