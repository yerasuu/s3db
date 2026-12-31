//! [`Entity`], the operations `#[derive(Entity)]` gives a struct.
//!
//! They are trait methods so that a struct's own `get` or `put` never collides
//! with them, whichever are added here later: the struct's own is the one
//! called, and `<User as Entity>::get` still names this one. What depends on the
//! struct's fields can't be written here, so the macro generates a second trait
//! for that, `<Struct>Indexes`.

use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::collection::{Collection, PurgeState};
use crate::txn::TxnOp;
use crate::txn_update::UpdateOp;
use anyhow::Result;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::future::Future;

/// A struct stored as one entry of a [`Collection`] under a name of its own.
///
/// Meant to be derived; import it to call its methods.
pub trait Entity: Serialize + DeserializeOwned + Default + Send + Sync {
    /// Where the entries are.
    const COLLECTION: Collection;

    /// The name this entry is stored under: the `#[entity(key)]` field.
    fn entity_key(&self) -> &str;

    /// Reads by key, with the etag [`Self::put`] takes. `None` if there is no
    /// such entry -- see [`Collection::get`].
    fn get(
        backend: &dyn Backend,
        cipher: &Cipher,
        key: &str,
    ) -> impl Future<Output = Result<(Option<Self>, Option<String>)>> + Send {
        async move { Self::COLLECTION.get(backend, cipher, key).await }
    }

    /// Compare-and-swap write. `expected_etag = None` means "must not exist
    /// yet" -- see [`Collection::put`], also for the history it keeps. Claims no
    /// index.
    fn put(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        expected_etag: Option<&str>,
    ) -> impl Future<Output = Result<Cas>> + Send {
        async move {
            Self::COLLECTION
                .put(backend, cipher, self.entity_key(), self, expected_etag)
                .await
        }
    }

    /// Builds, but doesn't send, a create-only write of this entity for a
    /// [`crate::txn::run`] batch. The generated `<field>_claim_op` is the same
    /// for the claim of an index.
    fn create_op(&self) -> Result<TxnOp> {
        let name = self.entity_key();
        let op = TxnOp::create(Self::COLLECTION.key(name)?, self)?;
        Ok(op.with_may_nest(Self::COLLECTION.may_nest(name)))
    }

    /// Builds, but doesn't send, a write of this entity for a [`crate::run_update`]
    /// batch -- see [`Collection::put_op`].
    fn put_op(&self, expected_etag: Option<&str>) -> Result<UpdateOp> {
        Self::COLLECTION.put_op(self.entity_key(), self, expected_etag)
    }

    /// Soft-delete by key -- see [`Collection::delete`]. Releases no index.
    fn delete(backend: &dyn Backend, cipher: &Cipher, key: &str) -> impl Future<Output = Result<PurgeState>> + Send {
        async move { Self::COLLECTION.delete(backend, cipher, key).await }
    }

    /// Every key currently stored, sorted.
    fn list_keys(backend: &dyn Backend) -> impl Future<Output = Result<Vec<String>>> + Send {
        async move { Self::COLLECTION.list_names(backend).await }
    }

    /// Writes the object key of the entry `key` into `buf`, reusing its
    /// allocation -- see [`Collection::write_key`].
    fn write_key(buf: &mut String, key: &str) -> Result<()> {
        Self::COLLECTION.write_key(buf, key)
    }
}

/// What the generated code needs from other crates, so that the one deriving
/// doesn't have to depend on them under these names. Not public API.
#[doc(hidden)]
pub mod __private {
    pub use {anyhow, serde};
}
