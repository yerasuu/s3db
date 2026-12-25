//! The object that says when an entry of a [`Collection`] was created, under
//! `<prefix>/.created/` as [`crate::record_keys`] says.

use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::collection::{Collection, CreatedAt};
use crate::naming::validate_path;
use crate::record_keys::{self, Found, Layout, Read, RecordKey, may_lack_room, needs_hashed};
use anyhow::Result;

impl Collection {
    /// Where every creation time is.
    pub(crate) fn created_prefix(&self) -> String {
        format!("{}/.created/", self.prefix)
    }

    /// What is stored now as the creation times of `name`.
    pub(crate) async fn find_creation<'a>(&self, backend: &dyn Backend, name: &'a str) -> Result<Found<'a>> {
        validate_path(name, "entity name")?;
        record_keys::find(backend, &self.created_prefix(), name, Read::Uncached).await
    }

    /// [`Self::find_creation`] where an answer from a cache will do.
    pub(crate) async fn find_creation_cached<'a>(&self, backend: &dyn Backend, name: &'a str) -> Result<Found<'a>> {
        validate_path(name, "entity name")?;
        record_keys::find(backend, &self.created_prefix(), name, Read::Cached).await
    }

    /// Stores `record` as the creation times of `name`. [`Cas::Conflict`] if it has
    /// some already.
    pub(crate) async fn store_creation(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        name: &str,
        record: &CreatedAt,
    ) -> Result<Cas> {
        validate_path(name, "entity name")?;
        let at = |layout| RecordKey::new(&self.created_prefix(), name, layout);
        // Only the store tells of what is at the key written to, not at the other one.
        if may_lack_room(name) && self.find_creation(backend, name).await?.etag.is_some() {
            return Ok(Cas::Conflict);
        }
        match at(Layout::Usual).put(backend, cipher, record, None).await {
            Err(error) if needs_hashed(name, &error) => at(Layout::Hashed).put(backend, cipher, record, None).await,
            stored => stored,
        }
    }
}
