//! The object that says when an entry of a [`Collection`] was created, under
//! `<prefix>/.created/` as [`crate::record_keys`] says.

use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::collection::{Collection, CreatedAt};
use crate::naming::validate_path;
use crate::payload::put_json;
use crate::record_keys::{self, Found, Layout, Read, may_lack_room, needs_short};
use anyhow::Result;

impl Collection {
    /// Where every creation time is.
    pub(crate) fn created_prefix(&self) -> String {
        format!("{}/.created/", self.prefix)
    }

    fn created_key(&self, name: &str, layout: Layout) -> Result<String> {
        validate_path(name, "entity name")?;
        Ok(layout.key(&self.created_prefix(), name))
    }

    pub(crate) fn created_at_key(&self, name: &str) -> Result<String> {
        self.created_key(name, Layout::Usual)
    }

    /// What is stored now as the creation times of `name`.
    pub(crate) async fn find_creation(&self, backend: &dyn Backend, name: &str) -> Result<Found> {
        validate_path(name, "entity name")?;
        record_keys::find(backend, &self.created_prefix(), name, Read::Uncached).await
    }

    /// [`Self::find_creation`] where an answer from a cache will do.
    pub(crate) async fn find_creation_cached(&self, backend: &dyn Backend, name: &str) -> Result<Found> {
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
        // Only the store tells of what is at the key written to, not at the other one.
        if may_lack_room(name) && self.find_creation(backend, name).await?.etag.is_some() {
            return Ok(Cas::Conflict);
        }
        match put_json(backend, &self.created_at_key(name)?, record, None, cipher).await {
            Err(error) if needs_short(name, &error) => {
                put_json(backend, &self.created_key(name, Layout::Short)?, record, None, cipher).await
            }
            stored => stored,
        }
    }
}
