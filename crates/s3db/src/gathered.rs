//! Limits what is gathered from the pages of a listing. A page is bounded, but not how many there are: a server can list
//! new keys for ever, and whoever can write to the bucket can store any number of them.

use crate::backend::{Backend, permanent};
use anyhow::Result;

/// What one call keeps of the names that it goes over, all its listings together.
pub(crate) struct Gathered {
    what: &'static str,
    limit: u64,
    left: u64,
}

impl Gathered {
    /// With the limit of [`Backend::list_prefix`], which would hold as much.
    pub(crate) fn new(backend: &dyn Backend, what: &'static str) -> Self {
        Self::up_to(backend.max_list_bytes(), what)
    }

    pub(crate) fn up_to(limit: u64, what: &'static str) -> Self {
        Gathered {
            what,
            limit,
            left: limit,
        }
    }

    /// How much more there is room for.
    pub(crate) fn left(&self) -> u64 {
        self.left
    }

    /// Call it before keeping `name`, which counts as it does in a listing.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Refused`] if there is no room for it. The caller must not give what it has so far for all
    /// there is.
    pub(crate) fn take(&mut self, name: &str) -> Result<()> {
        self.take_bytes(taken_by(name.as_bytes()))
    }

    /// [`Self::take`] for something that isn't a name, `bytes` being what it takes in memory.
    pub(crate) fn take_bytes(&mut self, bytes: u64) -> Result<()> {
        self.left = self.left.checked_sub(bytes).ok_or_else(|| {
            permanent(anyhow::anyhow!(
                "{} take more than {} bytes, the most that a listing takes into memory: raise max_list_bytes",
                self.what,
                self.limit
            ))
        })?;
        Ok(())
    }
}

/// What `name` takes in memory as an entry of a listing.
pub(crate) fn taken_by(name: &[u8]) -> u64 {
    (size_of::<(String, u64)>() + name.len()) as u64
}
