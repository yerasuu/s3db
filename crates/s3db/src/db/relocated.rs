//! A copy of a database, read as if it were still at the root that it was copied from: every object names that one, and
//! with encryption doesn't open under any other key.

use crate::backend::{Backend, Cas, DeleteOutcome, ListPage, permanent};
use crate::error::fail;
use anyhow::Result;
use std::sync::Arc;

/// Only for reading: whatever would change something fails.
#[derive(Debug)]
pub(super) struct Relocated {
    backend: Arc<dyn Backend>,
    /// What the keys that are asked for begin with, and what those of the objects do.
    asked: String,
    stored: String,
}

fn only_read(key: &str) -> anyhow::Error {
    permanent(anyhow::anyhow!("{key}: a copy that is being adopted is only read"))
}

impl Relocated {
    /// What is below the root `stored` of `backend`, as if it were below `asked`.
    pub(super) fn new(backend: Arc<dyn Backend>, stored: &str, asked: &str) -> Self {
        Relocated {
            backend,
            asked: format!("{asked}/"),
            stored: format!("{stored}/"),
        }
    }

    fn moved(&self, key: &str) -> Result<String> {
        match key.strip_prefix(&self.asked) {
            Some(rest) => Ok(format!("{}{rest}", self.stored)),
            None => fail!(InvalidInput, "{key} isn't of the copy"),
        }
    }

    /// The way back, of a key that was listed.
    fn moved_back(&self, key: &str) -> Result<String> {
        match key.strip_prefix(&self.stored) {
            Some(rest) => Ok(format!("{}{rest}", self.asked)),
            None => fail!(Refused, "the store listed {key}, which isn't under {}", self.stored),
        }
    }

    fn all_moved_back(&self, entries: Vec<(String, u64)>) -> Result<Vec<(String, u64)>> {
        let entries = entries.into_iter();
        entries.map(|(key, size)| Ok((self.moved_back(&key)?, size))).collect()
    }
}

#[async_trait::async_trait]
impl Backend for Relocated {
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.backend.get(&self.moved(key)?).await
    }

    async fn get_uncached(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.backend.get_uncached(&self.moved(key)?).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.backend.get_range(&self.moved(key)?, offset, len).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.all_moved_back(self.backend.list_prefix(&self.moved(prefix)?).await?)
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        let after = after.map(|after| self.moved(after)).transpose()?;
        let page = self
            .backend
            .list_page(&self.moved(prefix)?, after.as_deref(), limit)
            .await?;
        Ok(ListPage {
            entries: self.all_moved_back(page.entries)?,
            next_after: page.next_after.map(|key| self.moved_back(&key)).transpose()?,
        })
    }

    fn max_list_bytes(&self) -> u64 {
        self.backend.max_list_bytes()
    }

    async fn hides_nested_keys(&self) -> Result<bool> {
        self.backend.hides_nested_keys().await
    }

    async fn put_cas(&self, key: &str, _: Vec<u8>, _: Option<&str>) -> Result<Cas> {
        Err(only_read(key))
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        Err(only_read(key))
    }

    async fn delete_cas(&self, key: &str, _: &str) -> Result<Cas> {
        Err(only_read(key))
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        Err(only_read(keys.first().map_or("", String::as_str)))
    }

    fn evict(&self, key: &str) {
        if let Ok(key) = self.moved(key) {
            self.backend.evict(&key);
        }
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}
