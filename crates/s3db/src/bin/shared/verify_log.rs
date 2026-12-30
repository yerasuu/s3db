//! `verify` of the log of a database of `s3db::db`: that no record is missing from it, and that
//! what opens is a whole value.

use crate::forms;
use crate::msgpack;
use anyhow::{Context, Result};
use s3db::Backend;
use serde::de::IgnoredAny;

/// The holes in the logs among the keys of a listing, which have to be given in its order.
pub(crate) struct Holes<'a> {
    prefix: &'a str,
    /// The database whose log is being listed, and the position that its next record has to have.
    log: Option<(String, u64)>,
}

impl<'a> Holes<'a> {
    pub(crate) fn new(prefix: &'a str) -> Self {
        Holes { prefix, log: None }
    }

    /// What is missing before `key`, to be reported. Nothing is ever deleted from a log, and a
    /// trimmed record leaves an object in its place, so a position without one is a lost record.
    pub(crate) async fn before(&mut self, backend: &dyn Backend, key: &str) -> Result<Option<String>> {
        let Some((root, lsn)) = position(key) else {
            return Ok(None);
        };
        let expected = match &self.log {
            Some((of, next)) if of == root => *next,
            // With the whole log listed, it starts at 1. A narrower prefix says nothing of what
            // is before it.
            _ if format!("{root}/log/").starts_with(self.prefix) => 1,
            _ => lsn,
        };
        self.log = Some((root.to_string(), expected.max(lsn.saturating_add(1))));
        for missing in expected..lsn {
            let missing_key = forms::log_key(root, missing);
            // Writers may be appending, and a listing isn't of one moment: only a position that
            // has nothing now is a hole.
            let (_, etag) = backend.get_uncached(&missing_key).await?;
            if etag.is_none() {
                return Ok(Some(format!(
                    "{missing_key}: missing, and there are records after it ({key} is the next one listed): restore it \
                     from a backup"
                )));
            }
        }
        Ok(None)
    }
}

/// The database whose log `key` is in, and the position it has there.
fn position(key: &str) -> Option<(&str, u64)> {
    let root = forms::root_of_data(key)?;
    let (directory, record) = key.strip_prefix(root)?.strip_prefix("/log/")?.split_once('/')?;
    let first = directory.parse::<u64>().ok()?.checked_mul(forms::LOG_DIRECTORY)?;
    Some((root, first.checked_add(record.parse().ok()?)?))
}

/// Whether `key` is that of an object which opens to one MessagePack value.
pub(crate) fn is_value(key: &str) -> bool {
    forms::root_of_format(key).is_some() || position(key).is_some()
}

/// Without encryption a damaged object opens like a healthy one, and one that was cut short is
/// only told by decoding it.
pub(crate) fn whole(plain: &[u8]) -> Result<()> {
    msgpack::from_slice::<IgnoredAny>(plain)
        .map(drop)
        .context("not a whole MessagePack value: it is damaged")
}
