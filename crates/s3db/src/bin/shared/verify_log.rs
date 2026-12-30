//! `verify` of the log of a database of `s3db::db`: that neither a record, nor all of them, nor the
//! `FORMAT` that they need is missing, and that what opens is a whole value.

use crate::forms;
use crate::msgpack;
use anyhow::{Context, Result};
use s3db::Backend;
use serde::de::IgnoredAny;
use std::collections::HashSet;

/// The holes in the logs among the keys of a listing, which have to be given in its order.
pub(crate) struct Holes<'a> {
    prefix: &'a str,
    /// The database whose log is being listed, and the position that its next record has to have.
    log: Option<(String, u64)>,
    /// The roots whose `FORMAT` was asked for. Not only the last one: a database below another
    /// is listed between the checkpoints and the log of the one above.
    asked: HashSet<String>,
    /// The roots with a checkpoint or an SST whose log was looked for.
    looked: HashSet<String>,
}

impl<'a> Holes<'a> {
    pub(crate) fn new(prefix: &'a str) -> Self {
        Holes {
            prefix,
            log: None,
            asked: HashSet::new(),
            looked: HashSet::new(),
        }
    }

    /// The `FORMAT` of the database that `key` is a record, a checkpoint or an SST of, if it is
    /// gone, to be reported. It is written before all of them, and no database can be opened without
    /// it (section 4.1 of `docs/s3db-commit-log.md`). Asked once for each database.
    pub(crate) async fn lost_format(&mut self, backend: &dyn Backend, key: &str) -> Result<Option<String>> {
        let record = position(key).map(|(root, _)| root);
        let Some(root) = record.or_else(|| checkpoint_root(key)).or_else(|| sst_root(key)) else {
            return Ok(None);
        };
        if !self.asked.insert(root.to_string()) {
            return Ok(None);
        }
        // By its name, since the prefix being verified may well leave it out.
        let format = format!("{root}/FORMAT");
        let (_, etag) = backend.get_uncached(&format).await?;
        Ok(etag
            .is_none()
            .then(|| format!("{format}: missing, and its database has data ({key}): restore it from a backup")))
    }

    /// The first record of the database that `key` is a checkpoint or an SST of, if its whole log is
    /// gone, to be reported. A checkpoint is made from the records, and an SST is only stored for a
    /// table, whose creation was one (sections 7.1 and 8.2 of `docs/s3db-commit-log.md`). Looked for
    /// once for each database.
    pub(crate) async fn lost_log(&mut self, backend: &dyn Backend, key: &str) -> Result<Option<String>> {
        let Some(root) = checkpoint_root(key).or_else(|| sst_root(key)) else {
            return Ok(None);
        };
        if !self.looked.insert(root.to_string()) {
            return Ok(None);
        }
        let first = forms::log_key(root, 1);
        let (_, etag) = backend.get_uncached(&first).await?;
        if etag.is_some() {
            return Ok(None);
        }
        let records = backend.list_page(&format!("{root}/log/"), None, 1).await?;
        if !records.entries.is_empty() {
            // With others behind it, it is a hole, which `before` reports.
            return Ok(None);
        }
        Ok(Some(format!(
            "{first}: missing, as the rest of the log, and there are objects that were stored after it ({key}): restore \
             it from a backup"
        )))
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
    forms::root_of_format(key).is_some() || position(key).is_some() || checkpoint_root(key).is_some()
}

/// The database that `key` is a checkpoint of.
fn checkpoint_root(key: &str) -> Option<&str> {
    forms::root_of_data(key).filter(|root| key[root.len()..].starts_with("/ckpt/"))
}

/// The database that `key` is an SST of, or the rows of a large transaction, which are stored alike.
fn sst_root(key: &str) -> Option<&str> {
    forms::root_of_data(key).filter(|root| key[root.len()..].starts_with("/sst/"))
}

/// Without encryption a damaged object opens like a healthy one, and one that was cut short is
/// only told by decoding it.
pub(crate) fn whole(plain: &[u8]) -> Result<()> {
    msgpack::from_slice::<IgnoredAny>(plain)
        .map(drop)
        .context("not a whole MessagePack value: it is damaged")
}
