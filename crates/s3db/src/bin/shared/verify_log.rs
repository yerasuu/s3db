//! `verify` of the log of a database of `s3db::db`: that neither a record, nor all of them, nor the
//! `FORMAT` that they need is missing, and that what opens is a whole value.

use crate::PAGE;
use crate::forms;
use crate::msgpack;
use anyhow::{Context, Result};
use s3db::Backend;
use serde::de::IgnoredAny;
use std::collections::{BTreeSet, HashSet};

/// How many of the records reported as missing are remembered. Whoever writes to the bucket decides how many there are.
const MAX_TOLD: usize = 1000;

/// The databases that something was done for, once each, while the keys of a listing are gone over in its order.
///
/// Those that the listing has left behind are forgotten: all the keys of a database follow each other. So it holds only
/// the ones that the key at hand is below, however many there are in the bucket.
#[derive(Default)]
pub(crate) struct Roots(BTreeSet<String>);

impl Roots {
    /// Whether this is the first time for `root`, which `key` is below.
    pub(crate) fn first_time(&mut self, root: &str, key: &str) -> bool {
        self.0.retain(|root| !is_behind(root, key));
        self.0.insert(root.to_string())
    }
}

/// Whether every key below `root` sorts before `key`.
pub(crate) fn is_behind(root: &str, key: &str) -> bool {
    let below = format!("{root}/");
    key > below.as_str() && !key.starts_with(&below)
}

/// The holes in the logs among the keys of a listing, which have to be given in its order.
pub(crate) struct Holes<'a> {
    prefix: &'a str,
    /// The database whose log is being listed, and the position that its next record has to have.
    log: Option<(String, u64)>,
    /// The roots whose `FORMAT` was asked for. Not only the last one: a database below another
    /// is listed between the checkpoints and the log of the one above.
    asked: Roots,
    /// The roots with a checkpoint or an SST whose log was looked for.
    looked: Roots,
    /// The records reported as missing. What a checkpoint or an SST says of a record and what the listing of the log
    /// shows may be the same loss, in either order. No more than [`MAX_TOLD`]: one past them may be told twice, which
    /// is better than to leave one out.
    told: HashSet<String>,
}

impl<'a> Holes<'a> {
    pub(crate) fn new(prefix: &'a str) -> Self {
        Holes {
            prefix,
            log: None,
            asked: Roots::default(),
            looked: Roots::default(),
            told: HashSet::new(),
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
        if !self.asked.first_time(root, key) {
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
        if !self.looked.first_time(root, key) {
            return Ok(None);
        }
        let first = forms::log_key(root, 1);
        let (_, etag) = backend.get_uncached(&first).await?;
        if etag.is_some() {
            return Ok(None);
        }
        if self.told.contains(&first) {
            return Ok(None);
        }
        // With others behind it it is a hole, but the prefix may leave the log out, and then `before` never sees it.
        let rest = if has_records(backend, root).await? {
            ""
        } else {
            ", as the rest of the log"
        };
        let lost = format!(
            "{first}: missing{rest}, and there are objects that were stored after it ({key}): restore it from a backup"
        );
        self.tell(first);
        Ok(Some(lost))
    }

    /// The record at the position of the checkpoint `key`, if it is gone, to be reported. Opening reads
    /// up to it (section 7.1 of `docs/s3db-commit-log.md`), and at the end of a log nothing listed
    /// shows that it was lost.
    pub(crate) async fn lost_tail(&mut self, backend: &dyn Backend, key: &str) -> Result<Option<String>> {
        let Some((root, name)) = checkpoint_root(key).and_then(|root| Some((root, key.rsplit_once('/')?.1))) else {
            return Ok(None);
        };
        // There is no record 0, nor a checkpoint of it.
        let Some(lsn) = name.parse::<u64>().ok().filter(|lsn| *lsn > 0) else {
            return Ok(None);
        };
        let record = forms::log_key(root, lsn);
        let (_, etag) = backend.get_uncached(&record).await?;
        if etag.is_some() {
            return Ok(None);
        }
        // With the whole log gone, `lost_log` has said so.
        if self.told.contains(&record) || !has_records(backend, root).await? {
            return Ok(None);
        }
        let lost = format!("{record}: missing, and a checkpoint was made from it ({key}): restore it from a backup");
        self.tell(record);
        Ok(Some(lost))
    }

    /// Remembers that the loss of `record` is told. `false` if it is known to have been already.
    fn tell(&mut self, record: String) -> bool {
        if self.told.contains(&record) {
            return false;
        }
        if self.told.len() < MAX_TOLD {
            self.told.insert(record);
        }
        true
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
                let lost = format!(
                    "{missing_key}: missing, and there are records after it ({key} is the next one listed): restore it \
                     from a backup"
                );
                return Ok(self.tell(missing_key).then_some(lost));
            }
        }
        Ok(None)
    }
}

/// Whether the log of the database at `root` has any record. Other objects may be listed under it, any number of
/// them, and they say nothing of the log.
async fn has_records(backend: &dyn Backend, root: &str) -> Result<bool> {
    let prefix = format!("{root}/log/");
    let mut after: Option<String> = None;
    loop {
        let page = backend.list_page(&prefix, after.as_deref(), PAGE).await?;
        if page
            .entries
            .iter()
            .any(|(key, _)| position(key).is_some_and(|(of, _)| of == root))
        {
            return Ok(true);
        }
        let Some(next) = page.next_after else {
            return Ok(false);
        };
        after = Some(next);
    }
}

/// The database whose log `key` is in, and the position it has there.
pub(crate) fn position(key: &str) -> Option<(&str, u64)> {
    let root = forms::root_of_data(key)?;
    let (directory, record) = key.strip_prefix(root)?.strip_prefix("/log/")?.split_once('/')?;
    let first = directory.parse::<u64>().ok()?.checked_mul(forms::LOG_DIRECTORY)?;
    Some((root, first.checked_add(record.parse().ok()?)?))
}

/// Whether `key` is that of a position of a log.
pub(crate) fn is_record(key: &str) -> bool {
    position(key).is_some()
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
