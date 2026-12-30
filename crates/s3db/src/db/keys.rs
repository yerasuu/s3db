//! The object keys of a database, section 2 of `docs/s3db-commit-log.md`.
//!
//! No key is ever below another one, which MinIO would leave out of listings: each has a
//! fixed depth, and none of the directories under the root is the name of an object.

use super::format::FIRST_LSN;
use super::forms::{LOG_DIRECTORY, MAX_ROOT_PARTS, is_root_part, log_key, root_fault, root_of_data};
use super::record::SstName;
use crate::error::fail;
use anyhow::Result;

/// How many directories there are at most between the root and an object: `log/` has two.
const MAX_DIRECTORIES: usize = 2;

/// Where a database is, checked: the only text of a caller that gets into a key.
#[derive(Debug)]
pub(super) struct Root(String);

impl Root {
    pub(super) fn new(root: &str) -> Result<Self> {
        if let Some(fault) = root_fault(root) {
            fail!(InvalidInput, "{fault}");
        }
        Ok(Root(root.to_string()))
    }

    pub(super) fn as_str(&self) -> &str {
        &self.0
    }

    /// The keys above those of the database, its root included: `a`, `a/b`...
    pub(super) fn and_parents(&self) -> impl Iterator<Item = &str> {
        let parents = self.0.match_indices('/').map(|(end, _)| &self.0[..end]);
        parents.chain(std::iter::once(self.as_str()))
    }

    pub(super) fn format(&self) -> String {
        format!("{}/FORMAT", self.0)
    }

    pub(super) fn log(&self, lsn: u64) -> String {
        log_key(&self.0, lsn)
    }

    /// The prefix of every record.
    pub(super) fn records(&self) -> String {
        format!("{}/log/", self.0)
    }

    /// The prefixes of everything but `FORMAT`.
    pub(super) fn directories(&self) -> [String; 4] {
        ["log", "ckpt", "sst", "blob"].map(|directory| format!("{}/{directory}/", self.0))
    }

    /// The first record of the `nth` directory of the log.
    pub(super) fn first_of_directory(&self, nth: u64) -> String {
        self.log(nth.saturating_mul(LOG_DIRECTORY).max(FIRST_LSN))
    }

    /// The position of the record that `key` is of. `None` if it is something else.
    pub(super) fn record_of(&self, key: &str) -> Option<u64> {
        let (directory, name) = key.strip_prefix(&self.records())?.split_once('/')?;
        let first = directory.parse::<u64>().ok()?.checked_mul(LOG_DIRECTORY)?;
        let lsn = first.checked_add(name.parse().ok()?)?;
        (self.log(lsn) == key).then_some(lsn)
    }

    /// The object with this name, which was checked or made here.
    pub(super) fn sst(&self, name: &SstName) -> String {
        format!("{}/sst/{}", self.0, name.as_str())
    }

    /// The prefix of every SST, those of large transactions included.
    pub(super) fn ssts(&self) -> String {
        format!("{}/sst/", self.0)
    }

    /// The prefix of the SSTs that were stored by whoever knew the log up to `lsn`.
    pub(super) fn ssts_of(&self, lsn: u64) -> String {
        format!("{}/sst/{lsn:020}-", self.0)
    }

    /// The last position that whoever stored the SST at `key` knew. `None` if it is something else.
    pub(super) fn sst_position_of(&self, key: &str) -> Option<u64> {
        let name = key.strip_prefix(&self.ssts())?;
        let is_sst = root_of_data(key) == Some(self.as_str()) && name.ends_with(".sst");
        name.split_once('-').filter(|_| is_sst)?.0.parse().ok()
    }

    /// The prefix of every checkpoint.
    pub(super) fn checkpoints(&self) -> String {
        format!("{}/ckpt/", self.0)
    }

    pub(super) fn checkpoint(&self, lsn: u64) -> String {
        format!("{}/ckpt/{lsn:020}", self.0)
    }

    /// The position of the checkpoint that `key` is of. `None` if it is something else.
    pub(super) fn checkpoint_of(&self, key: &str) -> Option<u64> {
        let lsn = key.rsplit('/').next()?.parse().ok()?;
        (self.checkpoint(lsn) == key).then_some(lsn)
    }
}

/// The root of the database that `key` would be a directory of. The database never has an
/// object there itself: one would hide what is in the directory where nested keys are hidden.
pub(super) fn root_of_directory(key: &str) -> Option<&str> {
    let (above, last) = key.rsplit_once('/')?;
    let root = match last {
        "log" | "ckpt" | "sst" | "blob" => above,
        _ if last.len() == 16 && last.bytes().all(|byte| byte.is_ascii_digit()) => above.strip_suffix("/log")?,
        _ => return None,
    };
    root_fault(root).is_none().then_some(root)
}

/// Whether the key of an object of a database can begin with `prefix`. Not exact: `true` for
/// some that none begins with.
pub(super) fn may_begin_with(prefix: &str) -> bool {
    // The last part may be cut short. Those of a database after its root are names as well.
    let whole = prefix.rsplit_once('/').map(|(whole, _)| whole);
    whole.is_none_or(|whole| {
        whole.split('/').count() <= MAX_ROOT_PARTS + MAX_DIRECTORIES && whole.split('/').all(is_root_part)
    })
}

/// Whether the key of an object of a database can end in `suffix`. As inexact as
/// [`may_begin_with`].
pub(super) fn may_end_in(suffix: &str) -> bool {
    let name = suffix.rsplit('/').next().unwrap_or(suffix);
    let number = name.strip_suffix(".sst").unwrap_or(name);
    "FORMAT".ends_with(name)
        || ".sst".ends_with(name)
        || number.bytes().all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
}
