//! The object keys of a database, section 2 of `docs/s3db-commit-log.md`.
//!
//! No key is ever below another one, which MinIO would leave out of listings: each has a
//! fixed depth, and none of the directories under the root is the name of an object.

use crate::error::check;
use anyhow::Result;

const MAX_ROOT_PARTS: usize = 8;
const MAX_ROOT_PART_LEN: usize = 64;
/// What a database has directly under its root. The root of another one there would put
/// its objects among this one's records, or below an object of this one.
const TAKEN: [&str; 5] = ["FORMAT", "log", "ckpt", "sst", "blob"];

/// How many directories there are at most between the root and an object: `log/` has two.
const MAX_DIRECTORIES: usize = 2;

/// How many positions of the log share a directory. The remnants of trimmed records are
/// never deleted, and MinIO keeps each object as a directory entry.
const LOG_DIRECTORY: u64 = 10_000;

/// Where a database is, checked: the only text of a caller that gets into a key.
#[derive(Debug)]
pub(super) struct Root(String);

impl Root {
    pub(super) fn new(root: &str) -> Result<Self> {
        let parts = root.split('/').count();
        check!(
            InvalidInput,
            parts <= MAX_ROOT_PARTS,
            "the root of a database has {parts} parts, the maximum is {MAX_ROOT_PARTS}"
        );
        for part in root.split('/') {
            check!(
                InvalidInput,
                is_root_part(part),
                "invalid root of a database: each part between `/` has 1 to {MAX_ROOT_PART_LEN} characters of \
                 [A-Za-z0-9_-]"
            );
        }
        // Not the first one, which has no database above it.
        let taken = root.split('/').skip(1).find(|part| TAKEN.contains(part));
        check!(
            InvalidInput,
            taken.is_none(),
            "invalid root of a database: {root:?} may be inside another one, only its first part can be any of {TAKEN:?}"
        );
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
        format!("{}/log/{:016}/{:04}", self.0, lsn / LOG_DIRECTORY, lsn % LOG_DIRECTORY)
    }

    /// The prefix of every record.
    pub(super) fn records(&self) -> String {
        format!("{}/log/", self.0)
    }

    /// The prefix of every checkpoint.
    pub(super) fn checkpoints(&self) -> String {
        format!("{}/ckpt/", self.0)
    }
}

/// No dots, so that a root can't be the key of an entry (`….json`) either.
fn is_root_part(part: &str) -> bool {
    let is_name = |byte: u8| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-');
    (1..=MAX_ROOT_PART_LEN).contains(&part.len()) && part.bytes().all(is_name)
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

/// The root of the database that `key` would be the `FORMAT` of.
pub(super) fn root_of_format(key: &str) -> Option<&str> {
    key.strip_suffix("/FORMAT").filter(|root| Root::new(root).is_ok())
}

/// The root of the database that the object at `key` is of, by the form of the key alone.
/// `None` for its `FORMAT`, a name that an entry of the application can have too.
pub(super) fn root_of_data(key: &str) -> Option<&str> {
    let (directory, name) = key.rsplit_once('/')?;
    let (above, last) = directory.rsplit_once('/')?;
    let root = match last {
        "ckpt" if is_number(name, 20) => above,
        "sst" if name.strip_suffix(".sst").is_some_and(is_unique_name) => above,
        "blob" if is_unique_name(name) => above,
        _ if is_number(last, 16) && is_number(name, 4) => above.strip_suffix("/log")?,
        _ => return None,
    };
    Root::new(root).is_ok().then_some(root)
}

fn is_number(text: &str, digits: usize) -> bool {
    text.len() == digits && text.bytes().all(|byte| byte.is_ascii_digit())
}

/// Whether `name` is `<20 digits>-<32 hex>`. The SSTables of [`crate::lsm`], also in an
/// `sst/`, have fewer of both.
fn is_unique_name(name: &str) -> bool {
    name.split_once('-').is_some_and(|(lsn, random)| {
        is_number(lsn, 20) && random.len() == 32 && random.bytes().all(|byte| byte.is_ascii_hexdigit())
    })
}
