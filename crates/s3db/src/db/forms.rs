//! How the objects of a database are told from any others, by their key and by what `FORMAT`
//! holds. `s3db-inspect` compiles this file too, to know what it is about to delete or check.

use crate::msgpack;
use rmp_serde::decode::Error;
use serde::Deserialize;
use serde::de::IgnoredAny;
use sha2::{Digest, Sha256};

pub(super) const MAX_ROOT_PARTS: usize = 8;
const MAX_ROOT_PART_LEN: usize = 64;
/// What a trimmed record leaves in its place starts with this, in the clear.
pub(super) const REMNANT: &[u8; 16] = b"s3db remnant 1\n\0";
/// What a database has directly under its root. The root of another one there would put
/// its objects among this one's records, or below an object of this one.
const TAKEN: [&str; 5] = ["FORMAT", "log", "ckpt", "sst", "blob"];

/// What every object of a database ends with, in the clear: the SHA-256 of all that is before it. In an SST only
/// of its footer and the length of it, as the footer has the digests of the rest.
///
/// Without encryption nothing else tells that a byte changed, unless another object has the digest of this one.
/// With encryption, one that doesn't open may be sealed under a key that this process wasn't given, and only this
/// tells that from damage.
const DIGEST_BYTES: usize = 32;
/// The length of the footer of an SST, and the digest of both, at the end of the object.
pub(super) const SST_TAIL_BYTES: usize = 8 + DIGEST_BYTES;

/// How many positions of the log share a directory. The remnants of trimmed records are
/// never deleted, and MinIO keeps each object as a directory entry.
pub(super) const LOG_DIRECTORY: u64 = 10_000;

/// The key of the record at the position `lsn` of the log of the database at `root`.
pub(super) fn log_key(root: &str, lsn: u64) -> String {
    format!("{root}/log/{:016}/{:04}", lsn / LOG_DIRECTORY, lsn % LOG_DIRECTORY)
}

/// Why no database can be at `root`. `None` if one can.
pub(super) fn root_fault(root: &str) -> Option<String> {
    let parts = root.split('/').count();
    if parts > MAX_ROOT_PARTS {
        return Some(format!(
            "the root of a database has {parts} parts, the maximum is {MAX_ROOT_PARTS}"
        ));
    }
    if !root.split('/').all(is_root_part) {
        return Some(format!(
            "invalid root of a database: each part between `/` has 1 to {MAX_ROOT_PART_LEN} characters of [A-Za-z0-9_-]"
        ));
    }
    // Not the first one, which has no database above it.
    let is_taken = root.split('/').skip(1).any(|part| TAKEN.contains(&part));
    is_taken.then(|| {
        format!(
            "invalid root of a database: {root:?} may be inside another one, only its first part can be any of {TAKEN:?}"
        )
    })
}

/// No dots, so that a root can't be the key of an entry (`….json`) either.
pub(super) fn is_root_part(part: &str) -> bool {
    let is_name = |byte: u8| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-');
    (1..=MAX_ROOT_PART_LEN).contains(&part.len()) && part.bytes().all(is_name)
}

/// The root of the database that `key` would be the `FORMAT` of.
pub(super) fn root_of_format(key: &str) -> Option<&str> {
    key.strip_suffix("/FORMAT").filter(|root| root_fault(root).is_none())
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
    root_fault(root).is_none().then_some(root)
}

/// What is before the digest that `object` ends with. `None` if it isn't what was stored: it is damaged.
pub(super) fn before_digest(object: &[u8]) -> Option<&[u8]> {
    let (rest, digest) = object.split_last_chunk::<DIGEST_BYTES>()?;
    (Sha256::digest(rest).as_slice() == digest).then_some(rest)
}

fn is_number(text: &str, digits: usize) -> bool {
    text.len() == digits && text.bytes().all(|byte| byte.is_ascii_digit())
}

/// Whether `name` is `<20 digits>-<32 hex>`. The SSTables of `s3db::lsm`, also in an
/// `sst/`, have fewer of both.
fn is_unique_name(name: &str) -> bool {
    name.split_once('-').is_some_and(|(lsn, random)| {
        is_number(lsn, 20) && random.len() == 32 && random.bytes().all(|byte| byte.is_ascii_hexdigit())
    })
}

/// What every version of `FORMAT` has, whatever else a newer one adds.
#[derive(Deserialize)]
struct AnyFormat {
    format: u32,
}

/// The number of the format that `plain`, an open `FORMAT`, says.
pub(super) fn format_number(plain: &[u8]) -> Result<u32, Error> {
    msgpack::from_slice::<AnyFormat>(plain).map(|found| found.format)
}

#[derive(Deserialize)]
struct Rooted {
    root: String,
}

/// The root of the database that `plain`, an open `FORMAT`, says it is of. `None` if it doesn't say.
pub(super) fn root_in_format(plain: &[u8]) -> Option<String> {
    msgpack::from_slice::<Rooted>(plain).ok().map(|found| found.root)
}

/// Whether the `object` at a key that a `FORMAT` can have may be one: also if it is damaged, or if `open`, given what
/// is sealed, can't open it.
pub(super) fn may_be_stored_format<E>(object: &[u8], open: impl FnOnce(&[u8]) -> Result<Vec<u8>, E>) -> bool {
    // No entry ends with a digest.
    before_digest(object).is_some() || open(object).map_or(true, |plain| may_be_format(&plain))
}

/// Whether `plain` may be an open `FORMAT`: also one of a newer version, or a damaged one.
/// `false` only for what certainly is something else, as an entry with that name.
pub(super) fn may_be_format(plain: &[u8]) -> bool {
    // Without encryption, damage opens as well, and an entry is always a whole value.
    format_number(plain).is_ok() || msgpack::from_slice::<IgnoredAny>(plain).is_err()
}
