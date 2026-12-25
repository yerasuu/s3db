//! Keeps object keys and entry names out of the logs (CWE-532): they can be
//! personal data or secrets, and error messages quote them too.

use std::collections::hash_map::RandomState;
use std::error::Error;
use std::hash::BuildHasher;
use std::sync::LazyLock;

/// Keyed at random in each process: names are guessable, so an unkeyed digest
/// could be reversed by hashing candidates. Lines of one run still correlate.
static HASHER: LazyLock<RandomState> = LazyLock::new(RandomState::new);

/// A stand-in for an entry name.
pub(crate) fn name(name: &str) -> String {
    format!("#{:016x}", HASHER.hash_one(name))
}

/// A stand-in for an object key, keeping its first segment: the collection or
/// area it belongs to. A key of one segment is all name, so none of it stays.
pub(crate) fn key(key: &str) -> String {
    match key.split_once('/') {
        Some((area, _)) => format!("{area}/{}", name(key)),
        None => name(key),
    }
}

/// `error` without the character it is about, which is part of what was decoded.
pub(crate) fn base64(error: base64::DecodeError) -> anyhow::Error {
    use base64::DecodeError;
    match error {
        DecodeError::InvalidByte(offset, _) | DecodeError::InvalidLastSymbol { offset, .. } => {
            anyhow::anyhow!("invalid symbol at offset {offset}")
        }
        DecodeError::InvalidLength(_) | DecodeError::InvalidPadding => error.into(),
    }
}

/// What of `error` is safe above debug level: the kind of the I/O failure under
/// it, if there is one. Any message in the chain may quote a key, so the whole
/// of it only goes out at debug level, which a user turns on knowingly.
pub(crate) fn cause(error: &(dyn Error + 'static)) -> String {
    let chain = || std::iter::successors(Some(error), |&e| e.source());
    tracing::debug!(
        target: "s3db::detail",
        error = %chain().map(ToString::to_string).collect::<Vec<_>>().join(": "),
        "full error of the next report"
    );
    chain()
        .find_map(|e| e.downcast_ref::<std::io::Error>())
        .map_or_else(|| "see the debug log".to_string(), |io| io.kind().to_string())
}
