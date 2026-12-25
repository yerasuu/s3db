//! Where this crate keeps a record of its own about an entry, such as when it was
//! created or when it expires.
//!
//! It is `<prefix><name>.json`. A store may take the name as a path component and not
//! with `.json` after it (the `files` engine with one over 241 bytes): there it is
//! `<prefix><name>/.time`, which fits wherever an archived version does. No name has a
//! component starting with a dot, so it can't be the key of another one.
//!
//! As with [`crate::history_times`], the short key is for when the usual one is
//! refused, and a bucket can be moved to where either fits.
//!
//! On the `files` engine the short key of `<name>.json` needs a directory where the
//! usual one of `<name>` is a file. With the first there, `<name>` takes its short key as
//! well. With `<name>` there, `<name>.json` has nowhere to put its record. It takes a
//! name of 237 to 241 bytes to have both.

use crate::backend::{Backend, is_clash, is_refused};
use crate::payload::list_all_keys;
use anyhow::Result;
use std::collections::BTreeSet;

const USUAL_SUFFIX: &str = ".json";
const SHORT_SUFFIX: &str = "/.time";

/// A component up to this many bytes has room for `.json` in every store there is, so
/// looking for its record takes no second read.
const ROOMY_COMPONENT_BYTES: usize = 100;

pub(crate) fn may_lack_room(name: &str) -> bool {
    name.rsplit('/')
        .next()
        .is_some_and(|last| last.len() > ROOMY_COMPONENT_BYTES)
}

/// Whether a record of `name` goes to its short key after `error`, from writing it at the
/// usual one. Only with a name that [`find`] looks for there: at any other's it would
/// never be read.
pub(crate) fn needs_short(name: &str, error: &anyhow::Error) -> bool {
    may_lack_room(name) && (is_refused(error) || is_clash(error))
}

/// Which of its two keys a record is at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Layout {
    Usual,
    /// For when the usual one can't be written, see [`needs_short`].
    Short,
}

impl Layout {
    pub(crate) fn key(self, prefix: &str, name: &str) -> String {
        let suffix = match self {
            Layout::Usual => USUAL_SUFFIX,
            Layout::Short => SHORT_SUFFIX,
        };
        format!("{prefix}{name}{suffix}")
    }
}

/// The name of the record at `rest`, a key without its prefix. Not validated.
pub(crate) fn name_in(rest: &str) -> Option<&str> {
    rest.strip_suffix(USUAL_SUFFIX)
        .or_else(|| rest.strip_suffix(SHORT_SUFFIX))
}

/// The name of the record at `key`, one of those under `prefix`. `None` if this crate
/// didn't write it.
pub(crate) fn recorded_name<'a>(key: &'a str, prefix: &str) -> Option<&'a str> {
    let name = name_in(key.strip_prefix(prefix)?)?;
    crate::naming::validate_path(name, "entity name")
        .is_ok()
        .then_some(name)
}

/// Every name with a record under `prefix`.
pub(crate) async fn names(backend: &dyn Backend, prefix: &str) -> Result<BTreeSet<String>> {
    let keys = list_all_keys(backend, prefix).await?;
    let names = keys.iter().filter_map(|key| recorded_name(key, prefix));
    Ok(names.map(str::to_string).collect())
}

/// One record as stored, sealed.
pub(crate) struct Found {
    /// Where it is, or where one would go if there is none.
    pub(crate) layout: Layout,
    pub(crate) key: String,
    pub(crate) sealed: Vec<u8>,
    /// `None` if there is no such object.
    pub(crate) etag: Option<String>,
}

#[derive(Clone, Copy)]
pub(crate) enum Read {
    /// An answer from a cache will do.
    Cached,
    Uncached,
}

async fn read(backend: &dyn Backend, layout: Layout, prefix: &str, name: &str, how: Read) -> Result<Found> {
    let key = layout.key(prefix, name);
    let (sealed, etag) = match how {
        Read::Cached => backend.get(&key).await?,
        Read::Uncached => backend.get_uncached(&key).await?,
    };
    Ok(Found {
        layout,
        key,
        sealed,
        etag,
    })
}

/// The record under `prefix` of `name`, which the caller has validated.
pub(crate) async fn find(backend: &dyn Backend, prefix: &str, name: &str, how: Read) -> Result<Found> {
    let usual = match read(backend, Layout::Usual, prefix, name, how).await {
        Ok(usual) if usual.etag.is_some() || !may_lack_room(name) => return Ok(usual),
        Ok(absent) => Some(absent),
        Err(error) if is_refused(&error) => None,
        Err(error) => return Err(error),
    };
    match (read(backend, Layout::Short, prefix, name, how).await, usual) {
        (Ok(short), Some(usual)) if short.etag.is_none() => Ok(usual),
        (Err(error), Some(usual)) if is_refused(&error) => Ok(usual),
        (short, _) => short,
    }
}
