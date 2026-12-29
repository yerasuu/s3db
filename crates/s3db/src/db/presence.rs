//! Whether a bucket holds a database, for what goes over its objects and would break it.

use super::format::FIRST_LSN;
use super::forms::{may_be_format, root_of_data, root_of_format};
use super::keys::{Root, may_begin_with, may_end_in};
use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::collection::Collection;
use crate::error::ErrorKind;
use crate::nesting::PAGE_KEYS;
use crate::payload::{StoredObject, read_object};
use anyhow::Result;
use std::collections::HashSet;

/// Far more than any `FORMAT` takes, so that a large object with that name isn't downloaded.
const MAX_FORMAT_BYTES: u64 = 64 * 1024;

/// An object that tells that there is a database, or what is left of one.
pub(crate) struct Trace {
    pub(crate) root: String,
    pub(crate) key: String,
    /// It is a `FORMAT`, or can't be told from one.
    is_format: bool,
}

impl Trace {
    /// The error for not going on because of it. `holder` is what it was found in.
    pub(crate) fn refusal(&self, holder: &str, why: &str) -> anyhow::Error {
        ErrorKind::Refused.tag(anyhow::anyhow!("{}: {why}", self.told(holder)))
    }

    /// What was found, for a message. `holder` is as for [`Self::refusal`].
    pub(crate) fn told(&self, holder: &str) -> String {
        let Trace { root, key, is_format } = self;
        let left = match is_format {
            true => format!("an object at {key:?} that can't be told from one"),
            false => "what is left of one".to_string(),
        };
        format!("{holder} holds a database of s3db::db at {root:?}, or {left}")
    }
}

/// By the form of `key` alone, so not by a `FORMAT`: entries can be called that too.
pub(crate) fn trace_in_key(key: &str) -> Option<Trace> {
    root_of_data(key).map(|root| Trace {
        root: root.to_string(),
        key: key.to_string(),
        is_format: false,
    })
}

/// Whether `key` has the form of an object of a database, its `FORMAT` among them, for what
/// only lists and so leaves it out rather than refuse anything.
#[cfg(feature = "rest")]
pub(crate) fn is_database_key(key: &str) -> bool {
    root_of_data(key).is_some() || root_of_format(key).is_some()
}

/// Whether [`trace_in_value`] needs the value to tell.
pub(crate) fn is_called_format(key: &str) -> bool {
    root_of_format(key).is_some()
}

/// By what the object at `key` would hold: `plain`, before sealing it.
pub(crate) fn trace_in_value(key: &str, plain: &[u8]) -> Option<Trace> {
    let root = root_of_format(key).filter(|_| may_be_format(plain))?;
    Some(Trace {
        root: root.to_string(),
        key: key.to_string(),
        is_format: true,
    })
}

/// By reading what is stored: the object at `key`, of `size` bytes, if it is called `FORMAT`.
///
/// `may_hide` is whether the store may leave objects below another one's key out of its
/// listings. A database whose root is `key` is looked for by name then. One further below
/// can't be found, and nothing that goes by the same listing touches it either.
pub(crate) async fn trace_in_store(
    backend: &dyn Backend,
    cipher: &Cipher,
    key: &str,
    size: u64,
    may_hide: bool,
) -> Result<Option<Trace>> {
    if let Some(root) = root_of_format(key)
        && size <= MAX_FORMAT_BYTES
        && let Ok(root) = Root::new(root)
        && let Some(found) = trace_of_format(backend, cipher, &root).await?
    {
        return Ok(Some(found));
    }
    match Root::new(key) {
        Ok(root) if may_hide => trace_by_name(backend, cipher, &root).await,
        _ => Ok(None),
    }
}

async fn trace_by_name(backend: &dyn Backend, cipher: &Cipher, root: &Root) -> Result<Option<Trace>> {
    if let Some(found) = trace_of_format(backend, cipher, root).await? {
        return Ok(Some(found));
    }
    // Without its `FORMAT` it is still one. The first record is never deleted.
    let first = root.log(FIRST_LSN);
    Ok(match read_object(backend, &first).await? {
        StoredObject::Gone => None,
        StoredObject::Found { .. } | StoredObject::Damaged => trace_in_key(&first),
    })
}

/// The objects, each with its size, of the databases whose root is the key of an object in
/// `objects`, the listing of `prefix`, or is `prefix` itself. Only for a store that may leave
/// them out of that listing; those that are in it aren't given again. It may give some that
/// don't exist.
pub(crate) async fn hidden_objects(
    backend: &dyn Backend,
    cipher: &Cipher,
    prefix: &str,
    objects: &[(String, u64)],
) -> Result<Vec<(String, u64)>> {
    // The object above it isn't under a prefix that ends in `/`.
    let named = prefix.strip_suffix('/');
    let mut hidden = Vec::new();
    for key in objects.iter().map(|(key, _)| key.as_str()).chain(named) {
        let Ok(root) = Root::new(key) else {
            continue;
        };
        if trace_by_name(backend, cipher, &root).await?.is_none() {
            continue;
        }
        // Their size only matters for large ones, which these aren't.
        let mut found = vec![(root.format(), 0), (root.log(FIRST_LSN), 0)];
        // An object only hides what is below it from a listing that begins at it or above.
        for directory in root.directories() {
            found.extend(backend.list_prefix(&directory).await?);
        }
        hidden.append(&mut found);
    }
    if !hidden.is_empty() {
        let listed: HashSet<&str> = objects.iter().map(|(key, _)| key.as_str()).collect();
        hidden.retain(|(key, _)| !listed.contains(key.as_str()));
        hidden.sort_unstable();
        hidden.dedup_by(|a, b| a.0 == b.0);
    }
    Ok(hidden)
}

/// Any database in the whole bucket, or what is left of one. `may_hide` is as for
/// [`trace_in_store`].
pub(crate) async fn find_database(backend: &dyn Backend, cipher: &Cipher, may_hide: bool) -> Result<Option<Trace>> {
    let objects = backend.list_prefix("").await?;
    let keys = objects.iter().map(|(key, size)| (key.as_str(), *size));
    trace_among(backend, cipher, keys, may_hide).await
}

async fn trace_of_format(backend: &dyn Backend, cipher: &Cipher, root: &Root) -> Result<Option<Trace>> {
    let key = root.format();
    let may_be_one = match read_object(backend, &key).await? {
        StoredObject::Gone => false,
        // One that can't be opened may be under another key.
        StoredObject::Found { sealed, .. } => cipher.open(&key, &sealed).map_or(true, |plain| may_be_format(&plain)),
        StoredObject::Damaged => true,
    };
    Ok(may_be_one.then(|| Trace {
        root: root.as_str().to_string(),
        key,
        is_format: true,
    }))
}

/// Refuses to seal again in place the bucket whose whole listing is `objects` if it holds a
/// database, at whatever root, or what is left of one. Each record has the digest of the
/// one before, so sealing one again breaks the log. It only reads. `may_hide` is as for
/// [`trace_in_store`].
///
/// # Errors
///
/// [`crate::ErrorKind::Refused`] if there is one, or if that can't be ruled out. Others are
/// of the store.
pub(crate) async fn refuse_databases(
    backend: &dyn Backend,
    cipher: &Cipher,
    objects: &[(String, u64)],
    may_hide: bool,
) -> Result<()> {
    let keys = objects.iter().map(|(key, size)| (key.as_str(), *size));
    match trace_among(backend, cipher, keys, may_hide).await? {
        Some(found) => Err(found.refusal(
            "the bucket",
            "its objects can't be sealed again in place, since each record of its log has the digest of the one before",
        )),
        None => Ok(()),
    }
}

/// The first trace among the objects given, each with its size. `may_hide` is as for
/// [`trace_in_store`].
async fn trace_among<'a>(
    backend: &dyn Backend,
    cipher: &Cipher,
    objects: impl Iterator<Item = (&'a str, u64)> + Clone,
    may_hide: bool,
) -> Result<Option<Trace>> {
    // First, since it takes no request.
    if let Some(found) = objects.clone().find_map(|(key, _)| trace_in_key(key)) {
        return Ok(Some(found));
    }
    for (key, size) in objects {
        if let Some(found) = trace_in_store(backend, cipher, key, size, may_hide).await? {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

/// Whether an entry of `collection` can have the key of an object of a database. Not with a
/// suffix such as `.json`, and then there is nothing to look for.
pub(crate) fn may_take_for_entries(collection: &Collection) -> bool {
    may_begin_with(&format!("{}/", collection.prefix)) && may_end_in(collection.suffix)
}

/// Refuses to go over the entries of `collection` if some of them are the objects of a
/// database, or of what is left of one. `why` says what can't be done then. It only reads,
/// and makes no request where [`may_take_for_entries`] is `false`.
///
/// One that the store leaves out of its listings isn't found: what goes over the entries
/// goes by the same listing, and doesn't touch it.
///
/// # Errors
///
/// As [`refuse_databases`].
pub(crate) async fn refuse_databases_in(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    why: &str,
) -> Result<()> {
    if !may_take_for_entries(collection) {
        return Ok(());
    }
    let directory = format!("{}/", collection.prefix);
    let mut after = None;
    loop {
        let page = backend.list_page(&directory, after.as_deref(), PAGE_KEYS).await?;
        let listed = page.entries.iter().map(|(key, size)| (key.as_str(), *size));
        let entries = listed.filter(|(key, _)| collection.name_from_key(key, &directory).is_some());
        if let Some(found) = trace_among(backend, cipher, entries, false).await? {
            return Err(found.refusal("the bucket", why));
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None => return Ok(()),
        }
    }
}

/// Whether the object of a database can be under `prefix`, matched as text. Without it there
/// is nothing to look for.
pub(crate) fn may_reach_database(prefix: &str) -> bool {
    may_begin_with(prefix)
}

/// Refuses to delete `objects`, a page of what is under a prefix, if any is of a database or of
/// what is left of one: without part of its objects it is lost, or opens without the rows it
/// had. `deleted` is how many others already are.
///
/// There is no cipher to tell a `FORMAT` from an entry with that name, so an encrypted one is
/// always taken for the first.
///
/// # Errors
///
/// As [`refuse_databases`].
pub(crate) async fn refuse_deleting_databases<'a>(
    backend: &dyn Backend,
    objects: impl Iterator<Item = (&'a str, u64)> + Clone,
    deleted: usize,
) -> Result<()> {
    let Some(found) = trace_among(backend, &Cipher::disabled(), objects, false).await? else {
        return Ok(());
    };
    let so_far = match deleted {
        0 => "Nothing was deleted".to_string(),
        // The store hid it, or it was created meanwhile.
        deleted => format!("It wasn't listed at first, and {deleted} other objects were deleted before it was"),
    };
    let own = match found.is_format {
        true => ". If that object is an entry of yours, delete it by its own key first",
        false => "",
    };
    Err(found.refusal(
        "the prefix",
        &format!("deleting only some of its objects would break it, and nothing here deletes one whole. {so_far}{own}"),
    ))
}
