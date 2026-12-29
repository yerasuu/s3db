//! Where this crate keeps a record of its own about an entry, such as when it was
//! created or when it expires.
//!
//! It is `<prefix><name>.json`. A store may take the name as a path component and not
//! with `.json` after it (the `files` engine with one over 241 bytes): there it is
//! `<prefix>.by-hash/<SHA-256 of the name>.json`, which has room wherever a tombstone
//! does. No name has a component starting with a dot, so it can't be the key of another
//! one, nor need a directory where another one is a file.
//!
//! That engine can't have the usual ones of `a` and `a.json/b` together either. The
//! second of them to be written goes to its hashed key as well. Nothing in a name tells
//! that, so the local engines say so when the usual key is read or written, see
//! [`or_at_second_key`], and no other store is asked twice.
//!
//! That key doesn't tell the name, so the record there does, sealed with the rest. Whoever
//! lists them reads each one for it, and checks it against the hash.
//!
//! As with [`crate::history_times`], the hashed key is for when the usual one is
//! refused, and a bucket can be moved to where either fits. If that isn't a local engine,
//! only the names that [`may_lack_room`] tells are looked for at both.

use crate::backend::{Backend, Cas, is_clash, is_refused, or_at_second_key};
use crate::cipher::Cipher;
use crate::migrate::digest;
use crate::naming::validate_path;
use crate::payload::{list_all_keys, open_record, put_json};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

const SUFFIX: &str = ".json";
const BY_HASH: &str = ".by-hash/";

/// A component up to this many bytes has room for `.json` in every store there is, so
/// looking for its record takes no second read.
const ROOMY_COMPONENT_BYTES: usize = 100;

pub(crate) fn may_lack_room(name: &str) -> bool {
    name.rsplit('/')
        .next()
        .is_some_and(|last| last.len() > ROOMY_COMPONENT_BYTES)
}

/// Whether a record of `name` goes to its hashed key after `error`, from writing it at the
/// usual one. Only if [`find`] looks for it there: elsewhere it would never be read. A
/// store that has clashes tells where the record is.
pub(crate) fn needs_hashed(name: &str, error: &anyhow::Error) -> bool {
    is_clash(error) || (may_lack_room(name) && is_refused(error))
}

/// Which of its two keys a record is at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Layout {
    Usual,
    /// For when the usual one can't be written, see [`needs_hashed`].
    Hashed,
}

/// The place of a record of `name`, which the caller has validated.
#[derive(Debug, Clone)]
pub(crate) struct RecordKey<'a> {
    pub(crate) name: &'a str,
    pub(crate) layout: Layout,
    pub(crate) key: String,
    /// The one of the other [`Layout`].
    other: String,
}

impl<'a> RecordKey<'a> {
    pub(crate) fn new(prefix: &str, name: &'a str, layout: Layout) -> Self {
        let usual = format!("{prefix}{name}{SUFFIX}");
        let hashed = hashed_key(prefix, &digest(name.as_bytes()));
        let (key, other) = match layout {
            Layout::Usual => (usual, hashed),
            Layout::Hashed => (hashed, usual),
        };
        RecordKey {
            name,
            layout,
            key,
            other,
        }
    }

    /// The key of the other [`Layout`].
    pub(crate) fn other(&self) -> &str {
        &self.other
    }

    /// Runs `call`, which reads this key or creates it. At the usual one it fails so that
    /// [`needs_hashed`] is `true` if a local engine has the record at the hashed one.
    pub(crate) async fn run<F: Future>(&self, call: F) -> F::Output {
        match self.layout {
            Layout::Usual => or_at_second_key(self.key.clone(), self.other.clone(), call).await,
            Layout::Hashed => call.await,
        }
    }

    /// What to store here for `record`, which has to be a struct.
    pub(crate) fn stored<T: Serialize>(&self, record: T) -> impl Serialize + use<'a, T> {
        stored_as((self.layout == Layout::Hashed).then_some(self.name), record)
    }

    pub(crate) async fn put<T: Serialize>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        record: &T,
        expected_etag: Option<&str>,
    ) -> Result<Cas> {
        let put = self.run(self.put_here(backend, cipher, record, expected_etag)).await;
        if self.layout == Layout::Hashed {
            // A cache may remember that nothing was there, which was the whole answer then.
            backend.evict(&self.other);
        }
        put
    }

    /// [`Self::put`] whatever is at the other key, for whoever moves the record from there.
    pub(crate) async fn put_here<T: Serialize>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        record: &T,
        expected_etag: Option<&str>,
    ) -> Result<Cas> {
        put_json(backend, &self.key, &self.stored(record), expected_etag, cipher).await
    }
}

/// What to store for `record`, which has to be a struct, where its key doesn't tell the
/// `name` it is of. With `None` it does.
pub(crate) fn stored_as<'a, T: Serialize>(name: Option<&'a str>, record: T) -> impl Serialize + use<'a, T> {
    Stored { name, record }
}

/// Where the records under `prefix` are that are at their hashed key.
pub(crate) fn hashed_prefix(prefix: &str) -> String {
    format!("{prefix}{BY_HASH}")
}

/// Where the record under `prefix` is of the name with that hash.
pub(crate) fn hashed_key(prefix: &str, name_hash: &str) -> String {
    format!("{}{name_hash}{SUFFIX}", hashed_prefix(prefix))
}

/// The key of one of several records under `prefix` of the name with that hash.
pub(crate) fn unique_key(prefix: &str, name_hash: &str, id: u64) -> String {
    hashed_key(prefix, &format!("{name_hash}-{id:016x}"))
}

/// The hash of the name and the id in `rest`, the key of a record without its prefix.
/// `None` if [`unique_key`] doesn't give that key.
pub(crate) fn unique(rest: &str) -> Option<(&str, u64)> {
    let (hash, id) = rest.strip_prefix(BY_HASH)?.strip_suffix(SUFFIX)?.split_once('-')?;
    let id = (id.len() == 16 && is_hex(id)).then(|| u64::from_str_radix(id, 16).ok())??;
    is_name_hash(hash).then_some((hash, id))
}

fn is_name_hash(hash: &str) -> bool {
    hash.len() == 64 && is_hex(hash)
}

/// As this crate writes it.
fn is_hex(text: &str) -> bool {
    text.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// A record with the name it is of, if its key doesn't tell.
#[derive(Serialize)]
struct Stored<'a, T> {
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
    #[serde(flatten)]
    record: T,
}

/// The one field that every record at a hashed key has.
#[derive(Default, Deserialize)]
struct Named {
    name: String,
}

/// What the key of a record tells of whose it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Whose<'a> {
    /// Not validated.
    Name(&'a str),
    /// For [`name_at`], or [`name_in`] with the record at hand.
    Hash(&'a str),
}

/// Whose the record at `rest` is, a key without its prefix. `None` if this crate
/// didn't write it.
pub(crate) fn whose(rest: &str) -> Option<Whose<'_>> {
    let file = rest.strip_suffix(SUFFIX)?;
    let Some(hash) = file.strip_prefix(BY_HASH) else {
        return Some(Whose::Name(file));
    };
    is_name_hash(hash).then_some(Whose::Hash(hash))
}

/// [`whose`] of `key`, one of those under `prefix`, and only with a valid name.
pub(crate) fn recorded<'a>(key: &'a str, prefix: &str) -> Option<Whose<'a>> {
    let whose = whose(key.strip_prefix(prefix)?)?;
    match whose {
        Whose::Name(name) => validate_path(name, "entity name").is_ok().then_some(whose),
        Whose::Hash(_) => Some(whose),
    }
}

/// The name in the record `plain`, opened, that is at the hashed key of `name_hash`.
/// `None` if it isn't the one its key says.
pub(crate) fn name_in(plain: &[u8], name_hash: &str) -> Option<String> {
    let Named { name } = crate::msgpack::from_slice(plain).ok()?;
    is_named(&name, name_hash).then_some(name)
}

/// Whether `name`, which a record says, is a valid one with the hash in its key.
pub(crate) fn is_named(name: &str, name_hash: &str) -> bool {
    validate_path(name, "entity name").is_ok() && digest(name.as_bytes()) == name_hash
}

/// The name of the record at `key`, the hashed one of `name_hash`. `None` if it is gone.
///
/// # Errors
///
/// [`crate::ErrorKind::Corrupt`] if it can't be read, or isn't the one its key says.
pub(crate) async fn name_at(
    backend: &dyn Backend,
    cipher: &Cipher,
    key: &str,
    name_hash: &str,
) -> Result<Option<String>> {
    let (sealed, Some(_)) = backend.get_uncached(key).await? else {
        return Ok(None);
    };
    name_of(key, &sealed, name_hash, cipher).map(Some)
}

/// [`name_at`] with the record at hand.
pub(crate) fn name_of(key: &str, sealed: &[u8], name_hash: &str, cipher: &Cipher) -> Result<String> {
    let (Named { name }, _) = open_record(key, (sealed.to_vec(), None), cipher)?;
    if !is_named(&name, name_hash) {
        crate::error::fail!(Corrupt, "{key} is not the record its key says");
    }
    Ok(name)
}

/// Every name with a record under some prefix.
pub(crate) struct Names {
    pub(crate) known: BTreeSet<String>,
    /// Why the first of those that don't tell theirs doesn't, if there is any.
    pub(crate) unread: Option<anyhow::Error>,
}

/// # Errors
///
/// Only when the listing fails.
pub(crate) async fn names(backend: &dyn Backend, cipher: &Cipher, prefix: &str) -> Result<Names> {
    let mut names = Names {
        known: BTreeSet::new(),
        unread: None,
    };
    for key in list_all_keys(backend, prefix).await? {
        match recorded(&key, prefix) {
            Some(Whose::Name(name)) => {
                names.known.insert(name.to_string());
            }
            Some(Whose::Hash(hash)) => match name_at(backend, cipher, &key, hash).await {
                Ok(name) => names.known.extend(name),
                Err(error) => {
                    names.unread.get_or_insert(error);
                }
            },
            None => {}
        }
    }
    Ok(names)
}

/// One record as stored, sealed.
pub(crate) struct Found<'a> {
    /// Where it is, or where one would go if there is none.
    pub(crate) at: RecordKey<'a>,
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

/// What is at that key. Fails so that [`needs_hashed`] is `true` as [`RecordKey::run`] says.
pub(crate) async fn read<'a>(backend: &dyn Backend, at: RecordKey<'a>, how: Read) -> Result<Found<'a>> {
    let (sealed, etag) = match how {
        Read::Cached => at.run(backend.get(&at.key)).await?,
        Read::Uncached => at.run(backend.get_uncached(&at.key)).await?,
    };
    Ok(Found { at, sealed, etag })
}

/// The record under `prefix` of `name`, which the caller has validated.
pub(crate) async fn find<'a>(backend: &dyn Backend, prefix: &str, name: &'a str, how: Read) -> Result<Found<'a>> {
    let usual = match read(backend, RecordKey::new(prefix, name, Layout::Usual), how).await {
        Ok(usual) if usual.etag.is_some() || !may_lack_room(name) => return Ok(usual),
        Ok(absent) => Some(absent),
        Err(error) if is_refused(&error) || is_clash(&error) => None,
        Err(error) => return Err(error),
    };
    let hashed = RecordKey::new(prefix, name, Layout::Hashed);
    match (read(backend, hashed, how).await, usual) {
        (Ok(hashed), Some(usual)) if hashed.etag.is_none() => Ok(usual),
        (Err(error), Some(usual)) if is_refused(&error) => Ok(usual),
        (hashed, _) => hashed,
    }
}
