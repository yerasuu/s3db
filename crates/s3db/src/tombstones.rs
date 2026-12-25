//! Where the tombstones of a [`Collection`] are kept, and which of them counts
//! when a name has several.
//!
//! Every delete stores its own, under a key nobody uses again:
//!
//! ```text
//! <prefix>/.deleted/.by-hash/<SHA-256 of the name>/<order>-<random>.json
//! ```
//!
//! So a plain delete of one can't take another's with it, which matters on a
//! store without [`Backend::delete_cas`]. It holds as long as one that is
//! [`PurgeState::Purged`] is never given another meaning: whoever has a delete to
//! owe again stores a new tombstone.
//!
//! The name is hashed, and kept in the record, because as part of the key it
//! could make one that some store refuses, too long or like a file name the
//! `files` engine keeps to itself. The order is a time in milliseconds, but
//! always above those already there, so that the clocks of two machines can't
//! swap two deletes.
//!
//! Up to v0.7.1 all the deletes of a name shared `<prefix>/.deleted/<name>.json`.
//! Those are read as older than any other, and [`crate::compat`] moves them. No
//! name has a component starting with a dot, so the two can't be confused.
//!
//! # Which one counts
//!
//! The last, except for one that can't be of the last delete. A delete stores
//! its tombstone while its entry is still there and checks that it was. If it
//! dies in between, its tombstone may be for a value that had already been
//! replaced, and later than the one of the delete of that newer value. What
//! gives it away is [`Tombstone::seen`]: a delete of a newer value would have
//! seen it, and it would have seen a delete of an older one.
//!
//! If both died before they settled theirs, neither says that it was confirmed, and
//! their order may be either. The one that found its version there later counts then:
//! [`Tombstone::read_at_ms`]. That goes by the clocks of the two machines, and nothing
//! else that is stored tells.
//!
//! # On a store without conditional deletes
//!
//! Its delete doesn't say whether there was anything to delete. So whoever removes a
//! tombstone first writes in it that they do, [`Tombstone::removed_by`], and of several
//! only one can. The rest delete it all the same, since that one may have died, and say
//! that it wasn't them.

use crate::backend::{Backend, Cas, is_permanent, is_refused};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::clock::now_ms;
use crate::collection::{Collection, MAX_UPDATE_ATTEMPTS, PurgeState, Tombstone};
use crate::error::is_corrupt;
use crate::migrate::digest;
use crate::naming::validate_path;
use crate::payload::{delete_confirmed, delete_unchanged, encode, list_all_keys, put_json};
use crate::record_format::decode_readable;
use anyhow::{Result, anyhow};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

const DIR: &str = "/.deleted/";
const BY_HASH: &str = ".by-hash/";

/// The place of a tombstone among those of its name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Order {
    /// 0 for one of the shared layout, moved or not.
    pub(crate) at: u64,
    unique: u64,
}

/// What a key under `.deleted/` says.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Place<'a> {
    /// Up to v0.7.1: the same for every delete of the name.
    Shared {
        name: &'a str,
    },
    Own {
        name_hash: &'a str,
        order: Order,
    },
}

/// The prefix of the collection that the tombstone at `key` is of, and its place.
/// `None` if no release stored a tombstone there.
pub(crate) fn parse_key(key: &str) -> Option<(&str, Place<'_>)> {
    let (collection, rest) = key.split_once(DIR)?;
    Some((collection, place_in(rest)?))
}

/// The place that `rest`, what a key has after `.deleted/`, says.
pub(crate) fn place_in(rest: &str) -> Option<Place<'_>> {
    let rest = rest.strip_suffix(".json")?;
    let Some(own) = rest.strip_prefix(BY_HASH) else {
        validate_path(rest, "entity name").ok()?;
        return Some(Place::Shared { name: rest });
    };
    let (name_hash, id) = own.split_once('/')?;
    let (at, unique) = id.split_once('-')?;
    let order = Order {
        at: parse_hex(at)?,
        unique: parse_hex(unique)?,
    };
    Some(Place::Own { name_hash, order })
}

/// Only as [`own_key`] writes it: two spellings of one number would be two keys.
fn parse_hex(digits: &str) -> Option<u64> {
    let is_ours = digits.len() == 16 && digits.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
    is_ours.then(|| u64::from_str_radix(digits, 16).ok()).flatten()
}

/// Whose tombstone `record`, stored at `place`, is. `None` if it isn't the one its
/// key says.
pub(crate) fn name_at<'a>(place: Place<'a>, record: &'a Tombstone) -> Option<&'a str> {
    match place {
        Place::Shared { name } => Some(name),
        Place::Own { name_hash, .. } => (validate_path(&record.name, "entity name").is_ok()
            && digest(record.name.as_bytes()) == name_hash)
            .then_some(record.name.as_str()),
    }
}

fn shared_key(collection: &Collection, name: &str) -> String {
    format!("{}{DIR}{name}.json", collection.prefix)
}

fn own_prefix(collection: &Collection, name: &str) -> String {
    format!("{}{DIR}{BY_HASH}{}/", collection.prefix, digest(name.as_bytes()))
}

fn own_key(collection: &Collection, name: &str, order: Order) -> String {
    let Order { at, unique } = order;
    format!("{}{at:016x}-{unique:016x}.json", own_prefix(collection, name))
}

/// Where a backup, seen as the collection `view`, has the tombstone of a `name` that
/// leaves no room for the key it has there otherwise. Always the same, so that a backup
/// taken again under the same id writes over it. The record has to say the name.
pub(crate) fn long_name_backup_key(view: &Collection, name: &str) -> String {
    own_key(view, name, Order { at: 0, unique: 0 })
}

/// One stored tombstone.
pub(crate) struct Filed {
    pub(crate) key: String,
    pub(crate) order: Order,
    is_shared: bool,
    /// `None` if the backend failed to read it, or can't give it.
    etag: Option<String>,
    pub(crate) record: Result<Tombstone>,
    /// A later release wrote it.
    pub(crate) is_newer: bool,
}

impl Filed {
    pub(crate) fn etag(&self) -> Option<&str> {
        self.etag.as_deref()
    }

    /// The name it is of, and what it holds, if it can be read.
    pub(crate) fn whose(&self) -> Option<(&str, &Tombstone)> {
        let record = self.record.as_ref().ok()?;
        let (_, place) = parse_key(&self.key)?;
        Some((name_at(place, record)?, record))
    }

    fn is_purged(&self) -> bool {
        matches!(&self.record, Ok(record) if record.purge_state == PurgeState::Purged)
    }

    pub(crate) fn is_pending(&self) -> bool {
        matches!(&self.record, Ok(record) if record.purge_state == PurgeState::Pending)
    }

    /// Whether `later`, the next in order, is of a delete that didn't find this one,
    /// and of another version. Then either may be the last.
    fn is_unseen_by(&self, later: &Filed) -> bool {
        let (Ok(ours), Ok(theirs)) = (&self.record, &later.record) else {
            return false;
        };
        self.order < later.order
            && self.order.at > theirs.seen
            && ours.restore_etag.is_some()
            && ours.restore_etag != theirs.restore_etag
    }

    /// Deletes it. `false` if it was gone already: of several calls for one tombstone,
    /// only one gets `true`. On a store without conditional deletes, none does if the
    /// first of them failed or died halfway, and all may if it can't be read.
    ///
    /// A shared key may be another delete's by now, if a release up to v0.7.1 still
    /// writes to the bucket: that one stays, and it is `false` too.
    pub(crate) async fn remove(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<bool> {
        let mut etag = self.etag.clone();
        for _ in 0..MAX_UPDATE_ATTEMPTS {
            let Some(expected) = etag else {
                // The store has it and can't tell its version, so no delete that is
                // conditional on one can ever land.
                delete_confirmed(backend, &self.key).await?;
                return Ok(true);
            };
            match backend.delete_cas(&self.key, &expected).await {
                Ok(Cas::Ok) => return Ok(true),
                Ok(Cas::Conflict) => {}
                Err(error) if is_permanent(&error) => return self.remove_claimed(backend, cipher).await,
                Err(error) => return Err(error),
            }
            // A sweep may only have settled it, or `reencrypt` sealed it again.
            let Some(current) = read(backend, cipher, &self.key).await? else {
                return Ok(false);
            };
            if self.is_shared && !self.is_same_delete(&current) {
                return Ok(false);
            }
            etag = current.etag;
        }
        crate::error::fail!(Conflict, "{}: it kept changing while it was being removed", self.key)
    }

    fn is_same_delete(&self, current: &Filed) -> bool {
        matches!((&self.record, &current.record), (Ok(ours), Ok(theirs))
            if ours.deleted_at_ms == theirs.deleted_at_ms)
    }

    /// [`Self::remove`] where the store has no conditional delete: see the module doc.
    async fn remove_claimed(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<bool> {
        let us = random_claimant()?;
        let mut changed = None;
        for _ in 0..MAX_UPDATE_ATTEMPTS {
            let filed = changed.as_ref().unwrap_or(self);
            let claimant = match (&filed.record, filed.etag()) {
                (Ok(record), Some(etag)) => match &record.removed_by {
                    Some(claimant) => Some(claimant),
                    None => match claim(backend, cipher, &self.key, (record, etag), &us).await? {
                        Cas::Ok => {
                            delete_confirmed(backend, &self.key).await?;
                            return Ok(true);
                        }
                        Cas::Conflict => None,
                    },
                },
                // There is no writing in it without losing what it holds, which a later
                // release or another key may read if this call dies.
                _ => Some(&us),
            };
            if let Some(claimant) = claimant {
                // A shared key may hold a later delete by now. What could come after this
                // look is only one by an older release, which aren't to run any more.
                if !self.is_shared || backend.get_uncached(&self.key).await?.1.as_deref() == filed.etag() {
                    delete_confirmed(backend, &self.key).await?;
                    return Ok(*claimant == us);
                }
            }
            let Some(current) = read(backend, cipher, &self.key).await? else {
                return Ok(false);
            };
            if self.is_shared && !self.is_same_delete(&current) {
                return Ok(false);
            }
            changed = Some(current);
        }
        crate::error::fail!(Conflict, "{}: it kept changing while it was being removed", self.key)
    }

    /// Deletes the copy that [`move_shared`] may have made of this one. For whoever
    /// has undone or forgotten the delete, and only once [`Self::remove`] is done: it
    /// looks at this one again after storing the copy, so one of the two sees the other.
    /// `true` as there.
    pub(crate) async fn remove_copy(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<bool> {
        let (Some((prefix, Place::Shared { name })), Ok(record)) = (parse_key(&self.key), &self.record) else {
            return Ok(false);
        };
        let copy = read(backend, cipher, &copy_key(prefix, name, record)).await?;
        let is_copy = |copy: &Filed| {
            let copy = copy.record.as_ref();
            copy.is_ok_and(|copy| copy.restore_etag == record.restore_etag)
        };
        match copy.filter(is_copy) {
            Some(copy) => copy.remove(backend, cipher).await,
            None => Ok(false),
        }
    }
}

/// Writes in the tombstone at `key`, read as `record` with `etag`, that `us` is removing it.
async fn claim(
    backend: &dyn Backend,
    cipher: &Cipher,
    key: &str,
    (record, etag): (&Tombstone, &str),
    us: &str,
) -> Result<Cas> {
    let claimed = Tombstone {
        removed_by: Some(us.to_string()),
        ..record.clone()
    };
    put_json(backend, key, &claimed, Some(etag), cipher).await
}

fn random_claimant() -> Result<String> {
    Ok(format!("{:016x}", random_u64()?))
}

fn random_u64() -> Result<u64> {
    let mut random = [0u8; 8];
    getrandom::fill(&mut random).map_err(|e| anyhow!("generating the key of a tombstone, or who removes it: {e}"))?;
    Ok(u64::from_le_bytes(random))
}

/// The tombstone at `key`, `None` if there is none. An error is the backend's:
/// one that can't be decoded, or that the backend has and can't give, is found all
/// the same.
pub(crate) async fn read(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Result<Option<Filed>> {
    let Some((_, place)) = parse_key(key) else {
        return Ok(None);
    };
    // Uncached, all of them: what is restored, purged or pruned depends on them.
    let (sealed, etag) = match backend.get_uncached(key).await {
        Ok((sealed, Some(etag))) => (sealed, etag),
        Ok((_, None)) => return Ok(None),
        Err(error) if is_corrupt(&error) => {
            let mut filed = unread(key, place);
            filed.record = Err(error);
            return Ok(Some(filed));
        }
        Err(error) => return Err(error),
    };
    let (record, is_newer) = match cipher
        .open(key, &sealed)
        .map_err(|e| crate::error::ErrorKind::Corrupt.context(e, format!("couldn't open {key}")))
    {
        Err(error) => (Err(error), false),
        Ok(plain) => match decode_readable::<Tombstone>(key, &plain) {
            Err(error) => (Err(error), true),
            Ok(None) => (Err(damaged(key)), false),
            Ok(Some(record)) if name_at(place, &record).is_none() => (Err(damaged(key)), false),
            Ok(Some(record)) => (Ok(record), false),
        },
    };
    let mut filed = unread(key, place);
    filed.etag = Some(etag);
    filed.record = record;
    filed.is_newer = is_newer;
    Ok(Some(filed))
}

fn damaged(key: &str) -> anyhow::Error {
    crate::error::ErrorKind::Corrupt.tag(anyhow!("{key} is not a tombstone, or not the one of its key"))
}

fn unread(key: &str, place: Place<'_>) -> Filed {
    let (order, is_shared) = match place {
        Place::Shared { .. } => (Order { at: 0, unique: 0 }, true),
        Place::Own { order, .. } => (order, false),
    };
    Filed {
        key: key.to_string(),
        order,
        is_shared,
        etag: None,
        record: Err(anyhow!("{key} wasn't read")),
        is_newer: false,
    }
}

/// The tombstones of one name, the last first.
#[derive(Default)]
pub(crate) struct Filings {
    /// `None` if none of them could be read to tell.
    name: Option<String>,
    filed: Vec<Filed>,
    /// One was gone by the time it was read. The rest don't tell which was the
    /// last delete: a restore or a later delete was removing them.
    pub(crate) is_changing: bool,
}

impl Filings {
    fn sort(&mut self) {
        // One that `compat` has copied and not yet deleted comes after its copy.
        self.filed.sort_by_key(|filed| Reverse((filed.order, !filed.is_shared)));
    }

    pub(crate) fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Finds whose they are among `names`, by the hash in their key.
    pub(crate) fn find_name(&mut self, names: &BTreeSet<String>) {
        let hash = self.filed.iter().find_map(|filed| match parse_key(&filed.key)?.1 {
            Place::Own { name_hash, .. } => Some(name_hash),
            Place::Shared { .. } => None,
        });
        self.name = hash.and_then(|hash| names.iter().find(|name| digest(name.as_bytes()) == hash).cloned());
    }

    pub(crate) fn iter(&self) -> impl DoubleEndedIterator<Item = &Filed> {
        self.filed.iter()
    }

    pub(crate) fn into_oldest_first(self) -> impl Iterator<Item = Filed> {
        self.filed.into_iter().rev()
    }

    /// See the module doc.
    pub(crate) fn is_doubtful(&self, filed: &Filed) -> bool {
        let Ok(record) = &filed.record else {
            return false;
        };
        // One that is `Purged` was confirmed. But not if it names no version:
        // deleting a name with nothing there stores it like that at once.
        if filed.is_purged() && record.restore_etag.is_some() {
            return false;
        }
        self.filed.iter().any(|earlier| {
            let was_read_later = |older: &Tombstone| older.read_at_ms != 0 && record.read_at_ms >= older.read_at_ms;
            earlier.is_unseen_by(filed) && (earlier.is_purged() || !earlier.record.as_ref().is_ok_and(was_read_later))
        })
    }

    /// Whether `filed`, which is owed, has to stay so until the last one is settled.
    /// Settled first, it would pass for the one that was confirmed of the two.
    pub(crate) fn has_to_wait(&self, filed: &Filed) -> bool {
        self.current()
            .is_some_and(|(current, _)| current.is_pending() && filed.is_unseen_by(current))
    }

    fn deciding(&self) -> Option<&Filed> {
        self.filed.iter().find(|filed| !self.is_doubtful(filed))
    }

    /// The one of the last delete. `None` also if that one can't be read.
    pub(crate) fn current(&self) -> Option<(&Filed, &Tombstone)> {
        let filed = self.deciding()?;
        Some((filed, filed.record.as_ref().ok()?))
    }

    /// Every one but [`Self::current`], the oldest first.
    pub(crate) fn others(&self) -> impl Iterator<Item = &Filed> {
        let current = self.current().map(|(filed, _)| filed.key.as_str());
        self.filed
            .iter()
            .rev()
            .filter(move |filed| Some(filed.key.as_str()) != current)
    }

    /// Whether nothing needs `filed`: a later delete is done. Never one of a later
    /// release, which this one can't tell the meaning of.
    pub(crate) fn is_superseded(&self, filed: &Filed) -> bool {
        !filed.is_pending()
            && !filed.is_newer
            && filed.etag.is_some()
            && self
                .current()
                .is_some_and(|(current, _)| current.is_purged() && current.key != filed.key)
    }

    /// Whether [`Collection::restore`] may need `version`.
    pub(crate) fn name_version(&self, version: &str) -> bool {
        self.filed
            .iter()
            .any(|filed| matches!(&filed.record, Ok(record) if record.restore_etag.as_deref() == Some(version)))
    }

    /// What decides, if it is stored and can't be read. Not one that the backend failed to
    /// give, which says nothing of it.
    pub(crate) fn unreadable(&self) -> Option<&Filed> {
        self.deciding()
            .filter(|filed| filed.is_newer || filed.record.as_ref().is_err_and(is_corrupt))
    }

    /// Fails if what decides can't be read.
    pub(crate) fn readable(mut self) -> Result<Self> {
        let failed = self.filed.iter().position(|filed| !self.is_doubtful(filed));
        if let Some(at) = failed.filter(|at| self.filed[*at].record.is_err()) {
            let filed = self.filed.swap_remove(at);
            let whose = self.name.unwrap_or(filed.key);
            if let Err(error) = filed.record {
                return Err(error.context(format!("reading the tombstone of {whose}")));
            }
            crate::error::fail!(Corrupt, "the tombstone of {whose} can't be read");
        }
        Ok(self)
    }
}

/// The tombstones of `name`, also when they can't be read. Takes a read, a
/// listing and another read for each one of the current layout, which is one
/// unless a delete was interrupted.
///
/// # Errors
///
/// Only the backend's.
pub(crate) async fn load_any(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
) -> Result<Filings> {
    validate_path(name, "entity name")?;
    for attempt in 0..MAX_UPDATE_ATTEMPTS {
        let mut found = Filings {
            name: Some(name.to_string()),
            ..Filings::default()
        };
        // Before the listing: `compat` copies it there and then deletes it, so the
        // other way round neither might be seen.
        match read(backend, cipher, &shared_key(collection, name)).await {
            Ok(shared) => found.filed.extend(shared),
            // With a name too long for that key, no release stored one.
            Err(error) if is_refused(&error) => {}
            Err(error) => return Err(error),
        }
        for key in list_all_keys(backend, &own_prefix(collection, name)).await? {
            if parse_key(&key).is_none() {
                continue;
            }
            match read(backend, cipher, &key).await? {
                Some(filed) => found.filed.push(filed),
                None => found.is_changing = true,
            }
        }
        if !found.is_changing {
            found.sort();
            return Ok(found);
        }
        tokio::time::sleep(crate::resilience::full_jitter_backoff(
            crate::collection::UPDATE_BASE_BACKOFF,
            attempt,
        ))
        .await;
    }
    crate::error::fail!(Conflict, "the tombstones of {name} kept changing while they were read")
}

/// [`load_any`], failing if the one that counts can't be read.
pub(crate) async fn load(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
) -> Result<Filings> {
    load_any(backend, cipher, collection, name).await?.readable()
}

/// The tombstones of every name, by a listing and a read of each.
///
/// # Errors
///
/// Only when the listing fails.
pub(crate) async fn load_all(backend: &dyn Backend, cipher: &Cipher, collection: &Collection) -> Result<Vec<Filings>> {
    let mut by_hash = BTreeMap::<String, Filings>::new();
    for key in list_all_keys(backend, &format!("{}{DIR}", collection.prefix)).await? {
        let Some((_, place)) = parse_key(&key) else {
            continue; // not this crate's
        };
        let name_hash = match place {
            Place::Shared { name } => digest(name.as_bytes()),
            Place::Own { name_hash, .. } => name_hash.to_string(),
        };
        let of_name = by_hash.entry(name_hash).or_default();
        if let Place::Shared { name } = place {
            of_name.name = Some(name.to_string());
        }
        let filed = match read(backend, cipher, &key).await {
            Ok(Some(filed)) => filed,
            Ok(None) => {
                of_name.is_changing = true;
                continue;
            }
            Err(error) => {
                let mut filed = unread(&key, place);
                filed.record = Err(error);
                filed
            }
        };
        if let Ok(record) = &filed.record
            && let Some(name) = name_at(place, record)
        {
            of_name.name = Some(name.to_string());
        }
        of_name.filed.push(filed);
    }
    let mut all: Vec<Filings> = by_hash.into_values().collect();
    for of_name in &mut all {
        of_name.sort();
    }
    all.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(all)
}

/// The keys of the tombstones that `name` has in the current layout, unread, and
/// the order of the last: what [`file_after`] takes.
pub(crate) async fn list(backend: &dyn Backend, collection: &Collection, name: &str) -> Result<(Vec<String>, u64)> {
    validate_path(name, "entity name")?;
    let mut keys = list_all_keys(backend, &own_prefix(collection, name)).await?;
    let mut last = 0;
    keys.retain(|key| match parse_key(key) {
        Some((_, Place::Own { order, .. })) => {
            last = last.max(order.at);
            true
        }
        _ => false,
    });
    Ok((keys, last))
}

/// Stores `tombstone` for a new delete of `name`, after all those up to `seen`.
/// Returns its key and what is stored there.
pub(crate) async fn file_after(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    tombstone: Tombstone,
    seen: u64,
) -> Result<(String, Tombstone)> {
    let tombstone = Tombstone { seen, ..tombstone };
    file_at(
        backend,
        cipher,
        collection,
        name,
        tombstone,
        now_ms().max(seen.saturating_add(1)),
    )
    .await
}

/// Stores `tombstone` next to `replaced`, for the same delete of `name`.
pub(crate) async fn file_beside(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    tombstone: Tombstone,
    replaced: Order,
) -> Result<()> {
    let seen = replaced.at;
    let tombstone = Tombstone { seen, ..tombstone };
    file_at(backend, cipher, collection, name, tombstone, replaced.at).await?;
    Ok(())
}

async fn file_at(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    tombstone: Tombstone,
    at: u64,
) -> Result<(String, Tombstone)> {
    validate_path(name, "entity name")?;
    let tombstone = Tombstone {
        name: name.to_string(),
        // That is about the one it was taken from.
        removed_by: None,
        ..tombstone
    };
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        let unique = random_u64()?;
        let key = own_key(collection, name, Order { at, unique });
        // A conflict is the same number twice, or this very write sent twice by a
        // client: then there are two for one delete, which say the same.
        if put_json(backend, &key, &tombstone, None, cipher).await? == Cas::Ok {
            return Ok((key, tombstone));
        }
    }
    crate::error::fail!(
        Conflict,
        "couldn't store a tombstone of {name} (gave up after {MAX_UPDATE_ATTEMPTS} attempts)"
    )
}

/// Where [`move_shared`] puts `record`, always the same key.
fn copy_key(prefix: &str, name: &str, record: &Tombstone) -> String {
    let order = Order {
        at: 0,
        unique: record.deleted_at_ms,
    };
    own_key(&Collection::new_owned(prefix.to_string()), name, order)
}

/// How [`move_shared`] ended.
pub(crate) enum Moved {
    Done,
    /// It was gone.
    Vanished,
    Left(&'static str),
}

/// Gives the tombstone at `key`, of the shared layout, a key of its own. It stays
/// older than any stored there since.
///
/// The copy goes first and always to the same key, so a run that dies in between
/// is finished by the next one.
///
/// A restore may remove the tombstone between the read here and the copy, which
/// would then call a live entry deleted. So the tombstone is looked at again before
/// it is deleted: if it is gone, so has to be the copy. Unless another run moved it,
/// and for that no run deletes it without having written the copy itself.
pub(crate) async fn move_shared(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Result<Moved> {
    let Some((prefix, Place::Shared { name })) = parse_key(key) else {
        return Ok(Moved::Left("not where a tombstone is stored"));
    };
    let Some(shared) = read(backend, cipher, key).await? else {
        return Ok(Moved::Vanished);
    };
    let Ok(record) = &shared.record else {
        return Ok(Moved::Left("it can't be read, or it is not a tombstone"));
    };
    let own = Tombstone {
        name: name.to_string(),
        removed_by: None,
        ..record.clone()
    };
    let own_key = copy_key(prefix, name, record);
    let sealed = cipher.seal(&own_key, &encode(&own_key, &own)?, CompressionStrategy::None)?;
    if backend.put_cas(&own_key, sealed.clone(), None).await? == Cas::Ok {
        if backend.get_uncached(key).await?.1.is_none() {
            let (copy, etag) = backend.get_uncached(&own_key).await?;
            // No two sealed objects are the same: another run's isn't taken for this one.
            if let Some(etag) = etag.filter(|_| copy == sealed) {
                // Changed since, it is another run's by now.
                let _ = delete_unchanged(backend, &own_key, &etag).await?;
            }
            return Ok(Moved::Vanished);
        }
    } else if let Some(reason) = take_over_copy(backend, cipher, &own_key, &own).await? {
        return Ok(Moved::Left(reason));
    }
    shared.remove(backend, cipher).await?;
    if backend.get_uncached(key).await?.1.is_some() {
        return Ok(Moved::Left(
            "it changed meanwhile: stop every process of an older release and run this again",
        ));
    }
    Ok(Moved::Done)
}

/// Writes the copy at `key` again as it is, so that a run that stored it and is still
/// going doesn't take it for its own. Returns why not, if it can't.
async fn take_over_copy(
    backend: &dyn Backend,
    cipher: &Cipher,
    key: &str,
    own: &Tombstone,
) -> Result<Option<&'static str>> {
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        // A sweep or a restore got to the copy first.
        let Some(copy) = read(backend, cipher, key).await? else {
            return Ok(None);
        };
        let Some(record) = copy
            .record
            .as_ref()
            .ok()
            .filter(|copy| copy.restore_etag == own.restore_etag)
        else {
            return Ok(Some("another tombstone of the same moment has its place"));
        };
        if put_json(backend, key, record, copy.etag(), cipher).await? == Cas::Ok {
            return Ok(None);
        }
    }
    Ok(Some("its copy kept changing: run this again"))
}
