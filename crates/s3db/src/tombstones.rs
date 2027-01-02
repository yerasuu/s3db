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
//!
//! # While a tombstone is moved
//!
//! [`move_shared`] stores its copy as [`Tombstone::is_provisional`], and takes that back
//! once it has seen that the delete wasn't undone meanwhile. If it dies in between, the
//! copy counts for nothing: the next run finishes it if the tombstone it is of is still
//! there, and a sweep removes it if not.
//!
//! # Those of a later release
//!
//! This release can't tell what one says, so it never removes it, and the last tombstone
//! that can be read stays with it: without that one, it would be the last. Everything that
//! goes by the last would fail then, and to the release that can read it the way back would
//! be to an older value.
//!
//! # Who forgot a tombstone that is being moved
//!
//! For a while there are two of one delete, and of several calls to forget it one may
//! find only the first and another only the second. So once there is a copy that isn't
//! provisional, whoever removes that one is who forgot the delete, and until then whoever
//! removes the tombstone it is of. [`Filed::forget`] looks for the copy right before
//! removing the tombstone, and again after.
//!
//! No copy can begin to count between those two looks: [`move_shared`] first writes in the
//! tombstone that it is moving it, in the place of who removes it, on any store. That
//! changes it for a call that is removing it, and of one that is being removed no copy is
//! made.

use crate::backend::{Backend, Cas, delete_marking, is_permanent, is_refused};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::collection::{Collection, MAX_UPDATE_ATTEMPTS, PurgeState, Tombstone};
use crate::doubt::or_look_again;
use crate::error::{is_corrupt, of_record, unreadable_record};
use crate::gathered::Gathered;
use crate::migrate::digest;
use crate::naming::validate_path;
use crate::payload::{delete_confirmed, encode, list_all_keys, put_json};
use crate::record_format::decode_readable;
use crate::store_clock::now_ms;
use anyhow::{Result, anyhow};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap};

const DIR: &str = "/.deleted/";
/// What [`Gathered`] limits when the tombstones of a name are read.
const ONE_NAME: &str = "the tombstones of one name";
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

    /// Roughly what it takes in memory. Whoever writes to the bucket decides how long the texts
    /// of a record are, and that of the error of a damaged one is kept too.
    fn taken(&self) -> u64 {
        let texts = match &self.record {
            Ok(record) => {
                let optional = [&record.restore_etag, &record.removed_by];
                record.name.len() + optional.into_iter().flatten().map(String::len).sum::<usize>()
            }
            Err(error) => format!("{error:#}").len(),
        };
        (size_of::<Filed>() + self.key.len() + self.etag.as_ref().map_or(0, String::len) + texts) as u64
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

    /// Never a provisional copy: the delete is owed by the tombstone it is of, or was
    /// undone.
    pub(crate) fn is_pending(&self) -> bool {
        matches!(&self.record, Ok(record) if record.purge_state == PurgeState::Pending) && !self.is_provisional()
    }

    /// See [`Tombstone::is_provisional`].
    pub(crate) fn is_provisional(&self) -> bool {
        matches!(&self.record, Ok(record) if record.is_provisional)
    }

    /// Why it can't be read, if it is stored and can't be. Not when the backend failed to
    /// give it, which says nothing of it.
    pub(crate) fn unreadable(&self) -> Option<&anyhow::Error> {
        let error = self.record.as_ref().err()?;
        (self.is_newer || is_corrupt(error)).then_some(error)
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
    /// first of them failed or died halfway, and all may if it can't be read. None does
    /// either if it is gone and [`crate::RetryBackend`] can't tell by whom.
    ///
    /// A shared key may be another delete's by now, if a release up to v0.7.1 still
    /// writes to the bucket: that one stays, and it is `false` too.
    ///
    /// # Errors
    ///
    /// Also if a later release has written it since it was read. It stays then, and the
    /// error has it as its [`crate::error::unreadable_record`].
    pub(crate) async fn remove(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<bool> {
        self.remove_as(backend, cipher, &random_claimant()?).await
    }

    async fn remove_as(&self, backend: &dyn Backend, cipher: &Cipher, us: &str) -> Result<bool> {
        let mut changed = None;
        for _ in 0..MAX_UPDATE_ATTEMPTS {
            let filed = changed.as_ref().unwrap_or(self);
            if let Attempt::Gone { by_us } = filed.try_remove(backend, cipher, us).await? {
                return Ok(by_us);
            }
            let Some(current) = self.read_again(backend, cipher).await? else {
                return Ok(false);
            };
            changed = Some(current);
        }
        crate::error::fail!(Conflict, "{}: it kept changing while it was being removed", self.key)
    }

    /// [`Self::remove`] for one that isn't the last. `true` if it stays because a later
    /// release wrote it, which is no error: see the module doc.
    pub(crate) async fn remove_earlier(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<bool> {
        if self.is_newer {
            return Ok(true);
        }
        match self.remove(backend, cipher).await {
            Ok(_) => Ok(false),
            // Written since it was read here.
            Err(error) if unreadable_record(&error).is_some() => Ok(true),
            Err(error) => Err(error),
        }
    }

    /// Marks it as [`PurgeState::Purged`], for a delete that was undone and whose tombstone
    /// has to stay: no sweep is to finish it.
    async fn settle(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        let mut changed = None;
        for _ in 0..MAX_UPDATE_ATTEMPTS {
            let filed = changed.as_ref().unwrap_or(self);
            let Ok(record) = &filed.record else {
                return Ok(());
            };
            if record.purge_state == PurgeState::Purged {
                return Ok(());
            }
            let settled = Tombstone {
                purge_state: PurgeState::Purged,
                ..record.clone()
            };
            if or_look_again(put_json(backend, &self.key, &settled, filed.etag(), cipher).await)? == Cas::Ok {
                return Ok(());
            }
            let Some(current) = self.read_again(backend, cipher).await? else {
                return Ok(());
            };
            changed = Some(current);
        }
        crate::error::fail!(Conflict, "{}: it kept changing while it was being settled", self.key)
    }

    /// Deletes this one and the copy that [`move_shared`] may have made of it. Not for one
    /// that [`Filings::is_moved`], whose copy is to stay. `true` if it was this call that
    /// forgot the delete, and not another that found only one of the two: see the module
    /// doc.
    pub(crate) async fn forget(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<bool> {
        let Some(copy_key) = self.copy_key() else {
            return self.remove(backend, cipher).await;
        };
        let us = random_claimant()?;
        let mut changed = None;
        for _ in 0..MAX_UPDATE_ATTEMPTS {
            let filed = changed.as_ref().unwrap_or(self);
            // After the tombstone was read, and before it is removed as it was then.
            let copy = read(backend, cipher, &copy_key).await?;
            if let Some(copy) = copy.filter(|copy| self.is_copied_by(copy)) {
                if !copy.is_provisional() {
                    self.remove(backend, cipher).await?;
                    return Ok(self.remove_copy(backend, cipher).await? == Some(true));
                }
                // So that whoever stored it can't confirm it any more.
                if copy.remove_abandoned(backend, cipher).await? == Cas::Conflict {
                    continue;
                }
            }
            let by_us = match filed.try_remove(backend, cipher, &us).await? {
                Attempt::Gone { by_us } => by_us,
                Attempt::Changed => match self.read_again(backend, cipher).await? {
                    Some(current) => {
                        changed = Some(current);
                        continue;
                    }
                    None => false,
                },
            };
            return Ok(self.remove_copy(backend, cipher).await?.unwrap_or(by_us));
        }
        crate::error::fail!(Conflict, "{}: it kept changing while it was being removed", self.key)
    }

    /// What is at its key by now, for a call that is to remove that instead. `None` if it
    /// isn't the tombstone of the same delete. An error if a later release wrote it, since
    /// this one can't tell what it says: the delete may be owed again.
    async fn read_again(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<Option<Filed>> {
        // A sweep may only have settled it, or `reencrypt` sealed it again.
        let current = match read(backend, cipher, &self.key).await? {
            Some(Filed {
                is_newer: true,
                record: Err(error),
                ..
            }) => return Err(of_record(error, &self.key)),
            current => current,
        };
        Ok(current.filter(|current| !self.is_shared || self.is_same_delete(current)))
    }

    fn is_same_delete(&self, current: &Filed) -> bool {
        matches!((&self.record, &current.record), (Ok(ours), Ok(theirs))
            if ours.deleted_at_ms == theirs.deleted_at_ms)
    }

    /// Deletes it if it is still as it was read, `us` being the call that does.
    async fn try_remove(&self, backend: &dyn Backend, cipher: &Cipher, us: &str) -> Result<Attempt> {
        let Some(etag) = self.etag() else {
            // The store has it and can't tell its version, so no delete that is
            // conditional on one can ever land.
            delete_confirmed(backend, &self.key).await?;
            return Ok(Attempt::Gone { by_us: true });
        };
        match or_look_again(backend.delete_cas(&self.key, etag).await) {
            Ok(Cas::Ok) => Ok(Attempt::Gone { by_us: true }),
            Ok(Cas::Conflict) => Ok(Attempt::Changed),
            Err(error) if is_permanent(&error) => self.try_remove_claimed(backend, cipher, etag, us).await,
            Err(error) => Err(error),
        }
    }

    /// [`Self::try_remove`] where the store has no conditional delete: see the module doc.
    async fn try_remove_claimed(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        etag: &str,
        us: &str,
    ) -> Result<Attempt> {
        let claimant = match &self.record {
            Ok(record) => match record.removed_by.as_deref() {
                // That a move began doesn't mean that anybody is removing it.
                Some(claimant) if claimant == us || !is_move(claimant) => claimant,
                _ => {
                    if claim(backend, cipher, &self.key, (record, etag), us).await? == Cas::Conflict {
                        return Ok(Attempt::Changed);
                    }
                    delete_confirmed(backend, &self.key).await?;
                    return Ok(Attempt::Gone { by_us: true });
                }
            },
            // There is no writing in it without losing what it holds, which a later
            // release or another key may read if this call dies.
            Err(_) => us,
        };
        // No write of this call has told that it is still as it was read. A shared key may
        // hold a later delete by now, and a later release may have written any of them.
        // What could come after this look at a shared key is only one by an older release,
        // which aren't to run any more.
        if backend.get_uncached(&self.key).await?.1.as_deref() != Some(etag) {
            return Ok(Attempt::Changed);
        }
        delete_confirmed(backend, &self.key).await?;
        Ok(Attempt::Gone { by_us: claimant == us })
    }

    /// Deletes this provisional copy unless it has changed since it was read, which is
    /// [`Cas::Conflict`]: the run that stored it may have confirmed it, and then it may be
    /// the only tombstone left.
    pub(crate) async fn remove_abandoned(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<Cas> {
        let (Ok(record), Some(etag)) = (&self.record, self.etag()) else {
            return Ok(Cas::Conflict);
        };
        match or_look_again(backend.delete_cas(&self.key, etag).await) {
            Err(error) if is_permanent(&error) => {
                let claimed = claim(backend, cipher, &self.key, (record, etag), &random_claimant()?).await?;
                if claimed == Cas::Ok {
                    delete_confirmed(backend, &self.key).await?;
                }
                Ok(claimed)
            }
            outcome => outcome,
        }
    }

    /// Deletes the copy that [`move_shared`] may have made of this one. For whoever
    /// has undone or forgotten the delete, and only once [`Self::remove`] is done: it
    /// looks at this one again after storing the copy, so one of the two sees the other.
    /// What that says, but `None` if there was no copy or a provisional one, which was
    /// never the tombstone of anything.
    pub(crate) async fn remove_copy(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<Option<bool>> {
        let Some(copy_key) = self.copy_key() else {
            return Ok(None);
        };
        let copy = read(backend, cipher, &copy_key).await?;
        let Some(copy) = copy.filter(|copy| self.is_copied_by(copy)) else {
            return Ok(None);
        };
        let was_removed = copy.remove(backend, cipher).await?;
        Ok((!copy.is_provisional()).then_some(was_removed))
    }

    /// Where [`move_shared`] puts the copy of this one. `None` if it can't have any.
    fn copy_key(&self) -> Option<String> {
        match (parse_key(&self.key)?, &self.record) {
            ((prefix, Place::Shared { name }), Ok(record)) => Some(copy_key(prefix, name, record)),
            _ => None,
        }
    }

    /// Whether `copy`, found at [`Self::copy_key`], is of this one.
    fn is_copied_by(&self, copy: &Filed) -> bool {
        matches!((&self.record, &copy.record), (Ok(ours), Ok(theirs)) if ours.restore_etag == theirs.restore_etag)
    }
}

/// How one attempt to remove a tombstone ended.
enum Attempt {
    /// `by_us` is `false` if another call had begun to.
    Gone { by_us: bool },
    /// It wasn't any more as it had been read.
    Changed,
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

/// Tells a call that removes a record from any other.
pub(crate) fn random_claimant() -> Result<String> {
    Ok(format!("{:016x}", random_u64()?))
}

/// What the claimant of a tombstone starts with if it is a move and not a removal.
const MOVE: &str = "move-";

fn is_move(claimant: &str) -> bool {
    claimant.starts_with(MOVE)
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

/// Names by the hash that the keys of their tombstones have of them.
pub(crate) type Names = HashMap<String, String>;

/// Hashed once for all the tombstones to be named: hashing every name for each would take as long as their product.
pub(crate) fn by_hash(names: BTreeSet<String>) -> Names {
    names.into_iter().map(|name| (digest(name.as_bytes()), name)).collect()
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
    pub(crate) fn find_name(&mut self, names: &Names) {
        let hash = self.filed.iter().find_map(|filed| match parse_key(&filed.key)?.1 {
            Place::Own { name_hash, .. } => Some(name_hash),
            Place::Shared { .. } => None,
        });
        self.name = hash.and_then(|hash| names.get(hash).cloned());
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
        self.filed.iter().find(|filed| self.may_decide(filed))
    }

    fn may_decide(&self, filed: &Filed) -> bool {
        !filed.is_provisional() && !self.is_doubtful(filed)
    }

    /// The provisional copies that no run will confirm any more, since the tombstone
    /// they are of is gone. One at the shared key may be that.
    pub(crate) fn abandoned(&self) -> impl Iterator<Item = &Filed> {
        let has_shared = self.filed.iter().any(|filed| filed.is_shared);
        self.filed
            .iter()
            .filter(move |filed| !has_shared && filed.is_provisional())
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

    /// Whether what decides is the copy of `filed`, whose move died before deleting it.
    pub(crate) fn is_moved(&self, filed: &Filed) -> bool {
        self.current()
            .is_some_and(|(current, _)| filed.copy_key().as_ref() == Some(&current.key) && filed.is_copied_by(current))
    }

    /// Whether `filed` is a provisional copy and the tombstone it is of is there: it goes
    /// with that one.
    pub(crate) fn is_being_checked(&self, filed: &Filed) -> bool {
        filed.is_provisional() && self.filed.iter().any(|filed| filed.is_shared)
    }

    /// Whether nothing needs `filed`: a later delete is done. Never one of a later
    /// release, which this one can't tell the meaning of.
    pub(crate) fn is_superseded(&self, filed: &Filed) -> bool {
        !filed.is_pending()
            && !filed.is_provisional()
            && !filed.is_newer
            && filed.etag.is_some()
            && self
                .current()
                .is_some_and(|(current, _)| current.is_purged() && current.key != filed.key)
    }

    /// Whether a later release wrote one that isn't the last.
    pub(crate) fn has_newer_earlier(&self) -> bool {
        self.others().any(|filed| filed.is_newer)
    }

    /// Removes those that `is_undone`, now that their entry is back. If one of a later
    /// release stays, so does the last, settled: see the module doc.
    pub(crate) async fn undo(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        is_undone: impl Fn(&Filed) -> bool,
    ) -> Result<()> {
        let mut keeps_last = self.has_newer_earlier();
        for filed in self.others().filter(|filed| is_undone(filed)) {
            keeps_last |= filed.remove_earlier(backend, cipher).await?;
        }
        // At the end, or stopping before would leave the way back to an older value.
        if let Some((last, _)) = self.current().filter(|(last, _)| is_undone(last)) {
            if keeps_last {
                last.settle(backend, cipher).await?;
            } else {
                last.remove(backend, cipher).await?;
            }
        }
        for filed in self.iter().filter(|filed| is_undone(filed)) {
            // The last may be that copy.
            if !(keeps_last && self.is_moved(filed)) {
                filed.remove_copy(backend, cipher).await?;
            }
        }
        Ok(())
    }

    /// Whether [`Collection::restore`] may need `version`.
    pub(crate) fn name_version(&self, version: &str) -> bool {
        self.filed
            .iter()
            .any(|filed| matches!(&filed.record, Ok(record) if record.restore_etag.as_deref() == Some(version)))
    }

    /// What decides, if it is [`Filed::unreadable`].
    pub(crate) fn unreadable(&self) -> Option<&Filed> {
        self.deciding().filter(|filed| filed.unreadable().is_some())
    }

    /// Takes out those that the store failed to give, and says why. Without them the rest
    /// may tell another delete for the last one, so only for whoever is done with that.
    pub(crate) fn take_failures(&mut self) -> Vec<anyhow::Error> {
        let is_failed = |filed: &mut Filed| filed.record.is_err() && filed.unreadable().is_none();
        let failed: Vec<Filed> = self.filed.extract_if(.., is_failed).collect();
        failed
            .into_iter()
            .filter_map(|filed| {
                let whose = self.name.as_ref().unwrap_or(&filed.key);
                let error = filed.record.err()?;
                Some(error.context(format!("reading a tombstone of {whose}")))
            })
            .collect()
    }

    /// Fails if what decides can't be read.
    pub(crate) fn readable(mut self) -> Result<Self> {
        let failed = self.filed.iter().position(|filed| self.may_decide(filed));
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
/// The backend's, and [`crate::ErrorKind::Refused`] if they take more than
/// [`Backend::max_list_bytes`], never a part of them: which one counts takes them all.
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
        let mut gathered = Gathered::new(backend, ONE_NAME);
        // Before the listing: `compat` copies it there and then deletes it, so the
        // other way round neither might be seen.
        match read(backend, cipher, &shared_key(collection, name)).await {
            Ok(shared) => {
                if let Some(shared) = shared {
                    gathered.take_bytes(shared.taken())?;
                    found.filed.push(shared);
                }
            }
            // With a name too long for that key, no release stored one.
            Err(error) if is_refused(&error) => {}
            Err(error) => return Err(error),
        }
        for key in list_all_keys(backend, &own_prefix(collection, name)).await? {
            if parse_key(&key).is_none() {
                continue;
            }
            match read(backend, cipher, &key).await? {
                Some(filed) => {
                    gathered.take_bytes(filed.taken())?;
                    found.filed.push(filed);
                }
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

/// The keys of the tombstones of one name, unread.
pub(crate) struct Listed(Vec<String>);

/// The tombstones of every name, by a listing alone: [`Listed::load`] reads those of one, so
/// that going over a collection holds the records of no more than one name at a time.
///
/// # Errors
///
/// Only when the listing fails.
pub(crate) async fn list_by_name(backend: &dyn Backend, collection: &Collection) -> Result<Vec<Listed>> {
    let mut by_hash = BTreeMap::<String, Vec<String>>::new();
    for key in list_all_keys(backend, &format!("{}{DIR}", collection.prefix)).await? {
        let Some((_, place)) = parse_key(&key) else {
            continue; // not this crate's
        };
        let name_hash = match place {
            Place::Shared { name } => digest(name.as_bytes()),
            Place::Own { name_hash, .. } => name_hash.to_string(),
        };
        by_hash.entry(name_hash).or_default().push(key);
    }
    Ok(by_hash.into_values().map(Listed).collect())
}

impl Listed {
    /// Reads them. One that can't be read says why in its [`Filed::record`].
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Refused`], as [`load_any`].
    pub(crate) async fn load(self, backend: &dyn Backend, cipher: &Cipher) -> Result<Filings> {
        let mut of_name = Filings::default();
        let mut gathered = Gathered::new(backend, ONE_NAME);
        for key in self.0 {
            let Some((_, place)) = parse_key(&key) else {
                continue;
            };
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
            gathered.take_bytes(filed.taken())?;
            of_name.filed.push(filed);
        }
        of_name.sort();
        Ok(of_name)
    }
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

/// Removes the tombstones at `earlier`, which [`list`] gave, once a later one counts. One of
/// a later release stays, so each is read before. What can't be removed is for a sweep,
/// which reports it.
pub(crate) async fn remove_replaced(backend: &dyn Backend, cipher: &Cipher, earlier: &[String]) {
    for key in earlier {
        if let Ok(Some(filed)) = read(backend, cipher, key).await {
            let _ = filed.remove_earlier(backend, cipher).await;
        }
    }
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
        now_ms(backend).await.max(seen.saturating_add(1)),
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
        // These two are about the one it was taken from.
        removed_by: None,
        is_provisional: false,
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
/// would then call a live entry deleted. So the copy is provisional until the tombstone
/// has been looked at again, and goes if that is gone.
///
/// That look is a write, which marks the tombstone: see the module doc.
pub(crate) async fn move_shared(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Result<Moved> {
    let Some((prefix, Place::Shared { name })) = parse_key(key) else {
        return Ok(Moved::Left("not where a tombstone is stored"));
    };
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        let Some(mut shared) = read(backend, cipher, key).await? else {
            return Ok(Moved::Vanished);
        };
        let Ok(record) = &shared.record else {
            return Ok(Moved::Left("it can't be read, or it is not a tombstone"));
        };
        let own_key = copy_key(prefix, name, record);
        if record.removed_by.as_deref().is_some_and(|claimant| !is_move(claimant)) {
            let copy = read(backend, cipher, &own_key).await?;
            if !copy.is_some_and(|copy| shared.is_copied_by(&copy) && !copy.is_provisional()) {
                // Whoever was removing it died, or is about to say that it did. If it had a
                // copy, somebody else could say so too.
                shared.remove(backend, cipher).await?;
                shared.remove_copy(backend, cipher).await?;
                return Ok(Moved::Vanished);
            }
        }
        let own = Tombstone {
            name: name.to_string(),
            removed_by: None,
            ..record.clone()
        };
        // Another one each time, so that marking it again always changes it.
        let mark = format!("{MOVE}{}", random_claimant()?);
        match copy_shared(backend, cipher, &shared, (&own_key, &own), &mark).await? {
            Copied::Done => {}
            Copied::Undone => return Ok(Moved::Vanished),
            Copied::Changed => continue,
            Copied::Blocked(reason) => return Ok(Moved::Left(reason)),
        }
        // With the mark it has by now, it needn't be claimed again.
        if let Some(marked) = shared.read_again(backend, cipher).await? {
            shared = marked;
        }
        shared.remove_as(backend, cipher, &mark).await?;
        if backend.get_uncached(key).await?.1.is_some() {
            return Ok(Moved::Left(
                "it changed meanwhile: stop every process of an older release and run this again",
            ));
        }
        return Ok(Moved::Done);
    }
    Ok(Moved::Left("it or its copy kept changing: run this again"))
}

/// How [`copy_shared`] ended.
enum Copied {
    /// The copy is there and counts.
    Done,
    /// The delete was undone, and there is no copy of this call left.
    Undone,
    /// Somebody else is at one of the two: to be done again from the start.
    Changed,
    Blocked(&'static str),
}

/// The part of [`move_shared`] up to where the copy `own` at `own_key` counts instead of
/// `shared`.
async fn copy_shared(
    backend: &dyn Backend,
    cipher: &Cipher,
    shared: &Filed,
    (own_key, own): (&str, &Tombstone),
    mark: &str,
) -> Result<Copied> {
    let provisional = Tombstone {
        is_provisional: true,
        ..own.clone()
    };
    let seal = |record: &Tombstone| cipher.seal(own_key, &encode(own_key, record)?, CompressionStrategy::None);
    let mut sealed = seal(&provisional)?;
    if backend.put_cas(own_key, sealed.clone(), None).await? == Cas::Conflict {
        // A sweep or a restore may have got to the copy first.
        let Some(copy) = read(backend, cipher, own_key).await? else {
            return Ok(Copied::Changed);
        };
        match &copy.record {
            Ok(_) if copy.is_provisional() => {}
            Ok(record) if record.restore_etag == own.restore_etag => return Ok(Copied::Done),
            _ => return Ok(Copied::Blocked("another tombstone of the same moment has its place")),
        }
        // Written again, so that a run that stored it and is still going doesn't take it
        // for its own, and because what it is of may have been settled since.
        sealed = seal(&provisional)?;
        if backend.put_cas(own_key, sealed.clone(), copy.etag()).await? == Cas::Conflict {
            return Ok(Copied::Changed);
        }
    }

    let (Ok(record), Some(etag)) = (&shared.record, shared.etag()) else {
        return Ok(Copied::Blocked("it can't be read"));
    };
    // It lands only on the tombstone as it was read, so it is a look at it too.
    let marked = claim(backend, cipher, &shared.key, (record, etag), mark).await?;
    let is_gone = marked == Cas::Conflict && backend.get_uncached(&shared.key).await?.1.is_none();
    let (stored, etag) = backend.get_uncached(own_key).await?;
    // No two sealed objects are the same: another run's isn't taken for this one.
    let ours = etag.filter(|_| stored == sealed);
    if is_gone {
        if let Some(etag) = ours {
            // Changed since, it is another run's by now.
            let _ = or_look_again(delete_marking(backend, own_key, &etag).await)?;
        }
        return Ok(Copied::Undone);
    }
    let Some(etag) = ours.filter(|_| marked == Cas::Ok) else {
        return Ok(Copied::Changed);
    };
    // Whoever undoes the delete from here on removes the tombstone and then looks for
    // the copy: either they find it confirmed, or this finds that they changed it.
    Ok(match backend.put_cas(own_key, seal(own)?, Some(&etag)).await? {
        Cas::Ok => Copied::Done,
        Cas::Conflict => Copied::Changed,
    })
}
