//! Which entries migrations and [`crate::key_rotation::reencrypt`] rewrote, for the
//! deletes that find out too late.
//!
//! A delete names the version it is for by its etag, in a tombstone. One that
//! dies right after storing it leaves the rest to a sweep, and if a migration had
//! rewritten the entry and looked for that tombstone before it was there, nothing
//! connects the two: the sweep would take the entry for a value written after the
//! delete. With encryption on, the nonce of the entry tells what the last rewrite
//! replaced, and nothing about the ones before.
//!
//! The rewrites are told by the bytes stored. Every object starts with a random
//! field, or one that depends on what it replaced, so an equal value written by
//! somebody else is never taken for a rewrite.
//!
//! A rewrite is never without a record: [`InProgress::pending`] names it from
//! before it is made, [`InProgress::recent`] from the save that replaces that one,
//! and an object under `<prefix>/.rewrites/` from before that list is emptied.
//! Whoever looks for one goes through them in that order.
//!
//! `reencrypt` goes over the whole bucket and can't tell which collection an object
//! is of, so its records are all together, by key. Each is stored before the
//! rewrites it is about: one that isn't made after all leads nowhere.
//!
//! Records don't stay for good (see [`prune`]), and a delete can be stopped for any
//! time before it stores its tombstone. So what was pruned is recorded as well, and
//! a delete from before that is left owed instead of taken for done.
//!
//! Nor does the time of a record of `reencrypt` say when the rewrites in it were made: the
//! run may have been stopped in between for longer than records are kept. It records them
//! again when it goes on, unless it dies right then. [`lineage`] allows for that where it
//! matters, which is an entry rewritten once more since.

pub(crate) mod prune;

use super::{InProgress, PendingRewrite, SchemaState, digest, is_made_by, state_key};
use crate::backend::{Backend, Cas};
use crate::cipher::{Cipher, EncryptionMode};
use crate::clock;
use crate::collection::{Collection, Tombstone};
use crate::local::{is_unnumbered, is_version_number};
use crate::payload::{StoredObject, get_named_record_or_default, list_all_keys, put_json, read_object};
use crate::record_format::{RecordFormat, decode_readable};
use crate::store_clock::now_ms;
use crate::tombstones::Filed;
use anyhow::Result;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// Rewrites per stored object. [`InProgress::recent`] goes along with every save
/// of the cursor, so more of them would make each entry cost more, and with long
/// names also bring that record near [`crate::payload::MAX_OBJECT_BYTES`].
pub(crate) const REWRITES_PER_OBJECT: usize = 50;

/// How long an object is kept at least. A delete that read its entry before the
/// rewrite may still be about to store its tombstone, and no process stays
/// between those two requests this long.
pub(crate) const KEEP_MS: u64 = 24 * 3600 * 1000;

/// How long after recording a rewrite it may be made before it has to be recorded again.
/// A small part of [`KEEP_MS`], which counts from the record: a delete may need it for
/// that long since the rewrite.
const RECORD_AGAIN_MS: u64 = KEEP_MS / 24;

/// When a rewrite was recorded.
#[derive(Clone, Copy)]
pub(crate) struct RecordedAt {
    ms: u64,
    instant: tokio::time::Instant,
}

impl RecordedAt {
    fn now() -> Self {
        RecordedAt {
            ms: clock::now_ms(),
            instant: tokio::time::Instant::now(),
        }
    }

    /// Whether what is made now has to be recorded again. By both clocks: one may have been
    /// set back since, and the other doesn't run while the machine is suspended.
    pub(crate) fn is_too_old(self) -> bool {
        let elapsed = u64::try_from(self.instant.elapsed().as_millis()).unwrap_or(u64::MAX);
        clock::now_ms().saturating_sub(self.ms).max(elapsed) > RECORD_AGAIN_MS
    }
}

/// What is stored under `.rewrites/`.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Rewritten {
    #[serde(default)]
    format: RecordFormat,
    rewrites: Vec<PendingRewrite>,
}

/// Where [`crate::key_rotation::reencrypt`] keeps its records.
const REENCRYPTED_PREFIX: &str = ".conf/reencrypted/";

fn rewrites_prefix(collection: &Collection) -> String {
    format!("{}/.rewrites/", collection.prefix)
}

/// Adds a rewrite that landed, or may have, to the ones to be saved with the
/// cursor.
pub(super) async fn remember(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    progress: &mut InProgress,
    rewrite: PendingRewrite,
) -> Result<()> {
    progress.recent.push(rewrite);
    if progress.recent.len() >= REWRITES_PER_OBJECT {
        store_recent(backend, cipher, collection, progress).await?;
    }
    Ok(())
}

/// Moves [`InProgress::recent`] to an object of its own, before the cursor that
/// holds it is saved without it. A run that dies in between stores the same
/// rewrites twice, which changes nothing.
pub(super) async fn store_recent(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    progress: &mut InProgress,
) -> Result<()> {
    if progress.recent.is_empty() {
        return Ok(());
    }
    let recent = std::mem::take(&mut progress.recent);
    store(backend, cipher, &rewrites_prefix(collection), recent).await
}

/// Records what `reencrypt` is about to write. The name of each is its key.
pub(crate) async fn store_reencrypted(
    backend: &dyn Backend,
    cipher: &Cipher,
    rewrites: Vec<PendingRewrite>,
) -> Result<RecordedAt> {
    // Before, as storing it may take long too.
    let recorded_at = RecordedAt::now();
    store(backend, cipher, REENCRYPTED_PREFIX, rewrites).await?;
    Ok(recorded_at)
}

async fn store(backend: &dyn Backend, cipher: &Cipher, prefix: &str, rewrites: Vec<PendingRewrite>) -> Result<()> {
    let rewritten = Rewritten {
        format: RecordFormat::CURRENT,
        rewrites,
    };
    let mut stored_at_ms = now_ms(backend).await;
    // The name is taken by another run that stored its own in this millisecond.
    while put_json(
        backend,
        &format!("{prefix}{stored_at_ms:020}.json"),
        &rewritten,
        None,
        cipher,
    )
    .await?
        == Cas::Conflict
    {
        stored_at_ms = stored_at_ms.saturating_add(1);
    }
    Ok(())
}

/// When the record at `key` was stored, if it is one.
fn stored_at_ms(prefix: &str, key: &str) -> Option<u64> {
    key.strip_prefix(prefix)?.strip_suffix(".json")?.parse().ok()
}

/// The records of the migrations of `collection`.
async fn migration_records(backend: &dyn Backend, collection: &Collection) -> Result<Vec<String>> {
    let prefix = rewrites_prefix(collection);
    let mut keys = list_all_keys(backend, &prefix).await?;
    keys.retain(|key| stored_at_ms(&prefix, key).is_some());
    Ok(keys)
}

/// Whether a delete that found its version there at `live_at_ms` may need a record
/// stored at `stored_at_ms`: not one from longer before than [`KEEP_MS`], since
/// that version was still there then.
fn may_need(live_at_ms: u64, stored_at_ms: u64) -> bool {
    live_at_ms <= stored_at_ms.saturating_add(KEEP_MS)
}

/// The records of `reencrypt` that a delete may need if it found its version there
/// at `live_at_ms` or later.
async fn reencrypted_since(backend: &dyn Backend, live_at_ms: u64) -> Result<Vec<String>> {
    let mut keys = list_all_keys(backend, REENCRYPTED_PREFIX).await?;
    keys.retain(|key| stored_at_ms(REENCRYPTED_PREFIX, key).is_some_and(|at| may_need(live_at_ms, at)));
    Ok(keys)
}

/// The other records of `reencrypt`.
async fn reencrypted_until(backend: &dyn Backend, live_at_ms: u64) -> Result<Vec<String>> {
    let mut keys = list_all_keys(backend, REENCRYPTED_PREFIX).await?;
    keys.retain(|key| stored_at_ms(REENCRYPTED_PREFIX, key).is_some_and(|at| !may_need(live_at_ms, at)));
    Ok(keys)
}

/// The version that a delete is for.
#[derive(Clone, Copy)]
pub(crate) struct Deleted<'a> {
    pub(crate) etag: &'a str,
    live_at_ms: u64,
    /// Whether a release up to v0.7.1 stored the tombstone. The `reencrypt` of those
    /// left no record, nor a nonce that tells: only the contents, which are the same.
    is_from_older_release: bool,
}

impl<'a> Deleted<'a> {
    /// `None` if the tombstone names no version.
    pub(crate) fn of(filed: &Filed, tombstone: &'a Tombstone) -> Option<Self> {
        Some(Deleted {
            etag: tombstone.restore_etag.as_deref()?,
            live_at_ms: tombstone.live_at_ms(),
            is_from_older_release: filed.order.at == 0,
        })
    }
}

/// What an entry is to the version that a delete is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lineage {
    /// What migrations and `reencrypt` made of it.
    Rewritten,
    /// Written by somebody else.
    Another,
    /// Either of them: what would tell is gone, or was never stored.
    Unknown,
}

/// What `sealed`, stored at `name` under an `etag` other than that of `deleted`, is to it.
pub(crate) async fn lineage(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    (sealed, etag): (&[u8], &str),
    deleted: Deleted<'_>,
) -> Result<Lineage> {
    let replaced = deleted.etag;
    let current = digest(sealed);
    let (state, _) = get_named_record_or_default::<SchemaState>(backend, &state_key(collection), cipher).await?;
    let mut rewrites = in_cursor(state);
    rewrites.retain(|rewrite| rewrite.name == name);
    // The first is for a cursor from before v0.8.0, which has no digests of what
    // was stored.
    let entry_key = collection.key(name)?;
    if rewrites
        .iter()
        .any(|rewrite| rewrite.old_etag == replaced && is_made_by(cipher, &entry_key, sealed, rewrite))
        || made_of(&rewrites, replaced).contains(current.as_str())
    {
        return Ok(Lineage::Rewritten);
    }
    for key in migration_records(backend, collection).await? {
        let (stored, _) = get_named_record_or_default::<Rewritten>(backend, &key, cipher).await?;
        rewrites.extend(stored.rewrites.into_iter().filter(|rewrite| rewrite.name == name));
    }
    if made_of(&rewrites, replaced).contains(current.as_str()) {
        return Ok(Lineage::Rewritten);
    }
    let was_migrated = !rewrites.is_empty();
    let is_rewrite = |rewrites: &[PendingRewrite]| rewrites.iter().any(|rewrite| rewrite.new_sealed.contains(&current));
    for key in reencrypted_since(backend, deleted.live_at_ms).await? {
        let (stored, _) = get_named_record_or_default::<Rewritten>(backend, &key, cipher).await?;
        rewrites.extend(stored.rewrites.into_iter().filter(|rewrite| rewrite.name == entry_key));
    }
    if made_of(&rewrites, replaced).contains(current.as_str()) {
        return Ok(Lineage::Rewritten);
    }
    // A run may stop for any time between a record and the rewrite it is about, so what
    // replaced the version deleted can be in one too old to be looked at above. Then the
    // entry is what a later rewrite made of that, on record since: only such an entry is
    // worth reading the rest for.
    let may_lack_first = is_rewrite(&rewrites);
    if may_lack_first {
        for key in reencrypted_until(backend, deleted.live_at_ms).await? {
            let (stored, _) = get_named_record_or_default::<Rewritten>(backend, &key, cipher).await?;
            rewrites.extend(stored.rewrites.into_iter().filter(|rewrite| rewrite.name == entry_key));
        }
        if made_of(&rewrites, replaced).contains(current.as_str()) {
            return Ok(Lineage::Rewritten);
        }
    }

    // An object of the `files` engine without its version number, or made of one, may
    // be the version deleted.
    let lost_number = is_unnumbered(etag)
        || rewrites.iter().any(|rewrite| {
            is_unnumbered(&rewrite.old_etag) && made_of(&rewrites, &rewrite.old_etag).contains(current.as_str())
        });
    // After the records: one that was deleted while they were read shows here.
    let mut is_unknown = lost_number
        || prune::was_pruned(backend, cipher, &rewrites_prefix(collection), deleted.live_at_ms).await?
        || prune::was_pruned(backend, cipher, REENCRYPTED_PREFIX, deleted.live_at_ms).await?;
    // That old record may be gone as well, whatever its time.
    let lacks_record = deleted.is_from_older_release
        || (may_lack_first && prune::was_pruned(backend, cipher, REENCRYPTED_PREFIX, 0).await?);
    // Nor does the number of an object say that it was written since, if it got that one
    // after losing its own: from `s3db-local-migrate`, or by hand.
    let may_be_renumbered = is_version_number(etag) && is_version_number(replaced);
    let lacks_record = lacks_record && cipher.mode() != EncryptionMode::Disabled;
    if !is_unknown && (may_be_renumbered || lacks_record) {
        // A migration since then changed the contents, and nothing says what they
        // were before it.
        is_unknown = (was_migrated && is_rewrite(&rewrites))
            || has_contents_of(backend, cipher, collection, name, sealed, replaced).await?;
        if is_unknown && !lacks_record {
            is_unknown = !was_written_over(backend, collection, name, replaced, etag).await?;
        }
    }
    if !is_unknown {
        return Ok(Lineage::Another);
    }
    // Only a delete that landed lets the entry be created again.
    let created_at_ms = collection.creation_of_live(backend, cipher, name).await?;
    Ok(if created_at_ms.is_some_and(|at| at > deleted.live_at_ms) {
        Lineage::Another
    } else {
        Lineage::Unknown
    })
}

/// Whether the history of `name` has a version later than `deleted`, both numbers, other
/// than the `current` one: somebody wrote over that, so what is there now is theirs.
async fn was_written_over(
    backend: &dyn Backend,
    collection: &Collection,
    name: &str,
    deleted: &str,
    current: &str,
) -> Result<bool> {
    let Ok(deleted) = deleted.parse::<u64>() else {
        return Ok(false);
    };
    let versions = collection.list_versions(backend, name).await?;
    Ok(versions
        .iter()
        // The current one is archived too, by a write that didn't land.
        .filter(|version| version.as_str() != current)
        .any(|version| version.parse::<u64>().is_ok_and(|version| version > deleted)))
}

/// Whether `sealed`, stored at `name`, holds the same as its archived `version`.
/// Also `true` if that one can't be read, which proves nothing.
async fn has_contents_of(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    sealed: &[u8],
    version: &str,
) -> Result<bool> {
    let live = cipher
        .open(&collection.key(name)?, sealed)
        .map_err(|e| crate::error::ErrorKind::Corrupt.tag(e))?;
    let archive_key = collection.history_key(name, version)?;
    let archive = match backend.get_uncached(&archive_key).await {
        Ok((archive, _)) => archive,
        Err(error) if crate::error::is_corrupt(&error) => return Ok(true),
        Err(error) => return Err(error),
    };
    Ok(cipher
        .open(&archive_key, &archive)
        .map_or(true, |archived| archived == live))
}

/// A delete whose tombstone is still pending.
pub(crate) struct OwedDelete {
    /// Its prefix and a `/`.
    pub(crate) collection: String,
    pub(crate) name: String,
    pub(crate) etag: String,
    /// See [`Tombstone::live_at_ms`].
    pub(crate) live_at_ms: u64,
}

impl OwedDelete {
    /// Whether the entry may be the object at `key`. A tombstone doesn't say: that
    /// takes the collection's suffix and hash prefix, which aren't stored.
    pub(crate) fn may_be_for(&self, key: &str) -> bool {
        key.strip_prefix(&self.collection)
            .is_some_and(|rest| rest.contains(&self.name))
    }
}

/// The digests of everything that migrations and `reencrypt` made of the versions
/// that `deletes` are for.
///
/// A record that doesn't open, or that the store can't give, is passed over: the
/// caller goes through the whole bucket and reports it on its own.
pub(crate) async fn all_made_of(
    backend: &dyn Backend,
    cipher: &Cipher,
    deletes: &[OwedDelete],
) -> Result<HashSet<String>> {
    let Some(oldest_ms) = deletes.iter().map(|delete| delete.live_at_ms).min() else {
        return Ok(HashSet::new());
    };
    let mut reencrypted = Vec::new();
    for key in reencrypted_since(backend, oldest_ms).await? {
        let stored = read_readable::<Rewritten>(backend, cipher, &key).await?;
        let stored = stored.into_iter().flat_map(|stored| stored.rewrites);
        reencrypted.extend(stored.filter(|rewrite| deletes.iter().any(|delete| delete.may_be_for(&rewrite.name))));
    }
    let mut by_collection = HashMap::<&str, Vec<&OwedDelete>>::new();
    for delete in deletes {
        by_collection.entry(&delete.collection).or_default().push(delete);
    }
    let mut made = HashSet::new();
    for (collection, deletes) in by_collection {
        let collection = Collection::new_owned(collection.trim_end_matches('/').to_string());
        let names: HashSet<&str> = deletes.iter().map(|delete| delete.name.as_str()).collect();
        let state = read_readable::<SchemaState>(backend, cipher, &state_key(&collection)).await?;
        let mut migrated = state.map(in_cursor).unwrap_or_default();
        migrated.retain(|rewrite| names.contains(rewrite.name.as_str()));
        for key in migration_records(backend, &collection).await? {
            let stored = read_readable::<Rewritten>(backend, cipher, &key).await?;
            let stored = stored.into_iter().flat_map(|stored| stored.rewrites);
            migrated.extend(stored.filter(|rewrite| names.contains(rewrite.name.as_str())));
        }
        for delete in deletes {
            let migrated = migrated.iter().filter(|rewrite| rewrite.name == delete.name);
            let reencrypted = reencrypted.iter().filter(|rewrite| delete.may_be_for(&rewrite.name));
            let of_entry = migrated.chain(reencrypted).collect::<Vec<_>>();
            made.extend(
                made_of(of_entry.iter().copied(), &delete.etag)
                    .into_iter()
                    .map(str::to_string),
            );
        }
    }
    Ok(made)
}

async fn read_readable<T: DeserializeOwned>(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Result<Option<T>> {
    let StoredObject::Found { sealed, .. } = read_object(backend, key).await? else {
        return Ok(None);
    };
    match cipher.open(key, &sealed) {
        Ok(plain) => decode_readable(key, &plain),
        Err(_) => Ok(None),
    }
}

fn in_cursor(state: SchemaState) -> Vec<PendingRewrite> {
    let Some(progress) = state.in_progress else {
        return Vec::new();
    };
    progress.pending.into_iter().chain(progress.recent).collect()
}

/// What `rewrites`, all of one entry and in any order, made of `replaced`: more
/// than one object if it was rewritten several times since.
fn made_of<'a>(rewrites: impl IntoIterator<Item = &'a PendingRewrite> + Clone, replaced: &str) -> HashSet<&'a str> {
    let mut made = HashSet::new();
    loop {
        let before = made.len();
        for rewrite in rewrites.clone() {
            if rewrite.old_etag == replaced || made.contains(rewrite.old_sealed.as_str()) {
                made.extend(rewrite.new_sealed.iter().map(String::as_str));
            }
        }
        if made.len() == before {
            return made;
        }
    }
}
