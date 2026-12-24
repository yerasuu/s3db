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

use super::{InProgress, PendingRewrite, SchemaState, digest, is_made_by, state_key};
use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::clock::now_ms;
use crate::collection::{Collection, PurgeState, Tombstone};
use crate::payload::{get_json_uncached, list_all_keys, put_json};
use crate::record_format::{RecordFormat, decode_readable};
use anyhow::{Result, bail};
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
const KEEP_MS: u64 = 24 * 3600 * 1000;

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
) -> Result<()> {
    store(backend, cipher, REENCRYPTED_PREFIX, rewrites).await
}

async fn store(backend: &dyn Backend, cipher: &Cipher, prefix: &str, rewrites: Vec<PendingRewrite>) -> Result<()> {
    let rewritten = Rewritten {
        format: RecordFormat::CURRENT,
        rewrites,
    };
    let mut stored_at_ms = now_ms();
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

/// Whether a delete recorded at `deleted_at_ms` may need a record stored at
/// `stored_at_ms`: not one from longer before than [`KEEP_MS`], since the version
/// it is for was still there then.
fn may_need(deleted_at_ms: u64, stored_at_ms: u64) -> bool {
    deleted_at_ms <= stored_at_ms.saturating_add(KEEP_MS)
}

/// The records of `reencrypt` that a delete recorded at `deleted_at_ms` or later
/// may need.
async fn reencrypted_since(backend: &dyn Backend, deleted_at_ms: u64) -> Result<Vec<String>> {
    let mut keys = list_all_keys(backend, REENCRYPTED_PREFIX).await?;
    keys.retain(|key| stored_at_ms(REENCRYPTED_PREFIX, key).is_some_and(|at| may_need(deleted_at_ms, at)));
    Ok(keys)
}

/// Whether `sealed`, stored at `name`, is what migrations and `reencrypt` made of
/// the version `replaced`, which was deleted at `deleted_at_ms`.
pub(crate) async fn is_rewritten_from(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    sealed: &[u8],
    (replaced, deleted_at_ms): (&str, u64),
) -> Result<bool> {
    let current = digest(sealed);
    let (state, _) = get_json_uncached::<SchemaState>(backend, &state_key(collection), cipher).await?;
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
        return Ok(true);
    }
    for key in list_all_keys(backend, &rewrites_prefix(collection)).await? {
        let (stored, _) = get_json_uncached::<Rewritten>(backend, &key, cipher).await?;
        rewrites.extend(stored.rewrites.into_iter().filter(|rewrite| rewrite.name == name));
    }
    if made_of(&rewrites, replaced).contains(current.as_str()) {
        return Ok(true);
    }
    for key in reencrypted_since(backend, deleted_at_ms).await? {
        let (stored, _) = get_json_uncached::<Rewritten>(backend, &key, cipher).await?;
        rewrites.extend(stored.rewrites.into_iter().filter(|rewrite| rewrite.name == entry_key));
    }
    Ok(made_of(&rewrites, replaced).contains(current.as_str()))
}

/// A delete whose tombstone is still pending.
pub(crate) struct OwedDelete {
    /// Its prefix and a `/`.
    pub(crate) collection: String,
    pub(crate) name: String,
    pub(crate) etag: String,
    pub(crate) deleted_at_ms: u64,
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
/// A record that doesn't open is passed over: the caller goes through the whole
/// bucket and reports it on its own.
pub(crate) async fn all_made_of(
    backend: &dyn Backend,
    cipher: &Cipher,
    deletes: &[OwedDelete],
) -> Result<HashSet<String>> {
    let Some(oldest_ms) = deletes.iter().map(|delete| delete.deleted_at_ms).min() else {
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
        for key in list_all_keys(backend, &rewrites_prefix(&collection)).await? {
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
    let (sealed, _) = backend.get_uncached(key).await?;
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

/// Deletes the objects that no delete can need any more. Best-effort: what stays
/// is for the next sweep.
pub(crate) async fn prune(backend: &dyn Backend, cipher: &Cipher, collection: &Collection) {
    if let Err(error) = try_prune(backend, cipher, collection).await {
        tracing::warn!(target: "s3db::migrate", collection = %collection.prefix, cause = %crate::redact::cause(error.as_ref()), "couldn't remove the old records of what migrations rewrote");
    }
}

async fn try_prune(backend: &dyn Backend, cipher: &Cipher, collection: &Collection) -> Result<()> {
    let prefix = rewrites_prefix(collection);
    let now = now_ms();
    let mut old = list_all_keys(backend, &prefix).await?;
    old.retain(|key| stored_at_ms(&prefix, key).is_some_and(|at| is_old(now, at)));
    if old.is_empty() {
        return Ok(());
    }
    // After the listing: whichever delete needs one of these has stored its
    // tombstone by now. Any that is still owed keeps them all, since it may be
    // for something they lead to only together.
    for key in list_all_keys(backend, &format!("{}/.deleted/", collection.prefix)).await? {
        let (tombstone, _) = get_json_uncached::<Tombstone>(backend, &key, cipher).await?;
        // One that names no version is never finished by a sweep.
        if tombstone.purge_state == PurgeState::Pending && tombstone.restore_etag.is_some() {
            return Ok(());
        }
    }
    delete_records(backend, &old).await
}

/// Deletes the records of earlier runs of `reencrypt` that no delete can need any
/// more, given what a listing of the bucket from `listed_at_ms` on has: the oldest
/// delete still owed is from `oldest_owed_ms`. Best-effort: what stays is for the
/// next run.
pub(crate) async fn prune_reencrypted(backend: &dyn Backend, listed_at_ms: u64, oldest_owed_ms: Option<u64>) {
    let pruned = async {
        let mut old = list_all_keys(backend, REENCRYPTED_PREFIX).await?;
        old.retain(|key| {
            stored_at_ms(REENCRYPTED_PREFIX, key)
                .is_some_and(|at| is_old(listed_at_ms, at) && oldest_owed_ms.is_none_or(|owed| !may_need(owed, at)))
        });
        delete_records(backend, &old).await
    };
    if let Err(error) = pruned.await {
        tracing::warn!(target: "s3db::key_rotation", cause = %crate::redact::cause(error.as_ref()), "couldn't remove the old records of what reencrypt rewrote");
    }
}

fn is_old(now_ms: u64, stored_at_ms: u64) -> bool {
    now_ms.saturating_sub(stored_at_ms) > KEEP_MS
}

async fn delete_records(backend: &dyn Backend, keys: &[String]) -> Result<()> {
    if keys.is_empty() {
        return Ok(());
    }
    let outcome = backend.delete_many(keys).await?;
    if outcome.confirmed < outcome.attempted {
        bail!(
            "the backend confirmed {} of {} deletes",
            outcome.confirmed,
            outcome.attempted
        );
    }
    Ok(())
}
