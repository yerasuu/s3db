//! Which entries the migrations of a collection rewrote, for the deletes that
//! find out too late.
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
use std::collections::HashSet;

/// Rewrites per stored object. [`InProgress::recent`] goes along with every save
/// of the cursor, so more of them would make each entry cost more, and with long
/// names also bring that record near [`crate::payload::MAX_OBJECT_BYTES`].
const REWRITES_PER_OBJECT: usize = 50;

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
    let rewritten = Rewritten {
        format: RecordFormat::CURRENT,
        rewrites: std::mem::take(&mut progress.recent),
    };
    let mut stored_at_ms = now_ms();
    // The name is taken by another run that stored its own in this millisecond.
    while put_json(
        backend,
        &format!("{}{stored_at_ms:020}.json", rewrites_prefix(collection)),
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

/// Whether `sealed`, stored at `name`, is what migrations made of the version
/// `replaced`.
pub(crate) async fn is_migrated_from(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    sealed: &[u8],
    replaced: &str,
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
        || made_of(&rewrites, name, replaced).contains(current.as_str())
    {
        return Ok(true);
    }
    for key in list_all_keys(backend, &rewrites_prefix(collection)).await? {
        let (stored, _) = get_json_uncached::<Rewritten>(backend, &key, cipher).await?;
        rewrites.extend(stored.rewrites.into_iter().filter(|rewrite| rewrite.name == name));
    }
    Ok(made_of(&rewrites, name, replaced).contains(current.as_str()))
}

/// The digests of everything that migrations made of the versions that `deletes`
/// are for, by entry name and etag.
///
/// A record that doesn't open is passed over: the caller goes through the whole
/// bucket and reports it on its own.
pub(crate) async fn all_made_of(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    deletes: &[(String, String)],
) -> Result<HashSet<String>> {
    let names: HashSet<&str> = deletes.iter().map(|(name, _)| name.as_str()).collect();
    let state = read_readable::<SchemaState>(backend, cipher, &state_key(collection)).await?;
    let mut rewrites = state.map(in_cursor).unwrap_or_default();
    rewrites.retain(|rewrite| names.contains(rewrite.name.as_str()));
    for key in list_all_keys(backend, &rewrites_prefix(collection)).await? {
        let stored = read_readable::<Rewritten>(backend, cipher, &key).await?;
        let stored = stored.into_iter().flat_map(|stored| stored.rewrites);
        rewrites.extend(stored.filter(|rewrite| names.contains(rewrite.name.as_str())));
    }
    let made = deletes.iter().flat_map(|(name, etag)| made_of(&rewrites, name, etag));
    Ok(made.map(str::to_string).collect())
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

/// What `rewrites`, in any order, made of the version `replaced` of `name`: more
/// than one object if several migrations ran since.
fn made_of<'a>(rewrites: &'a [PendingRewrite], name: &str, replaced: &str) -> HashSet<&'a str> {
    let mut made = HashSet::new();
    loop {
        let before = made.len();
        for rewrite in rewrites.iter().filter(|rewrite| rewrite.name == name) {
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
    let is_old = |key: &String| {
        key.strip_prefix(&prefix)
            .and_then(|rest| rest.strip_suffix(".json"))
            .and_then(|stored_at_ms| stored_at_ms.parse::<u64>().ok())
            .is_some_and(|stored_at_ms| now.saturating_sub(stored_at_ms) > KEEP_MS)
    };
    let mut old = list_all_keys(backend, &prefix).await?;
    old.retain(is_old);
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
    let outcome = backend.delete_many(&old).await?;
    if outcome.confirmed < outcome.attempted {
        bail!(
            "the backend confirmed {} of {} deletes",
            outcome.confirmed,
            outcome.attempted
        );
    }
    Ok(())
}
