//! `{root}/MANIFEST.json`, CAS-controlled — the single source of truth for
//! which SSTables currently make up a [`super::Table`], per
//! `docs/s3db-fulldb-roadmap.md`. Updated the same way every other durable
//! record in this crate is (`crate::payload::put_json`'s CAS loop), single-
//! writer per table, same accepted limitation as everywhere else here: no
//! multi-writer consensus, because that would need a coordinator this crate
//! deliberately doesn't have.
//!
//! One object, so it can't grow past [`MAX_OBJECT_BYTES`] (256 KiB). An entry
//! takes about 200 bytes plus its SSTable's smallest and largest key (one or
//! two bytes per key byte): over a thousand SSTables with short keys, a
//! handful with keys of tens of KiB. A table compacted when
//! [`super::should_compact`] says so only gets there with such keys. At the
//! limit a flush fails before it uploads anything and its rows stay in the
//! table's log; compacting makes room again.

use super::LsmKey;
use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::payload::{MAX_OBJECT_BYTES, get_json, put_json};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

/// Bounded, not infinite: a manifest update racing against another one
/// forever would mean something is fundamentally wrong (two writers on a
/// table meant to have one), not a transient blip worth retrying forever.
const MAX_APPEND_ATTEMPTS: u32 = 10;

/// One flushed SSTable's entry in the manifest -- everything
/// [`super::sstable::open_footer_bytes`]/[`super::sstable::decode_block`]
/// need to fetch and open it without a preliminary round trip just to learn
/// sizes. `level` is recorded from phase 1 on (the roadmap's own manifest
/// shape includes it), but every SSTable this crate produces is `0`:
/// [`super::compactor`] does full, tiered merges (see its module doc for
/// why), never leveled ones, so there's only ever one tier to be in.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub key: String,
    pub min_key: LsmKey,
    pub max_key: LsmKey,
    pub byte_len: u64,
    pub footer_len: u64,
    pub level: u32,
    pub flushed_at_ms: u64,
}

/// Every SSTable currently live for one table. `sstables` is in flush order
/// (oldest first) — a point lookup walks it in reverse so the most recent
/// write for a key is always the one found first.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Manifest {
    pub sstables: Vec<ManifestEntry>,
}

fn manifest_key(root: &str) -> String {
    format!("{root}/MANIFEST.json")
}

/// Reads the current manifest (or an empty default plus `None` if a table
/// has never flushed anything yet — a fresh table isn't an error).
pub(crate) async fn load(backend: &dyn Backend, cipher: &Cipher, root: &str) -> Result<(Manifest, Option<String>)> {
    get_json(backend, &manifest_key(root), cipher).await
}

/// The manifest has no room for one more SSTable. A type of its own so
/// [`super::maintenance::tick`] can tell the one flush failure a compaction
/// may cure from every other.
#[derive(Debug)]
pub(crate) struct ManifestFull(String);

impl std::fmt::Display for ManifestFull {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ManifestFull {}

/// Fails with [`ManifestFull`] if `manifest` is too big to store, saying what
/// to do about it -- [`put_json`] would only say that an object is.
fn ensure_fits(root: &str, manifest: &Manifest) -> Result<()> {
    let key = manifest_key(root);
    let size = rmp_serde::to_vec_named(manifest)
        .with_context(|| format!("serializing {key}"))?
        .len();
    if size <= MAX_OBJECT_BYTES {
        return Ok(());
    }
    let count = manifest.sstables.len();
    // Compacting leaves one SSTable, so it only makes room if there are
    // several besides the one being added.
    let remedy = if count > 2 {
        "compact the table, then flush again"
    } else {
        "the table's keys are too long: each SSTable's smallest and largest one are recorded there"
    };
    Err(anyhow::Error::new(ManifestFull(format!(
        "{key} would take {size} bytes to list {count} SSTable(s), over the {MAX_OBJECT_BYTES}-byte limit for a \
         single object. Nothing was published and no row was lost -- {remedy}"
    ))))
}

/// Errors if [`append`] couldn't add `entry`. Asked before its SSTable is
/// uploaded: afterwards, every retry would leave one more object in the
/// bucket that nothing refers to.
pub(crate) async fn ensure_room_for(
    backend: &dyn Backend,
    cipher: &Cipher,
    root: &str,
    entry: &ManifestEntry,
) -> Result<()> {
    let (mut manifest, _) = load(backend, cipher, root).await?;
    manifest.sstables.push(entry.clone());
    ensure_fits(root, &manifest)
}

/// Adds `entry` to the manifest, retrying its own read-modify-write CAS
/// loop on conflict (bounded, see [`MAX_APPEND_ATTEMPTS`]) -- one
/// [`super::Table`] is the only writer this is meant to support, so a
/// conflict here means a concurrent flush from *this same* process (or a
/// misconfigured second writer), not a race this crate is trying to make
/// safe across genuinely independent writers.
pub(crate) async fn append(backend: &dyn Backend, cipher: &Cipher, root: &str, entry: ManifestEntry) -> Result<()> {
    for _ in 0..MAX_APPEND_ATTEMPTS {
        let (mut manifest, etag) = load(backend, cipher, root).await?;
        manifest.sstables.push(entry.clone());
        ensure_fits(root, &manifest)?;
        match put_json(backend, &manifest_key(root), &manifest, etag.as_deref(), cipher).await? {
            Cas::Ok => return Ok(()),
            Cas::Conflict => continue,
        }
    }
    bail!("couldn't update the manifest at {root} after {MAX_APPEND_ATTEMPTS} attempts (high contention)")
}

/// Replaces the whole `sstables` list in one CAS write -- the compactor's
/// primitive (phase 3): swap out however many old SSTables for the merged
/// replacement (or for nothing, if compaction found the table entirely
/// tombstoned away), atomically, with a single expected-etag check against
/// whatever [`load`] the caller already did before merging. A single
/// attempt, not a retry loop like [`append`] -- the compactor's own caller
/// decides what a conflict here means (something else changed the manifest
/// mid-compaction) rather than this function silently retrying over a
/// merge result that might no longer reflect the current manifest at all.
pub(crate) async fn replace(
    backend: &dyn Backend,
    cipher: &Cipher,
    root: &str,
    sstables: Vec<ManifestEntry>,
    expected_etag: Option<&str>,
) -> Result<Cas> {
    let manifest = Manifest { sstables };
    ensure_fits(root, &manifest)?;
    put_json(backend, &manifest_key(root), &manifest, expected_etag, cipher).await
}

#[cfg(test)]
#[path = "../../tests/unit/lsm/manifest.rs"]
mod tests;
