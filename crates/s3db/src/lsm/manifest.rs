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
//!
//! An SSTable is uploaded only *after* loading the manifest that is going to
//! list it, and gets listed by a CAS against that same version or not at all
//! (`replace` never reloads and retries). So once the manifest has changed,
//! no object uploaded before the change and missing from it can ever become
//! live -- which is what lets [`super::compactor`] delete such orphans without
//! knowing whether whoever uploaded them is still running.

use super::LsmKey;
use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::payload::{MAX_OBJECT_BYTES, get_json, put_json};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

/// One flushed SSTable's entry in the manifest -- everything
/// `super::sstable::open_footer_bytes`/`super::sstable::decode_block`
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

/// Has the next [`load`] ask the bucket, however fresh a cached manifest is.
/// Another process may have compacted since, and then the one in the cache
/// names SSTables that are gone.
pub(crate) fn evict(backend: &dyn Backend, root: &str) {
    backend.evict(&manifest_key(root));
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
///
/// [`replace`] checks it too; asking before uploading the SSTable matters
/// because afterwards every retry would leave one more object in the bucket
/// that nothing refers to.
pub(crate) fn ensure_fits(root: &str, manifest: &Manifest) -> Result<()> {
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

/// Replaces the whole `sstables` list in one CAS write, against the etag of
/// whatever [`load`] the caller did before uploading anything: a flush adds
/// its SSTable to the end, the compactor swaps however many there were for the
/// merged one (or for nothing, if the table turned out entirely tombstoned
/// away). A single attempt, because on a conflict the caller has to start over
/// from a new load: a merge no longer reflects the manifest, and any object
/// already uploaded may be deleted as an orphan (see the module doc).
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
