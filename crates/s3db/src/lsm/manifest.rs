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
//! two bytes per key byte): over a thousand SSTables with short keys, about
//! fifteen with the longest ones a put takes (4 KiB). Longer keys, which older
//! versions accepted, are recorded shortened (see [`ManifestEntry::min_key`]),
//! so they can't fill it on their own. At the limit a flush fails before it uploads anything and its rows stay in the table's
//! log; compacting makes room again. A table opened with
//! [`super::Acknowledge::InBucket`] gets there soonest: each write that no other shares
//! a flush with is an entry.
//!
//! An SSTable is uploaded only *after* loading the manifest that is going to
//! list it, and gets listed by a CAS against that same version or not at all
//! (`replace` never reloads and retries). So once the manifest has changed,
//! no object uploaded before the change and missing from it can ever become
//! live -- which is what lets [`super::compactor`] delete such orphans without
//! knowing whether whoever uploaded them is still running. The one exception is a
//! compaction, which may list what it merged in a later version than it loaded: only while
//! that one still lists all the SSTables it merged, which no other compaction leaves there.
//!
//! It is also what shuts out an earlier writer. Opening a table to write stores the
//! new writer's generation here before it acknowledges anything ([`Generation::writer`]),
//! and every flush and compaction of a table is a CAS against a manifest whose writer it
//! checked ([`ensure_not_replaced`]). So whatever an earlier one has under way when the
//! table changes hands either landed before, under all the rows of the new one, or fails.
//! No clock takes part in that.
//!
//! What it lists gets read as rows of the table and deleted once merged, so
//! `load`, the only way to read one, refuses keys that aren't this table's.

use super::LsmKey;
use super::secondary_index::prefix_successor;
use super::sstable;
use super::table::MAX_KEY_BYTES;
use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::payload::{MAX_OBJECT_BYTES, get_cached_record, put_json};
use crate::record_format::RecordFormat;
use crate::spool::without_replay;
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
    /// No key in the SSTable sorts before this. It is the smallest one itself,
    /// unless that is over 4 KiB: then a shorter key that sorts before it.
    pub min_key: LsmKey,
    /// The same for the largest: no key in the SSTable sorts after this.
    pub max_key: LsmKey,
    pub byte_len: u64,
    pub footer_len: u64,
    pub level: u32,
    pub flushed_at_ms: u64,
}

/// How far a table has got: what its manifest says of the last flush, and what
/// a [`super::wal::Wal`] says of the flush the rows after it follow.
///
/// A log replays as the newest data there is, so it must not outlive a flush it
/// had no part in. The default is a table that never flushed, or not since
/// before this was recorded.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Generation {
    /// Grows with every flush, so of two manifests it tells the older one.
    pub flushes: u64,
    /// Drawn for each flush: two writers that start from the same manifest both
    /// count theirs as the next one. All zeros in the default.
    pub flush_id: [u8; 16],
    /// [`super::LeaseRecord::generation`] of whoever wrote it, zero if it
    /// was v0.7.x or older, or had no lease then. In a manifest, the last writer to open
    /// the table, which is the highest there has been, whether it flushed or not.
    pub writer: u64,
}

impl Generation {
    /// The one a flush by `writer` leaves on top of a manifest with `flushes`.
    pub(crate) fn next(flushes: u64, writer: u64) -> Result<Self> {
        let mut flush_id = [0; 16];
        getrandom::fill(&mut flush_id).context("generating a flush id")?;
        Ok(Generation {
            flushes: flushes_after(flushes)?,
            flush_id,
            writer,
        })
    }

    pub(crate) fn is_same_flush(&self, other: &Self) -> bool {
        self.flush_id == other.flush_id
    }
}

/// [`Generation::flushes`] once one more has been made. `u64::MAX` has no
/// successor, so no flush stores it and [`load`] refuses it: only a forged or
/// damaged manifest gets anywhere near.
pub(crate) fn flushes_after(flushes: u64) -> Result<u64> {
    match flushes.checked_add(1).filter(|&next| next < u64::MAX) {
        Some(next) => Ok(next),
        None => crate::error::fail!(
            Corrupt,
            "the manifest is at flush {flushes}, which leaves none after it: no table flushes that often, so the \
             stored one is damaged"
        ),
    }
}

/// Every SSTable currently live for one table. `sstables` is in flush order
/// (oldest first) — a point lookup walks it in reverse so the most recent
/// write for a key is always the one found first.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Manifest {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    pub format: RecordFormat,
    pub sstables: Vec<ManifestEntry>,
    /// Of the last flush, except for its writer. A compaction keeps it: the rows are
    /// the same.
    #[serde(default)]
    pub generation: Generation,
}

pub(super) fn manifest_key(root: &str) -> String {
    format!("{root}/MANIFEST.json")
}

/// Reads the current manifest (or an empty default plus `None` if a table
/// has never flushed anything yet — a fresh table isn't an error).
///
/// Fails on one that lists anything but SSTables of this table. Without
/// encryption anyone who can write to the bucket can store any manifest, and
/// one naming the SSTables of another table would have a compaction of this one
/// take their rows and delete them. The prefix alone doesn't tell: another
/// table's root may be under `{root}/sst/`.
pub(crate) async fn load(backend: &dyn Backend, cipher: &Cipher, root: &str) -> Result<(Manifest, Option<String>)> {
    let key = manifest_key(root);
    let (manifest, etag) = get_cached_record::<Manifest>(backend, &key, cipher).await?;
    if let Some(foreign) = manifest
        .sstables
        .iter()
        .find(|entry| !sstable::is_object_key(root, &entry.key))
    {
        crate::error::fail!(
            Corrupt,
            "{key} lists {:?}, which can't be an SSTable of this table",
            foreign.key
        );
    }
    crate::error::check!(
        Corrupt,
        manifest.generation.flushes < u64::MAX,
        "{key} is at flush {}, which no table gets to: it is damaged",
        manifest.generation.flushes
    );
    Ok((manifest, etag))
}

/// [`load`] for a writer that knows the table has had `flushes` of them: fails on
/// a manifest from before the last one. An earlier one put back still opens, and
/// building on it would drop every row flushed since.
pub(crate) async fn load_since(
    backend: &dyn Backend,
    cipher: &Cipher,
    root: &str,
    flushes: u64,
) -> Result<(Manifest, Option<String>)> {
    let loaded = load(backend, cipher, root).await?;
    if loaded.0.generation.flushes >= flushes {
        return Ok(loaded);
    }
    // A cache may have kept one from before a write that went around it.
    evict(backend, root);
    let loaded = load(backend, cipher, root).await?;
    let found = loaded.0.generation.flushes;
    crate::error::check!(
        Corrupt,
        found >= flushes,
        "{} is an older manifest: it is at flush {found} and this table got to {flushes}. Someone put it back or \
         deleted the newer one -- refusing to lose what was flushed since",
        manifest_key(root)
    );
    Ok(loaded)
}

/// What a [`super::Table`] open to write knows about the manifest it changes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Writer {
    /// How many flushes the table has had, see [`load_since`].
    pub flushes: u64,
    /// Its own [`Generation::writer`].
    pub generation: u64,
}

/// Fails if `manifest` says that another writer opened the table after `writer`. Only
/// means anything if what follows is a [`replace`] of that same manifest.
pub(crate) fn ensure_not_replaced(root: &str, manifest: &Manifest, writer: u64) -> Result<()> {
    crate::error::check!(
        Conflict,
        manifest.generation.writer <= writer,
        "{root}: writer lease lost, another writer has opened this table since -- nothing was published. The rows \
         this one hasn't flushed are still in its log: Table::read_log returns them"
    );
    Ok(())
}

/// Has the next [`load`] ask the bucket, however fresh a cached manifest is.
/// Another process may have compacted since, and then the one in the cache
/// names SSTables that are gone.
pub(crate) fn evict(backend: &dyn Backend, root: &str) {
    backend.evict(&manifest_key(root));
}

/// Replaces every recorded key over the limit with a shorter bound. Applied to
/// the whole list and not only to what is being added, because one entry with
/// such keys, written by an older version, could leave no room for a second.
pub(crate) fn shorten_bounds(sstables: &mut [ManifestEntry]) {
    for entry in sstables {
        entry.min_key.truncate(MAX_KEY_BYTES);
        if entry.max_key.len() > MAX_KEY_BYTES
            // `None` when it starts with that many 0xFF: nothing short sorts
            // after it, so it has to stay whole.
            && let Some(bound) = prefix_successor(&entry.max_key[..MAX_KEY_BYTES])
        {
            entry.max_key = bound;
        }
    }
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
        "the largest key being flushed is too long to be recorded there"
    };
    Err(anyhow::Error::new(ManifestFull(format!(
        "{key} would take {size} bytes to list {count} SSTable(s), over the {MAX_OBJECT_BYTES}-byte limit for a \
         single object. Nothing was published and no row was lost -- {remedy}"
    ))))
}

/// Replaces the whole manifest in one CAS write, against the etag of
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
    mut manifest: Manifest,
    expected_etag: Option<&str>,
) -> Result<Cas> {
    shorten_bounds(&mut manifest.sstables);
    ensure_fits(root, &manifest)?;
    // The rows are still in the log that the next flush publishes. Late, they would show up
    // after a reader, or another writer, was right not to see them.
    without_replay(put_json(backend, &manifest_key(root), &manifest, expected_etag, cipher)).await
}

#[cfg(test)]
#[path = "../../tests/unit/lsm/manifest.rs"]
mod tests;
