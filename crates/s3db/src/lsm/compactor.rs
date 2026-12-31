//! Merges every SSTable a table currently has into one, purging tombstones
//! along the way — `docs/s3db-fulldb-roadmap.md` phase 3, keeping the number
//! of SSTables, and with it read amplification, bounded. Replaces
//! `crate::gc`/`crate::maintenance` for LSM tables, which don't apply here
//! (those sweep [`crate::collection::Collection`] tombstones/orphans, a
//! completely different physical layout).
//!
//! Deliberately the simplest strategy that satisfies the goal: full, tiered
//! compaction, not leveled. Every call merges *all* of a table's SSTables
//! into exactly one (or zero, if every key turned out tombstoned away),
//! never a partial subset. That's what makes dropping tombstones safe
//! without a retention window: a merge that covers the *entire* manifest
//! has nothing older left unmerged that a tombstone could still need to
//! shadow, so any tombstone surviving to the end of the merge can just be
//! dropped. A leveled scheme (merge only the oldest few, keep newer ones
//! untouched) would need to keep expired-but-not-provably-safe tombstones
//! around instead — real, but not something anything here has asked for
//! yet. `ManifestEntry::level` stays `0` for every SSTable this produces
//! as a result: there's only one tier.
//!
//! Not called automatically by [`super::Table`] on any schedule — same
//! "explicit, caller-driven sweep" shape as [`crate::maintenance::MaintenanceScanner`]
//! and [`crate::gc::GcConfig`], not a background task spawned inside this
//! crate. [`should_compact`] is the policy a caller (a periodic maintenance
//! job) checks before calling [`compact`].

use super::memtable::MemValue;
use super::value::Schema;
use super::{LsmKey, manifest, sstable};
use crate::backend::{Backend, Cas, of_size};
use crate::cipher::Cipher;
use crate::clock::now_ms;
use crate::lsm::manifest::{Manifest, ManifestEntry};
use crate::record_format::RecordFormat;
use crate::store_clock::not_ahead;
use anyhow::{Context, Result, bail};
use std::collections::BTreeMap;

/// A table with fewer SSTables than this isn't worth compacting yet — the
/// read amplification a point lookup pays (one footer fetch per candidate
/// SSTable before even reaching the right one) is still small. Not
/// load-bearing precision, just a reasonable default a caller can ignore
/// entirely by calling [`compact`] directly on its own schedule instead.
const DEFAULT_COMPACTION_THRESHOLD: usize = 4;

/// How old an SSTable no manifest lists has to be before a compaction deletes
/// it. A writer running this code doesn't need the wait (see
/// [`super::manifest`]), but up to version 0.6.3 one reloads the manifest and
/// lists an object it uploaded before the change, and it may be flushing the
/// table a newer process compacts. Far longer than such a flush can take.
const ORPHAN_GRACE_MS: u64 = 60 * 60 * 1000;

/// How often a compaction tries to swap the manifest when flushes keep changing it.
/// Each try takes two requests and a flush more than that, so the second nearly always
/// works; the flush is then the one that starts over.
const MAX_SWAP_ATTEMPTS: u32 = 10;

/// `true` once a table has accumulated enough SSTables that compacting is
/// worth the write amplification (rewriting every live row) it costs.
pub fn should_compact(sstable_count: usize) -> bool {
    sstable_count >= DEFAULT_COMPACTION_THRESHOLD
}

/// What one [`compact`] call did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CompactionReport {
    pub sstables_before: usize,
    /// `0` or `1` -- a full merge never produces more than one SSTable. Those that
    /// flushes added while it ran aren't counted.
    pub sstables_after: usize,
    /// Rows read across every merged SSTable, tombstones included --
    /// how much work the compaction actually did, independent of how much
    /// survived it.
    pub rows_read: usize,
    /// Live rows in the merged result, after dropping every tombstone.
    pub rows_after: usize,
}

/// Merges every SSTable currently in `root`'s manifest into one (dropping
/// tombstones, see the module doc), writes it, swaps the manifest over to
/// just that one entry, then best-effort deletes the SSTables it replaced.
///
/// SSTables that a flush adds meanwhile stay as they are, after the merged one: they
/// are newer than all it holds. If another compaction got there first, this one fails
/// with an [`ErrorKind::Conflict`](crate::ErrorKind::Conflict) and changes nothing.
///
/// It also deletes the orphans under `{root}/sst/`: SSTables over an hour old
/// that no manifest lists, left by a flush or a compaction that failed or died
/// between uploading one and listing it, or by a delete that didn't land.
///
/// A no-op (`Ok` with `sstables_after == sstables_before`) if there's fewer
/// than two SSTables to merge -- compacting a single SSTable would rewrite
/// it for no benefit. Orphans wait for the next one that isn't.
pub async fn compact(
    backend: &dyn Backend,
    cipher: &Cipher,
    root: &str,
    schema: Option<&Schema>,
    rows_per_block: usize,
) -> Result<CompactionReport> {
    merge(backend, cipher, root, schema, rows_per_block, None, Purpose::Compact).await
}

/// [`compact`] for a writer, which can tell an older manifest put back (see
/// [`manifest::load_since`]) and has to stop once another one has the table.
pub(super) async fn compact_as(
    backend: &dyn Backend,
    cipher: &Cipher,
    root: &str,
    schema: Option<&Schema>,
    rows_per_block: usize,
    writer: manifest::Writer,
) -> Result<CompactionReport> {
    let purpose = Purpose::Compact;
    merge(backend, cipher, root, schema, rows_per_block, Some(writer), purpose).await
}

/// [`super::Table::recover_oversized`], given what [`compact_as`] is.
pub(super) async fn recover_oversized(
    backend: &dyn Backend,
    cipher: &Cipher,
    root: &str,
    schema: Option<&Schema>,
    rows_per_block: usize,
    writer: manifest::Writer,
    max_block_bytes: usize,
) -> Result<CompactionReport> {
    let purpose = Purpose::Recover { max_block_bytes };
    merge(backend, cipher, root, schema, rows_per_block, Some(writer), purpose).await
}

#[derive(Clone, Copy)]
enum Purpose {
    Compact,
    /// Merge only if some SSTable can't be read without raising the
    /// decompression limit to this, and then even if it is the only one.
    Recover {
        max_block_bytes: usize,
    },
}

async fn merge(
    backend: &dyn Backend,
    cipher: &Cipher,
    root: &str,
    schema: Option<&Schema>,
    rows_per_block: usize,
    writer: Option<manifest::Writer>,
    purpose: Purpose,
) -> Result<CompactionReport> {
    // With a cached one, every compaction would fail on the SSTables another
    // process's compaction deleted, until the cache expired.
    manifest::evict(backend, root);
    let flushes = writer.map_or(0, |writer| writer.flushes);
    let (manifest, etag) = manifest::load_since(backend, cipher, root, flushes).await?;
    if let Some(writer) = writer {
        manifest::ensure_not_replaced(root, &manifest, writer.generation)?;
    }
    let sstables_before = manifest.sstables.len();
    let fewest = match purpose {
        Purpose::Compact => 2,
        Purpose::Recover { .. } => 1,
    };
    if sstables_before < fewest {
        return Ok(CompactionReport {
            sstables_before,
            sstables_after: sstables_before,
            rows_read: 0,
            rows_after: 0,
        });
    }

    // Oldest to newest (manifest order, see its own doc) -- inserting into
    // the same map lets a newer SSTable's entry for a key simply overwrite
    // an older one's, which is exactly the LSM "newest write wins" rule.
    let mut merged: BTreeMap<LsmKey, MemValue> = BTreeMap::new();
    let mut rows_read = 0;
    let mut any_oversized = false;
    for old_entry in &manifest.sstables {
        let (object, object_etag) = of_size(old_entry.byte_len, backend.get(&old_entry.key)).await?;
        if object_etag.is_none() {
            crate::error::fail!(
                Corrupt,
                "manifest at {root} references {}, but it's missing from the backend -- refusing to compact \
                 over a gap instead of silently losing whatever rows it had",
                old_entry.key
            );
        }
        // The last chance to notice: the merge replaces this object.
        crate::error::check!(
            Corrupt,
            object.len() as u64 == old_entry.byte_len,
            "{} is {} bytes long but the manifest at {root} says {} -- refusing to compact a damaged SSTable",
            old_entry.key,
            object.len(),
            old_entry.byte_len
        );
        let rows = match (sstable::read_all(cipher, &old_entry.key, schema, &object), purpose) {
            // The limit is all that differs, so where this works it was the reason.
            (Err(_), Purpose::Recover { max_block_bytes }) => {
                let rows = sstable::read_all_oversized(cipher, &old_entry.key, schema, &object, max_block_bytes)?;
                any_oversized = true;
                rows
            }
            (rows, _) => rows?,
        };
        rows_read += rows.len();
        merged.extend(rows);
    }
    if matches!(purpose, Purpose::Recover { .. }) && !any_oversized {
        return Ok(CompactionReport {
            sstables_before,
            sstables_after: sstables_before,
            rows_read,
            rows_after: 0,
        });
    }

    let live: BTreeMap<LsmKey, MemValue> = merged
        .into_iter()
        .filter(|(_, v)| matches!(v, MemValue::Put(_)))
        .collect();
    let rows_after = live.len();

    let new_sstables = if live.is_empty() {
        Vec::new()
    } else {
        let (new_key, flushed_at_ms) = sstable::new_object_key(root)?;
        let (object, meta) = sstable::build(cipher, &new_key, schema, &live, rows_per_block)?;
        match backend.put_cas(&new_key, object, None).await? {
            Cas::Ok => {}
            Cas::Conflict => bail!("compacted SSTable key collision at {new_key} (should never happen)"),
        }
        vec![ManifestEntry {
            key: new_key,
            min_key: meta.min_key,
            max_key: meta.max_key,
            byte_len: meta.byte_len,
            footer_len: meta.footer_len,
            level: 0,
            flushed_at_ms,
        }]
    };
    let sstables_after = new_sstables.len();
    let merged_away: Vec<String> = manifest.sstables.iter().map(|entry| entry.key.clone()).collect();
    // Listed before the swap on purpose: that is what makes an unlisted object
    // found here impossible to become live (see `manifest`'s module doc). One
    // that shows up later may belong to a flush that saw the new manifest.
    let mut orphans = find_orphans(backend, root, |key| {
        merged_away
            .iter()
            .chain(new_sstables.iter().map(|entry| &entry.key))
            .any(|known| known == key)
    })
    .await;

    let listed = swap(backend, cipher, root, writer, (manifest, etag), &new_sstables).await?;
    // One of a flush that came between that listing and the swap is live.
    orphans.retain(|key| !listed.contains(key));
    let mut unreferenced = merged_away;

    // The compaction is already committed: failing here would tell the caller
    // to retry something that happened, and hide what it did.
    unreferenced.extend(orphans);
    delete_unreferenced(backend, root, &unreferenced).await;

    Ok(CompactionReport {
        sstables_before,
        sstables_after,
        rows_read,
        rows_after,
    })
}

/// Puts `merged` in the manifest in place of the SSTables of `loaded`, which it was
/// made of, and returns the keys it lists then.
///
/// If a flush added others since, they stay behind `merged`, and its object needn't be
/// uploaded again as a flush's has to: only a compaction that swapped the manifest
/// deletes objects, and then the SSTables looked for here are gone from it.
///
/// Without that, a table written all the time could never be compacted: a flush takes
/// four requests, and reading the whole table many more.
async fn swap(
    backend: &dyn Backend,
    cipher: &Cipher,
    root: &str,
    writer: Option<manifest::Writer>,
    loaded: (Manifest, Option<String>),
    merged: &[ManifestEntry],
) -> Result<Vec<String>> {
    let (mut current, mut etag) = loaded;
    let replaced: Vec<String> = current.sstables.iter().map(|entry| entry.key.clone()).collect();
    for _ in 0..MAX_SWAP_ATTEMPTS {
        let since = current.sstables.split_off(replaced.len());
        let compacted = Manifest {
            format: RecordFormat::CURRENT,
            sstables: merged.iter().cloned().chain(since).collect(),
            generation: current.generation,
        };
        let listed = compacted.sstables.iter().map(|entry| entry.key.clone()).collect();
        let swapped = manifest::replace(backend, cipher, root, compacted, etag.as_deref())
            .await
            .context("swapping the manifest to the compacted result")?;
        if swapped == Cas::Ok {
            return Ok(listed);
        }
        manifest::evict(backend, root);
        let flushes = writer.map_or(0, |writer| writer.flushes);
        (current, etag) = manifest::load_since(backend, cipher, root, flushes).await?;
        if let Some(writer) = writer {
            manifest::ensure_not_replaced(root, &current, writer.generation)?;
        }
        let now = current.sstables.iter().map(|entry| &entry.key);
        if !now.take(replaced.len()).eq(&replaced) {
            break;
        }
    }
    // The merged SSTable, if any, is left unreferenced for a later compaction.
    crate::error::fail!(
        Conflict,
        "manifest at {root} changed concurrently during compaction -- retry"
    )
}

/// SSTables under `root` that `is_known` doesn't recognise and are older than
/// [`ORPHAN_GRACE_MS`]. Best-effort: without a listing the compaction still does
/// its job, and the next one looks again. Nor does it need a clock that is right.
async fn find_orphans(backend: &dyn Backend, root: &str, is_known: impl Fn(&String) -> bool) -> Vec<String> {
    let listed = match not_ahead(backend.list_prefix(&sstable::object_prefix(root))).await {
        Ok(listed) => listed,
        Err(error) => {
            tracing::warn!(
                target: "s3db::lsm",
                root,
                cause = %crate::redact::cause(error.as_ref()),
                "a compaction couldn't look for orphaned SSTables"
            );
            return Vec::new();
        }
    };
    // A clock before 1970 makes everything look new, so nothing is deleted.
    let now = now_ms();
    listed
        .into_iter()
        .map(|(key, _size)| key)
        .filter(|key| {
            sstable::uploaded_at_ms(root, key).is_some_and(|at| now.saturating_sub(at) > ORPHAN_GRACE_MS)
                && !is_known(key)
        })
        .collect()
}

/// Best-effort (the contract [`Backend::delete_many`] has everywhere else in
/// this crate): no manifest lists `keys`, so leaving one behind only costs its
/// storage.
async fn delete_unreferenced(backend: &dyn Backend, root: &str, keys: &[String]) {
    match backend.delete_many(keys).await {
        Ok(outcome) if outcome.confirmed >= outcome.attempted => {}
        Ok(outcome) => tracing::warn!(
            target: "s3db::lsm",
            root,
            left_behind = outcome.attempted - outcome.confirmed,
            "a compaction couldn't delete every SSTable it no longer needs"
        ),
        Err(error) => tracing::warn!(
            target: "s3db::lsm",
            root,
            cause = %crate::redact::cause(error.as_ref()),
            "a compaction couldn't delete the SSTables it no longer needs"
        ),
    }
}

#[cfg(test)]
#[path = "../../tests/unit/lsm/compactor.rs"]
mod tests;
