//! The modules of `tests/storage_faults` over ballots.

use super::LocalBackend;

#[path = "../../storage_faults/backed_up_times.rs"]
mod backed_up_times;
#[path = "../../storage_faults/blob.rs"]
mod blob;
#[path = "../../storage_faults/blob_generation.rs"]
mod blob_generation;
#[path = "../../storage_faults/claims.rs"]
mod claims;
#[path = "../../storage_faults/coalescer.rs"]
mod coalescer;
#[path = "../../storage_faults/collection_delete.rs"]
mod collection_delete;
#[path = "../../storage_faults/deleted_history.rs"]
mod deleted_history;
#[path = "../../storage_faults/error_kinds.rs"]
mod error_kinds;
#[path = "../../storage_faults/exhaustion.rs"]
mod exhaustion;
#[path = "../../storage_faults/faulty.rs"]
mod faulty;
#[path = "../../storage_faults/forged_txn_ids.rs"]
mod forged_txn_ids;
#[path = "../../storage_faults/fresh_reads.rs"]
mod fresh_reads;
#[path = "../../storage_faults/gc_race.rs"]
mod gc_race;
#[path = "../../storage_faults/gc_refused.rs"]
mod gc_refused;
#[path = "../../storage_faults/get_many.rs"]
mod get_many;
#[path = "../../storage_faults/history.rs"]
mod history;
#[path = "../../storage_faults/history_newer.rs"]
mod history_newer;
#[path = "../../storage_faults/history_undated.rs"]
mod history_undated;
#[path = "../../storage_faults/listings.rs"]
mod listings;
#[path = "../../storage_faults/migrate_deletes.rs"]
mod migrate_deletes;
#[path = "../../storage_faults/migrate_runners.rs"]
mod migrate_runners;
#[path = "../../storage_faults/names.rs"]
mod names;
#[path = "../../storage_faults/prune_counts.rs"]
mod prune_counts;
#[path = "../../storage_faults/reencrypt.rs"]
mod reencrypt;
#[path = "../../storage_faults/release.rs"]
mod release;
#[path = "../../storage_faults/request_cache.rs"]
mod request_cache;
#[path = "../../storage_faults/restore_times.rs"]
mod restore_times;
#[path = "../../storage_faults/retried_deletes.rs"]
mod retried_deletes;
#[path = "../../storage_faults/rewrite_records.rs"]
mod rewrite_records;
#[path = "../../storage_faults/sharded_index.rs"]
mod sharded_index;
#[path = "../../storage_faults/snapshots.rs"]
mod snapshots;
#[path = "../../storage_faults/spool_replay.rs"]
mod spool_replay;
#[path = "../../storage_faults/tombstone_forgets.rs"]
mod tombstone_forgets;
#[path = "../../storage_faults/tombstone_marks.rs"]
mod tombstone_marks;
#[path = "../../storage_faults/tombstone_newer.rs"]
mod tombstone_newer;
#[path = "../../storage_faults/tombstone_races.rs"]
mod tombstone_races;
#[path = "../../storage_faults/tombstones.rs"]
mod tombstones;
#[path = "../../storage_faults/ttl.rs"]
mod ttl;
#[path = "../../storage_faults/ttl_markers.rs"]
mod ttl_markers;
#[path = "../../storage_faults/two_times.rs"]
mod two_times;
#[path = "../../storage_faults/uncached.rs"]
mod uncached;
#[path = "../../storage_faults/update_existing.rs"]
mod update_existing;
#[path = "../../storage_faults/update_locks.rs"]
mod update_locks;
