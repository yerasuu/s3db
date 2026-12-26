//! What the layers above `Backend` keep, lose or report when one storage
//! request fails or another writer lands in the middle of an operation.

mod backed_up_times;
mod blob;
mod blob_generation;
mod coalescer;
mod collection_delete;
mod error_kinds;
mod exhaustion;
mod faulty;
mod forged_txn_ids;
mod gc_race;
mod gc_refused;
mod history;
mod history_undated;
mod listings;
mod migrate_deletes;
mod migrate_runners;
mod names;
mod prune_counts;
mod reencrypt;
mod release;
mod request_cache;
mod restore_times;
mod rewrite_records;
mod sharded_index;
mod snapshots;
mod spool_replay;
mod tombstone_forgets;
mod tombstone_marks;
mod tombstone_races;
mod tombstones;
mod ttl;
mod ttl_markers;
mod two_times;
mod uncached;
mod update_locks;
