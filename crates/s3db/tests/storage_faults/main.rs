//! What the layers above `Backend` keep, lose or report when one storage
//! request fails or another writer lands in the middle of an operation.

#[allow(unused_imports)] // the local engine that the modules are written against
use s3db::LocalBackend;

/// `not_over_ballots!(why, test)`: a test that says something of the local engine, or of what ballots can't do yet. It
/// runs here, and is ignored where these modules are mounted over ballots.
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}

mod backed_up_times;
mod blob;
mod blob_generation;
mod claims;
mod coalescer;
mod collection_delete;
mod deleted_history;
mod error_kinds;
mod exhaustion;
mod faulty;
mod forged_txn_ids;
mod fresh_reads;
mod gc_race;
mod gc_refused;
mod get_many;
mod history;
mod history_newer;
mod history_undated;
mod listings;
mod migrate_deletes;
mod migrate_runners;
mod move_times;
mod names;
mod prune_counts;
mod reencrypt;
mod release;
mod request_cache;
mod restore_times;
mod retried_deletes;
mod rewrite_records;
mod sharded_index;
mod snapshots;
mod spool_replay;
mod tombstone_forgets;
mod tombstone_marks;
mod tombstone_newer;
mod tombstone_races;
mod tombstones;
mod ttl;
mod ttl_markers;
mod two_times;
mod uncached;
mod update_existing;
mod update_locks;
