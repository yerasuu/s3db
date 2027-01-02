//! The tests at the root of `tests/` over ballots, each file mounted as it is: they name the local engine as
//! `s3db::LocalBackend`, which in this binary is ballots on the fake (see the top of `s3_semantics.rs`). Where one of
//! their tests can't hold there, it says why with `crate::not_over_ballots!`.
//!
//! Mounted elsewhere: `delete_cas`, `retry_in_doubt` and `transactions`, whose cases [`super`] has.
//!
//! Left out, though they name `LocalBackend`:
//! - `counter_repair`, `damaged_counter`, `huge_counter`, `missing_counter`: the version counters of the files engine.
//! - `files_cancel`, `files_keys`, `files_lock_waits`, `files_name_clash`, `files_path_limit`, `files_txn_keys`,
//!   `files_txn_races`, `files_unsynced`, `spool_clash`: what the files engine makes of paths, directories and locks.
//! - `redb_cache_damage`, `redb_processes`, `redb_side_files_memory`: the `redb` engine and its files.
//! - `local_etags`: the etags that the local engines give.
//! - `durable_names`, `unsyncable_dir`, `unsyncable_writes`: syncing of local directories.
//! - `inspect_cli`: a binary that opens a directory as a local bucket.
//! - `commit_memory`, `disk_cache_damage`, `lsm_log_memory`, `lsm_salvage_large`, `spool_large_files`,
//!   `spool_set_aside_many`: they measure the memory or the time of the whole process, which here runs every other test.
//! - `spawnable_futures`: a check at compile time, of functions that only the local engine has among others.
//!
//! The other files don't name it, themselves or through a helper: they bring their own backend or server, need none, or
//! are about the local engines by their own types or configuration.

#[path = "../../backup.rs"]
mod backup;
#[path = "../../backup_long_blob_names.rs"]
mod backup_long_blob_names;
#[path = "../../backup_long_names.rs"]
mod backup_long_names;
#[path = "../../backup_times.rs"]
mod backup_times;
#[path = "../../bootstrap.rs"]
mod bootstrap;
#[path = "../../bucket_identity.rs"]
mod bucket_identity;
#[path = "../../cache_consistency.rs"]
mod cache_consistency;
#[path = "../../cache_evict.rs"]
mod cache_evict;
#[path = "../../created_long_names.rs"]
mod created_long_names;
#[path = "../../decode_error_values.rs"]
mod decode_error_values;
#[path = "../../delete_backup.rs"]
mod delete_backup;
#[path = "../../delete_cas_check.rs"]
mod delete_cas_check;
#[path = "../../empty_object.rs"]
mod empty_object;
#[path = "../../empty_passphrase.rs"]
mod empty_passphrase;
#[path = "../../entity.rs"]
mod entity;
#[path = "../../entity_hashed.rs"]
mod entity_hashed;
#[path = "../../error_kind.rs"]
mod error_kind;
#[path = "../../error_kind_arguments.rs"]
mod error_kind_arguments;
#[path = "../../error_kind_config.rs"]
mod error_kind_config;
#[path = "../../error_kind_damaged.rs"]
mod error_kind_damaged;
#[path = "../../error_kind_lookups.rs"]
mod error_kind_lookups;
#[path = "../../error_kind_lsm.rs"]
mod error_kind_lsm;
#[path = "../../expiry_long_names.rs"]
mod expiry_long_names;
#[path = "../../format_version.rs"]
mod format_version;
#[path = "../../format_version_copies.rs"]
mod format_version_copies;
#[path = "../../gc_history.rs"]
mod gc_history;
#[path = "../../gc_retry.rs"]
mod gc_retry;
#[path = "../../history_long_names.rs"]
mod history_long_names;
#[path = "../../index_clear_rehash.rs"]
mod index_clear_rehash;
#[path = "../../index_hash_in_use.rs"]
mod index_hash_in_use;
#[path = "../../index_hash_rehash.rs"]
mod index_hash_rehash;
#[path = "../../index_hash_secret.rs"]
mod index_hash_secret;
#[path = "../../index_hashed.rs"]
mod index_hashed;
#[path = "../../index_hashed_copy.rs"]
mod index_hashed_copy;
#[path = "../../index_hashed_values.rs"]
mod index_hashed_values;
#[path = "../../index_rehash_moves.rs"]
mod index_rehash_moves;
#[path = "../../index_surface.rs"]
mod index_surface;
#[path = "../../key_rotation.rs"]
mod key_rotation;
#[path = "../../key_rotation_spool.rs"]
mod key_rotation_spool;
#[path = "../../large_compressible_blocks.rs"]
mod large_compressible_blocks;
#[path = "../../late_old_entries.rs"]
mod late_old_entries;
#[path = "../../leftover_bytes.rs"]
mod leftover_bytes;
#[path = "../../log_redaction.rs"]
mod log_redaction;
#[path = "../../lsm_bloom_format.rs"]
mod lsm_bloom_format;
#[path = "../../lsm_compaction.rs"]
mod lsm_compaction;
#[path = "../../lsm_damaged_rotation.rs"]
mod lsm_damaged_rotation;
#[path = "../../lsm_durability.rs"]
mod lsm_durability;
#[path = "../../lsm_generations.rs"]
mod lsm_generations;
#[path = "../../lsm_lease.rs"]
mod lsm_lease;
#[path = "../../lsm_log_count.rs"]
mod lsm_log_count;
#[path = "../../lsm_manifest_keys.rs"]
mod lsm_manifest_keys;
#[path = "../../lsm_oversized_blocks.rs"]
mod lsm_oversized_blocks;
#[path = "../../lsm_read_log.rs"]
mod lsm_read_log;
#[path = "../../lsm_salvage_log.rs"]
mod lsm_salvage_log;
#[path = "../../lsm_scan.rs"]
mod lsm_scan;
#[path = "../../lsm_secondary_index.rs"]
mod lsm_secondary_index;
#[path = "../../lsm_typed.rs"]
mod lsm_typed;
#[path = "../../lsm_unflushed_limit.rs"]
mod lsm_unflushed_limit;
#[path = "../../metrics_labels.rs"]
mod metrics_labels;
#[path = "../../migrate_resume.rs"]
mod migrate_resume;
#[path = "../../name_limits.rs"]
mod name_limits;
#[path = "../../queued_adopted.rs"]
mod queued_adopted;
#[path = "../../queued_history.rs"]
mod queued_history;
#[path = "../../queued_manifest.rs"]
mod queued_manifest;
#[path = "../../queued_migration.rs"]
mod queued_migration;
#[path = "../../queued_only.rs"]
mod queued_only;
#[path = "../../queued_restore.rs"]
mod queued_restore;
#[path = "../../queued_under_prefix.rs"]
mod queued_under_prefix;
#[path = "../../queued_writes.rs"]
mod queued_writes;
#[path = "../../reencrypt.rs"]
mod reencrypt;
#[path = "../../reindex.rs"]
mod reindex;
#[path = "../../removals_given_up.rs"]
mod removals_given_up;
#[path = "../../request_cache.rs"]
mod request_cache;
#[path = "../../rest_surface.rs"]
mod rest_surface;
#[path = "../../restore_meanwhile.rs"]
mod restore_meanwhile;
#[path = "../../reused_etag.rs"]
mod reused_etag;
#[path = "../../sharded_index_hashed.rs"]
mod sharded_index_hashed;
#[path = "../../sharded_index_rebalance.rs"]
mod sharded_index_rebalance;
#[path = "../../snapshot_conflict.rs"]
mod snapshot_conflict;
#[path = "../../snapshot_leases.rs"]
mod snapshot_leases;
#[path = "../../spool.rs"]
mod spool;
#[path = "../../spool_counter.rs"]
mod spool_counter;
#[path = "../../spool_enqueue.rs"]
mod spool_enqueue;
#[path = "../../spool_given_up.rs"]
mod spool_given_up;
#[path = "../../spool_half_made.rs"]
mod spool_half_made;
#[path = "../../spool_old_entries.rs"]
mod spool_old_entries;
#[path = "../../spool_order_log.rs"]
mod spool_order_log;
#[path = "../../stopped_locks.rs"]
mod stopped_locks;
#[path = "../../stream_readers.rs"]
mod stream_readers;
#[path = "../../stream_sources.rs"]
mod stream_sources;
#[path = "../../taken_pool.rs"]
mod taken_pool;
#[path = "../../transaction_types.rs"]
mod transaction_types;
#[path = "../../txn_history.rs"]
mod txn_history;
#[path = "../../txn_overwrites.rs"]
mod txn_overwrites;
#[path = "../../txn_raw_keys.rs"]
mod txn_raw_keys;
#[path = "../../txn_unconditional.rs"]
mod txn_unconditional;
#[path = "../../undecodable.rs"]
mod undecodable;
