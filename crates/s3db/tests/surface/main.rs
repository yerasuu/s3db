//! Tests that need nothing but what the crates export, one module per source
//! module they cover.

#[allow(deprecated)] // exercises both engines deliberately (as_atomic differs between them)
mod atomic;
mod backup;
mod batch_loader;
mod blob;
mod bootstrap;
mod cache;
mod coalescer;
mod collection;
mod common;
mod gc;
mod health;
#[allow(deprecated)] // test_backend_and_cipher_with is parameterized over both engines
mod index;
mod key_rotation;
#[allow(deprecated)] // deliberately tests both engines side by side
mod local;
#[allow(deprecated)] // FilesBackend's own dedicated tests
mod local_files;
mod local_redb_backend;
mod lsm_compactor;
mod lsm_lease;
mod lsm_location;
mod lsm_memtable;
mod lsm_secondary_index;
mod lsm_sstable;
mod lsm_table;
mod lsm_value;
mod lsm_wal;
mod maintenance;
mod metrics;
mod migrate;
mod multi_index;
mod ordinal;
mod payload;
mod request_cache;
mod resilience;
mod s3;
mod sharded_index;
mod snapshot;
mod spool;
mod ttl;
#[allow(deprecated)] // as_atomic differs between the two local engines
mod txn;
#[allow(deprecated)] // runs every batch on both local engines
mod txn_update;
