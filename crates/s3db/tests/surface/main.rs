//! Tests that need nothing but what the crates export, one module per source
//! module they cover.

#[allow(unused_imports)] // the local engine that the modules are written against
use s3db::LocalBackend;

/// `not_over_ballots!(why, test)`: a test that says something of the local engine, or of what ballots can't do yet. It
/// runs here, and is ignored where these modules are mounted over ballots.
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}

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
mod lsm_secondary_index;
mod lsm_table;
mod lsm_value;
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
