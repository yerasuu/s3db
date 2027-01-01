//! The modules of `tests/surface` over ballots.

use super::LocalBackend;

#[allow(deprecated)] // exercises both engines deliberately (as_atomic differs between them)
#[path = "../../surface/atomic.rs"]
mod atomic;
#[path = "../../surface/backup.rs"]
mod backup;
#[path = "../../surface/batch_loader.rs"]
mod batch_loader;
#[path = "../../surface/blob.rs"]
mod blob;
#[path = "../../surface/bootstrap.rs"]
mod bootstrap;
#[path = "../../surface/cache.rs"]
mod cache;
#[path = "../../surface/coalescer.rs"]
mod coalescer;
#[path = "../../surface/collection.rs"]
mod collection;
#[path = "../../surface/common.rs"]
mod common;
#[path = "../../surface/gc.rs"]
mod gc;
#[path = "../../surface/health.rs"]
mod health;
#[allow(deprecated)] // test_backend_and_cipher_with is parameterized over both engines
#[path = "../../surface/index.rs"]
mod index;
#[path = "../../surface/key_rotation.rs"]
mod key_rotation;
#[path = "../../surface/lsm_compactor.rs"]
mod lsm_compactor;
#[path = "../../surface/lsm_lease.rs"]
mod lsm_lease;
#[path = "../../surface/lsm_location.rs"]
mod lsm_location;
#[path = "../../surface/lsm_secondary_index.rs"]
mod lsm_secondary_index;
#[path = "../../surface/lsm_table.rs"]
mod lsm_table;
#[path = "../../surface/lsm_value.rs"]
mod lsm_value;
#[path = "../../surface/maintenance.rs"]
mod maintenance;
#[path = "../../surface/metrics.rs"]
mod metrics;
#[path = "../../surface/migrate.rs"]
mod migrate;
#[path = "../../surface/multi_index.rs"]
mod multi_index;
#[path = "../../surface/ordinal.rs"]
mod ordinal;
#[path = "../../surface/payload.rs"]
mod payload;
#[path = "../../surface/request_cache.rs"]
mod request_cache;
#[path = "../../surface/resilience.rs"]
mod resilience;
#[path = "../../surface/s3.rs"]
mod s3;
#[path = "../../surface/sharded_index.rs"]
mod sharded_index;
#[path = "../../surface/snapshot.rs"]
mod snapshot;
#[path = "../../surface/spool.rs"]
mod spool;
#[path = "../../surface/ttl.rs"]
mod ttl;
#[allow(deprecated)] // as_atomic differs between the two local engines
#[path = "../../surface/txn.rs"]
mod txn;
#[allow(deprecated)] // runs every batch on both local engines
#[path = "../../surface/txn_update.rs"]
mod txn_update;
