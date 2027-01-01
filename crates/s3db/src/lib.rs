//! `s3db`: a typed database over S3-compatible object storage (S3, R2, or a
//! plain local directory), encrypted by default, CAS-consistent. A
//! `Backend`, a passphrase, and typed values in and out is the whole
//! surface.
//!
//! Only object bodies are encrypted. Object names, indexed values, members,
//! sizes and times are visible to the storage provider, so don't put in a name
//! or an indexed field anything it must not see. [`Segment::Hashed`] keeps the
//! indexed values out of the names; [`index_hash`] says what it leaves visible.
//!
//! Passphrases are not Unicode-normalised: normalise non-ASCII ones (NFC or
//! NFKC) before passing them, or the same text may derive another key. With
//! AES-256-GCM, the limit of 2^32 seals per key is counted per process, not
//! per bucket (see [`cipher::Cipher::seed_nonces_issued`]). The wiki page
//! [encryption and key rotation](https://github.com/yerasuu/s3db/blob/v0.8.0/docs/wiki/encryption-and-key-rotation.md)
//! details both, and what each object key shows.
//!
//! [`backend::Backend`] is the storage abstraction every driver implements;
//! [`cipher::Cipher`]/[`bootstrap`] handle encryption at rest (on unless
//! [`cipher::EncryptionMode::Disabled`] is chosen); [`payload`] is the raw encrypted-object primitive everything else
//! builds on (MessagePack on the wire, see [`cipher::CompressionStrategy`]
//! for the optional compression underneath).
//!
//! One entry format, transparent backend: every layer above `Backend`
//! ([`payload`], [`collection::Collection`]/[`collection::Singleton`],
//! [`index::SecondaryIndex`], [`txn::run`], [`request_cache::RequestCache`])
//! codes only against `&dyn Backend` — get/put_cas/delete/list_prefix (plus
//! put_stream/get_stream with the `streaming` feature), same CAS-etag semantics
//! from every driver. None of
//! it ever touches a provider SDK, a key format, or a request shape
//! directly, so swapping drivers ([`build_backend`]) changes nothing above
//! this line.

// Durability and privacy rest on what Linux does: syncing directories, `flock` beside byte-range
// locks, owner-only modes and procfs. Elsewhere none of it has been checked, and a silent stand-in
// would lose data, so the build stops instead.
#[cfg(not(target_os = "linux"))]
compile_error!("s3db supports Linux only: no other target_os can be built");

pub mod arbitration;
pub mod atomic;
pub mod backend;
pub mod backup;
pub mod batch_loader;
pub mod blob;
mod blocking;
pub mod bootstrap;
pub mod cache;
mod capped;
pub mod cipher;
mod clock;
pub mod clock_skew;
pub mod coalescer;
pub mod collection;
pub mod compat;
mod conditional_deletes;
pub mod config;
mod creation_times;
pub mod db;
mod decode_error;
mod doubt;
mod durable_dir;
pub mod encryption_conf;
pub mod entity;
pub mod error;
mod fingerprint;
mod gathered;
pub mod gc;
pub mod hashed_copy;
pub mod health;
mod hidden_entries;
mod history_times;
pub mod index;
pub mod index_hash;
pub mod key_rotation;
mod landing;
pub mod lsm;
pub mod maintenance;
pub mod metrics;
pub mod migrate;
mod msgpack;
pub mod multi_index;
mod naming;
mod nesting;
pub mod ordinal;
pub mod payload;
mod permits;
mod pulse;
mod queued_at;
pub mod range;
mod record_format;
mod record_keys;
mod redact;
mod redb_file;
mod reindex;
pub mod request_cache;
pub mod resilience;
#[cfg(feature = "rest")]
pub mod rest;
mod serde_duration;
mod shard;
pub mod sharded_index;
pub mod snapshot;
pub mod spool;
mod store_clock;
mod tombstones;
pub mod ttl;
pub mod txn;
pub mod txn_update;
mod typed_value;

mod local;
mod s3;

pub use atomic::{AtomicBackend, BatchOp, BatchOutcome, PointerPut, RowPut, put_with_index};
pub use backend::{Backend, Cas, DeleteOutcome, ListPage, build_backend};
pub use backup::{BackupConsistency, BackupKind, BackupManifest, RestorePhase, RestoreProgress, RestoreReport};
pub use batch_loader::{BatchLoader, MemoryBudget};
pub use blob::{Blob, BlobManifest, DEFAULT_MAX_BLOB_BYTES, DEFAULT_PART_BYTES, MIN_ORPHAN_PART_AGE};
pub use cache::{CacheBacking, CacheConfig, CachedBackend, TypedCache, TypedRead};
pub use capped::Capped;
pub use cipher::{Cipher, CipherAlgorithm, CompressionStrategy, EncryptionMode};
pub use clock_skew::{ClockStatus, ClockVerdict};
pub use coalescer::WriteCoalescer;
pub use collection::{
    Collection, KeyEntropy, MAX_UPDATE_ATTEMPTS, PurgeState, Singleton, Tombstone, Update, cas_backoff,
};
pub use config::{Arbitration, BackendConfig, LocalEngine, LocalParams, R2Params, S3Params};
pub use error::{ErrorKind, UnreadableObject};
pub use fingerprint::BucketFingerprint;
pub use gc::{GcConfig, GcReport};
pub use hashed_copy::{HashedCopyReport, RehashReport, UnhashedClearReport};
pub use health::HealthProbe;
pub use hidden_entries::{EntryAtRisk, HiddenEntriesReport};
pub use index::{IndexKey, SecondaryIndex, Segment};
pub use index_hash::{INDEX_HASH_KEY, IndexHasher};
pub use key_rotation::{KeyRing, KeyUsageReport, ReencryptReport, SkipReason};
pub use lsm::{
    Acknowledge, BackendRegistry, ColumnDef, ColumnStats, CompactionReport, DEFAULT_BACKEND_ID, FlushedSSTable,
    LogContents, LogGap, LsmKey, LsmMaintenanceConfig, LsmMaintenanceReport, MemValue, Predicate, SalvagedLog, Schema,
    SecondaryLsmIndex, Table, TableConfig, TableLocation, Value, ValueKind, WriterAccess, WriterLease, compact,
    should_compact,
};
pub use maintenance::{MaintenanceReport, MaintenanceScanner};
pub use metrics::{InMemoryMetrics, MetricsRecorder, NoopMetrics, SharedMetrics};
pub use migrate::{AppliedMigration, InProgress, MigrationReport, PendingRewrite, Rewrite, SchemaState};
pub use multi_index::MultiIndex;
pub use payload::{
    MAX_OBJECT_BYTES, PrefixUsage, SweepReport, count_prefix, delete_object, delete_object_cas, delete_prefix,
    get_json, get_json_uncached, list_all_keys, object_exists, put_json,
};
pub use range::RangeBackend;
pub use record_format::RecordFormat;
pub use reindex::{ReindexConflict, ReindexReport};
pub use request_cache::RequestCache;
pub use resilience::{
    CircuitBreakerConfig, MeteredBackend, ResilienceConfig, ResilientBackend, RetryBackend, ThrottledBackend,
    build_resilient_backend,
};
pub use sharded_index::ShardedIndex;
pub use snapshot::{ReadSnapshot, SnapshotLease};
pub use spool::{RecoveryReport, SpooledBackend};
pub use ttl::{ExpiryConfig, ExpiryFailure, ExpiryReport};
pub use txn_update::{UpdateOp, UpdateRecoveryReport, UpdateReport, UpdateState, recover_stale_updates, run_update};

pub use entity::Entity;
/// Implements [`trait@Entity`] for a struct, plus a `<Struct>Indexes` trait with
/// the methods of its `#[entity(index)]` fields. One `use s3db::Entity;` imports
/// this macro and the trait.
pub use s3db_macros::Entity;

pub use local::{CounterFailure, CounterReport, FilesBackend, LocalBackend, RedbBackend};
pub use s3::S3Backend;
