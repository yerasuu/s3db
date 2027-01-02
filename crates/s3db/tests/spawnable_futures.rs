//! The future of every public `async fn` can go into `tokio::spawn`. Nothing in the signature of an `async fn` says so: one
//! borrow kept over an `.await` of its body takes it away, and only the caller's build fails.

#![allow(deprecated)]

use anyhow::Result;
use s3db::backup;
use s3db::db::{Database, Snapshot};
use s3db::migrate::{self, Rewrite};
use s3db::*;
use s3db_crypto::blocking;
use std::collections::BTreeMap;
use std::future::{Future, Ready};
use std::io;
use std::path::{Path, PathBuf};
use tokio::fs::File;

/// What `tokio::spawn` asks for.
fn spawns<F: Future<Output: Send> + Send + 'static>(_: impl FnOnce() -> F) {}

/// Stands for an argument: nothing here runs.
fn any<T>() -> T {
    unreachable!()
}

/// Awaits each call inside another future, as an application does. That asks for more than the future of the call being
/// `Send`: there the compiler forgets how long each borrow lasts, and it has to be `Send` for any.
macro_rules! assert_spawnable {
    ($call:expr) => {
        spawns(|| async move { $call.await })
    };
}

#[test]
fn crypto() {
    // s3db-crypto/src/blocking.rs
    assert_spawnable!(blocking::run::<String>(any::<fn() -> String>()));
    assert_spawnable!(blocking::run_io::<String>(any::<fn() -> io::Result<String>>()));
    assert_spawnable!(blocking::on_path::<String>(
        any(),
        any::<fn(PathBuf) -> io::Result<String>>()
    ));
    assert_spawnable!(blocking::read_up_to(any(), any()));
    // s3db-crypto/src/blocking/files.rs
    assert_spawnable!(blocking::read_part(any(), any()));
    assert_spawnable!(blocking::open_source(any()));
    // s3db-crypto/src/blocking/nap.rs
    assert_spawnable!(blocking::nap());
    // s3db-crypto/src/blocking/replacement.rs
    assert_spawnable!(blocking::Replacement::begin(any(), any(), any()));
    assert_spawnable!(blocking::Replacement::begin_whole(any(), any()));
    assert_spawnable!(blocking::Replacement::finish(any()));
    // s3db-crypto/src/cipher.rs
    assert_spawnable!(Cipher::reseal_stream(
        any(),
        any(),
        any::<&mut File>(),
        any::<&mut File>()
    ));
    assert_spawnable!(Cipher::seal_stream(any(), any(), any(), any()));
    assert_spawnable!(Cipher::open_stream(any(), any(), any(), any()));
    assert_spawnable!(Cipher::open_stream_to(
        any(),
        any(),
        any::<&mut File>(),
        any::<&mut File>()
    ));
    assert_spawnable!(Cipher::open_stream_verified(
        any(),
        any(),
        any::<&mut File>(),
        any::<&mut File>()
    ));
    assert_spawnable!(Cipher::opens_stream_start(any(), any(), any()));
}

#[test]
fn entries() {
    // s3db/src/atomic.rs
    assert_spawnable!(atomic::put_with_index::<String, String>(any(), any(), any(), any()));
    // s3db/src/batch_loader.rs
    assert_spawnable!(BatchLoader::load_many::<String>(
        any(),
        any(),
        any(),
        any::<Vec<String>>()
    ));
    // s3db/src/blob.rs
    assert_spawnable!(Blob::put(any(), any(), any(), any(), any(), any()));
    assert_spawnable!(Blob::head(any(), any(), any(), any()));
    assert_spawnable!(Blob::get(any(), any(), any(), any()));
    assert_spawnable!(Blob::delete(any(), any(), any(), any()));
    assert_spawnable!(Blob::list_names(any(), any()));
    assert_spawnable!(Blob::sweep_orphan_parts(any(), any(), any(), any(), any()));
    assert_spawnable!(Blob::sweep_all_orphan_parts(any(), any(), any(), any()));
    // s3db/src/coalescer.rs
    assert_spawnable!(WriteCoalescer::write_confirmed(any(), any(), any()));
    // s3db/src/collection.rs
    assert_spawnable!(collection::cas_backoff(any()));
    assert_spawnable!(Collection::get::<String>(any(), any(), any(), any()));
    assert_spawnable!(Collection::get_or_default::<String>(any(), any(), any(), any()));
    assert_spawnable!(Collection::put::<String>(any(), any(), any(), any(), any(), any()));
    assert_spawnable!(Collection::created_at(any(), any(), any(), any()));
    assert_spawnable!(Collection::version_timestamp(any(), any(), any(), any(), any()));
    assert_spawnable!(Collection::delete(any(), any(), any(), any()));
    assert_spawnable!(Collection::delete_without_archive(any(), any(), any(), any()));
    assert_spawnable!(Collection::restore::<String>(any(), any(), any(), any()));
    assert_spawnable!(Collection::list_tombstones(any(), any(), any()));
    assert_spawnable!(Collection::retry_pending_purge(any(), any(), any(), any()));
    assert_spawnable!(Collection::forget_tombstone(any(), any(), any(), any()));
    assert_spawnable!(Collection::forget_history_version(any(), any(), any(), any()));
    assert_spawnable!(Collection::update::<String, _>(
        any(),
        any(),
        any(),
        any(),
        any::<fn(&mut String) -> Result<Update>>()
    ));
    assert_spawnable!(Collection::update_existing::<String, _>(
        any(),
        any(),
        any(),
        any(),
        any::<fn(&mut String) -> Result<Update>>()
    ));
    assert_spawnable!(Collection::list_names(any(), any()));
    assert_spawnable!(Collection::list_names_page(any(), any(), any(), any()));
    assert_spawnable!(Collection::list_deleted_names(any(), any()));
    assert_spawnable!(Collection::forget_deleted_history(any(), any()));
    assert_spawnable!(Collection::list_versions(any(), any(), any()));
    assert_spawnable!(Collection::get_version::<String>(any(), any(), any(), any(), any()));
    assert_spawnable!(Collection::get_many::<String>(any(), any(), any(), any(), any()));
    assert_spawnable!(Collection::list_all::<String>(any(), any(), any()));
    assert_spawnable!(Collection::list_all_with_budget::<String>(any(), any(), any(), any()));
    assert_spawnable!(Collection::find_all::<String>(
        any(),
        any(),
        any(),
        any::<fn(&String) -> bool>()
    ));
    assert_spawnable!(Collection::find_all_with_budget::<String>(
        any(),
        any(),
        any(),
        any(),
        any::<fn(&String) -> bool>()
    ));
    assert_spawnable!(Singleton::get::<String>(any(), any(), any()));
    assert_spawnable!(Singleton::put::<String>(any(), any(), any(), any(), any()));
    assert_spawnable!(Singleton::update::<String, _>(
        any(),
        any(),
        any(),
        any::<fn(&mut String) -> Result<Update>>()
    ));
    // s3db/src/local.rs
    assert_spawnable!(LocalBackend::check_counters(any()));
    assert_spawnable!(LocalBackend::repair_counters(any()));
    // s3db/src/local/files.rs
    assert_spawnable!(FilesBackend::etag_floor(any()));
    // s3db/src/local/files/repair.rs
    assert_spawnable!(FilesBackend::check_counters(any()));
    assert_spawnable!(FilesBackend::repair_counters(any()));
    // s3db/src/local/redb_backend.rs
    assert_spawnable!(RedbBackend::bulk_load_fresh(any(), any()));
    assert_spawnable!(RedbBackend::bulk_load_with_etags(any(), any(), any()));
    // s3db/src/local/redb_backend/migration.rs
    assert_spawnable!(RedbBackend::migrate_files(any(), any()));
    // s3db/src/payload.rs
    assert_spawnable!(payload::get_json::<String>(any(), any(), any()));
    assert_spawnable!(payload::get_json_uncached::<String>(any(), any(), any()));
    assert_spawnable!(payload::put_json::<String>(any(), any(), any(), any(), any()));
    assert_spawnable!(payload::delete_object(any(), any()));
    assert_spawnable!(payload::delete_object_cas(any(), any(), any()));
    assert_spawnable!(payload::object_exists(any(), any()));
    assert_spawnable!(payload::list_all_keys(any(), any()));
    assert_spawnable!(payload::delete_prefix(any(), any()));
    assert_spawnable!(payload::count_prefix(any(), any()));
    // s3db/src/snapshot.rs
    assert_spawnable!(ReadSnapshot::open(any(), any(), any()));
    assert_spawnable!(ReadSnapshot::close(any(), any()));
    assert_spawnable!(ReadSnapshot::get::<String>(any(), any(), any(), any(), any()));
    assert_spawnable!(snapshot::forget_unreadable_leases(any(), any(), any()));
    assert_spawnable!(snapshot::list_leases(any(), any()));
    // s3db/src/spool.rs
    assert_spawnable!(SpooledBackend::enqueue(any(), any(), any(), any()));
    assert_spawnable!(SpooledBackend::recover_pending(any()));
    // s3db/src/ttl.rs
    assert_spawnable!(ttl::set_expiry(any(), any(), any(), any(), any()));
    assert_spawnable!(ttl::set_ttl(any(), any(), any(), any(), any()));
    assert_spawnable!(ttl::expiry_of(any(), any(), any(), any()));
    assert_spawnable!(ttl::clear_expiry(any(), any(), any(), any()));
    assert_spawnable!(ttl::expire_due(any(), any(), any(), any(), any()));
    // s3db/src/txn.rs
    assert_spawnable!(txn::run(any(), any(), any()));
    assert_spawnable!(txn::run_with_publisher(any(), any(), any(), any()));
    assert_spawnable!(txn::recover_stale(any(), any(), any()));
    // s3db/src/txn_update.rs
    assert_spawnable!(txn_update::run_update(any(), any(), any()));
    assert_spawnable!(txn_update::recover_stale_updates(any(), any(), any()));
}

#[test]
fn indexes() {
    // s3db/src/hashed_copy.rs
    assert_spawnable!(SecondaryIndex::copy_to_hashed(
        any(),
        any(),
        any(),
        any(),
        any::<&String>()
    ));
    assert_spawnable!(SecondaryIndex::clear_unhashed(
        any(),
        any(),
        any(),
        any(),
        any::<&String>()
    ));
    assert_spawnable!(SecondaryIndex::clear_unhashed_untyped(any(), any(), any(), any()));
    assert_spawnable!(MultiIndex::copy_to_hashed(any(), any(), any(), any(), any::<&String>()));
    assert_spawnable!(MultiIndex::clear_unhashed(any(), any(), any(), any(), any::<&String>()));
    // s3db/src/hashed_copy/rehash.rs
    assert_spawnable!(SecondaryIndex::rehash(any(), any(), any()));
    assert_spawnable!(MultiIndex::rehash(any(), any(), any()));
    // s3db/src/index.rs
    assert_spawnable!(SecondaryIndex::put_raw::<String>(
        any(),
        any(),
        any(),
        any(),
        any(),
        any()
    ));
    assert_spawnable!(SecondaryIndex::resolve::<String>(any(), any(), any(), any()));
    assert_spawnable!(SecondaryIndex::claim_once::<String>(any(), any(), any(), any(), any()));
    assert_spawnable!(SecondaryIndex::claim_best_effort::<String>(
        any(),
        any(),
        any(),
        any(),
        any()
    ));
    assert_spawnable!(SecondaryIndex::claim_self_healing::<String, _, _>(
        any(),
        any(),
        any(),
        any(),
        any(),
        any::<fn(String) -> Ready<Result<bool>>>()
    ));
    assert_spawnable!(SecondaryIndex::release(any(), any(), any()));
    assert_spawnable!(SecondaryIndex::release_if_held_by::<String>(
        any(),
        any(),
        any(),
        any(),
        any()
    ));
    assert_spawnable!(SecondaryIndex::release_if_unused::<String, _, _>(
        any(),
        any(),
        any(),
        any(),
        any(),
        any::<fn() -> Ready<Result<bool>>>()
    ));
    assert_spawnable!(SecondaryIndex::confirm_claim::<String>(
        any(),
        any(),
        any(),
        any(),
        any()
    ));
    assert_spawnable!(SecondaryIndex::reindex::<String, String, Vec<(String, String)>>(
        any(),
        any(),
        any(),
        any(),
        any::<fn(&str, &String) -> Vec<(String, String)>>()
    ));
    assert_spawnable!(SecondaryIndex::claim_once_typed::<String>(
        any(),
        any(),
        any(),
        any::<&String>(),
        any()
    ));
    assert_spawnable!(SecondaryIndex::resolve_typed::<String>(
        any(),
        any(),
        any(),
        any::<&String>()
    ));
    assert_spawnable!(SecondaryIndex::release_typed(any(), any(), any::<&String>()));
    assert_spawnable!(SecondaryIndex::claim_inline::<String, String>(
        any(),
        any(),
        any(),
        any(),
        any(),
        any()
    ));
    assert_spawnable!(SecondaryIndex::resolve_inline::<String, String>(
        any(),
        any(),
        any(),
        any()
    ));
    assert_spawnable!(SecondaryIndex::resolve_range::<String>(
        any(),
        any(),
        any(),
        any(),
        any()
    ));
    // s3db/src/index_hash.rs
    assert_spawnable!(IndexHasher::get_or_create(any(), any()));
    assert_spawnable!(IndexHasher::get_or_create_unchecked(any(), any()));
    assert_spawnable!(IndexHasher::open(any(), any()));
    assert_spawnable!(IndexHasher::ensure_current(any(), any(), any()));
    // s3db/src/index_hash/rehash.rs
    assert_spawnable!(IndexHasher::begin_rehash(any(), any()));
    assert_spawnable!(IndexHasher::rehash_pending(any(), any()));
    assert_spawnable!(IndexHasher::complete_rehash(any(), any(), any()));
    assert_spawnable!(IndexHasher::abandon_rehash(any(), any(), any()));
    // s3db/src/multi_index.rs
    assert_spawnable!(MultiIndex::add::<String>(any(), any(), any(), any(), any(), any()));
    assert_spawnable!(MultiIndex::add_member(any(), any(), any(), any(), any()));
    assert_spawnable!(MultiIndex::reindex::<String, String, Vec<(String, String, String)>>(
        any(),
        any(),
        any(),
        any(),
        any::<fn(&str, &String) -> Vec<(String, String, String)>>()
    ));
    assert_spawnable!(MultiIndex::remove(any(), any(), any(), any()));
    assert_spawnable!(MultiIndex::members(any(), any(), any(), any()));
    assert_spawnable!(MultiIndex::members_unverified(any(), any(), any()));
    assert_spawnable!(MultiIndex::members_with::<String>(any(), any(), any(), any(), any()));
    assert_spawnable!(MultiIndex::count(any(), any(), any(), any()));
    assert_spawnable!(MultiIndex::count_unverified(any(), any(), any()));
    assert_spawnable!(MultiIndex::contains(any(), any(), any(), any(), any()));
    assert_spawnable!(MultiIndex::clear(any(), any(), any()));
    assert_spawnable!(MultiIndex::payload::<String>(any(), any(), any(), any(), any()));
    // s3db/src/sharded_index.rs
    assert_spawnable!(ShardedIndex::claim_once::<String>(any(), any(), any(), any(), any()));
    assert_spawnable!(ShardedIndex::resolve::<String>(any(), any(), any(), any()));
    assert_spawnable!(ShardedIndex::reindex::<String, String, Vec<(String, String)>>(
        any(),
        any(),
        any(),
        any(),
        any::<fn(&str, &String) -> Vec<(String, String)>>()
    ));
    assert_spawnable!(ShardedIndex::release(any(), any(), any(), any()));
    assert_spawnable!(ShardedIndex::rehash(any(), any(), any()));
    assert_spawnable!(ShardedIndex::clear_unhashed(any(), any(), any(), any(), any()));
    assert_spawnable!(ShardedIndex::begin_rebalance(any(), any(), any()));
    assert_spawnable!(ShardedIndex::complete_rebalance(any(), any(), any()));
    assert_spawnable!(ShardedIndex::occupancy(any(), any(), any(), any()));
    assert_spawnable!(ShardedIndex::maybe_rebalance(any(), any(), any(), any(), any()));
}

#[test]
fn upkeep() {
    // s3db/src/arbitration.rs
    assert_spawnable!(arbitration::sweep(any()));
    // s3db/src/backup/blobs.rs
    assert_spawnable!(backup::backup_blobs(any(), any(), any(), any()));
    assert_spawnable!(backup::restore_blobs(any(), any(), any(), any(), any()));
    // s3db/src/backup/create.rs
    assert_spawnable!(backup::backup_collection(any(), any(), any(), any(), any()));
    // s3db/src/backup/delete.rs
    assert_spawnable!(backup::delete_backup(any(), any()));
    // s3db/src/backup/restore.rs
    assert_spawnable!(backup::restore_collection(any(), any(), any(), any(), any()));
    assert_spawnable!(backup::abandon_restore(any(), any(), any()));
    // s3db/src/bootstrap.rs
    assert_spawnable!(bootstrap::get_or_create_cipher(any(), any()));
    assert_spawnable!(bootstrap::get_or_create_cipher_for(any(), any(), any()));
    assert_spawnable!(bootstrap::get_or_create_cipher_with_policy(any(), any(), any(), any()));
    assert_spawnable!(bootstrap::open_cipher(any(), any()));
    assert_spawnable!(bootstrap::open_cipher_with_algorithm(any(), any(), any()));
    assert_spawnable!(bootstrap::bucket_fingerprint(any(), any()));
    assert_spawnable!(bootstrap::open_pinned_cipher(any(), any(), any(), any()));
    assert_spawnable!(bootstrap::change_passphrase(any(), any(), any()));
    assert_spawnable!(bootstrap::migrate_unwrapped_meta(any(), any(), any()));
    // s3db/src/clock_skew.rs
    assert_spawnable!(clock_skew::learn(any()));
    assert_spawnable!(clock_skew::proven_time(any()));
    // s3db/src/clock_skew/repair.rs
    assert_spawnable!(clock_skew::check(any(), any(), any()));
    assert_spawnable!(clock_skew::repair(any(), any(), any()));
    // s3db/src/compat/apply.rs
    assert_spawnable!(compat::apply(any(), any(), any()));
    // s3db/src/compat/check.rs
    assert_spawnable!(compat::check(any(), any(), any()));
    // s3db/src/gc.rs
    assert_spawnable!(gc::sweep(any(), any(), any(), any()));
    // s3db/src/health.rs
    assert_spawnable!(HealthProbe::ready(any()));
    // s3db/src/hidden_entries.rs
    assert_spawnable!(Collection::find_hidden(any(), any(), any(), any()));
    // s3db/src/key_rotation.rs
    assert_spawnable!(key_rotation::get_or_create_keyring(any(), any(), any()));
    assert_spawnable!(key_rotation::get_or_create_keyring_with_policy(
        any(),
        any(),
        any(),
        any()
    ));
    assert_spawnable!(key_rotation::open_pinned_keyring(any(), any(), any(), any()));
    assert_spawnable!(key_rotation::rotate(any(), any(), any()));
    assert_spawnable!(key_rotation::scan_key_usage(any(), any(), any(), any()));
    assert_spawnable!(key_rotation::forget_key(any(), any(), any()));
    assert_spawnable!(key_rotation::forget_key_unchecked(any(), any(), any()));
    // s3db/src/key_rotation/reencrypt.rs
    assert_spawnable!(key_rotation::reencrypt(any(), any(), any()));
    // s3db/src/maintenance.rs
    assert_spawnable!(MaintenanceScanner::run(any(), any(), any(), any()));
    // s3db/src/migrate.rs
    assert_spawnable!(migrate::schema_state(any(), any(), any()));
    assert_spawnable!(migrate::require_max_known_version(any(), any(), any(), any()));
    assert_spawnable!(migrate::baseline(any(), any(), any(), any(), any()));
    assert_spawnable!(migrate::abandon_migration(any(), any(), any(), any()));
    assert_spawnable!(migrate::migrate_entries::<String, String, _>(
        any(),
        any(),
        any(),
        any(),
        any(),
        any::<fn(String) -> Result<Rewrite<String>>>()
    ));
    assert_spawnable!(migrate::migrate_history::<String, String, _>(
        any(),
        any(),
        any(),
        any(),
        any(),
        any::<fn(String) -> Result<Rewrite<String>>>()
    ));
}

#[test]
fn lsm_and_databases() {
    // s3db/src/db/mod.rs
    assert_spawnable!(Database::open_or_create(any(), any(), any(), any(), any()));
    assert_spawnable!(Database::open(any(), any(), any(), any()));
    assert_spawnable!(Database::id_at(any(), any(), any()));
    assert_spawnable!(Database::adopt(any(), any(), any(), any(), any()));
    assert_spawnable!(Database::destroy(any(), any(), any(), any()));
    assert_spawnable!(Database::destroy_leaving_nothing(any(), any(), any(), any()));
    assert_spawnable!(Database::create_table(any(), any(), any()));
    assert_spawnable!(Database::commit(any(), any(), any()));
    assert_spawnable!(Database::flush(any(), any()));
    assert_spawnable!(Database::checkpoint(any()));
    assert_spawnable!(Database::trim(any()));
    assert_spawnable!(Database::settle(any(), any(), any()));
    assert_spawnable!(Database::latest(any()));
    // s3db/src/db/snapshot.rs
    assert_spawnable!(Snapshot::get(any(), any(), any::<&str>()));
    // s3db/src/lsm/compactor.rs
    assert_spawnable!(lsm::compact(any(), any(), any(), any(), any()));
    // s3db/src/lsm/lease.rs
    assert_spawnable!(WriterLease::acquire(any(), any(), any(), any(), any()));
    assert_spawnable!(WriterLease::renew(any(), any(), any()));
    assert_spawnable!(WriterLease::release(any(), any(), any()));
    assert_spawnable!(WriterLease::current(any(), any(), any()));
    // s3db/src/lsm/maintenance.rs
    assert_spawnable!(lsm::tick(any(), any()));
    // s3db/src/lsm/secondary_index.rs
    assert_spawnable!(SecondaryLsmIndex::open(any(), any(), any()));
    assert_spawnable!(SecondaryLsmIndex::open_read_only(any()));
    assert_spawnable!(SecondaryLsmIndex::put(any(), any(), any()));
    assert_spawnable!(SecondaryLsmIndex::delete(any(), any(), any()));
    assert_spawnable!(SecondaryLsmIndex::lookup(any(), any()));
    assert_spawnable!(SecondaryLsmIndex::scan(any(), any(), any()));
    // s3db/src/lsm/table.rs
    assert_spawnable!(Table::open(any(), any(), any()));
    assert_spawnable!(Table::read_log(any()));
    assert_spawnable!(Table::salvage_log(any()));
    assert_spawnable!(Table::open_read_only(any()));
    assert_spawnable!(Table::renew_lease(any()));
    assert_spawnable!(Table::release_lease(any()));
    assert_spawnable!(Table::lease_holder(any()));
    assert_spawnable!(Table::put(any(), any(), any()));
    assert_spawnable!(Table::delete(any(), any()));
    assert_spawnable!(Table::get_unflushed(any(), any()));
    assert_spawnable!(Table::put_typed(any(), any(), any()));
    assert_spawnable!(Table::get_typed(any(), any()));
    assert_spawnable!(Table::get(any(), any()));
    assert_spawnable!(Table::scan(any(), any(), any()));
    assert_spawnable!(Table::scan_typed(any(), any(), any()));
    assert_spawnable!(Table::scan_typed_where(any(), any(), any(), any()));
    assert_spawnable!(Table::is_empty(any()));
    assert_spawnable!(Table::should_flush(any()));
    assert_spawnable!(Table::flush(any()));
    assert_spawnable!(Table::should_compact(any()));
    assert_spawnable!(Table::compact(any()));
    assert_spawnable!(Table::recover_oversized(any(), any()));
}

#[cfg(feature = "rest")]
#[test]
fn rest() {
    assert_spawnable!(s3db::rest::serve(any(), any(), any()));
}

/// A new one has to be added above. They are counted by name, since several types have a `get`.
#[test]
fn no_public_async_fn_is_missing_here() {
    // In private modules, and not exported.
    const PRIVATE: [(&str, &str); 6] = [
        ("blocking/files.rs", "create"),
        ("lsm/wal.rs", "heal_rotating_wal"),
        ("lsm/wal.rs", "append_put"),
        ("lsm/wal.rs", "append_delete"),
        ("lsm/wal.rs", "reset"),
        ("lsm/wal.rs", "rotate"),
    ];
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut declared = BTreeMap::<String, usize>::new();
    let mut dirs = vec![src.clone(), src.join("../../s3db-crypto/src")];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                // The binaries export nothing.
                if path != src.join("bin") {
                    dirs.push(path);
                }
            } else {
                let source = std::fs::read_to_string(&path).unwrap();
                for line in source.lines() {
                    if let Some(rest) = line.trim_start().strip_prefix("pub async fn ") {
                        let name = rest.split(['(', '<']).next().unwrap();
                        let is_private = |(file, private): &(&str, &str)| path.ends_with(file) && *private == name;
                        if !PRIVATE.iter().any(is_private) {
                            *declared.entry(name.to_string()).or_default() += 1;
                        }
                    }
                }
            }
        }
    }
    assert!(declared.len() > 100, "the sources weren't read: {declared:?}");
    let here = include_str!("spawnable_futures.rs");
    let is_short = |(name, count): &(&String, &usize)| {
        let called = |end: &str| here.matches(&format!(":{name}{end}")).count();
        called("(") + called("::<") < **count
    };
    let missing: Vec<_> = declared.iter().filter(is_short).collect();
    assert!(missing.is_empty(), "not checked to be `Send`: {missing:?}");
}
