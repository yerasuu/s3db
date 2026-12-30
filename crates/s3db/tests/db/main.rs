//! The new engine, `s3db::db`, through its public surface. What it stores is read here with
//! structures of these tests, from `docs/s3db-commit-log.md` and not from the crate.

mod blocked_pool;
mod bucket;
mod cached_blocks;
mod checker;
mod checkpoint;
mod checkpoint_faults;
mod clock;
mod commit;
mod commit_faults;
mod commit_processes;
mod copies;
mod death_matrix;
mod deletes;
mod destroy;
mod destroy_faults;
mod flush;
mod flush_faults;
mod format_bytes;
mod group_commit;
mod history;
mod large;
mod log;
mod many_rows;
mod open;
mod open_faults;
mod outcomes;
mod read;
mod rotation;
mod sst;
mod stalls;
mod store;
mod sweeps;
mod trim;
mod trim_faults;
mod trim_large;
