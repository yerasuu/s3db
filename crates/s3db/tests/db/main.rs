//! The new engine, `s3db::db`, through its public surface. What it stores is read here with
//! structures of these tests, from `docs/s3db-commit-log.md` and not from the crate.

mod cached_blocks;
mod checkpoint;
mod checkpoint_faults;
mod commit;
mod commit_faults;
mod commit_processes;
mod copies;
mod deletes;
mod flush;
mod flush_faults;
mod format_bytes;
mod group_commit;
mod large;
mod log;
mod many_rows;
mod open;
mod open_faults;
mod outcomes;
mod read;
mod rotation;
mod sst;
mod store;
mod trim;
mod trim_faults;
mod trim_large;
