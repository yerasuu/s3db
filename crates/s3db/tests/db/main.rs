//! The new engine, `s3db::db`, through its public surface. What it stores is read here with
//! structures of these tests, from `docs/s3db-commit-log.md` and not from the crate.

#[allow(unused_imports)] // the local engine that the modules are written against
use s3db::LocalBackend;

/// `not_over_ballots!(why, test)`: a test that says something of the local engine, or of what ballots can't do yet. It
/// runs here, and is ignored where these modules are mounted over ballots.
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}

mod adopt;
mod adopt_faults;
mod blocked_pool;
mod bucket;
mod busy;
mod cached_blocks;
mod checker;
mod checkpoint;
mod checkpoint_faults;
mod clock;
mod commit;
mod commit_faults;
mod commit_processes;
mod copies;
mod damaged_checkpoints;
mod death_matrix;
mod deletes;
mod destroy;
mod destroy_faults;
mod flush;
mod flush_faults;
mod format_bytes;
mod group_commit;
mod history;
mod idle_runtimes;
mod key_window;
mod large;
mod left_halfway;
mod log;
mod many_rows;
mod open;
mod open_faults;
mod outcomes;
mod outside_runtime;
mod read;
mod read_ahead;
mod retention;
mod rotation;
mod spare;
mod sst;
mod stalls;
mod store;
mod sweeps;
mod trim;
mod trim_blocks;
mod trim_faults;
mod trim_large;
mod unencrypted;
mod unflushed;
