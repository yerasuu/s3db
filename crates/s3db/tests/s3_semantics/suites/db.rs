//! The modules of `tests/db` over ballots.

use super::LocalBackend;

#[path = "../../db/adopt.rs"]
mod adopt;
#[path = "../../db/adopt_faults.rs"]
mod adopt_faults;
#[path = "../../db/blocked_pool.rs"]
mod blocked_pool;
#[path = "../../db/bucket.rs"]
mod bucket;
#[path = "../../db/busy.rs"]
mod busy;
#[path = "../../db/cached_blocks.rs"]
mod cached_blocks;
#[path = "../../db/checker.rs"]
mod checker;
#[path = "../../db/checkpoint.rs"]
mod checkpoint;
#[path = "../../db/checkpoint_faults.rs"]
mod checkpoint_faults;
#[path = "../../db/commit.rs"]
mod commit;
#[path = "../../db/commit_faults.rs"]
mod commit_faults;
#[path = "../../db/commit_processes.rs"]
mod commit_processes;
#[path = "../../db/copies.rs"]
mod copies;
#[path = "../../db/damaged_checkpoints.rs"]
mod damaged_checkpoints;
#[path = "../../db/death_matrix.rs"]
mod death_matrix;
#[path = "../../db/deletes.rs"]
mod deletes;
#[path = "../../db/destroy.rs"]
mod destroy;
#[path = "../../db/destroy_faults.rs"]
mod destroy_faults;
#[path = "../../db/flush.rs"]
mod flush;
#[path = "../../db/flush_faults.rs"]
mod flush_faults;
#[path = "../../db/format_bytes.rs"]
mod format_bytes;
#[path = "../../db/group_commit.rs"]
mod group_commit;
#[path = "../../db/history.rs"]
mod history;
#[path = "../../db/idle_runtimes.rs"]
mod idle_runtimes;
#[path = "../../db/key_window.rs"]
mod key_window;
#[path = "../../db/large.rs"]
mod large;
#[path = "../../db/left_halfway.rs"]
mod left_halfway;
#[path = "../../db/log.rs"]
mod log;
#[path = "../../db/many_rows.rs"]
mod many_rows;
#[path = "../../db/open.rs"]
mod open;
#[path = "../../db/open_faults.rs"]
mod open_faults;
#[path = "../../db/outcomes.rs"]
mod outcomes;
#[path = "../../db/outside_runtime.rs"]
mod outside_runtime;
#[path = "../../db/read.rs"]
mod read;
#[path = "../../db/read_ahead.rs"]
mod read_ahead;
#[path = "../../db/retention.rs"]
mod retention;
#[path = "../../db/rotation.rs"]
mod rotation;
#[path = "../../db/spare.rs"]
mod spare;
#[path = "../../db/sst.rs"]
mod sst;
#[path = "../../db/stalls.rs"]
mod stalls;
#[path = "../../db/store.rs"]
mod store;
#[path = "../../db/sweeps.rs"]
mod sweeps;
#[path = "../../db/trim.rs"]
mod trim;
#[path = "../../db/trim_blocks.rs"]
mod trim_blocks;
#[path = "../../db/trim_faults.rs"]
mod trim_faults;
#[path = "../../db/trim_large.rs"]
mod trim_large;
#[path = "../../db/unencrypted.rs"]
mod unencrypted;
#[path = "../../db/unflushed.rs"]
mod unflushed;
