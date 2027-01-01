//! Transactions through the public surface, on a backend where single calls
//! can be made to fail or stall: what a retry, a sweep and a slow attempt may
//! and may not do to data that is already committed.

use s3db::LocalBackend;

/// `not_over_ballots!(why, test)`: see `surface/main.rs`.
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}

#[path = "transactions/cases.rs"]
mod cases;
