//! The new engine, `s3db::db`, through its public surface. What it stores is read here with
//! structures of these tests, from `docs/s3db-commit-log.md` and not from the crate.

mod open;
mod open_faults;
mod rotation;
mod store;
