//! The suites that hold `Backend` and what is built on it to their behaviour, run again over ballots on the fake.
//! Their bodies are where they were: they take `LocalBackend` from the module that has them, which here is
//! [`local_backend::LocalBackend`].
//!
//! Left out: the suites of the local engines' own formats (`surface/local*`) and `db/clock`, which reads the library's
//! sources, have nothing to say about a backend. Nor has `storage_faults/move_times`: all it moves are the records that the `files`
//! engine has to keep at hashed keys.

/// Over ballots it is ignored, with the reason: see `tests/surface/main.rs` for where it runs.
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        #[ignore = $why]
        $test
    };
}

#[path = "suites/local_backend.rs"]
mod local_backend;

pub(crate) use local_backend::LocalBackend;

#[path = "suites/db.rs"]
mod db;
#[path = "../delete_cas/cases.rs"]
mod delete_cas;
#[path = "../retry_in_doubt/cases.rs"]
mod retry_in_doubt;
// Several of them mount the same helper, each for itself, as they do where each is a crate of its own.
#[allow(clippy::duplicate_mod)]
#[path = "suites/root.rs"]
mod root;
#[path = "suites/storage_faults.rs"]
mod storage_faults;
#[path = "suites/surface.rs"]
mod surface;
#[path = "../transactions/cases.rs"]
mod transactions;
