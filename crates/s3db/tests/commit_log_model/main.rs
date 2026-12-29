//! A model of the commit log of `docs/s3db-commit-log.md`, checked in every state that its
//! processes, the network and crashes can lead to. There is no engine to run yet: this is about the
//! protocol, before it is written.
//!
//! Each scenario is small and looks at one part of it, since what they would do together has too
//! many states. [`Bug`] has the variants that look right and aren't: a model that didn't find what
//! is wrong with them would prove nothing about the rest.

mod database;
mod guarantees;
mod model;
mod store;

use database::ClientRequest;
use model::{Budget, KeyKind, Kind, Scenario};
use stateright::{Checker, HasDiscoveries, Model};
use std::collections::BTreeSet;
use std::time::Instant;

/// One rule of the protocol left out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bug {
    /// The store takes no notice of `If-None-Match`.
    CommitsWithoutCondition,
    TimeoutTakenForFailure,
    /// A transaction whose caller was told that nobody knows still goes on to the next position.
    MovesAfterUnknown,
    NotCheckedAfterLosing,
    BatchCheckedOnlyAgainstTheLog,
    SessionGoesOnAfterFailure,
    OldKeyTakenForNew,
    /// One commit before the window ends.
    KeyForgottenTooSoon,
    /// The key of a client is all it looks at.
    OtherContentTakenForSame,
    /// It compares what the transaction writes, and not what the client asked for.
    FingerprintOfWhatIsWritten,
    /// A repeated request is told that it landed with the first, which is still on its way.
    AnsweredByItsOwnBatch,
    CheckpointWithoutKeys,
    /// It deletes the records instead of leaving something in their place.
    TrimDeletes,
    RemnantWithoutId,
    TrimsBeforeCheckpointIsStored,
    /// Up to the checkpoint, and not just as far as its tables go.
    TrimsWhatIsNotFlushed,
    ReaderSkipsRemnants,
    MissingObjectReadAsEmpty,
    CollectsWithoutCommit,
    /// It deletes what it listed, though a commit in between named some of it.
    CollectsWhatWasNamedSince,
    UploadKeptAcrossTrimmedLog,
    FlushOverAnother,
}

const BLIND: Kind = Kind {
    reads: false,
    is_big: false,
    key: KeyKind::Without,
};
const READS: Kind = Kind { reads: true, ..BLIND };
const BIG: Kind = Kind { is_big: true, ..BLIND };
const KEYED: Kind = Kind {
    key: KeyKind::Own,
    ..BLIND
};
/// Three requests of clients under one key, the last one for something else.
const ASKS: Kind = asks(1);
const READS_AND_ASKS: Kind = Kind { reads: true, ..ASKS };
const ASKS_OTHER: Kind = asks(2);
const NOTHING: Budget = Budget {
    crashes: 0,
    timeouts: 0,
    flushes: 0,
    checkpoints: 0,
    collections: 0,
};

const fn asks(content: u8) -> Kind {
    Kind {
        key: KeyKind::Client(ClientRequest { key: 1, content }),
        ..BLIND
    }
}

/// Three writers for the same positions, with one that dies and one that stops waiting.
fn race() -> Scenario {
    Scenario {
        writers: vec![vec![READS, BLIND], vec![KEYED, READS], vec![BLIND]],
        readers: 1,
        budget: Budget {
            crashes: 1,
            timeouts: 1,
            ..NOTHING
        },
        reaches: vec![
            ("a position is lost", guarantees::lost_a_position),
            ("a repeated attempt had landed", guarantees::sent_again_after_landing),
        ],
        ..Scenario::default()
    }
}

/// Several transactions in each record.
fn batches() -> Scenario {
    Scenario {
        writers: vec![vec![BLIND, READS, BLIND], vec![KEYED, KEYED]],
        readers: 1,
        batch: 2,
        budget: Budget {
            crashes: 1,
            timeouts: 1,
            ..NOTHING
        },
        reaches: vec![
            ("a position is lost", guarantees::lost_a_position),
            ("a repeated attempt had landed", guarantees::sent_again_after_landing),
        ],
        ..Scenario::default()
    }
}

/// The log is trimmed under writers and a reader that may be far behind.
fn trimming() -> Scenario {
    Scenario {
        writers: vec![vec![BLIND, READS], vec![KEYED]],
        maintainers: 1,
        readers: 1,
        budget: Budget {
            crashes: 1,
            timeouts: 1,
            flushes: 1,
            checkpoints: 1,
            ..NOTHING
        },
        reaches: vec![
            ("only the remnant tells", guarantees::only_the_remnant_tells),
            ("the log is trimmed past a writer", guarantees::trimmed_past_a_writer),
        ],
        ..Scenario::default()
    }
}

/// Tables, checkpoints and remnants that take the place of older ones.
fn replacing() -> Scenario {
    Scenario {
        writers: vec![vec![BIG, BLIND]],
        maintainers: 1,
        readers: 1,
        budget: Budget {
            crashes: 1,
            flushes: 2,
            checkpoints: 2,
            ..NOTHING
        },
        reaches: vec![
            ("a snapshot is too old", guarantees::snapshot_too_old),
            ("an old checkpoint comes late", guarantees::old_checkpoint_comes_late),
        ],
        ..Scenario::default()
    }
}

/// Objects are collected while a writer is about to name one.
fn collecting() -> Scenario {
    Scenario {
        writers: vec![vec![BIG], vec![BLIND]],
        maintainers: 1,
        budget: Budget {
            crashes: 1,
            flushes: 1,
            checkpoints: 1,
            collections: 1,
            ..NOTHING
        },
        reaches: vec![
            ("an object is collected first", guarantees::collected_under_a_writer),
            ("the log is trimmed past a writer", guarantees::trimmed_past_a_writer),
        ],
        ..Scenario::default()
    }
}

/// Two processes compact the same rows.
fn compacting() -> Scenario {
    Scenario {
        writers: vec![vec![BLIND, BLIND]],
        maintainers: 2,
        budget: Budget {
            flushes: 2,
            checkpoints: 1,
            collections: 1,
            ..NOTHING
        },
        reaches: vec![("two flush at once", guarantees::two_flushes_at_once)],
        ..Scenario::default()
    }
}

/// Idempotency keys that are forgotten after one commit.
fn forgetting() -> Scenario {
    Scenario {
        writers: vec![vec![KEYED], vec![BLIND, BLIND]],
        maintainers: 1,
        key_window: Some(1),
        budget: Budget {
            crashes: 1,
            timeouts: 1,
            flushes: 1,
            checkpoints: 1,
            ..NOTHING
        },
        reaches: vec![("a repeated attempt had landed", guarantees::sent_again_after_landing)],
        ..Scenario::default()
    }
}

/// A client's request reaches two processes, and a third gets another one with the same key.
fn client_keys() -> Scenario {
    Scenario {
        writers: vec![vec![READS_AND_ASKS], vec![BLIND, ASKS], vec![ASKS_OTHER]],
        key_window: Some(1),
        budget: Budget {
            crashes: 1,
            timeouts: 1,
            ..NOTHING
        },
        reaches: vec![
            ("another process had landed it", guarantees::answered_by_another),
            ("a repeated attempt had landed", guarantees::sent_again_after_landing),
            ("a reused key is refused", guarantees::refused_a_reused_key),
            ("a forgotten key lands again", guarantees::landed_twice),
        ],
        ..Scenario::default()
    }
}

/// One process has the same request twice in its queue, and another a different one with that key.
fn client_keys_in_batches() -> Scenario {
    Scenario {
        writers: vec![vec![ASKS, ASKS], vec![ASKS_OTHER], vec![BLIND]],
        batch: 2,
        budget: Budget {
            crashes: 1,
            timeouts: 1,
            ..NOTHING
        },
        reaches: vec![("a reused key is refused", guarantees::refused_a_reused_key)],
        ..Scenario::default()
    }
}

/// A process that died or fell behind knows of a client's key only from a checkpoint.
fn client_keys_in_checkpoints() -> Scenario {
    Scenario {
        writers: vec![vec![ASKS], vec![BLIND, ASKS], vec![ASKS_OTHER]],
        maintainers: 1,
        key_window: Some(2),
        budget: Budget {
            // It makes a caller ask again as well as a timeout does, which would add six times the states.
            crashes: 1,
            flushes: 1,
            checkpoints: 1,
            ..NOTHING
        },
        reaches: vec![
            ("the log is trimmed past a writer", guarantees::trimmed_past_a_writer),
            ("another process had landed it", guarantees::answered_by_another),
            ("a forgotten key lands again", guarantees::landed_twice),
        ],
        ..Scenario::default()
    }
}

/// All of it at once.
fn everything() -> Scenario {
    Scenario {
        writers: vec![vec![BIG], vec![KEYED]],
        maintainers: 1,
        readers: 1,
        budget: Budget {
            crashes: 1,
            timeouts: 1,
            flushes: 1,
            checkpoints: 1,
            collections: 1,
        },
        reaches: vec![
            ("only the remnant tells", guarantees::only_the_remnant_tells),
            ("an object is collected first", guarantees::collected_under_a_writer),
            ("a snapshot is too old", guarantees::snapshot_too_old),
        ],
        ..Scenario::default()
    }
}

fn threads() -> usize {
    std::thread::available_parallelism().map_or(1, |threads| threads.get().min(4))
}

fn holds(scenario: Scenario) {
    let start = Instant::now();
    let checker = scenario.checker().threads(threads()).spawn_bfs().join();
    println!(
        "{} states, {} steps deep, {:.1?}",
        checker.unique_state_count(),
        checker.max_depth(),
        start.elapsed()
    );
    checker.assert_properties();
}

/// Looks for one guarantee that `bug` breaks, and prints the steps that lead there.
fn breaks(scenario: Scenario, bug: Bug, guarantee: &'static str) {
    let scenario = Scenario {
        bug: Some(bug),
        reaches: Vec::new(),
        ..scenario
    };
    let expected = HasDiscoveries::AllOf(BTreeSet::from([guarantee]));
    let checker = scenario
        .checker()
        .threads(threads())
        .finish_when(expected)
        .spawn_bfs()
        .join();
    let path = checker.discovery(guarantee);
    let steps = path.unwrap_or_else(|| panic!("{bug:?} went unnoticed"));
    println!("{bug:?} in {} states:", checker.unique_state_count());
    for action in steps.into_actions() {
        println!("  {action:?}");
    }
}

#[test]
fn writers_race_for_positions() {
    holds(race());
}

#[test]
fn records_hold_several_transactions() {
    holds(batches());
}

#[test]
fn the_log_is_trimmed_under_slow_processes() {
    holds(trimming());
}

#[test]
fn tables_and_checkpoints_are_replaced() {
    holds(replacing());
}

#[test]
fn objects_are_collected() {
    holds(collecting());
}

#[test]
fn two_processes_compact() {
    holds(compacting());
}

#[test]
fn idempotency_keys_are_forgotten() {
    holds(forgetting());
}

#[test]
fn clients_bring_their_keys() {
    holds(client_keys());
}

#[test]
fn a_batch_repeats_a_client_key() {
    holds(client_keys_in_batches());
}

#[test]
fn client_keys_outlive_the_log() {
    holds(client_keys_in_checkpoints());
}

#[test]
fn everything_together() {
    holds(everything());
}

#[test]
#[ignore = "takes minutes and gigabytes: for a stress run"]
fn everything_together_with_a_longer_session() {
    let mut scenario = everything();
    scenario.writers[0].push(READS);
    holds(scenario);
}

#[test]
fn a_store_without_conditions_is_found_out() {
    breaks(race(), Bug::CommitsWithoutCondition, guarantees::NOT_OVERWRITTEN);
}

#[test]
fn a_timeout_is_no_failure() {
    breaks(race(), Bug::TimeoutTakenForFailure, guarantees::TRUTHFUL);
}

#[test]
fn an_unknown_transaction_does_not_move() {
    breaks(race(), Bug::MovesAfterUnknown, guarantees::TRUTHFUL);
}

#[test]
fn a_lost_position_means_checking_again() {
    breaks(race(), Bug::NotCheckedAfterLosing, guarantees::SERIALIZABLE);
}

#[test]
fn a_batch_is_checked_against_itself() {
    breaks(batches(), Bug::BatchCheckedOnlyAgainstTheLog, guarantees::SERIALIZABLE);
}

#[test]
fn a_failure_ends_the_session() {
    breaks(race(), Bug::SessionGoesOnAfterFailure, guarantees::IN_SESSION_ORDER);
}

#[test]
fn an_old_key_is_refused() {
    breaks(forgetting(), Bug::OldKeyTakenForNew, guarantees::TRUTHFUL);
}

#[test]
fn a_client_key_is_looked_up_again_after_losing() {
    breaks(client_keys(), Bug::NotCheckedAfterLosing, guarantees::TRUTHFUL);
}

#[test]
fn a_client_key_is_known_for_the_whole_window() {
    breaks(client_keys(), Bug::KeyForgottenTooSoon, guarantees::TRUTHFUL);
}

#[test]
fn a_reused_key_is_not_ignored() {
    breaks(client_keys(), Bug::OtherContentTakenForSame, guarantees::DURABLE);
}

#[test]
fn a_repeated_request_is_not_taken_for_another() {
    breaks(client_keys(), Bug::FingerprintOfWhatIsWritten, guarantees::TRUTHFUL);
}

#[test]
fn a_client_key_is_looked_up_in_its_batch() {
    breaks(
        client_keys_in_batches(),
        Bug::BatchCheckedOnlyAgainstTheLog,
        guarantees::TRUTHFUL,
    );
}

#[test]
fn a_batch_answers_for_a_key_once_it_landed() {
    breaks(
        client_keys_in_batches(),
        Bug::AnsweredByItsOwnBatch,
        guarantees::DURABLE,
    );
}

#[test]
fn a_checkpoint_keeps_the_client_keys() {
    breaks(
        client_keys_in_checkpoints(),
        Bug::CheckpointWithoutKeys,
        guarantees::TRUTHFUL,
    );
}

#[test]
fn trimming_by_deleting_loses_a_commit() {
    breaks(trimming(), Bug::TrimDeletes, guarantees::DURABLE);
}

#[test]
fn trimming_by_deleting_hides_commits_from_a_reader() {
    breaks(trimming(), Bug::TrimDeletes, guarantees::FRESH);
}

#[test]
fn a_remnant_says_whose_record_it_was() {
    breaks(trimming(), Bug::RemnantWithoutId, guarantees::TRUTHFUL);
}

#[test]
fn the_log_is_trimmed_after_the_checkpoint() {
    breaks(trimming(), Bug::TrimsBeforeCheckpointIsStored, guarantees::DURABLE);
}

#[test]
fn the_log_is_trimmed_as_far_as_the_tables_go() {
    breaks(trimming(), Bug::TrimsWhatIsNotFlushed, guarantees::DURABLE);
}

#[test]
fn a_remnant_is_not_an_empty_commit() {
    breaks(trimming(), Bug::ReaderSkipsRemnants, guarantees::PREFIX);
}

#[test]
fn a_missing_object_is_no_empty_one() {
    breaks(replacing(), Bug::MissingObjectReadAsEmpty, guarantees::PREFIX);
}

#[test]
fn objects_are_collected_by_a_commit() {
    breaks(collecting(), Bug::CollectsWithoutCommit, guarantees::DURABLE);
}

#[test]
fn an_object_named_in_time_is_kept() {
    breaks(collecting(), Bug::CollectsWhatWasNamedSince, guarantees::DURABLE);
}

#[test]
fn an_upload_does_not_outlive_a_trimmed_log() {
    breaks(collecting(), Bug::UploadKeptAcrossTrimmedLog, guarantees::DURABLE);
}

#[test]
fn a_flush_replaces_what_it_was_made_from() {
    breaks(compacting(), Bug::FlushOverAnother, guarantees::DURABLE);
}
