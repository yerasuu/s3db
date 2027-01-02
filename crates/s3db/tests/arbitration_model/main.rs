//! A model of the ballots of `docs/s3db-slot-arbitration.md` (section 4), which write to a store
//! without atomic conditions. There is no driver to run yet: this is about the protocol, before it is
//! written.
//!
//! Small scenarios are checked in every state that the processes and the network can lead to, and
//! larger ones in random runs. [`Bug`] has the rules of the protocol, each one left out: a model that
//! didn't notice would prove nothing about the rest.
//!
//! What it takes for granted is what the design does: that a listing is one instant, and shows
//! whatever was answered before it was asked for.

mod history;
mod model;
mod random;
mod store;

use history::{Answer, Call, Expected, History};
use model::{CLOSED, EXPLAINED, Fate, KeyIndex, NEVER_NAMED, OVERTAKEN, SWEPT, Scenario, Situation, State, Task};
use stateright::{Checker, HasDiscoveries, Model};
use std::collections::BTreeSet;
use std::time::Instant;
use store::{GARBLED, Value};

/// One rule of the protocol left out, or one thing that the store doesn't give.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bug {
    /// Rule V.
    ValueCountsWithoutClaim,
    /// Rule R.
    WritesAgainWithoutLooking,
    /// In rule R, an absent key counts as the same absence that there was.
    AbsentTakenForSameAbsent,
    /// In rule R, it is enough that there is no value above.
    OwnClaimNotNeeded,
    /// In rule R, it is enough that its claim is still there.
    OwnClaimIsEnough,
    /// What rule R stops is answered as if it hadn't been written.
    LostTrackTakenForConflict,
    /// Rule R lets it go on and the value is another's: it says so, instead of that nobody knows.
    ConflictAfterSending,
    TimeoutTakenForFailure,
    /// Step 1 doesn't look at whether the value is firm.
    AnyValueTakenForFirm,
    /// Step 2 names the last value even if it isn't firm.
    AnyValueNamedFirm,
    /// Step 2 sends the same claim again when there is no answer.
    SendsTheClaimAgain,
    /// Without step 3.
    ProposesFromTheFirstListing,
    /// Step 3 doesn't mind that there is a higher claim.
    WritesOutOfTurn,
    /// Step 3 finishes a value of another without the name of the write that it comes from.
    FinishesInItsOwnName,
    /// Without step 5.
    AnswersWithoutConfirming,
    /// Step 5 doesn't mind that its claim has gone.
    ClaimNotLookedForAgain,
    /// Step 6 before knowing that the value is firm.
    CleansWithoutConfirming,
    /// Cleaning takes the claims above the last value too.
    CleansClaimsAbove,
    /// A sweep takes away the deletion that another wrote, without putting its own over it first.
    SweepsTheDeletionOfAnother,
    /// Cleaning leaves a content that came after its claim was deleted, unless it is below the last
    /// value.
    LeavesContentWithoutClaim,
    /// It doesn't wait until what is below has gone.
    DeletionGoesWithTheRest,
    /// It waits for what was in one page, and there was more.
    DeletionGoesAfterOnePage,
    /// A key that is split between two pages is put together from both.
    JoinsPagesOfAKey,
    /// A page without any value is taken for a key without one, and there was more.
    TakesACutPageForAll,
    /// The pages after one without any value are listed before its claim is there.
    GathersBeforeClaiming,
    /// A write that finds that there is nothing where it expected a value, and has to go over several pages for it, leaves
    /// a deletion with the name that its own value would have.
    SettlesAbsenceInItsOwnName,
    /// To close a key, the claims above its last value are left as they are, as a sweep does.
    ClosesOnlyWhatASweepWould,
    /// Somebody removed what was to be copied, and it is taken for a write that wasn't done, without minding that an
    /// earlier copy got no answer.
    GoneUploadTakenForFailure,
    /// What the value above says that it replaced is gone by before that value is firm, and it may never count.
    GoesByALooseValue,
    /// The same, only for a write that by then was never there, and once its turn has come.
    ForgetsOverALooseValue,
    /// A write is said to be overtaken as soon as there is a value above it, and not once that one is firm: somebody who saw
    /// it may still be finishing it under a higher ballot.
    OvertakenByALooseValue,
    /// A write that puts its own value under another ballot goes by that one from then on, in rule R. It may have counted
    /// under the one before.
    GoesByTheBallotItLastSent,
    /// In rule R, that its last claim is still there and there is no value above is enough for a write that was sent under
    /// another ballot before, without minding that somebody in between may have gone over that one.
    GoesByItsLastBallotAlone,
    /// That another write replaced the same as one was to replace is gone by, without looking first for that one among those
    /// that were replaced since.
    NotLookedForBeforeWhatItReplaced,
    /// Two writes that replaced nothing at all are taken to have replaced the same.
    NothingReplacedTakenForTheSame,
    /// In rule N, the claims that were there when what it sent may have counted already are as good as the earlier ones.
    AnyClaimTakenForEarly,
    /// In rule N, a name without room for all that there was before it is taken to say all of it.
    CutNameTakenForAllThereWas,
    /// A write that finds its own value there, and puts it under another ballot, says that it replaces what it last went
    /// over, instead of what that value says.
    WritesAgainOverWhatItLastSaw,
    /// Whoever finishes a value of another leaves out what it replaced.
    FinishesWithoutWhatItReplaced,
    /// What the store has with other bytes is taken by who sent it for what it sent.
    GarbledValueTakenForSent,
    /// Somebody replaced what the store had made of a value, and it is taken for a write that never was there.
    GarbledValueTakenForNone,
    /// A value of which the store only kept part counts as any other.
    CutValueCounts,
    /// A write that sees what it sent last cut says that it never was there, without minding that it had sent it before under
    /// another ballot.
    CutOnceTakenForNeverThere,
    /// Cleaning leaves what is cut above the last value.
    LeavesCutContent,
    /// The store shows what there was before the last request that it answered.
    ListingsLagBehind,
}

/// Everything that loses, repeats or undoes a write. Of the others, two are in [`NOT_NEEDED`], and
/// [`Bug::LeavesContentWithoutClaim`] and [`Bug::LeavesCutContent`] leave content that nobody needs in the bucket.
const HARMFUL: [Bug; 39] = [
    Bug::ValueCountsWithoutClaim,
    Bug::WritesAgainWithoutLooking,
    Bug::AbsentTakenForSameAbsent,
    Bug::OwnClaimNotNeeded,
    Bug::OwnClaimIsEnough,
    Bug::LostTrackTakenForConflict,
    Bug::TimeoutTakenForFailure,
    Bug::AnyValueTakenForFirm,
    Bug::AnyValueNamedFirm,
    Bug::SendsTheClaimAgain,
    Bug::ProposesFromTheFirstListing,
    Bug::FinishesInItsOwnName,
    Bug::AnswersWithoutConfirming,
    Bug::ClaimNotLookedForAgain,
    Bug::CleansWithoutConfirming,
    Bug::CleansClaimsAbove,
    Bug::SweepsTheDeletionOfAnother,
    Bug::DeletionGoesWithTheRest,
    Bug::DeletionGoesAfterOnePage,
    Bug::JoinsPagesOfAKey,
    Bug::TakesACutPageForAll,
    Bug::GathersBeforeClaiming,
    Bug::SettlesAbsenceInItsOwnName,
    Bug::GoesByALooseValue,
    Bug::ForgetsOverALooseValue,
    Bug::OvertakenByALooseValue,
    Bug::GoesByTheBallotItLastSent,
    Bug::GoesByItsLastBallotAlone,
    Bug::NotLookedForBeforeWhatItReplaced,
    Bug::NothingReplacedTakenForTheSame,
    Bug::AnyClaimTakenForEarly,
    Bug::CutNameTakenForAllThereWas,
    Bug::WritesAgainOverWhatItLastSaw,
    Bug::FinishesWithoutWhatItReplaced,
    Bug::GarbledValueTakenForSent,
    Bug::GarbledValueTakenForNone,
    Bug::CutValueCounts,
    Bug::CutOnceTakenForNeverThere,
    Bug::ListingsLagBehind,
];

/// Leaving these out breaks nothing else. The first saves requests, since step 5 finds the same, and
/// the other is an answer that says less than is known.
const NOT_NEEDED: [Bug; 2] = [Bug::WritesOutOfTurn, Bug::ConflictAfterSending];

const A: Value = Some(1);
const B: Value = Some(2);
const C: Value = Some(3);
const D: Value = Some(4);

const fn replace(old: Value, new: Value) -> Task {
    Task::Write(0, Expected::Is(old), new)
}

/// One task for each process, with the ballots that it may use.
fn scenario(initial: Value, tasks: &[(Task, u8)]) -> Scenario {
    Scenario {
        initial,
        processes: tasks.iter().map(|(task, _)| vec![*task]).collect(),
        ballots: tasks.iter().map(|(_, ballots)| *ballots).collect(),
        timeouts: 1,
        ..Scenario::default()
    }
}

/// A write and a deletion of the same version, which get in each other's way twice.
fn write_against_delete() -> Scenario {
    Scenario {
        reaches: vec![
            ("a value isn't firm", has_loose_value),
            ("a value was finished by another", has_finished_value),
            ("a value comes without its claim", has_stray),
            ("nobody knows whether it was written", has_unconfirmed),
            ("a deleted key leaves nothing", is_gone),
        ],
        ..scenario(A, &[(replace(A, B), 2), (replace(A, None), 2)])
    }
}

/// Two writers and a deletion over the same version.
fn race(ballots: [u8; 3]) -> Scenario {
    let [first, second, third] = ballots;
    let tasks = [
        (replace(A, B), first),
        (replace(A, C), second),
        (replace(A, None), third),
    ];
    Scenario {
        reaches: vec![
            ("a value was finished by another", has_finished_value),
            ("a value comes without its claim", has_stray),
            ("a deleted key leaves nothing", is_gone),
        ],
        ..scenario(A, &tasks)
    }
}

/// Hole A3: what the first one created was deleted, so the key is again as it expected.
fn created_and_deleted(ballots: [u8; 3]) -> Scenario {
    let [first, second, third] = ballots;
    let tasks = [
        (replace(None, B), first),
        (replace(B, None), second),
        (replace(None, C), third),
    ];
    Scenario {
        reaches: vec![
            ("nobody knows whether it was written", has_unconfirmed),
            ("a deleted key leaves nothing", is_gone),
        ],
        ..scenario(None, &tasks)
    }
}

/// The same content comes back after a deletion, so the condition is met again.
fn same_content_again(ballots: [u8; 3]) -> Scenario {
    let [first, second, third] = ballots;
    let tasks = [
        (replace(A, B), first),
        (replace(B, None), second),
        (replace(None, A), third),
    ];
    Scenario {
        reaches: vec![
            ("nobody knows whether it was written", has_unconfirmed),
            ("a deleted key leaves nothing", is_gone),
        ],
        ..scenario(A, &tasks)
    }
}

/// The same, without a deletion, and with a reader that may have to finish what it finds.
fn there_and_back() -> Scenario {
    let tasks = [(replace(A, B), 2), (replace(B, A), 1), (Task::Read(0), 1)];
    Scenario {
        reaches: vec![("a value was finished by another", has_finished_value)],
        ..scenario(A, &tasks)
    }
}

/// A deletion that takes whatever there is.
fn unconditional_delete() -> Scenario {
    let delete = Task::Write(0, Expected::Any, None);
    Scenario {
        reaches: vec![("a deleted key leaves nothing", is_gone)],
        ..scenario(A, &[(delete, 2), (replace(None, B), 1), (Task::Read(0), 1)])
    }
}

/// A write that takes whatever there is, as that of a file.
fn unconditional_write() -> Scenario {
    let write = Task::Write(0, Expected::Any, C);
    Scenario {
        reaches: vec![("a value was finished by another", has_finished_value)],
        ..scenario(A, &[(write, 2), (replace(A, B), 1), (Task::Read(0), 1)])
    }
}

/// Somebody else cleans up behind a deletion while the key is created again.
fn sweeping() -> Scenario {
    let tasks = [(replace(A, None), 1), (Task::Sweep(0), 1), (replace(None, B), 1)];
    Scenario {
        reaches: vec![("a deleted key leaves nothing", is_gone)],
        ..scenario(A, &tasks)
    }
}

/// A key is deleted and created again while two processes clean up behind the deletion.
fn two_cleaners() -> Scenario {
    let tasks = [
        (replace(None, C), 1),
        (replace(None, B), 1),
        (replace(B, None), 1),
        (Task::Sweep(0), 1),
    ];
    Scenario {
        timeouts: 0,
        reaches: vec![("a deleted key leaves nothing", is_gone)],
        ..scenario(None, &tasks)
    }
}

/// The same with fewer steps, as whoever creates the key does it without listing first.
fn two_cleaners_and_a_blind_writer() -> Scenario {
    Scenario {
        creates_blindly: true,
        ..sweeping()
    }
}

/// Two deletions, each one with its own ballot.
fn two_deletions() -> Scenario {
    let mut scenario = two_cleaners();
    scenario.processes[3] = vec![Task::Write(0, Expected::Any, None)];
    scenario
}

/// Two sweeps of the same deletion, whose owner may have died at any point of taking it away.
fn two_sweeps() -> Scenario {
    let mut scenario = two_cleaners_and_a_blind_writer();
    scenario.processes.push(vec![Task::Sweep(0)]);
    scenario.ballots.push(1);
    scenario.timeouts = 0;
    scenario
}

/// One writes over the deletion, and cleans it up as the rest that is below, while the other is late.
fn written_over_a_deletion() -> Scenario {
    let mut scenario = two_cleaners_and_a_blind_writer();
    scenario.processes.push(vec![replace(None, C)]);
    scenario.ballots.push(1);
    scenario.timeouts = 0;
    scenario
}

/// The objects of the key don't fit in a page.
fn small_pages() -> Scenario {
    Scenario {
        page: 3,
        reaches: vec![("a deleted key leaves nothing", is_gone)],
        ..scenario(A, &[(replace(A, B), 2), (replace(B, None), 2)])
    }
}

/// Hole B4: the claims of dead processes leave no room for the value in the first page.
fn buried(tasks: &[(Task, u8)]) -> Scenario {
    Scenario {
        page: 3,
        abandoned: 3,
        timeouts: 0,
        ..scenario(A, tasks)
    }
}

/// A key is closed once whoever was writing it is over, at any point of it.
fn closing(tasks: &[(Task, u8)]) -> Scenario {
    let mut tasks = tasks.to_vec();
    tasks.push((Task::Close(0), 2));
    Scenario {
        crashes: 1,
        ..scenario(A, &tasks)
    }
}

/// What a write copies is taken for abandoned, and removed.
fn losing_uploads() -> Scenario {
    Scenario {
        loses_uploads: true,
        ..scenario(A, &[(Task::Upload(0, B), 2), (Task::Read(0), 1)])
    }
}

/// The page ends between the two objects of the second key, that is being written.
fn listing_keys() -> Scenario {
    let write = Task::Write(1, Expected::Is(A), B);
    Scenario {
        keys: 2,
        page: 3,
        ..scenario(A, &[(write, 2), (Task::Scan, 2)])
    }
}

/// Somebody writes over the same version as the first one does, or over the value of the first one.
fn overtaking(ballots: u8, over: Value, new: Value) -> Scenario {
    scenario(A, &[(replace(A, B), ballots), (replace(over, new), 1)])
}

/// The store says that it stored a value, and only keeps part of it: hole B10.
fn cutting(tasks: &[(Task, u8)]) -> Scenario {
    Scenario {
        timeouts: 0,
        cuts: 1,
        ..scenario(A, tasks)
    }
}

/// The same, and it keeps as many bytes, which aren't those that were sent.
fn garbling(tasks: &[(Task, u8)]) -> Scenario {
    Scenario {
        cuts: 0,
        garbles: 1,
        ..cutting(tasks)
    }
}

/// Somebody reads what there is of it and writes over that, before or after its writer finds out.
fn replacing_what_was_garbled() -> Scenario {
    garbling(&[(replace(A, B), 3), (replace(GARBLED, C), 1)])
}

/// The claims of dead processes leave no room for the value in the first page, and what is cut is above them.
fn cutting_what_is_buried(tasks: &[(Task, u8)]) -> Scenario {
    Scenario {
        cuts: 1,
        ..buried(tasks)
    }
}

const FIRST: KeyIndex = 0;

/// It is there as it was sent though the store had damaged it, and nothing else of it is left.
fn is_mended(_: &Scenario, state: &State) -> bool {
    let objects = &state.keys[FIRST].objects;
    let is_first_whole = state.processes[0].last_answer == Some(Answer::Written) && objects.view(None).body() == B;
    state.has_damaged() && is_first_whole && objects.0.len() == 1
}

/// Its writer isn't told that it was written, nor that it wasn't.
fn is_replaced_garbled(_: &Scenario, state: &State) -> bool {
    let objects = &state.keys[FIRST].objects;
    state.has_damaged() && state.processes[0].last_answer == Some(Answer::Overtaken) && objects.view(None).body() == C
}

fn is_told_that_it_landed(_: &Scenario, state: &State) -> bool {
    let first = &state.processes[0];
    (first.told, first.last_answer) == (Some(Fate::Landed), Some(Answer::Written))
}

fn is_told_that_it_missed(_: &Scenario, state: &State) -> bool {
    let first = &state.processes[0];
    (first.told, first.last_answer) == (Some(Fate::Missed), Some(Answer::Conflict))
}

/// The version that it expected is there again, and it writes over it.
fn misses_and_writes(_: &Scenario, state: &State) -> bool {
    let first = &state.processes[0];
    (first.told, first.last_answer) == (Some(Fate::Missed), Some(Answer::Written))
}

fn is_told_nothing(_: &Scenario, state: &State) -> bool {
    let first = &state.processes[0];
    (first.told, first.last_answer) == (None, Some(Answer::Overtaken))
}

fn has_loose_value(_: &Scenario, state: &State) -> bool {
    !state.keys[FIRST].objects.view(None).is_firm
}

fn has_finished_value(_: &Scenario, state: &State) -> bool {
    let mut seen = BTreeSet::new();
    let entries = state.keys[FIRST].objects.0.values();
    let mut writes = entries.filter_map(|entry| entry.value).map(|written| written.by);
    writes.any(|by| !seen.insert(by))
}

fn has_stray(_: &Scenario, state: &State) -> bool {
    let mut entries = state.keys[FIRST].objects.0.values();
    entries.any(|entry| entry.value.is_some() && entry.claim.is_none())
}

fn has_unconfirmed(_: &Scenario, state: &State) -> bool {
    let mut processes = state.processes.iter();
    processes.any(|process| matches!(process.last_answer, Some(Answer::Unconfirmed | Answer::Overtaken)))
}

fn is_gone(_: &Scenario, state: &State) -> bool {
    let deleted =
        |process: &model::Process| process.last_answer == Some(Answer::Written) && process.seen[FIRST].is_none();
    state.keys[FIRST].objects.0.is_empty() && state.processes.iter().any(deleted)
}

fn threads() -> usize {
    std::thread::available_parallelism().map_or(1, |threads| threads.get().min(4))
}

fn holds(scenario: Scenario) {
    let start = Instant::now();
    // Going deep first keeps few states in memory, and there is no shortest way to look for.
    let checker = scenario.checker().threads(threads()).spawn_dfs().join();
    println!(
        "{} states, {} steps deep, {:.1?}",
        checker.unique_state_count(),
        checker.max_depth(),
        start.elapsed()
    );
    checker.assert_properties();
}

/// Looks for a state where `property` doesn't hold, and prints the steps that lead there.
fn is_broken(scenario: Scenario, property: &'static str) -> bool {
    let scenario = Scenario {
        reaches: Vec::new(),
        ..scenario
    };
    let bug = scenario.bug;
    let expected = HasDiscoveries::AllOf(BTreeSet::from([property]));
    let checker = scenario
        .checker()
        .threads(threads())
        .finish_when(expected)
        .spawn_bfs()
        .join();
    println!("without {bug:?}, {} states:", checker.unique_state_count());
    let path = checker.discovery(property);
    let is_broken = path.is_some();
    for action in path.into_iter().flat_map(stateright::Path::into_actions) {
        println!("  {action:?}");
    }
    is_broken
}

fn breaks(scenario: Scenario, bug: Bug) {
    let bug = Some(bug);
    assert!(
        is_broken(Scenario { bug, ..scenario }, EXPLAINED),
        "{bug:?} went unnoticed"
    );
}

fn walks(runs: u64) {
    let start = Instant::now();
    let (found, totals) = random::search(0..runs, None, threads());
    println!("{runs} runs: {totals:?}, {:.1?}", start.elapsed());
    if let Some(seed) = found {
        for action in random::run(seed, None).actions {
            println!("  {action:?}");
        }
        panic!("the answers of seed {seed} aren't right");
    }
}

// The scenarios that the tests without `ignore` leave out are in those `for_longer`: all the others
// together have to take clearly less than a minute in a debug build.

#[test]
fn a_write_meets_a_deletion() {
    for ballots in [[1, 2], [2, 1]] {
        holds(Scenario {
            ballots: ballots.to_vec(),
            ..write_against_delete()
        });
    }
}

#[test]
fn two_writers_meet_a_deletion() {
    holds(Scenario {
        timeouts: 0,
        ..race([1, 1, 1])
    });
}

#[test]
fn a_created_key_is_deleted_under_its_writer() {
    holds(created_and_deleted([1, 1, 1]));
    holds(scenario(None, &[(replace(None, B), 2), (replace(B, None), 2)]));
}

#[test]
fn the_same_content_comes_back() {
    holds(same_content_again([1, 1, 1]));
}

#[test]
fn a_reader_finishes_what_it_finds() {
    holds(there_and_back());
}

#[test]
fn whatever_there_is_gets_deleted() {
    holds(Scenario {
        ballots: vec![1, 1, 1],
        ..unconditional_delete()
    });
}

#[test]
fn whatever_there_is_gets_replaced() {
    holds(Scenario {
        ballots: vec![1, 1, 1],
        ..unconditional_write()
    });
}

#[test]
fn a_deleted_key_is_swept() {
    holds(sweeping());
    holds(two_cleaners_and_a_blind_writer());
}

#[test]
fn a_page_is_too_small_for_a_key() {
    holds(small_pages());
}

#[test]
fn abandoned_claims_bury_a_value() {
    holds(buried(&[(replace(A, B), 2), (Task::Read(0), 2)]));
    holds(buried(&[(replace(A, B), 1), (replace(A, None), 1)]));
    holds(buried(&[
        (Task::Write(0, Expected::Any, None), 1),
        (replace(None, B), 1),
    ]));
    holds(buried(&[(Task::Sweep(0), 1), (replace(A, B), 1), (Task::Read(0), 1)]));
    holds(Scenario {
        initial: None,
        ..buried(&[(Task::Read(0), 1), (replace(None, B), 1)])
    });
}

#[test]
fn nothing_comes_to_a_closed_key() {
    holds(closing(&[(replace(A, B), 2)]));
    holds(closing(&[(replace(A, None), 2)]));
    holds(Scenario {
        timeouts: 0,
        ..closing(&[(replace(A, None), 1), (replace(None, B), 1)])
    });
    holds(Scenario {
        page: 3,
        ..closing(&[(replace(A, B), 2)])
    });
}

#[test]
fn the_claims_above_a_value_are_closed_too() {
    let scenario = Scenario {
        bug: Some(Bug::ClosesOnlyWhatASweepWould),
        ..closing(&[(replace(A, B), 2)])
    };
    assert!(is_broken(scenario, CLOSED));
}

#[test]
fn an_upload_that_is_removed_stores_nothing_or_all_of_it() {
    holds(losing_uploads());
}

#[test]
fn a_removed_upload_says_nothing_of_the_copy_before() {
    breaks(losing_uploads(), Bug::GoneUploadTakenForFailure);
}

#[test]
fn the_next_write_tells_whether_one_was_there() {
    holds(Scenario {
        reaches: vec![
            ("it was there", is_told_that_it_landed),
            ("it is there no more", has_finished_value),
        ],
        ..overtaking(2, B, C)
    });
    holds(Scenario {
        reaches: vec![("it never was", is_told_that_it_missed)],
        ..overtaking(2, A, C)
    });
    holds(Scenario {
        reaches: vec![
            ("it never was, and was written then", misses_and_writes),
            ("a write told it that it was there", is_told_that_it_landed),
        ],
        ..scenario(A, &[(replace(A, B), 3), (Task::Write(0, Expected::Any, A), 1)])
    });
    // A deletion goes too, and with it what it says.
    holds(Scenario {
        reaches: vec![
            ("it was there", is_told_that_it_landed),
            ("nobody knows", is_told_nothing),
        ],
        ..overtaking(2, B, None)
    });
}

/// Two writes come one after the other over that of the first process, or over what it was to replace.
fn overtaking_twice(over: Value) -> Scenario {
    let tasks = [(replace(A, B), 1), (replace(over, C), 1), (replace(C, D), 1)];
    Scenario {
        timeouts: 0,
        ..scenario(A, &tasks)
    }
}

/// As long as names go that far back.
#[test]
fn the_write_after_the_next_tells_it_too() {
    for over in [A, B] {
        let nobody_knows: Situation = is_told_nothing;
        for (remembers, is_told) in [(1, false), (2, true)] {
            let checker = Scenario {
                remembers,
                reaches: vec![("nobody knows", nobody_knows)],
                ..overtaking_twice(over)
            };
            let checker = checker.checker().threads(threads()).spawn_dfs().join();
            checker.assert_no_discovery(EXPLAINED);
            checker.assert_no_discovery(OVERTAKEN);
            let is_it = checker.discovery("nobody knows").is_none();
            assert_eq!(is_it, is_told, "over {over:?}, with room for {remembers}");
        }
    }
}

#[test]
fn a_write_is_looked_for_before_what_it_replaced() {
    breaks(overtaking_twice(B), Bug::NotLookedForBeforeWhatItReplaced);
}

/// What was replaced is mostly gone by the time that somebody reads it, and somebody may have broken the name.
#[test]
fn a_value_can_say_that_it_replaced_anything() {
    const OF_NOBODY: u16 = 127;
    const ITSELF: u16 = 0;
    for initial_over in [None, Some(OF_NOBODY), Some(ITSELF)] {
        for (over, new) in [(A, C), (B, C), (B, None)] {
            holds(Scenario {
                initial_over,
                ..overtaking(2, over, new)
            });
        }
    }
}

#[test]
fn a_page_without_any_value_is_not_an_absent_key() {
    breaks(buried(&[(Task::Read(0), 1)]), Bug::TakesACutPageForAll);
}

#[test]
fn the_other_pages_are_listed_after_claiming() {
    let tasks = [(replace(A, B), 1), (replace(A, C), 1)];
    breaks(buried(&tasks), Bug::GathersBeforeClaiming);
}

#[test]
fn a_key_is_split_between_pages() {
    holds(listing_keys());
}

/// Creating without listing first isn't in section 4.
#[test]
fn a_key_is_created_blindly() {
    holds(Scenario {
        creates_blindly: true,
        ..created_and_deleted([1, 1, 1])
    });
}

/// Nobody ever sees that there is anything of it, and it is the same write that is sent again.
#[test]
fn a_value_that_is_cut_is_written_again() {
    holds(Scenario {
        reaches: vec![("it is whole in the end", is_mended)],
        ..cutting(&[(replace(A, B), 3), (Task::Read(0), 1)])
    });
    for cuts in 1..=2 {
        holds(Scenario {
            cuts,
            ..cutting(&[(replace(A, B), 2), (replace(A, None), 1)])
        });
        holds(Scenario {
            cuts,
            ..cutting(&[(Task::Write(0, Expected::Any, B), 2), (replace(A, C), 1)])
        });
    }
}

/// Who wrote it dies then, and so may whoever was copying it. It is as if it had never arrived.
#[test]
fn a_value_that_is_cut_is_of_nobody_if_its_writer_dies() {
    for initial in [None, A] {
        holds(Scenario {
            initial,
            crashes: 1,
            ..cutting(&[(replace(initial, B), 1), (Task::Read(0), 2), (replace(initial, C), 1)])
        });
    }
}

#[test]
fn a_value_that_is_cut_hides_none_further_down() {
    holds(cutting_what_is_buried(&[(Task::Read(0), 2), (Task::Read(0), 2)]));
    holds(cutting_what_is_buried(&[(Task::Read(0), 1), (replace(A, B), 2)]));
    holds(cutting_what_is_buried(&[(replace(A, B), 2), (replace(A, None), 1)]));
    holds(Scenario {
        crashes: 1,
        ..cutting_what_is_buried(&[(Task::Sweep(0), 1), (Task::Read(0), 2)])
    });
    holds(Scenario {
        initial: None,
        ..cutting_what_is_buried(&[(Task::Read(0), 1), (replace(None, B), 2)])
    });
}

#[test]
fn a_value_that_is_cut_does_not_count() {
    breaks(cutting(&[(replace(A, B), 1), (Task::Read(0), 1)]), Bug::CutValueCounts);
    breaks(cutting_what_is_buried(&[(Task::Read(0), 2)]), Bug::CutValueCounts);
    let scenario = Scenario {
        bug: Some(Bug::CutValueCounts),
        ..cutting(&[(replace(A, B), 2)])
    };
    assert!(is_broken(scenario, NEVER_NAMED));
}

/// Nobody can have read anything of it, nor copied it.
#[test]
fn a_write_whose_values_were_all_cut_says_that_it_was_not_done() {
    let fails: Situation = |_, state| state.processes[0].last_answer == Some(Answer::Failed);
    let conflicts: Situation = |_, state| state.has_damaged() && is_told_that_it_missed(&Scenario::default(), state);
    for initial in [None, A] {
        holds(Scenario {
            cuts: 2,
            reaches: vec![("it gives up", fails), ("somebody got ahead of it", conflicts)],
            initial,
            ..cutting(&[(replace(initial, B), 2), (replace(initial, C), 1)])
        });
    }
}

#[test]
fn a_write_that_was_cut_may_have_been_sent_before() {
    let scenario = Scenario {
        timeouts: 1,
        ..cutting(&[(replace(A, B), 2), (Task::Read(0), 1)])
    };
    holds(scenario.clone());
    breaks(scenario, Bug::CutOnceTakenForNeverThere);
}

#[test]
fn what_is_cut_goes_with_the_rest() {
    let scenario = Scenario {
        bug: Some(Bug::LeavesCutContent),
        ..cutting(&[(replace(A, B), 1)])
    };
    assert!(is_broken(scenario, SWEPT));
}

#[test]
fn a_value_that_is_garbled_is_written_again() {
    holds(Scenario {
        reaches: vec![("it is as it was sent in the end", is_mended)],
        ..garbling(&[(replace(A, B), 3), (Task::Read(0), 1)])
    });
    holds(garbling(&[(replace(A, B), 2), (replace(A, None), 1)]));
    holds(garbling(&[(Task::Write(0, Expected::Any, B), 2), (replace(A, C), 1)]));
    holds(Scenario {
        reaches: vec![("it was replaced before", is_replaced_garbled)],
        ..replacing_what_was_garbled()
    });
    holds(Scenario {
        garbles: 2,
        ..replacing_what_was_garbled()
    });
}

#[test]
fn a_value_that_is_garbled_is_not_the_one_that_was_sent() {
    let tasks = [(replace(A, B), 1), (Task::Read(0), 1)];
    breaks(garbling(&tasks), Bug::GarbledValueTakenForSent);
}

#[test]
fn what_replaced_a_garbled_value_did_not_come_over_nothing() {
    breaks(replacing_what_was_garbled(), Bug::GarbledValueTakenForNone);
}

#[test]
#[ignore = "takes minutes: for a stress run"]
fn values_that_are_damaged_are_written_again_for_longer() {
    for (cuts, garbles) in [(1, 0), (2, 0), (0, 1), (0, 2), (1, 1)] {
        holds(Scenario {
            timeouts: 1,
            cuts,
            garbles,
            ..cutting(&[(replace(A, B), 3), (Task::Read(0), 2)])
        });
        holds(Scenario {
            timeouts: 1,
            cuts,
            garbles,
            ..replacing_what_was_garbled()
        });
        holds(Scenario {
            cuts,
            garbles,
            ..cutting(&[(replace(A, B), 2), (replace(A, C), 1), (Task::Read(0), 1)])
        });
    }
}

#[test]
fn random_runs_hold() {
    walks(25_000);
}

#[test]
#[ignore = "takes a minute: for a stress run"]
fn a_lost_answer_gets_in_the_way_for_longer() {
    holds(write_against_delete());
    holds(race([1, 1, 1]));
    holds(same_content_again([2, 1, 1]));
    holds(unconditional_delete());
    holds(unconditional_write());
}

#[test]
#[ignore = "takes minutes: for a stress run"]
fn two_writers_meet_a_deletion_for_longer() {
    // With a lost answer as well it was never run to its end.
    holds(Scenario {
        timeouts: 0,
        ..race([1, 1, 2])
    });
}

#[test]
#[ignore = "takes minutes: for a stress run"]
fn deleted_keys_come_back_for_longer() {
    holds(created_and_deleted([2, 2, 1]));
    holds(same_content_again([2, 2, 1]));
}

#[test]
#[ignore = "takes minutes: for a stress run"]
fn two_clean_up_for_longer() {
    holds(two_sweeps());
    holds(written_over_a_deletion());
    holds(two_deletions());
    holds(two_cleaners());
}

#[test]
#[ignore = "takes minutes: for a stress run"]
fn random_runs_hold_for_longer() {
    walks(6_000_000);
}

#[test]
fn some_rules_only_save_requests() {
    for bug in NOT_NEEDED {
        let mended = Scenario {
            bug: Some(bug),
            ..sweeping()
        };
        assert!(!is_broken(mended, EXPLAINED), "{bug:?}");
        assert_eq!(random::search(0..10_000, Some(bug), threads()).0, None, "{bug:?}");
    }
}

/// The random runs would prove little if they only went where nothing goes wrong.
#[test]
fn random_runs_find_most_of_it() {
    // They need a late request to come in one of very few places.
    let rare = [
        Bug::SendsTheClaimAgain,
        Bug::ClaimNotLookedForAgain,
        Bug::SweepsTheDeletionOfAnother,
        Bug::GoesByItsLastBallotAlone,
    ];
    for bug in HARMFUL.into_iter().filter(|bug| !rare.contains(bug)) {
        let (found, _) = random::search(0..100_000, Some(bug), threads());
        let seed = found.unwrap_or_else(|| panic!("{bug:?} went unnoticed"));
        println!("{bug:?}: seed {seed}");
        assert!(random::run(seed, None).is_right, "{bug:?} isn't what broke seed {seed}");
    }
}

#[test]
fn a_late_value_needs_its_claim() {
    breaks(sweeping(), Bug::ValueCountsWithoutClaim);
}

#[test]
fn a_write_is_not_repeated_over_the_same_content() {
    breaks(there_and_back(), Bug::WritesAgainWithoutLooking);
}

#[test]
fn a_write_is_not_repeated_over_another_absence() {
    let tasks = [(replace(None, B), 2), (replace(B, None), 2)];
    breaks(scenario(None, &tasks), Bug::AbsentTakenForSameAbsent);
}

#[test]
fn a_write_without_its_claim_is_not_repeated() {
    breaks(same_content_again([2, 1, 1]), Bug::OwnClaimNotNeeded);
}

#[test]
fn a_write_with_another_above_is_not_repeated() {
    breaks(there_and_back(), Bug::OwnClaimIsEnough);
}

/// The first value arrives late, and another writer goes over it. But meanwhile a reader finishes what there was before,
/// under a ballot between both, so the first writer finds that again and sends its value once more. Then the value of the
/// other one arrives, which is below that. It takes too many steps to try every order, and this is one that does it.
#[test]
fn a_write_that_was_sent_twice_looks_at_both() {
    const SEED: u64 = 539_424;
    assert!(!random::run(SEED, Some(Bug::GoesByItsLastBallotAlone)).is_right);
    assert!(random::run(SEED, None).is_right);
}

#[test]
fn a_write_that_lost_track_is_no_conflict() {
    breaks(same_content_again([2, 1, 1]), Bug::LostTrackTakenForConflict);
}

#[test]
fn only_a_firm_value_tells_what_it_replaced() {
    breaks(race([1, 1, 1]), Bug::GoesByALooseValue);
}

/// Two processes create a key, and a reader has seen the value of the first one when that of the second lands above it. What
/// the reader sends comes last, and the value of the first one counts.
fn finished_by_a_reader(initial: Value) -> Scenario {
    let tasks = [(replace(initial, B), 1), (replace(initial, C), 1), (Task::Read(0), 1)];
    Scenario {
        timeouts: 0,
        ..scenario(initial, &tasks)
    }
}

/// Over a key with a value, the one above tells what became of the first once it is firm. Until then the first one only
/// knows that it can't say, also if it runs out of ballots.
#[test]
fn only_under_a_firm_value_is_a_write_overtaken() {
    for initial in [None, A] {
        holds(finished_by_a_reader(initial));
        let scenario = Scenario {
            bug: Some(Bug::OvertakenByALooseValue),
            ..finished_by_a_reader(initial)
        };
        assert!(is_broken(scenario, OVERTAKEN), "over {initial:?}");
    }
}

#[test]
fn two_that_replaced_nothing_did_not_replace_the_same() {
    let scenario = created_and_deleted([2, 1, 1]);
    breaks(scenario, Bug::NothingReplacedTakenForTheSame);
}

/// Another process creates the key first, and may be written over or deleted by the time that this one looks.
fn creating_at_once(then: Value) -> Scenario {
    let tasks = [(replace(None, B), 1), (replace(None, C), 1), (replace(C, then), 1)];
    Scenario {
        timeouts: 0,
        ..scenario(None, &tasks)
    }
}

/// There was nothing for either of them to replace, and it is by the claims that the one that lost knows that it did.
#[test]
fn of_two_that_created_a_key_one_is_told_that_it_missed() {
    for then in [D, None] {
        holds(Scenario {
            reaches: vec![("it never was", is_told_that_it_missed)],
            ..creating_at_once(then)
        });
    }
}

#[test]
fn claims_that_came_after_a_write_counted_say_nothing_of_it() {
    breaks(created_and_deleted([1, 1, 1]), Bug::AnyClaimTakenForEarly);
}

#[test]
fn a_name_without_room_for_all_there_was_does_not_say_it() {
    let tasks = [(replace(None, B), 1), (replace(B, C), 1), (replace(C, D), 1)];
    let scenario = Scenario {
        remembers: 1,
        timeouts: 0,
        ..scenario(None, &tasks)
    };
    breaks(scenario, Bug::CutNameTakenForAllThereWas);
}

#[test]
fn a_timeout_is_no_failure() {
    breaks(write_against_delete(), Bug::TimeoutTakenForFailure);
}

#[test]
fn a_value_is_read_once_firm() {
    breaks(write_against_delete(), Bug::AnyValueTakenForFirm);
}

#[test]
fn only_a_firm_value_is_named() {
    breaks(write_against_delete(), Bug::AnyValueNamedFirm);
}

#[test]
fn a_claim_is_sent_once() {
    breaks(write_against_delete(), Bug::SendsTheClaimAgain);
}

#[test]
fn a_value_is_chosen_after_claiming() {
    breaks(write_against_delete(), Bug::ProposesFromTheFirstListing);
}

#[test]
fn a_finished_value_keeps_its_name() {
    breaks(write_against_delete(), Bug::FinishesInItsOwnName);
}

#[test]
fn a_write_is_confirmed_by_a_listing() {
    breaks(write_against_delete(), Bug::AnswersWithoutConfirming);
}

#[test]
fn a_write_is_confirmed_with_its_claim() {
    breaks(sweeping(), Bug::ClaimNotLookedForAgain);
}

#[test]
fn cleaning_waits_for_a_firm_value() {
    breaks(write_against_delete(), Bug::CleansWithoutConfirming);
}

#[test]
fn claims_above_a_firm_value_stay() {
    breaks(sweeping(), Bug::CleansClaimsAbove);
}

/// Hole B9. The deletion is firm, and two processes clean up: one listed before the claim of a slow
/// writer arrived, and the other one after. The first takes the deletion away without knowing of the
/// claim. The writer sees no key, writes and is told that it did. Then the delete that the second
/// sent for its claim arrives, and by rule V the value goes.
#[test]
fn a_deletion_is_taken_away_by_who_wrote_it() {
    breaks(two_cleaners_and_a_blind_writer(), Bug::SweepsTheDeletionOfAnother);
}

/// The same, when whoever creates the key lists it first.
#[test]
#[ignore = "takes a quarter of a minute: for a stress run"]
fn a_deletion_is_taken_away_by_who_wrote_it_for_longer() {
    breaks(two_cleaners(), Bug::SweepsTheDeletionOfAnother);
}

/// The value of a write that was given up comes after its key was deleted. The counters have started
/// again, so its ballot is above whatever is written next.
#[test]
fn a_value_that_comes_after_its_claim_is_gone_goes_too() {
    let bug = Some(Bug::LeavesContentWithoutClaim);
    let scenario = Scenario {
        bug,
        ..write_against_delete()
    };
    assert!(is_broken(scenario, SWEPT));
}

#[test]
fn a_deletion_goes_last() {
    breaks(write_against_delete(), Bug::DeletionGoesWithTheRest);
}

#[test]
fn a_deletion_goes_after_every_page() {
    breaks(small_pages(), Bug::DeletionGoesAfterOnePage);
}

#[test]
fn a_split_key_is_listed_again() {
    breaks(listing_keys(), Bug::JoinsPagesOfAKey);
}

/// Hole B1: nothing in the protocol makes up for this.
#[test]
fn a_store_that_lags_behind_loses_writes() {
    breaks(same_content_again([1, 1, 1]), Bug::ListingsLagBehind);
}

fn history_of(calls: &[(u16, Expected, Value)]) -> History {
    let mut history = History::new(A);
    for (id, expected, new) in calls {
        history.begin(
            *id,
            Call::Write {
                expected: *expected,
                new: *new,
            },
        );
    }
    history
}

#[test]
fn answers_that_cannot_be_are_noticed() {
    let both = [(1, Expected::Is(A), B), (2, Expected::Is(A), C)];

    let mut twice = history_of(&both);
    twice.answer(1, Answer::Written);
    assert!(twice.is_explained());
    twice.answer(2, Answer::Written);
    assert!(!twice.is_explained(), "two replaced the same version");

    let mut undone = history_of(&both);
    undone.observe(B);
    assert!(undone.is_explained());
    undone.observe(A);
    assert!(!undone.is_explained(), "what was read went back");

    let mut untrue = history_of(&both[..1]);
    untrue.answer(1, Answer::Conflict);
    assert!(!untrue.is_explained(), "it was as expected all along");

    let mut denied = history_of(&both[..1]);
    denied.observe(B);
    denied.answer(1, Answer::Failed);
    assert!(!denied.is_explained(), "it was read, and denied after");

    let mut late = history_of(&both[..1]);
    late.answer(1, Answer::Unconfirmed);
    late.observe(A);
    late.observe(B);
    assert!(late.is_explained(), "it may be written after the answer");
    late.observe(A);
    assert!(!late.is_explained(), "and once only");

    let mut overtaken = history_of(&both[..1]);
    overtaken.answer(1, Answer::Overtaken);
    let mut before = overtaken.clone();
    before.observe(B);
    assert!(before.is_explained(), "it may have been written");
    overtaken.observe(A);
    overtaken.observe(B);
    assert!(!overtaken.is_explained(), "it was written after the answer");

    let mut stale = history_of(&[]);
    stale.begin(3, Call::Read);
    stale.answer(3, Answer::Value(B));
    assert!(!stale.is_explained(), "nobody wrote what it read");
}
