//! Random runs of the same model, with more processes, calls and keys than can be tried out whole.
//!
//! Each run comes from its seed alone: the task for each process, the size of a page, and how often
//! requests get lost, come late, and processes die.

use crate::Bug;
use crate::history::{Answer, Expected};
use crate::model::{Action, Scenario, Shown, State, Task};
use crate::store::{Request, Value};
use std::sync::atomic::{AtomicU64, Ordering};

/// Ends a run in which processes keep taking the turn from each other.
const MAX_STEPS: usize = 3000;
const LAST_BODY: u8 = 200;

/// `SplitMix64`.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mixed = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((mixed ^ (mixed >> 31)) % sides as u64) as usize
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[self.roll(from.len())]
    }

    /// Whether something that happens `rate` times in a thousand does.
    fn hits(&mut self, rate: usize) -> bool {
        self.roll(1000) < rate
    }
}

/// In a thousand.
struct Rates {
    unanswered: usize,
    late: usize,
    crash: usize,
}

pub struct Run {
    pub actions: Vec<Action>,
    pub is_explained: bool,
    /// Values without a claim that were left in a key after it was deleted.
    pub strays: usize,
    pub unconfirmed: usize,
}

/// What the runs of a search have in common.
#[derive(Debug, Clone, Copy)]
pub struct Rules {
    pub bug: Option<Bug>,
    pub sweeps: Sweeps,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sweeps {
    Never,
    AsDesigned,
    /// See `Scenario::sweeps_in_turn`.
    InTurn,
}

pub fn run(seed: u64, rules: Rules) -> Run {
    let mut dice = Dice(seed);
    let mut scenario = Scenario {
        bug: rules.bug,
        sweeps_in_turn: rules.sweeps == Sweeps::InTurn,
        ..scenario(&mut dice)
    };
    if rules.sweeps == Sweeps::Never {
        for task in scenario.processes.iter_mut().flatten() {
            if let Task::Sweep(key) = *task {
                *task = Task::Read(key);
            }
        }
    }
    let rates = Rates {
        unanswered: dice.pick(&[0, 50, 200]),
        late: dice.pick(&[20, 150, 400]),
        crash: dice.pick(&[0, 10, 40]),
    };
    let last = scenario.processes.len() - 1;
    let mut walk = Walk {
        state: scenario.start(),
        scenario,
        actions: Vec::new(),
        unconfirmed: 0,
    };
    while walk.actions.len() < MAX_STEPS && walk.state.is_explained() {
        let left: Vec<usize> = (0..last)
            .filter(|who| !walk.scenario.is_over(&walk.state, *who))
            .collect();
        if left.is_empty() {
            break;
        }
        walk.go_on(&left, &rates, &mut dice);
    }
    let strays = if walk.state.is_explained() && walk.scenario.page == usize::MAX && rules.bug.is_none() {
        walk.go_alone(last)
    } else {
        0
    };
    Run {
        is_explained: walk.state.is_explained(),
        actions: walk.actions,
        strays,
        unconfirmed: walk.unconfirmed,
    }
}

fn scenario(dice: &mut Dice) -> Scenario {
    let keys = dice.pick(&[1, 1, 2]);
    // With few of them the same content comes back, and the condition can't tell it from the first.
    let bodies = dice.pick(&[2, 200]);
    let clients = 3 + dice.roll(3);
    let mut processes: Vec<Vec<Task>> = Vec::with_capacity(clients + 1);
    for _ in 0..clients {
        processes.push((0..4).map(|_| task(dice, keys, bodies)).collect());
    }
    processes.push(vec![
        Task::Read(0),
        Task::WriteOverSeen(0, Some(LAST_BODY)),
        Task::Write(0, Expected::Any, None),
    ]);
    let creates_blindly = dice.hits(500);
    let mut ballots = vec![10; clients];
    // Alone, one is enough for anything that was looked at first.
    ballots.push(if creates_blindly { 2 } else { 1 });
    Scenario {
        initial: dice.pick(&[None, Some(1)]),
        keys,
        processes,
        ballots,
        page: dice.pick(&[usize::MAX, usize::MAX, 4, 7]),
        timeouts: u8::MAX,
        crashes: u8::MAX,
        fetches: true,
        cleans_strays: dice.hits(500),
        creates_blindly,
        ..Scenario::default()
    }
}

fn task(dice: &mut Dice, keys: usize, bodies: usize) -> Task {
    let key = dice.roll(keys);
    let body = |dice: &mut Dice| -> Value { (!dice.hits(300)).then(|| dice.roll(bodies) as u8) };
    match dice.roll(20) {
        0..=4 => Task::Read(key),
        5..=13 => Task::WriteOverSeen(key, body(dice)),
        14..=15 => Task::Write(key, Expected::Is(body(dice)), body(dice)),
        16..=17 => Task::Write(key, Expected::Any, body(dice)),
        18 => Task::Sweep(key),
        _ => Task::Scan,
    }
}

struct Walk {
    scenario: Scenario,
    state: State,
    actions: Vec<Action>,
    unconfirmed: usize,
}

impl Walk {
    fn take(&mut self, action: Action) {
        self.scenario.apply(&mut self.state, &action);
        self.actions.push(action);
    }

    /// Every number once, in no order.
    fn new_tie(&self) -> i16 {
        (self.actions.len() as u16).wrapping_mul(40503) as i16
    }

    fn go_on(&mut self, left: &[usize], rates: &Rates, dice: &mut Dice) {
        let key = dice.roll(self.state.keys.len());
        if dice.hits(rates.late) && !self.state.keys[key].on_their_way.is_empty() {
            let request = dice.pick(&self.state.keys[key].on_their_way);
            return self.take(Action::Arrive(key, request));
        }
        let cleaning = Scenario::cleanings(&self.state).next();
        if let Some(action) = cleaning.filter(|_| dice.hits(200)) {
            return self.take(action);
        }
        let who = dice.pick(left);
        if self.state.can_crash(who) && dice.hits(rates.crash) {
            return self.take(Action::Crash(who));
        }
        if self.state.can_time_out(who) && dice.hits(rates.unanswered) {
            return self.take(Action::TimeOut(who));
        }
        if let Some((key, request)) = self.state.awaited(who) {
            return self.take(Action::Arrive(key, request));
        }
        let shown = dice.pick(&[Shown::Now, Shown::Stale]);
        self.take(Action::Step(who, self.new_tie(), shown));
        let is_unconfirmed = self.state.processes[who].last_answer == Some(Answer::Unconfirmed);
        self.unconfirmed += usize::from(is_unconfirmed && self.state.is_idle(who));
    }

    /// Whatever the others left, one process that nobody gets in the way of has to manage: the dead
    /// don't block a key.
    fn go_alone(&mut self, who: usize) -> usize {
        while !self.scenario.is_over(&self.state, who) {
            match self.state.awaited(who) {
                Some((key, request)) => self.take(Action::Arrive(key, request)),
                None => {
                    self.take(Action::Step(who, self.new_tie(), Shown::Now));
                    let answer = self.state.processes[who].last_answer;
                    assert!(
                        matches!(answer, None | Some(Answer::Value(_) | Answer::Written)),
                        "alone, it got {answer:?}"
                    );
                }
            }
        }
        loop {
            let is_delete = |request: &&Request| matches!(request, Request::Delete(_));
            let delete = self.state.keys[0].on_their_way.iter().find(is_delete).copied();
            let next = delete.map(|request| Action::Arrive(0, request));
            let Some(action) = next.or_else(|| Scenario::cleanings(&self.state).next()) else {
                break;
            };
            self.take(action);
        }
        let left = &self.state.keys[0].objects;
        assert_eq!(left.claims().count(), 0, "a deleted key left claims: {left:?}");
        let strays = left.names().count();
        assert!(strays == 0 || !self.scenario.cleans_strays, "strays are left: {left:?}");
        strays
    }
}

#[derive(Debug, Default)]
pub struct Totals {
    pub actions: AtomicU64,
    pub unconfirmed: AtomicU64,
    pub with_strays: AtomicU64,
}

/// The first seed found whose answers can't be explained.
pub fn search(seeds: std::ops::Range<u64>, rules: Rules, threads: usize) -> (Option<u64>, Totals) {
    let next = AtomicU64::new(seeds.start);
    let found = AtomicU64::new(u64::MAX);
    let totals = Totals::default();
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                while found.load(Ordering::Relaxed) == u64::MAX {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= seeds.end {
                        break;
                    }
                    let run = run(seed, rules);
                    totals.actions.fetch_add(run.actions.len() as u64, Ordering::Relaxed);
                    totals.unconfirmed.fetch_add(run.unconfirmed as u64, Ordering::Relaxed);
                    totals
                        .with_strays
                        .fetch_add(u64::from(run.strays > 0), Ordering::Relaxed);
                    if !run.is_explained {
                        found.fetch_min(seed, Ordering::Relaxed);
                    }
                }
            });
        }
    });
    let found = found.into_inner();
    ((found != u64::MAX).then_some(found), totals)
}
