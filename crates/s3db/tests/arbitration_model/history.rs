//! Whether the answers that the callers got can be explained by a key that changes in one instant
//! per call.
//!
//! It follows every explanation at once as the calls go on, instead of searching for one at the end:
//! that makes it part of the state, so that runs with the same explanations left are the same run.

use super::store::{CallId, Value};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Expected {
    Is(Value),
    /// An unconditional write or delete.
    Any,
}

impl Expected {
    pub fn is_met(self, value: Value) -> bool {
        self == Expected::Any || self == Expected::Is(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Call {
    Read,
    Write { expected: Expected, new: Value },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Answer {
    Value(Value),
    Written,
    /// That it was written, going only by what the value above it says that it replaced. Nobody can tell whether the store
    /// had kept it as it was sent.
    WrittenOver,
    Conflict,
    /// An error that promises that nothing was written.
    Failed,
    /// It may have been written, or be written at any later moment.
    Unconfirmed,
    /// It may have been written, and if it wasn't by now it never will be.
    Overtaken,
}

/// Where a call may be, in one explanation.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Progress {
    /// It hasn't written. These are the values that the key has had since it began.
    Waiting(BTreeSet<Value>),
    Written,
    /// Nobody waits for it any more, and it may still write.
    Open,
    /// The key has what the store made of its value, and it may still put there what it was.
    Garbled,
    /// The same, and nobody waits for it any more.
    OpenAndGarbled,
    /// Somebody else wrote over what the store had made of it.
    GarbledAndReplaced,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Explanation {
    value: Value,
    calls: BTreeMap<CallId, Progress>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct History {
    calls: BTreeMap<CallId, Call>,
    /// Those whose value the store may not keep as it was sent, and what is there then.
    garbled: BTreeMap<CallId, Value>,
    explanations: BTreeSet<Explanation>,
}

impl History {
    pub fn new(value: Value) -> Self {
        let first = Explanation {
            value,
            calls: BTreeMap::new(),
        };
        History {
            calls: BTreeMap::new(),
            garbled: BTreeMap::new(),
            explanations: BTreeSet::from([first]),
        }
    }

    pub fn is_explained(&self) -> bool {
        !self.explanations.is_empty()
    }

    pub fn begin(&mut self, id: CallId, call: Call) {
        self.calls.insert(id, call);
        self.update(|mut explanation| {
            let seen = BTreeSet::from([explanation.value]);
            explanation.calls.insert(id, Progress::Waiting(seen));
            Some(explanation)
        });
    }

    /// The store may say that it has the value of this call, and have `other` in its place, which nobody else can tell.
    pub fn garble(&mut self, id: CallId, other: Value) {
        self.garbled.insert(id, other);
    }

    /// Somebody could read `value` right now.
    pub fn observe(&mut self, value: Value) {
        self.settle(|explanation| explanation.value == value);
    }

    pub fn answer(&mut self, id: CallId, answer: Answer) {
        let Some(call) = self.calls.get(&id).copied() else {
            return;
        };
        let has_seen = |explanation: &Explanation, is_it: &dyn Fn(Value) -> bool| matches!(explanation.calls.get(&id), Some(Progress::Waiting(seen)) if seen.iter().any(|value| is_it(*value)));
        match (answer, call) {
            (Answer::Value(read), _) => self.settle(|it| has_seen(it, &|value| value == read)),
            (Answer::Written, _) => self.settle(|it| it.calls.get(&id) == Some(&Progress::Written)),
            (Answer::WrittenOver, _) => self.settle(|it| {
                let progress = it.calls.get(&id);
                matches!(progress, Some(Progress::Written | Progress::GarbledAndReplaced))
            }),
            (Answer::Conflict, Call::Write { expected, .. }) => {
                self.settle(|it| has_seen(it, &|value| !expected.is_met(value)));
            }
            (Answer::Failed, _) => self.update(|it| has_seen(&it, &|_| true).then_some(it)),
            (Answer::Unconfirmed, Call::Write { .. }) => {
                self.update(|mut it| {
                    let left = match it.calls.remove(&id) {
                        None | Some(Progress::Written | Progress::GarbledAndReplaced) => None,
                        Some(Progress::Garbled | Progress::OpenAndGarbled) => Some(Progress::OpenAndGarbled),
                        Some(Progress::Waiting(_) | Progress::Open) => Some(Progress::Open),
                    };
                    it.calls.extend(left.map(|progress| (id, progress)));
                    Some(it)
                });
                return;
            }
            (Answer::Overtaken, Call::Write { .. }) => {
                let unwritten = self.explanations.clone();
                // It is also what is said of what the store made of a value, once somebody wrote over it.
                self.settle(|it| {
                    let progress = it.calls.get(&id);
                    matches!(progress, Some(Progress::Written | Progress::GarbledAndReplaced))
                });
                self.explanations.extend(unwritten);
            }
            (Answer::Conflict | Answer::Unconfirmed | Answer::Overtaken, Call::Read) => {}
        }
        self.calls.remove(&id);
        self.update(|mut it| {
            it.calls.remove(&id);
            Some(it)
        });
    }

    fn update(&mut self, change: impl Fn(Explanation) -> Option<Explanation>) {
        self.explanations = std::mem::take(&mut self.explanations)
            .into_iter()
            .filter_map(change)
            .collect();
    }

    /// Lets calls write, in every order there is, until `is_enough`. No further than that: what
    /// doesn't need to have happened yet can still happen later.
    fn settle(&mut self, is_enough: impl Fn(&Explanation) -> bool) {
        let mut left: Vec<Explanation> = std::mem::take(&mut self.explanations).into_iter().collect();
        let mut tried = BTreeSet::new();
        while let Some(explanation) = left.pop() {
            if is_enough(&explanation) {
                self.explanations.insert(explanation);
                continue;
            }
            for (id, progress) in &explanation.calls {
                let Some(Call::Write { expected, new }) = self.calls.get(id) else {
                    continue;
                };
                let writes = match progress {
                    Progress::Written | Progress::GarbledAndReplaced => continue,
                    Progress::Waiting(_) | Progress::Open if !expected.is_met(explanation.value) => continue,
                    Progress::Waiting(_) | Progress::Open => {
                        [*new].into_iter().chain(self.garbled.get(id).copied()).collect()
                    }
                    Progress::Garbled | Progress::OpenAndGarbled => vec![*new],
                };
                for value in writes {
                    let next = explanation.after(*id, value, value != *new);
                    if tried.insert(next.clone()) {
                        left.push(next);
                    }
                }
            }
        }
    }
}

impl Explanation {
    fn after(&self, id: CallId, new: Value, is_garbled: bool) -> Self {
        let mut next = self.clone();
        next.value = new;
        let is_open = matches!(next.calls.remove(&id), Some(Progress::Open | Progress::OpenAndGarbled));
        for progress in next.calls.values_mut() {
            match progress {
                Progress::Waiting(seen) => {
                    seen.insert(new);
                }
                Progress::Garbled => *progress = Progress::GarbledAndReplaced,
                Progress::OpenAndGarbled => *progress = Progress::GarbledAndReplaced,
                Progress::Written | Progress::Open | Progress::GarbledAndReplaced => {}
            }
        }
        let progress = match (is_garbled, is_open) {
            (true, true) => Progress::OpenAndGarbled,
            (true, false) => Progress::Garbled,
            (false, true) => return next,
            (false, false) => Progress::Written,
        };
        next.calls.insert(id, progress);
        next
    }
}
