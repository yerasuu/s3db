//! What the processes do, one request at a time.
//!
//! A step of a process is a listing, what it decides from it and the request that it sends. Taking
//! them together leaves nothing out: a process that stops in between is one whose request takes
//! longer to arrive. One that dies is one that takes no more steps.

use crate::Bug;
use crate::history::{Answer, Call, Expected, History};
use crate::store::{
    Ballot, CUT, CallId, Claim, Entry, GARBLED, Listing, ObjectId, Objects, Part, Replaced, Request, Value, View,
    Written,
};
use stateright::{Model, Property};
use std::collections::{BTreeMap, BTreeSet};

pub const EXPLAINED: &str = "the answers can be explained";
pub const CLOSED: &str = "nothing of a dead process counts once its key was closed";
/// Whoever is told that its write was overtaken looks for it where others keep what they replace, and takes it for one that
/// never was if it isn't there. That only works if it can't become the last value any more: then it was there and has been
/// replaced already, which whoever did it wrote down before, or it never will be.
pub const OVERTAKEN: &str = "a write that was overtaken is never the last value again";
pub const SWEPT: &str = "a sweep leaves no content but the last value";
/// Whoever names a value has seen all of it, and what is under a name never changes. So if it is cut, it was damaged since.
pub const NEVER_NAMED: &str = "nobody names a value that is cut";
const INITIAL: CallId = 0;
const CALLS_PER_PROCESS: usize = 16;
/// Makes another id of that of a call, for a deletion that isn't the write it was asked for.
const OF_AN_ABSENCE: CallId = 1 << 7;
/// Added to the id of a call for what it writes once it knows that what it wrote before never counted.
const AGAIN: CallId = 1 << 8;

/// The call that a write is of.
const fn call_of(by: CallId) -> CallId {
    by % OF_AN_ABSENCE
}

pub type KeyIndex = usize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Task {
    Read(KeyIndex),
    Write(KeyIndex, Expected, Value),
    /// A conditional write over what this process last knew of the key.
    WriteOverSeen(KeyIndex, Value),
    /// An unconditional write whose value is copied from an object of its own, which a sweep may take away.
    Upload(KeyIndex, Value),
    /// Takes away what a dead process left.
    Sweep(KeyIndex),
    /// Sees to it that nothing sent before it by a process that is over can count after it.
    Close(KeyIndex),
    /// Lists all the keys, page by page.
    Scan,
}

pub type Situation = fn(&Scenario, &State) -> bool;

#[derive(Debug, Clone)]
pub struct Scenario {
    /// Of every key, stored with a ballot of its own.
    pub initial: Value,
    /// The write that its name says that it replaced.
    pub initial_over: Option<CallId>,
    /// How many of the writes before it the name of a value has room for.
    pub remembers: usize,
    pub keys: usize,
    pub processes: Vec<Vec<Task>>,
    /// How many ballots a call may use before it gives up, for each process.
    pub ballots: Vec<u8>,
    /// Objects in a page of a listing.
    pub page: usize,
    /// Requests whose sender stops waiting for the answer, in all.
    pub timeouts: u8,
    pub crashes: u8,
    /// Values of which the store only keeps part, in all, though it says that it stored them.
    pub cuts: u8,
    /// The same with those that it keeps with other bytes, as many as there were. Only for keys that fit in a page: in
    /// several, a copy like that can hide that there is a good one further down.
    pub garbles: u8,
    /// Whether to read a value takes another request after the listing, as it does. What is under a
    /// name never changes, so it only matters that the object may have gone.
    pub fetches: bool,
    /// Whether creating a key skips the first listing, as when its place in a log is known to be free.
    pub creates_blindly: bool,
    /// Claims of dead processes above the initial value of every key.
    pub abandoned: u16,
    /// Whether a sweep that takes them for abandoned may remove the uploads, at any moment.
    pub loses_uploads: bool,
    pub bug: Option<Bug>,
    /// What has to happen in some run, or the scenario proves less than it says.
    pub reaches: Vec<(&'static str, Situation)>,
}

impl Default for Scenario {
    fn default() -> Self {
        Scenario {
            initial: None,
            initial_over: None,
            remembers: 2,
            keys: 1,
            processes: Vec::new(),
            ballots: Vec::new(),
            page: usize::MAX,
            timeouts: 0,
            crashes: 0,
            cuts: 0,
            garbles: 0,
            fetches: false,
            creates_blindly: false,
            abandoned: 0,
            loses_uploads: false,
            bug: None,
            reaches: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Key {
    pub objects: Objects,
    /// Before the last request that arrived. Only for a store with stale listings.
    before: Option<Objects>,
    pub on_their_way: Vec<Request>,
    pub cleaners: BTreeSet<Cleaner>,
    pub history: History,
    /// The writes whose upload is gone.
    lost_uploads: BTreeSet<CallId>,
    /// The values that are copied from one.
    uploaded: BTreeSet<(Ballot, CallId)>,
    /// The writes whose callers were told that they were overtaken.
    overtaken: BTreeSet<CallId>,
    /// What there was when it was closed, if there was nobody else left then.
    closed: Option<Value>,
    /// The first and the last ballot there was with each counter.
    ties: BTreeMap<u16, (i16, i16)>,
}

/// Takes a deletion away. Only who wrote it has one: until all that is below has gone, its ballot
/// stands in the way of every claim that somebody may be deleting. A value that had more below than
/// fits in a page has one too, which leaves the value.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Cleaner {
    last: Ballot,
    /// What has to be gone before it goes on.
    first: BTreeSet<ObjectId>,
    has_more: bool,
}

/// The last value that a call sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Sent {
    ballot: Ballot,
    /// The write that it was to replace.
    over: Option<CallId>,
    /// Whether that is an earlier one of the same call, which the store garbled.
    mends: bool,
    /// Whether the store was seen not to have this one as it was sent either.
    is_garbled: bool,
    /// Whether it was sent under an earlier ballot too, and wasn't seen to be cut there.
    is_elsewhere: bool,
    /// Whether all that the store ever had of it was seen to be cut, so it never counted.
    is_cut: bool,
}

/// What became of a write, as told by what the last one replaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Fate {
    /// It is among the replaced, so it was there.
    Landed,
    /// Another replaced the same as it was to replace, so it never was and never will be.
    Missed,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Phase {
    /// Steps 1 and 2 of the design are next.
    Look,
    /// Waits for its claim to arrive, and then takes steps 3 and 4.
    Claimed {
        ballot: Ballot,
        has_arrived: bool,
    },
    /// Waits for its value to arrive, and then takes step 5.
    Wrote {
        ballot: Ballot,
        /// `None` to look at what has become of its own, now that what is above is firm.
        then: Option<Answer>,
        has_arrived: bool,
        /// That there was nothing to copy, with what to say then.
        is_gone: Option<Answer>,
    },
    /// Has its turn, and there was no value in the first page. It goes over the others until there is.
    Gather {
        ballot: Ballot,
        joined: Objects,
    },
    Fetch(Ballot, Value),
    Scan {
        next: KeyIndex,
        after: Option<ObjectId>,
        joined: Objects,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Running {
    id: CallId,
    /// The name of what it writes.
    by: CallId,
    key: KeyIndex,
    /// `None` for a sweep, that nobody waits for.
    call: Option<Call>,
    /// For a sweep, whether it is a [`Task::Close`] that began with nobody else left.
    closes: bool,
    is_lone: bool,
    /// Whether what it writes is copied from an upload of its own.
    is_uploaded: bool,
    /// What it says if that turns out to be gone.
    if_gone: Answer,
    is_new: bool,
    ballots_left: u8,
    sent: Option<Sent>,
    /// The claims that were there before anything that it sent could count, over a key without a value.
    early: BTreeSet<Ballot>,
    /// Whether what it sent can't count any more, as what came above it is firm.
    is_overtaken: bool,
    told: Option<Fate>,
    phase: Phase,
    /// Only in the variant that doesn't list again.
    first_listing: Option<Listing>,
    /// Keys that a scan has to read on their own.
    to_read: Vec<KeyIndex>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Process {
    pub next: usize,
    running: Option<Running>,
    /// What it last knew of each key.
    pub seen: Vec<Value>,
    pub last_answer: Option<Answer>,
    /// Of the last write of its own that it only knew of by the one above.
    pub told: Option<Fate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct State {
    pub keys: Vec<Key>,
    pub processes: Vec<Process>,
    timeouts: u8,
    crashes: u8,
    cuts: u8,
    garbles: u8,
}

/// Which listing a process gets. All but `Now` only in the variant without what the protocol asks
/// of the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shown {
    Now,
    Stale,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Arrive(KeyIndex, Request),
    /// The same, and the store has this in place of the value.
    ArriveAs(KeyIndex, Request, Value),
    /// With the random half of the ballot, if it takes one.
    Step(usize, i16, Shown),
    TimeOut(usize),
    Crash(usize),
    LoseUpload(KeyIndex, CallId),
    Clean(KeyIndex, Cleaner),
}

impl Key {
    fn new(value: Value, over: Option<CallId>, abandoned: u16) -> Self {
        let mut objects = Objects::default();
        let mut ties = BTreeMap::new();
        if value.is_some() {
            let ballot = Ballot { counter: 1, tie: 0 };
            Request::Claim(ballot, Claim { firm: None }).arrive(&mut objects);
            let written = Written {
                by: INITIAL,
                over: Replaced::only(over),
                body: value,
            };
            Request::Write(ballot, written).arrive(&mut objects);
            ties.insert(1, (0, 0));
        }
        let first = objects.highest_claim();
        for counter in (1 + u16::from(first.is_some())..).take(usize::from(abandoned)) {
            let ballot = Ballot { counter, tie: 0 };
            Request::Claim(ballot, Claim { firm: first }).arrive(&mut objects);
            ties.insert(counter, (0, 0));
        }
        Key {
            objects,
            before: None,
            on_their_way: Vec::new(),
            cleaners: BTreeSet::new(),
            history: History::new(value),
            lost_uploads: BTreeSet::new(),
            uploaded: BTreeSet::new(),
            overtaken: BTreeSet::new(),
            closed: None,
            ties,
        }
    }

    fn send(&mut self, request: Request) {
        // Nothing with a name that was deleted is stored again, so another one adds nothing.
        let is_settled = matches!(request, Request::Delete(id) if !self.objects.has(id));
        if !is_settled && !(matches!(request, Request::Delete(_)) && self.on_their_way.contains(&request)) {
            let at = self.on_their_way.partition_point(|other| *other < request);
            self.on_their_way.insert(at, request);
        }
    }

    /// Whether the value of `request` is copied from an upload that is gone.
    fn has_no_source(&self, request: Request) -> bool {
        matches!(request, Request::Write(ballot, written)
            if self.lost_uploads.contains(&call_of(written.by)) && self.copies_upload(ballot, written.by))
    }

    /// Whoever finishes it copies it from the key instead, where it is under another ballot.
    fn copies_upload(&self, ballot: Ballot, by: CallId) -> bool {
        self.uploaded.contains(&(ballot, by))
    }

    fn arrive(&mut self, request: Request, bug: Option<Bug>) {
        if let Some(at) = self.on_their_way.iter().position(|other| *other == request) {
            self.on_their_way.remove(at);
        }
        if bug == Some(Bug::ListingsLagBehind) {
            self.before = Some(self.objects.clone());
        }
        if !self.has_no_source(request) {
            request.arrive(&mut self.objects);
        }
        self.observe(bug);
    }

    fn arrive_as(&mut self, request: Request, body: Value, bug: Option<Bug>) {
        self.on_their_way.retain(|other| *other != request);
        if let Request::Write(ballot, written) = request {
            // Of one that is cut nobody may ever see anything.
            if body == GARBLED {
                self.history.garble(call_of(written.by), GARBLED);
            }
            self.arrive(Request::Write(ballot, Written { body, ..written }), bug);
        }
    }

    /// Any process can read at any moment, and what it would get has to fit too. So there is no need
    /// for processes that do nothing else.
    fn observe(&mut self, bug: Option<Bug>) {
        let view = self.objects.view(bug);
        if view.is_firm {
            self.history.observe(view.body());
        }
    }

    fn take_ballot(&mut self, ballot: Ballot) {
        let ties = self.ties.entry(ballot.counter).or_insert((ballot.tie, ballot.tie));
        ties.0 = ties.0.min(ballot.tie);
        ties.1 = ties.1.max(ballot.tie);
    }

    /// Above every claim, and in a page without room for all of the key, above any value too.
    fn next_counter(listing: &Listing) -> u16 {
        let objects = &listing.objects;
        let highest = match listing.is_cut {
            true => objects.0.keys().next_back().copied(),
            false => objects.highest_claim(),
        };
        highest.map_or(0, |ballot| ballot.counter) + 1
    }

    /// The places that a new ballot can have among those with the same counter. With none, they are
    /// all the same.
    fn free_ties(&self, listing: &Listing) -> Vec<i16> {
        self.ties
            .get(&Self::next_counter(listing))
            .map_or_else(|| vec![0], |(first, last)| vec![first - 1, last + 1])
    }

    /// Step 6, and the first half of taking a deletion away.
    fn clean(&mut self, listing: &Listing, ballot: Ballot, body: Value, scenario: &Scenario) {
        let bug = scenario.bug;
        // It doesn't count and never will, since its claim was there before it and has gone. Once the
        // counters start again its ballot may be above all the new ones, so nobody else would take it.
        let is_stray = |id: &ObjectId| {
            let Entry { claim, value } = listing.objects.entry(id.ballot);
            let has_content = value.is_some_and(|written| written.body.is_some());
            claim.is_none() && !(has_content && bug == Some(Bug::LeavesContentWithoutClaim))
        };
        let below: BTreeSet<ObjectId> = listing
            .objects
            .names()
            .filter(|id| {
                // Nor does what is cut, whatever comes of its claim.
                let is_cut = id.part == Part::Value && listing.objects.entry(id.ballot).is_cut();
                id.ballot < ballot
                    || is_stray(id)
                    || is_cut && bug != Some(Bug::LeavesCutContent)
                    || (bug == Some(Bug::CleansClaimsAbove) && id.ballot > ballot)
            })
            .collect();
        for id in &below {
            self.send(Request::Delete(*id));
        }
        // Claims above it may take the whole page, and then whoever they are of cleans the rest.
        let gets_on = !listing.is_cut || !below.is_empty();
        if gets_on && (body.is_none() || listing.is_cut) {
            let is_careless = bug == Some(Bug::DeletionGoesWithTheRest);
            self.cleaners.insert(Cleaner {
                last: ballot,
                first: if is_careless { BTreeSet::new() } else { below },
                has_more: listing.is_cut && bug != Some(Bug::DeletionGoesAfterOnePage),
            });
        }
    }

    fn is_ready(&self, cleaner: &Cleaner) -> bool {
        !cleaner.first.iter().any(|id| self.objects.has(*id))
    }
}

/// Rule R: whether a value that was sent may have counted, and been replaced since.
fn lost_track(sent: Sent, by: CallId, objects: &Objects, view: &View, bug: Option<Bug>) -> bool {
    if bug == Some(Bug::WritesAgainWithoutLooking) || view.by() == Some(by) {
        return false;
    }
    let is_over_the_same = if bug == Some(Bug::AbsentTakenForSameAbsent) {
        view.by() == sent.over
    } else {
        view.by().is_some() && view.by() == sent.over
    };
    let has_claim = objects.entry(sent.ballot).claim.is_some() || bug == Some(Bug::OwnClaimNotNeeded);
    let is_highest = view.top.is_none_or(|(top, _)| top <= sent.ballot) || bug == Some(Bug::OwnClaimIsEnough);
    !(is_over_the_same || has_claim && is_highest)
}

/// Whether the last value may have gone over one that was sent, though that one isn't [`lost_track`] of. Its last ballot is
/// higher, but it was sent under another before, and who took one in between may have found it there.
fn may_be_below(sent: Sent, by: CallId, view: &View, bug: Option<Bug>) -> bool {
    let is_of_another = view.by().is_some_and(|last| last != by && Some(last) != sent.over);
    sent.is_elsewhere && is_of_another && bug != Some(Bug::GoesByItsLastBallotAlone)
}

/// What the last value says of one that was sent, for which [`lost_track`]. It only holds once that value is firm: until
/// then it may be the one that never counts.
fn fate(sent: Sent, by: CallId, view: &View, bug: Option<Bug>) -> Option<Fate> {
    if sent.is_cut {
        return Some(Fate::Missed);
    }
    let mut replaced = view.over().iter();
    if bug == Some(Bug::NotLookedForBeforeWhatItReplaced) && view.over().iter().any(|other| Some(other) == sent.over) {
        return Some(Fate::Missed);
    }
    // From the last one back, so its own is found before what it replaced.
    let told = replaced.find_map(|other| match other == by {
        true => Some(Fate::Landed),
        false => (Some(other) == sent.over).then_some(Fate::Missed),
    });
    // With no key at all there is nothing to tell one absence from another.
    let is_same_nothing = view.top.is_some() && view.over().iter().eq(sent.over);
    told.or((is_same_nothing && bug == Some(Bug::NothingReplacedTakenForTheSame)).then_some(Fate::Missed))
}

impl Scenario {
    /// Rule N: whether the value above, which is firm, comes from a key that had nothing, and that nobody had cleared since
    /// before the write of `running` could count. It says all that it replaced then, and that one isn't among it.
    ///
    /// To clear a key takes away all the claims that were there before the deletion was firm, and none comes back. So
    /// there was no deletion of that write if one of those claims is still there, or if whoever found the key without
    /// anything saw one.
    fn never_counted(&self, running: &Running, objects: &Objects, view: &View) -> bool {
        let over = view.over();
        let has_room = over.iter().count() < self.remembers || self.bug == Some(Bug::CutNameTakenForAllThereWas);
        let mut early = running.early.iter();
        let was_there =
            |claim: &Ballot| over.seen().any(|seen| seen == *claim) || objects.entry(*claim).claim.is_some();
        view.top.is_some() && has_room && early.any(was_there)
    }

    fn fate(&self, running: &Running, sent: Sent, objects: &Objects, view: &View) -> Option<Fate> {
        let told = fate(sent, running.by, view, self.bug);
        told.or_else(|| self.never_counted(running, objects, view).then_some(Fate::Missed))
    }

    fn begin(&self, state: &mut State, who: usize) -> Running {
        let process = &mut state.processes[who];
        let task = self.processes[who][process.next];
        let is_lone = (0..self.processes.len()).all(|other| other == who || self.is_over(state, other));
        let process = &mut state.processes[who];
        let id = (who * CALLS_PER_PROCESS + process.next + 1) as CallId;
        process.next += 1;
        process.last_answer = None;
        process.told = None;
        let (key, call, phase) = match task {
            Task::Read(key) => (key, Some(Call::Read), Phase::Look),
            Task::Write(key, expected, new) => (key, Some(Call::Write { expected, new }), Phase::Look),
            Task::WriteOverSeen(key, new) => {
                let expected = Expected::Is(process.seen[key]);
                (key, Some(Call::Write { expected, new }), Phase::Look)
            }
            Task::Upload(key, new) => {
                let expected = Expected::Any;
                (key, Some(Call::Write { expected, new }), Phase::Look)
            }
            Task::Sweep(key) | Task::Close(key) => (key, None, Phase::Look),
            Task::Scan => {
                let phase = Phase::Scan {
                    next: 0,
                    after: None,
                    joined: Objects::default(),
                };
                (0, Some(Call::Read), phase)
            }
        };
        if let Some(call) = call {
            for (index, other) in state.keys.iter_mut().enumerate() {
                if index == key || task == Task::Scan {
                    other.history.begin(id, call);
                }
            }
        }
        Running {
            id,
            by: id,
            key,
            call,
            closes: matches!(task, Task::Close(_)),
            is_lone,
            is_uploaded: matches!(task, Task::Upload(..)),
            if_gone: Answer::Failed,
            is_new: true,
            ballots_left: self.ballots[who],
            sent: None,
            early: BTreeSet::new(),
            is_overtaken: false,
            told: None,
            phase,
            first_listing: None,
            to_read: Vec::new(),
        }
    }

    fn step(&self, state: &mut State, who: usize, tie: i16, shown: Shown) {
        let mut running = match state.processes[who].running.take() {
            Some(running) => running,
            None => self.begin(state, who),
        };
        let answer = if let Phase::Scan { .. } = running.phase {
            self.scan(state, who, &mut running);
            None
        } else {
            let key = &mut state.keys[running.key];
            let listed = match (&key.before, shown) {
                (Some(before), Shown::Stale) => before,
                _ => &key.objects,
            };
            let listing = listed.page(None, self.page);
            match running.phase.clone() {
                Phase::Look => self.look(key, &mut running, &listing, tie),
                Phase::Claimed { ballot, .. } => {
                    let listing = running.first_listing.take().unwrap_or(listing);
                    self.take_turn(key, &mut running, &listing, ballot)
                }
                Phase::Gather { ballot, joined } => self.gather(key, &mut running, joined, ballot),
                Phase::Wrote {
                    is_gone: Some(answer), ..
                } => Some(Done::Answer(answer)),
                Phase::Wrote { ballot, then, .. } => self.confirm(key, &mut running, &listing, ballot, then),
                Phase::Fetch(ballot, body) => {
                    running.phase = Phase::Look;
                    let is_there = key.objects.entry(ballot).value.is_some();
                    is_there.then_some(Done::Answer(Answer::Value(body)))
                }
                Phase::Scan { .. } => None,
            }
        };
        let is_scan_over = !matches!(running.phase, Phase::Scan { .. }) && running.key == state.keys.len();
        state.processes[who].told = running.told.or(state.processes[who].told);
        match answer {
            Some(Done::Answer(answer)) => {
                let key = &mut state.keys[running.key];
                // One deletion more over a key that was absent by then changes nothing: it is the same that somebody else
                // finished, and took away.
                let is_settled = running.deletes() && key.objects.view(None).body().is_none();
                if answer == Answer::Overtaken && !is_settled {
                    key.overtaken.insert(running.by);
                    let mended = running.sent.filter(|sent| sent.mends).and_then(|sent| sent.over);
                    key.overtaken.extend(mended);
                }
                self.tell(state, who, running.id, running.key, answer);
                if let Some(key) = running.to_read.pop() {
                    running.key = key;
                    running.ballots_left = self.ballots[who];
                    running.phase = Phase::Look;
                    state.processes[who].running = Some(running);
                }
            }
            Some(Done::Settled) => {
                let key = &mut state.keys[running.key];
                if running.closes && running.is_lone {
                    key.closed = Some(key.objects.view(None).body());
                }
            }
            Some(Done::GaveUp) => {}
            None if is_scan_over => {}
            None => state.processes[who].running = Some(running),
        }
    }

    fn tell(&self, state: &mut State, who: usize, id: CallId, key: KeyIndex, answer: Answer) {
        let process = &mut state.processes[who];
        process.last_answer = Some(answer);
        match (answer, self.processes[who][process.next - 1]) {
            (Answer::Value(value), _) => process.seen[key] = value,
            (Answer::Written, Task::Write(_, _, new) | Task::WriteOverSeen(_, new) | Task::Upload(_, new)) => {
                process.seen[key] = new
            }
            _ => {}
        }
        let goes_by_the_next = answer == Answer::Written && process.told == Some(Fate::Landed);
        let answer = if goes_by_the_next { Answer::WrittenOver } else { answer };
        state.keys[key].history.answer(id, answer);
    }

    fn lost(&self) -> Answer {
        if self.bug == Some(Bug::LostTrackTakenForConflict) {
            Answer::Conflict
        } else {
            Answer::Overtaken
        }
    }

    /// Whether this call sends its claim without having listed anything.
    fn is_blind(&self, running: &Running) -> bool {
        let creates = matches!(
            running.call,
            Some(Call::Write {
                expected: Expected::Is(None),
                ..
            })
        );
        self.creates_blindly && creates && running.is_new
    }

    fn look(&self, key: &mut Key, running: &mut Running, listing: &Listing, tie: i16) -> Option<Done> {
        if self.is_blind(running) {
            let nothing = Objects::default();
            self.claim(key, running, &nothing.page(None, 0), tie, None);
            return None;
        }
        let objects = &listing.objects;
        let view = objects.view(self.bug);
        // Then nothing is known of the key but that it takes a ballot to find out.
        let is_unknown = listing.is_cut && view.top.is_none() && self.bug != Some(Bug::TakesACutPageForAll);
        running.notice_garbled(&view, self.bug);
        running.notice_cut(objects, self.bug);
        running.notice_late(objects, self.bug);
        let is_written = running.is_own(&view) && running.is_as_sent(&view, self.bug);
        let is_sure = view.is_firm || self.bug == Some(Bug::GoesByALooseValue);
        if let Some(sent) = running.sent
            && !is_unknown
            && lost_track(sent, running.by, objects, &view, self.bug)
        {
            running.is_overtaken |= self.bug == Some(Bug::OvertakenByALooseValue);
            match self.fate(running, sent, objects, &view) {
                None if is_sure || running.is_overtaken => return Some(Done::Answer(self.lost())),
                Some(fate) if is_sure && sent.was_replaced_garbled(fate, self.bug) => {
                    return Some(Done::Answer(Answer::Overtaken));
                }
                Some(Fate::Landed) if is_sure => return Some(running.is_told_that_it_landed()),
                Some(Fate::Missed) if is_sure => running.forget(),
                // It takes a ballot to make it firm. The driver looks a few times more before, which here is to be slow.
                _ => {}
            }
        }
        let sent = running.sent.filter(|sent| !sent.is_cut);
        let give_up = match sent {
            Some(_) if running.is_overtaken => Answer::Overtaken,
            Some(_) => Answer::Unconfirmed,
            None => Answer::Failed,
        };
        match (running.call, sent) {
            _ if is_unknown => {}
            (Some(Call::Read), _) if view.is_firm => {
                let Some((ballot, _)) = view.top.filter(|_| self.fetches) else {
                    return Some(Done::Answer(Answer::Value(view.body())));
                };
                running.phase = Phase::Fetch(ballot, view.body());
                return None;
            }
            (Some(Call::Write { .. }), _) if view.is_firm && is_written => {
                return Some(Done::Answer(Answer::Written));
            }
            (Some(Call::Write { expected, .. }), None) if view.is_firm && !expected.is_met(view.body()) => {
                return Some(Done::Answer(Answer::Conflict));
            }
            (Some(Call::Write { new: None, .. }), None) if objects.0.is_empty() => {
                return Some(Done::Answer(Answer::Written));
            }
            (None, _) if objects.0.is_empty() => return Some(Done::Settled),
            (None, _) if objects.claims().next().is_none() && self.bug != Some(Bug::LeavesContentWithoutClaim) => {
                // Nothing here can count again, so it needs no ballot over it.
                for id in objects.names() {
                    key.send(Request::Delete(id));
                }
                return Some(Done::Settled);
            }
            // Anything else goes by proposing over it what there is, or that there is nothing: a value that isn't firm, a
            // claim without one, and the deletion of another.
            (None, _) if view.is_firm && self.can_stay(running, listing, &view) => {
                if let Some((top, written)) = view.top {
                    key.clean(listing, top, written.body, self);
                }
                return Some(Done::Settled);
            }
            _ => {}
        }
        if running.ballots_left == 0 {
            return Some(running.call.map_or(Done::GaveUp, |_| Done::Answer(give_up)));
        }
        let names_it = view.is_firm || self.bug == Some(Bug::AnyValueNamedFirm);
        let firm = view.top.filter(|_| names_it).map(|(top, _)| top);
        self.claim(key, running, listing, tie, firm);
        None
    }

    /// Whether the firm value of a key needs nothing but to have what is below it removed.
    fn can_stay(&self, running: &Running, listing: &Listing, view: &View) -> bool {
        let objects = &listing.objects;
        let is_deletion = view.body().is_none();
        if is_deletion {
            return view.top.is_some() && self.bug == Some(Bug::SweepsTheDeletionOfAnother);
        }
        let closes = running.closes && self.bug != Some(Bug::ClosesOnlyWhatASweepWould);
        let top = view.top.map(|(top, _)| top);
        // With that many claims above, what is below isn't even in the page.
        let is_out_of_reach = listing.is_cut && objects.0.keys().next().copied() == top;
        !is_out_of_reach && (!closes || objects.highest_claim() == top)
    }

    fn claim(&self, key: &mut Key, running: &mut Running, listing: &Listing, tie: i16, firm: Option<Ballot>) {
        running.is_new = false;
        running.ballots_left -= 1;
        let ballot = Ballot {
            counter: Key::next_counter(listing),
            tie,
        };
        key.take_ballot(ballot);
        key.send(Request::Claim(ballot, Claim { firm }));
        running.phase = Phase::Claimed {
            ballot,
            has_arrived: false,
        };
        if self.bug == Some(Bug::ProposesFromTheFirstListing) {
            let mut listing = listing.clone();
            listing.objects.0.entry(ballot).or_default().claim = Some(Claim { firm });
            running.first_listing = Some(listing);
        }
        if self.bug == Some(Bug::GathersBeforeClaiming) && listing.is_cut && listing.objects.view(None).top.is_none() {
            let mut objects = key.objects.clone();
            objects.0.entry(ballot).or_default().claim = Some(Claim { firm });
            running.first_listing = Some(Listing { objects, is_cut: false });
        }
    }

    fn take_turn(&self, key: &mut Key, running: &mut Running, listing: &Listing, ballot: Ballot) -> Option<Done> {
        let objects = &listing.objects;
        let is_highest = objects.highest_claim() == Some(ballot);
        if !is_highest && self.bug != Some(Bug::WritesOutOfTurn) {
            running.phase = Phase::Look;
            return None;
        }
        if listing.is_cut && objects.view(self.bug).top.is_none() && self.bug != Some(Bug::TakesACutPageForAll) {
            let joined = objects.clone();
            running.phase = Phase::Gather { ballot, joined };
            return None;
        }
        self.propose(key, running, objects, ballot, false)
    }

    /// One more page, now that the claim of `ballot` is there.
    fn gather(&self, key: &mut Key, running: &mut Running, mut joined: Objects, ballot: Ballot) -> Option<Done> {
        let page = key.objects.page(joined.names().last(), self.page);
        joined.join(&page.objects);
        if page.is_cut && joined.view(self.bug).top.is_none() {
            running.phase = Phase::Gather { ballot, joined };
            return None;
        }
        self.propose(key, running, &joined, ballot, true)
    }

    /// Steps 3 and 4. What was `gathered` from several pages is written again even if it is firm, and so is its absence:
    /// whoever comes next finds it in the first one.
    fn propose(
        &self,
        key: &mut Key,
        running: &mut Running,
        objects: &Objects,
        ballot: Ballot,
        gathered: bool,
    ) -> Option<Done> {
        let view = objects.view(self.bug);
        running.notice_garbled(&view, self.bug);
        running.notice_cut(objects, self.bug);
        // Whoever has nothing to write has come this far to leave something on top.
        let mut settles = gathered || running.call.is_none();
        let mut waits_for_another = false;
        if let Some(sent) = running.sent
            && lost_track(sent, running.by, objects, &view, self.bug)
        {
            running.is_overtaken |= self.bug == Some(Bug::OvertakenByALooseValue);
            let is_sure = view.is_firm && !gathered || self.bug == Some(Bug::GoesByALooseValue);
            match self.fate(running, sent, objects, &view) {
                None if is_sure || running.is_overtaken => return Some(Done::Answer(self.lost())),
                Some(fate) if is_sure && sent.was_replaced_garbled(fate, self.bug) => {
                    return Some(Done::Answer(Answer::Overtaken));
                }
                Some(Fate::Landed) if is_sure => return Some(running.is_told_that_it_landed()),
                Some(Fate::Missed) if is_sure || self.bug == Some(Bug::ForgetsOverALooseValue) => running.forget(),
                _ => waits_for_another = true,
            }
        } else if running
            .sent
            .is_some_and(|sent| may_be_below(sent, running.by, &view, self.bug))
        {
            // Once that value is above all that it sent, it tells as any other.
            waits_for_another = true;
            settles = true;
        }
        let has_sent = running.sent.is_some_and(|sent| !sent.is_cut);
        let (written, then) = match running.call {
            Some(Call::Write { .. }) if waits_for_another => (None, None),
            Some(Call::Write { expected, new }) => {
                let is_own = running.is_own(&view);
                let is_there = is_own && running.is_as_sent(&view, self.bug);
                let mends = running.sent.is_some_and(|sent| sent.mends);
                if !is_there && view.by() == Some(running.by) {
                    // Somebody may have read what the store made of it and be writing over that, so this is another write.
                    running.by += AGAIN;
                }
                let own = Written {
                    by: view.by().filter(|_| is_there).unwrap_or(running.by),
                    // Under any other ballot it still replaced the same.
                    over: match (is_there, running.sent) {
                        (true, Some(sent)) if self.bug == Some(Bug::WritesAgainOverWhatItLastSaw) => {
                            Replaced::only(sent.over)
                        }
                        (true, _) => view.over(),
                        (false, _) => {
                            let claims = objects.claims().map(|(other, _)| other);
                            let of_others: Vec<_> = claims.filter(|other| *other != ballot).collect();
                            Replaced::by_what_goes_over(&view, &of_others, self.remembers)
                        }
                    },
                    body: new,
                };
                if is_there {
                    if let Some(sent) = running.sent.as_mut()
                        && self.bug == Some(Bug::GoesByTheBallotItLastSent)
                    {
                        sent.ballot = ballot;
                    }
                    (Some(own), Some(Answer::Written))
                } else if is_own || !mends && expected.is_met(view.body()) {
                    // Several pages are of different moments.
                    if view.body().is_none() && !gathered {
                        running.early.extend(objects.claims().map(|(ballot, _)| ballot));
                    }
                    let before = running.sent.filter(|_| !is_own);
                    running.sent = Some(Sent {
                        ballot,
                        over: view.by(),
                        mends: is_own,
                        is_garbled: false,
                        is_elsewhere: before.is_some_and(|before| !before.is_cut),
                        is_cut: false,
                    });
                    (Some(own), Some(Answer::Written))
                } else if has_sent && self.bug != Some(Bug::ConflictAfterSending) {
                    (None, Some(Answer::Overtaken))
                } else {
                    (None, Some(Answer::Conflict))
                }
            }
            Some(Call::Read) | None => (None, Some(Answer::Value(view.body()))),
        };
        let written = match (written, view.top) {
            (Some(written), _) => written,
            // Somebody else's value, that this one finishes.
            (None, Some((_, others))) if settles || !view.is_firm => {
                let by = if self.bug == Some(Bug::FinishesInItsOwnName) {
                    running.by
                } else {
                    others.by
                };
                let over = match self.bug == Some(Bug::FinishesWithoutWhatItReplaced) {
                    true => Replaced::default(),
                    false => others.over,
                };
                Written { by, over, ..others }
            }
            (None, None) if settles => Written {
                by: if self.bug == Some(Bug::SettlesAbsenceInItsOwnName) {
                    running.by
                } else {
                    running.by | OF_AN_ABSENCE
                },
                over: Replaced::default(),
                body: None,
            },
            (None, _) => return then.map(Done::Answer),
        };
        let is_gone = match has_sent && self.bug != Some(Bug::GoneUploadTakenForFailure) {
            true => Answer::Unconfirmed,
            false => Answer::Failed,
        };
        if running.is_uploaded && call_of(written.by) == running.id && written.body.is_some() {
            key.uploaded.insert((ballot, running.by));
        }
        running.if_gone = is_gone;
        key.send(Request::Write(ballot, written));
        running.phase = Phase::Wrote {
            ballot,
            then,
            has_arrived: false,
            is_gone: None,
        };
        None
    }

    fn confirm(
        &self,
        key: &mut Key,
        running: &mut Running,
        listing: &Listing,
        ballot: Ballot,
        then: Option<Answer>,
    ) -> Option<Done> {
        let objects = &listing.objects;
        let entry = objects.entry(ballot);
        let has_claim = entry.claim.is_some() || self.bug == Some(Bug::ClaimNotLookedForAgain);
        let is_highest = objects.highest_claim().is_none_or(|highest| highest <= ballot);
        let view = objects.view(self.bug);
        running.notice_garbled(&view, self.bug);
        running.notice_cut(objects, self.bug);
        running.notice_late(objects, self.bug);
        let is_there = entry.value.is_some() && (!entry.is_cut() || self.bug == Some(Bug::CutValueCounts));
        // What is below goes now, and that may be the only good one.
        let hides_a_good_one = !view.is_firm && view.top.is_some_and(|(top, _)| top == ballot);
        let is_as_sent = then != Some(Answer::Written)
            || entry
                .value
                .is_none_or(|written| running.has_sent(written.body, self.bug));
        let is_done = is_there && has_claim && is_highest && !hides_a_good_one && is_as_sent;
        let cleans_early = self.bug == Some(Bug::CleansWithoutConfirming) && entry.value.is_some();
        if let Some(written) = entry.value.filter(|_| is_done || cleans_early) {
            key.clean(listing, ballot, written.body, self);
        }
        if (is_done || self.bug == Some(Bug::AnswersWithoutConfirming))
            && let Some(then) = then
        {
            return Some(running.call.map_or(Done::Settled, |_| Done::Answer(then)));
        }
        // What it put there is of another, and its own is below.
        running.is_overtaken |= is_done;
        running.phase = Phase::Look;
        None
    }

    fn scan(&self, state: &mut State, who: usize, running: &mut Running) {
        let Phase::Scan { next, after, joined } = &mut running.phase else {
            return;
        };
        let mut left = self.page;
        let mut read = Vec::new();
        while *next < state.keys.len() && left > 0 {
            let page = state.keys[*next].objects.page(*after, left);
            let shown = page.objects.names().count();
            left -= shown;
            // Nobody can tell that a key was over when the page is too.
            let is_split = page.is_cut || (left == 0 && *next + 1 < state.keys.len());
            joined.join(&page.objects);
            if is_split && self.bug == Some(Bug::JoinsPagesOfAKey) {
                *after = page.objects.names().last().or(*after);
                break;
            }
            let view = joined.view(self.bug);
            if view.is_firm && !is_split {
                read.push((*next, view.body()));
            } else {
                running.to_read.push(*next);
            }
            *joined = Objects::default();
            *after = None;
            *next += 1;
        }
        if *next == state.keys.len() {
            running.phase = Phase::Look;
            running.key = running.to_read.pop().unwrap_or(state.keys.len());
        }
        for (key, value) in read {
            self.tell(state, who, running.id, key, Answer::Value(value));
        }
    }

    fn clean_further(&self, key: &mut Key, cleaner: &Cleaner) {
        key.cleaners.remove(cleaner);
        if !cleaner.has_more {
            for part in [Part::Value, Part::Claim] {
                key.send(Request::Delete(ObjectId {
                    ballot: cleaner.last,
                    part,
                }));
            }
            return;
        }
        let listing = key.objects.page(None, self.page);
        let view = listing.objects.view(self.bug);
        if let Some((top, written)) = view.top.filter(|(top, _)| view.is_firm && *top == cleaner.last) {
            key.clean(&listing, top, written.body, self);
        }
    }

    pub fn start(&self) -> State {
        let process = Process {
            next: 0,
            running: None,
            seen: vec![self.initial; self.keys],
            last_answer: None,
            told: None,
        };
        State {
            keys: vec![Key::new(self.initial, self.initial_over, self.abandoned); self.keys],
            processes: vec![process; self.processes.len()],
            timeouts: self.timeouts,
            crashes: self.crashes,
            cuts: self.cuts,
            garbles: self.garbles,
        }
    }

    pub fn is_over(&self, state: &State, who: usize) -> bool {
        let process = &state.processes[who];
        process.running.is_none() && process.next == self.processes[who].len()
    }

    /// The listings and the ballots that the next step of a process can have, or nothing if it waits.
    pub fn steps(&self, state: &State, who: usize) -> Vec<Action> {
        if self.is_over(state, who) {
            return Vec::new();
        }
        let running = state.processes[who].running.as_ref();
        let is_waiting = running.is_some_and(Running::is_waiting);
        if is_waiting {
            return Vec::new();
        }
        let process = &state.processes[who];
        let (looks_at, is_blind) = match running {
            Some(running) => ((running.phase == Phase::Look).then_some(running.key), false),
            None => match self.processes[who][process.next] {
                Task::Write(key, expected, _) => (Some(key), expected == Expected::Is(None)),
                Task::WriteOverSeen(key, _) => (Some(key), process.seen[key].is_none()),
                Task::Read(key) | Task::Sweep(key) | Task::Close(key) | Task::Upload(key, _) => (Some(key), false),
                Task::Scan => (None, false),
            },
        };
        let Some(key) = looks_at
            .or(running.map(|running| running.key))
            .map(|key| &state.keys[key])
        else {
            return vec![Action::Step(who, 0, Shown::Now)];
        };
        let nothing = Objects::default();
        // A step that takes no ballot is the same one with any of these.
        let ties = |objects: &Objects| match looks_at {
            Some(_) if is_blind && self.creates_blindly => key.free_ties(&nothing.page(None, 0)),
            Some(_) => key.free_ties(&objects.page(None, self.page)),
            None => vec![0],
        };
        let now = ties(&key.objects).into_iter().map(|tie| (tie, Shown::Now));
        let stale = key.before.iter().flat_map(ties).map(|tie| (tie, Shown::Stale));
        now.chain(stale)
            .map(|(tie, shown)| Action::Step(who, tie, shown))
            .collect()
    }

    pub fn cleanings(state: &State) -> impl Iterator<Item = Action> {
        state.keys.iter().enumerate().flat_map(|(index, key)| {
            let ready = key.cleaners.iter().filter(|cleaner| key.is_ready(cleaner));
            ready.map(move |cleaner| Action::Clean(index, cleaner.clone()))
        })
    }

    /// What happens next if `who` is the only one left, until all that it cleans up has gone.
    pub fn next_alone(&self, state: &State, who: usize, tie: i16) -> Option<Action> {
        if let Some((key, request)) = state.awaited(who) {
            return Some(Action::Arrive(key, request));
        }
        if !self.is_over(state, who) {
            return Some(Action::Step(who, tie, Shown::Now));
        }
        let mut requests = state.keys.iter().enumerate().flat_map(|(index, key)| {
            let requests = key.on_their_way.iter();
            requests.map(move |request| Action::Arrive(index, *request))
        });
        let delete = requests.find(|action| matches!(action, Action::Arrive(_, Request::Delete(_))));
        delete.or_else(|| Self::cleanings(state).next())
    }

    /// Whether one more process could take away whatever the others left, if nothing else that they
    /// sent arrived.
    fn can_be_swept(&self, state: &State) -> bool {
        let who = self.processes.len();
        if (0..who).any(|who| !self.is_over(state, who)) {
            return true;
        }
        let mut scenario = self.clone();
        scenario.processes.push((0..self.keys).map(Task::Sweep).collect());
        scenario.ballots.push(1);
        let mut state = state.clone();
        state.processes.push(Process {
            next: 0,
            running: None,
            seen: vec![None; self.keys],
            last_answer: None,
            told: None,
        });
        for key in &mut state.keys {
            key.on_their_way.clear();
            key.cleaners.clear();
        }
        while let Some(action) = scenario.next_alone(&state, who, i16::MAX) {
            scenario.apply(&mut state, &action);
        }
        state.keys.iter().all(|key| {
            let last = key.objects.view(None).top;
            if last.is_none_or(|(_, written)| written.body.is_none()) {
                return key.objects.0.is_empty();
            }
            key.objects.0.values().filter(|entry| entry.value.is_some()).count() == 1
        })
    }

    pub fn apply(&self, state: &mut State, action: &Action) {
        match action {
            Action::Arrive(key, request) | Action::ArriveAs(key, request, _) => {
                let has_no_source = state.keys[*key].has_no_source(*request);
                if let Action::ArriveAs(_, _, body) = action {
                    match *body == CUT {
                        true => state.cuts -= 1,
                        false => state.garbles -= 1,
                    }
                    state.keys[*key].arrive_as(*request, *body, self.bug);
                } else {
                    state.keys[*key].arrive(*request, self.bug);
                }
                for process in &mut state.processes {
                    if let Some(running) = &mut process.running
                        && running.key == *key
                    {
                        running.notice(*request, has_no_source);
                    }
                }
            }
            Action::Step(who, tie, shown) => self.step(state, *who, *tie, *shown),
            Action::TimeOut(who) => {
                state.timeouts -= 1;
                self.time_out(state, *who);
            }
            Action::Crash(who) => {
                state.crashes -= 1;
                if let Some(running) = state.processes[*who].running.take() {
                    for key in &mut state.keys {
                        key.history.answer(running.id, Answer::Unconfirmed);
                    }
                }
            }
            Action::LoseUpload(key, id) => {
                state.keys[*key].lost_uploads.insert(*id);
            }
            Action::Clean(key, cleaner) => self.clean_further(&mut state.keys[*key], cleaner),
        }
    }

    fn time_out(&self, state: &mut State, who: usize) {
        let Some(running) = &mut state.processes[who].running else {
            return;
        };
        match &mut running.phase {
            Phase::Claimed { ballot, .. } if self.bug == Some(Bug::SendsTheClaimAgain) => {
                let key = &mut state.keys[running.key];
                let sent = |request: &&Request| matches!(request, Request::Claim(other, _) if other == ballot);
                if let Some(request) = key.on_their_way.iter().find(sent).copied() {
                    key.send(request);
                }
            }
            Phase::Claimed { .. } => running.phase = Phase::Look,
            Phase::Wrote { .. } if self.bug == Some(Bug::TimeoutTakenForFailure) => {
                let (id, key) = (running.id, running.key);
                state.processes[who].running = None;
                self.tell(state, who, id, key, Answer::Failed);
            }
            Phase::Wrote { has_arrived, .. } => *has_arrived = true,
            Phase::Look | Phase::Gather { .. } | Phase::Fetch(..) | Phase::Scan { .. } => {}
        }
    }
}

enum Done {
    Answer(Answer),
    /// Of a sweep: the key is as it should be, but for what is on its way.
    Settled,
    GaveUp,
}

impl Sent {
    /// Whether what was there, and was replaced, is only what the store had made of it: neither its value, nor nothing.
    fn was_replaced_garbled(&self, fate: Fate, bug: Option<Bug>) -> bool {
        match fate {
            Fate::Landed => self.is_garbled,
            Fate::Missed => self.mends && bug != Some(Bug::GarbledValueTakenForNone),
        }
    }
}

impl Running {
    /// Whether the last value is of this call.
    fn is_own(&self, view: &View) -> bool {
        let mended = self.sent.filter(|sent| sent.mends).and_then(|sent| sent.over);
        view.by().is_some_and(|by| by == self.by || Some(by) == mended)
    }

    /// Whether the last value, which is of this call, is what it sent.
    fn is_as_sent(&self, view: &View, bug: Option<Bug>) -> bool {
        self.has_sent(view.body(), bug)
    }

    fn has_sent(&self, body: Value, bug: Option<Bug>) -> bool {
        match self.call {
            Some(Call::Write { new, .. }) => body == new || bug == Some(Bug::GarbledValueTakenForSent),
            Some(Call::Read) | None => true,
        }
    }

    fn notice_garbled(&mut self, view: &View, bug: Option<Bug>) {
        let is_garbled = !self.is_as_sent(view, bug);
        if let Some(sent) = self.sent.as_mut().filter(|_| view.by() == Some(self.by)) {
            sent.is_garbled = is_garbled;
        }
    }

    fn notice_cut(&mut self, objects: &Objects, bug: Option<Bug>) {
        if let Some(sent) = self.sent.as_mut().filter(|_| bug != Some(Bug::CutValueCounts)) {
            let is_elsewhere = sent.is_elsewhere && bug != Some(Bug::CutOnceTakenForNeverThere);
            // What it mends did count.
            sent.is_cut |= !sent.mends && !is_elsewhere && objects.entry(sent.ballot).is_cut();
        }
    }

    fn notice_late(&mut self, objects: &Objects, bug: Option<Bug>) {
        if self.sent.is_some() && bug == Some(Bug::AnyClaimTakenForEarly) {
            self.early.extend(objects.claims().map(|(ballot, _)| ballot));
        }
    }

    fn is_told_that_it_landed(&mut self) -> Done {
        self.told = Some(Fate::Landed);
        Done::Answer(Answer::Written)
    }

    fn deletes(&self) -> bool {
        matches!(self.call, Some(Call::Write { new: None, .. }))
    }

    /// Of what it sent, which never counted. From here on it is as if it began.
    fn forget(&mut self) {
        self.told = Some(Fate::Missed);
        self.sent = None;
        self.is_overtaken = false;
        self.by += AGAIN;
    }

    fn is_waiting(&self) -> bool {
        matches!(
            self.phase,
            Phase::Claimed { has_arrived: false, .. } | Phase::Wrote { has_arrived: false, .. }
        )
    }

    fn notice(&mut self, arrived: Request, has_no_source: bool) {
        let if_gone = self.if_gone;
        if let (
            Phase::Wrote {
                ballot,
                is_gone,
                has_arrived: false,
                ..
            },
            Request::Write(other, _),
        ) = (&mut self.phase, arrived)
            && has_no_source
            && *ballot == other
        {
            *is_gone = Some(if_gone);
        }
        match (&mut self.phase, arrived) {
            (Phase::Claimed { ballot, has_arrived }, Request::Claim(other, _))
            | (
                Phase::Wrote {
                    ballot, has_arrived, ..
                },
                Request::Write(other, _),
            ) if *ballot == other => {
                *has_arrived = true;
            }
            _ => {}
        }
    }
}

impl State {
    /// Whether the store has damaged as many values as it may.
    pub fn has_damaged(&self) -> bool {
        self.cuts == 0 && self.garbles == 0
    }

    pub fn is_idle(&self, who: usize) -> bool {
        self.processes[who].running.is_none()
    }

    /// The request that a process waits for.
    pub fn awaited(&self, who: usize) -> Option<(KeyIndex, Request)> {
        let running = self.processes[who]
            .running
            .as_ref()
            .filter(|running| running.is_waiting())?;
        let is_it = |request: &&Request| match (&running.phase, request) {
            (Phase::Claimed { ballot, .. }, Request::Claim(other, _))
            | (Phase::Wrote { ballot, .. }, Request::Write(other, _)) => ballot == other,
            _ => false,
        };
        let request = self.keys[running.key].on_their_way.iter().find(is_it)?;
        Some((running.key, *request))
    }

    /// What the store may have in place of the value of `request`.
    pub fn damages(&self, request: Request) -> impl Iterator<Item = Value> + use<> {
        let is_content = matches!(request, Request::Write(_, written) if written.body.is_some());
        let damages = [(CUT, self.cuts), (GARBLED, self.garbles)];
        let left = damages.into_iter().filter(move |(_, left)| is_content && *left > 0);
        left.map(|(body, _)| body)
    }

    /// Whether giving up on an answer changes anything: a claim is given up even if it did arrive.
    pub fn can_time_out(&self, who: usize) -> bool {
        self.timeouts > 0
            && self.processes[who]
                .running
                .as_ref()
                .is_some_and(|running| running.is_waiting() || matches!(running.phase, Phase::Claimed { .. }))
    }

    pub fn can_crash(&self, who: usize) -> bool {
        self.crashes > 0 && self.processes[who].running.is_some()
    }

    pub fn is_explained(&self) -> bool {
        self.keys.iter().all(|key| key.history.is_explained())
    }

    /// See [`OVERTAKEN`].
    pub fn is_overtaken_for_good(&self) -> bool {
        let mut keys = self.keys.iter();
        keys.all(|key| {
            let last = key.objects.view(None).by();
            last.is_none_or(|by| !key.overtaken.contains(&by))
        })
    }

    /// See [`NEVER_NAMED`].
    pub fn names_nothing_cut(&self) -> bool {
        self.keys.iter().all(|key| {
            let mut named = key.objects.claims().filter_map(|(_, claim)| claim.firm);
            named.all(|firm| !key.objects.entry(firm).is_cut())
        })
    }
}

impl Model for Scenario {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![self.start()]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        for (index, key) in state.keys.iter().enumerate() {
            actions.extend(key.on_their_way.iter().map(|request| Action::Arrive(index, *request)));
            let damaged = key.on_their_way.iter().flat_map(|request| {
                let damages = state.damages(*request);
                damages.map(|body| Action::ArriveAs(index, *request, body))
            });
            actions.extend(damaged);
        }
        for who in 0..state.processes.len() {
            actions.extend(self.steps(state, who));
            if state.can_time_out(who) {
                actions.push(Action::TimeOut(who));
            }
            if state.can_crash(who) {
                actions.push(Action::Crash(who));
            }
        }
        actions.extend(Self::cleanings(state));
        if self.loses_uploads {
            for who in 0..state.processes.len() {
                let uploading = state.processes[who]
                    .running
                    .as_ref()
                    .filter(|running| running.is_uploaded);
                let kept = uploading.filter(|running| !state.keys[running.key].lost_uploads.contains(&running.id));
                actions.extend(kept.map(|running| Action::LoseUpload(running.key, running.id)));
            }
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        self.apply(&mut state, &action);
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let reached = self
            .reaches
            .iter()
            .map(|(name, reached)| Property::sometimes(name, *reached));
        let always = [
            Property::always(EXPLAINED, |_: &Self, state: &State| state.is_explained()),
            Property::always(OVERTAKEN, |_: &Self, state: &State| state.is_overtaken_for_good()),
            Property::always(SWEPT, Self::can_be_swept),
            Property::always(NEVER_NAMED, |_: &Self, state: &State| state.names_nothing_cut()),
            Property::always(CLOSED, |_: &Self, state: &State| {
                state.keys.iter().all(|key| {
                    let view = key.objects.view(None);
                    key.closed.is_none_or(|closed| view.body() == closed)
                })
            }),
        ];
        always.into_iter().chain(reached).collect()
    }
}
