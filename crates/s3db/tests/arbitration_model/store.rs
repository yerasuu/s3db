//! What is in the bucket under one key, and what a listing of it means.

use crate::Bug;
use std::collections::BTreeMap;

/// The body of a value, or `None` for a key that isn't there.
pub type Value = Option<u8>;

/// What the store made of any value that it kept as long as it was, with other bytes. Only who sent it can tell. They all
/// look alike, which is as bad as it gets for whoever goes by the content.
pub const GARBLED: Value = Some(u8::MAX);

/// What is left of any value that the store didn't keep whole. Anybody can tell, as its name says how long it has to be.
pub const CUT: Value = Some(u8::MAX - 1);

/// Names one call of one process. A value keeps the name of the write it comes from (`o` in the
/// design) when somebody else finishes it.
pub type CallId = u16;

/// The writes that a value replaced (`r` in the design): the last one, the one that that replaced, and so on. If that goes
/// as far back as a key without anything, what room is left is for claims that the first one of them saw there.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Replaced {
    writes: [Option<CallId>; 3],
    seen: [Option<Ballot>; 3],
}

impl Replaced {
    pub fn only(by: Option<CallId>) -> Self {
        Replaced {
            writes: [by, None, None],
            seen: [None; 3],
        }
    }

    /// Of what goes over `last`, whose name has room for `most` of them. The `claims`, from the lowest, are those of others.
    pub fn by_what_goes_over(last: &View, claims: &[Ballot], most: usize) -> Self {
        let Some((_, last)) = last.top else {
            // Whoever lost to this one saw the first ones too, or sent its own shortly before.
            let (first, rest) = claims.split_at(claims.len().min(1));
            let mut seen = first.iter().chain(rest.iter().rev()).copied().take(most);
            return Replaced {
                writes: [None; 3],
                seen: std::array::from_fn(|_| seen.next()),
            };
        };
        let mut writes = std::iter::once(last.by).chain(last.over.iter()).take(most);
        let writes = std::array::from_fn(|_| writes.next());
        let room = most - writes.iter().flatten().count();
        let mut seen = last.over.seen().take(room);
        Replaced {
            writes,
            seen: std::array::from_fn(|_| seen.next()),
        }
    }

    /// From the last one back.
    pub fn iter(self) -> impl Iterator<Item = CallId> {
        self.writes.into_iter().flatten()
    }

    pub fn seen(self) -> impl Iterator<Item = Ballot> {
        self.seen.into_iter().flatten()
    }
}

/// Never used twice. `tie` stands for the random half of the name: it may put a ballot before or
/// after any other with the same counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Ballot {
    pub counter: u16,
    pub tie: i16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Written {
    pub by: CallId,
    pub over: Replaced,
    pub body: Value,
}

/// `p(b, c)` in the design.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Claim {
    pub firm: Option<Ballot>,
}

/// In the order in which the names of one ballot are listed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Part {
    /// `a(b, o)` in the design.
    Value,
    Claim,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObjectId {
    pub ballot: Ballot,
    pub part: Part,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Entry {
    pub claim: Option<Claim>,
    pub value: Option<Written>,
}

impl Entry {
    pub fn is_cut(&self) -> bool {
        self.value.is_some_and(|written| written.body == CUT)
    }
}

/// The objects of a key, or those of them that a listing showed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Objects(pub BTreeMap<Ballot, Entry>);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Listing {
    pub objects: Objects,
    /// There was more than fits in a page.
    pub is_cut: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct View {
    /// The last value that counts.
    pub top: Option<(Ballot, Written)>,
    pub is_firm: bool,
}

impl View {
    pub fn body(&self) -> Value {
        self.top.and_then(|(_, written)| written.body)
    }

    pub fn by(&self) -> Option<CallId> {
        self.top.map(|(_, written)| written.by)
    }

    pub fn over(&self) -> Replaced {
        self.top.map(|(_, written)| written.over).unwrap_or_default()
    }
}

impl Objects {
    pub fn view(&self, bug: Option<Bug>) -> View {
        let counts = |entry: &Entry| {
            let is_whole = !entry.is_cut() || bug == Some(Bug::CutValueCounts);
            is_whole && (entry.claim.is_some() || bug == Some(Bug::ValueCountsWithoutClaim))
        };
        let top = self
            .0
            .iter()
            .rev()
            .filter(|(_, entry)| counts(entry))
            .find_map(|(ballot, entry)| entry.value.map(|written| (*ballot, written)));
        let is_firm = top.is_none_or(|(top, _)| {
            let mut above = self.claims().filter(|(ballot, _)| *ballot > top).peekable();
            above.peek().is_none() || above.any(|(_, claim)| claim.firm == Some(top))
        });
        // What it was copied from may be as it was sent, and then that is the value, which has to be stored again.
        let garbled = top.filter(|(_, written)| written.body == GARBLED);
        let original = garbled.and_then(|(ballot, garbled)| {
            let mut copies = self.0.values().filter_map(|entry| entry.value);
            let original = copies.find(|copy| copy.by == garbled.by && ![CUT, GARBLED].contains(&copy.body))?;
            Some((ballot, original))
        });
        View {
            top: original.or(top),
            is_firm: is_firm && original.is_none() || bug == Some(Bug::AnyValueTakenForFirm),
        }
    }

    pub fn claims(&self) -> impl Iterator<Item = (Ballot, Claim)> {
        self.0
            .iter()
            .filter_map(|(ballot, entry)| entry.claim.map(|claim| (*ballot, claim)))
    }

    pub fn highest_claim(&self) -> Option<Ballot> {
        self.claims().last().map(|(ballot, _)| ballot)
    }

    pub fn entry(&self, ballot: Ballot) -> Entry {
        self.0.get(&ballot).copied().unwrap_or_default()
    }

    /// As they are listed: the highest ballot first.
    pub fn names(&self) -> impl Iterator<Item = ObjectId> {
        self.0.iter().rev().flat_map(|(ballot, entry)| {
            let name = |part| ObjectId { ballot: *ballot, part };
            let value = entry.value.map(|_| name(Part::Value));
            value.into_iter().chain(entry.claim.map(|_| name(Part::Claim)))
        })
    }

    pub fn has(&self, id: ObjectId) -> bool {
        let entry = self.entry(id.ballot);
        match id.part {
            Part::Value => entry.value.is_some(),
            Part::Claim => entry.claim.is_some(),
        }
    }

    pub fn remove(&mut self, id: ObjectId) {
        let Some(entry) = self.0.get_mut(&id.ballot) else {
            return;
        };
        match id.part {
            Part::Value => entry.value = None,
            Part::Claim => entry.claim = None,
        }
        if *entry == Entry::default() {
            self.0.remove(&id.ballot);
        }
    }

    /// Up to `limit` objects of those listed after `after`.
    pub fn page(&self, after: Option<ObjectId>, limit: usize) -> Listing {
        let is_after = |id: &ObjectId| {
            after.is_none_or(|after| id.ballot < after.ballot || (id.ballot == after.ballot && id.part > after.part))
        };
        let mut objects = Objects::default();
        let mut names = self.names().filter(is_after);
        for id in names.by_ref().take(limit) {
            objects.copy(self, id);
        }
        Listing {
            objects,
            is_cut: names.next().is_some(),
        }
    }

    pub fn join(&mut self, other: &Objects) {
        for id in other.names() {
            self.copy(other, id);
        }
    }

    fn copy(&mut self, from: &Objects, id: ObjectId) {
        let entry = self.0.entry(id.ballot).or_default();
        match id.part {
            Part::Value => entry.value = from.entry(id.ballot).value,
            Part::Claim => entry.claim = from.entry(id.ballot).claim,
        }
    }
}

/// A request that was sent and hasn't arrived. It may do so at any later step, after its sender gave
/// it up or died too, or never.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Request {
    Claim(Ballot, Claim),
    Write(Ballot, Written),
    Delete(ObjectId),
}

impl Request {
    pub fn arrive(self, objects: &mut Objects) {
        match self {
            Request::Claim(ballot, claim) => objects.0.entry(ballot).or_default().claim = Some(claim),
            Request::Write(ballot, written) => objects.0.entry(ballot).or_default().value = Some(written),
            Request::Delete(id) => objects.remove(id),
        }
    }
}
