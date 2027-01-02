//! What one listing of a key says of it.

use super::super::Listed;
use super::deciding::bare;
use super::names::{Ballot, Key, Origin, Part, Source, parse};
use crate::backend::StoredAt;
use crate::error::{check, fail};
use anyhow::Result;
use std::collections::{BTreeMap, HashMap};

/// What is stored under one ballot.
#[derive(Debug, Clone, Default)]
struct Entry {
    /// With the ballot that it names as firm.
    claim: Option<Option<Ballot>>,
    value: Option<Value>,
    /// Instead of the value, one that isn't all there.
    cut_short: Option<CutShort>,
}

impl Entry {
    fn part(&self) -> Option<Part> {
        let cut_short = self.cut_short.as_ref().map(CutShort::part);
        self.value.as_ref().map(Value::part).or(cut_short)
    }
}

/// A value that isn't as long as its name says, and so was never there to anybody. It counts as one that hasn't arrived,
/// and nothing else can come under its name.
#[derive(Debug, Clone, Copy)]
pub(super) struct CutShort {
    source: Source,
    /// Of what was sent.
    pub(super) size: u64,
    /// What the store has of it. Something on the way may also have added to it.
    pub(super) stored: u64,
}

impl CutShort {
    fn part(&self) -> Part {
        Part::Value {
            size: self.size,
            source: self.source,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct Value {
    pub(super) source: Source,
    /// `None` for a deletion.
    pub(super) content: Option<Content>,
}

/// The object that holds a value. What is under its name never changes.
#[derive(Debug, Clone)]
pub(super) struct Content {
    pub(super) name: String,
    pub(super) size: u64,
    pub(super) etag: String,
    /// When the store says that it was written. `None` also if somebody other than its writer finished it, who may have
    /// come much later: the time of the object is theirs then.
    pub(super) stored_at: Option<StoredAt>,
}

impl Content {
    /// Whether both have the same bytes, going by what the store says of them.
    pub(super) fn is_like(&self, other: &Content) -> bool {
        self.size == other.size && bare(&self.etag) == bare(&other.etag)
    }
}

impl Value {
    fn part(&self) -> Part {
        match &self.content {
            Some(content) => Part::Value {
                size: content.size,
                source: self.source,
            },
            None => Part::Deletion(self.source),
        }
    }
}

/// The objects of a key that one page of a listing showed, all of them there at the same time. Those of several pages
/// weren't: [`Objects::join`] says what they are good for.
pub(super) struct Objects {
    entries: BTreeMap<Ballot, Entry>,
    /// Whether the page had no room for the rest, which are those of the lowest ballots.
    pub(super) is_cut: bool,
    /// See [`Self::recall`].
    recalled: Option<(Origin, Content)>,
}

pub(super) struct View<'a> {
    /// The last value that counts.
    pub(super) top: Option<(Ballot, &'a Value)>,
    /// See [`Objects::original`].
    original: Option<&'a Content>,
    /// Whether nothing can come to take its place without having seen it. So is a key without any value. Not if it isn't
    /// like its original, which would be removed for being below.
    pub(super) is_firm: bool,
}

impl<'a> View<'a> {
    pub(super) fn content(&self) -> Option<&'a Content> {
        self.original
    }

    pub(super) fn origin(&self) -> Option<Origin> {
        self.top.map(|(_, value)| value.source.origin)
    }

    pub(super) fn ballot(&self) -> Option<Ballot> {
        self.top.map(|(ballot, _)| ballot)
    }
}

impl Objects {
    /// The one place where what is listed of a key is checked.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Corrupt`] if this crate wouldn't have left it like that.
    pub(super) fn read(key: &Key, listed: Vec<Listed>, is_cut: bool) -> Result<Self> {
        let mut entries = BTreeMap::<Ballot, Entry>::new();
        for object in listed {
            let (ballot, part) = parse(key, &object.key)?;
            check!(
                Corrupt,
                object.size == 0 || matches!(part, Part::Value { .. }),
                "{key}: one of its claims or deletions isn't empty"
            );
            let entry = entries.entry(ballot).or_default();
            let is_repeated = match part {
                Part::Claim(_) => entry.claim.is_some(),
                Part::Value { .. } | Part::Deletion(_) => entry.part().is_some(),
            };
            check!(Corrupt, !is_repeated, "{key}: one of its ballots was used twice");
            match part {
                Part::Claim(firm) => entry.claim = Some(firm),
                Part::Deletion(source) => entry.value = Some(Value { source, content: None }),
                Part::Value { size, source } => {
                    let content = content(key, object, source.origin == ballot.random)?;
                    let stored = content.size;
                    if stored == size {
                        let content = Some(content);
                        entry.value = Some(Value { source, content });
                    } else {
                        // Who reads the key hears of it nowhere else.
                        tracing::warn!(
                            target: "s3db::s3",
                            %key,
                            stored,
                            sent = size,
                            "the store doesn't have a value as long as it was sent, so it doesn't count"
                        );
                        entry.cut_short = Some(CutShort { source, size, stored });
                    }
                }
            }
        }
        let objects = Objects {
            entries,
            is_cut,
            recalled: None,
        };
        objects.ensure_they_agree(key)?;
        Ok(objects)
    }

    /// What no single object tells.
    fn ensure_they_agree(&self, key: &Key) -> Result<()> {
        let mut sizes = HashMap::new();
        for part in self.entries.values().filter_map(Entry::part) {
            if let Part::Value { size, source } = part {
                let known = *sizes.entry(source.origin).or_insert(size);
                check!(
                    Corrupt,
                    known == size,
                    "{key}: the names of two copies of one of its values give it different sizes"
                );
            }
        }
        let top = self.view().ballot();
        for firm in self
            .claims()
            .filter_map(|(_, firm)| firm)
            .filter(|firm| Some(*firm) > top)
        {
            // Whoever named it had seen all of it, and may have removed what was below. Any other that is cut is as if it had
            // never arrived, and what there was before it is still there.
            if let Some(CutShort { size, stored, .. }) = self.cut_short(firm) {
                fail!(
                    Corrupt,
                    "{key}: its value had {size} bytes, and the store has {stored} of them now"
                );
            }
        }
        Ok(())
    }

    /// Takes into account the content of a write that its caller has seen, and that may be further down than the page goes.
    pub(super) fn recall(&mut self, seen: Option<(Origin, Content)>) {
        self.recalled = seen;
    }

    /// What the write `origin` stored first, which the others were copied from by whoever finished it. They are as long, and
    /// a store could still have other bytes in one of them.
    fn original(&self, origin: Origin) -> Option<&Content> {
        let values = self.entries.values().rev().filter_map(|entry| entry.value.as_ref());
        let stored = values.filter(|value| value.source.origin == origin);
        let stored = stored.filter_map(|value| value.content.as_ref());
        let recalled = self.recalled.as_ref().filter(|(of, _)| *of == origin);
        stored.chain(recalled.map(|(_, content)| content)).last()
    }

    /// Adds those of the `next` page of the same key. They were there later than these, which only whoever has a claim
    /// above all of them can take together: nothing that isn't firm yet can become so any more.
    pub(super) fn join(&mut self, key: &Key, next: Objects) -> Result<()> {
        for (ballot, next) in next.entries {
            let entry = self.entries.entry(ballot).or_default();
            let is_repeated =
                next.claim.is_some() && entry.claim.is_some() || next.part().is_some() && entry.part().is_some();
            check!(Corrupt, !is_repeated, "{key}: one of its ballots was used twice");
            entry.claim = entry.claim.or(next.claim);
            entry.value = entry.value.take().or(next.value);
            entry.cut_short = entry.cut_short.or(next.cut_short);
        }
        self.is_cut = next.is_cut;
        self.ensure_they_agree(key)
    }

    /// The name of the last of them, in the order of a listing.
    pub(super) fn last_name(&self, key: &Key) -> Option<String> {
        let (ballot, entry) = self.entries.first_key_value()?;
        Self::names(key, *ballot, entry).last()
    }

    /// Whether there may be a value further down than the page goes. Then it says nothing of the key.
    pub(super) fn is_short_of_a_value(&self) -> bool {
        self.is_cut && self.view().top.is_none()
    }

    /// How many of them the page had.
    pub(super) fn count(&self) -> usize {
        let of_each = |entry: &Entry| usize::from(entry.claim.is_some()) + usize::from(entry.part().is_some());
        self.entries.values().map(of_each).sum()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// A value only counts if its claim is there, which is what makes one that lands late harmless, and if all of it is.
    pub(super) fn view(&self) -> View<'_> {
        let claimed = self.entries.iter().rev().filter(|(_, entry)| entry.claim.is_some());
        let top = claimed
            .filter_map(|(ballot, entry)| Some((*ballot, entry.value.as_ref()?)))
            .next();
        let stored = top.and_then(|(_, value)| value.content.as_ref());
        let original = stored
            .and(top)
            .and_then(|(_, value)| self.original(value.source.origin));
        let is_good = stored
            .zip(original)
            .is_none_or(|(stored, original)| stored.is_like(original));
        let is_named = top.is_none_or(|(top, _)| {
            let above = self.claims().take_while(|(ballot, _)| *ballot > top);
            let mut named = above.map(|(_, firm)| firm == Some(top)).peekable();
            named.peek().is_none() || named.any(|is_it| is_it)
        });
        View {
            top,
            original,
            is_firm: is_named && is_good,
        }
    }

    /// Each with the ballot that it names as firm, from the highest.
    fn claims(&self) -> impl Iterator<Item = (Ballot, Option<Ballot>)> {
        let entries = self.entries.iter().rev();
        entries.filter_map(|(ballot, entry)| entry.claim.map(|firm| (*ballot, firm)))
    }

    /// The ballots that have a claim, from the lowest.
    pub(super) fn claimed(&self) -> impl Iterator<Item = Ballot> {
        let entries = self.entries.iter();
        entries.filter_map(|(ballot, entry)| entry.claim.map(|_| *ballot))
    }

    pub(super) fn highest_claim(&self) -> Option<Ballot> {
        self.claims().next().map(|(ballot, _)| ballot)
    }

    /// What a new ballot has to be above, so that its claim is in the first page.
    pub(super) fn ceiling(&self) -> Option<Ballot> {
        match self.is_cut {
            // Values without their claims take room too.
            true => self.entries.keys().next_back().copied(),
            false => self.highest_claim(),
        }
    }

    /// Whether all that a sweep has to do here is to remove what nobody needs: what is below a firm value, or everything,
    /// if nothing that is left can count again. Any deletion isn't enough: only who wrote it removes it.
    pub(super) fn is_settled(&self) -> bool {
        if self.highest_claim().is_none() {
            return !self.is_cut;
        }
        let view = self.view();
        let lowest = self.entries.keys().next().copied();
        // With so many claims above it, what is below isn't even in the page.
        let is_out_of_reach = self.is_cut && view.ballot() == lowest;
        view.is_firm && view.content().is_some() && !is_out_of_reach
    }

    /// Whether nobody can have sent anything that would count once it landed: for that, it needs its claim to be there, and
    /// above the last value. Under one it changes nothing, whoever's it is.
    pub(super) fn is_closed(&self) -> bool {
        self.is_settled() && self.highest_claim() == self.view().ballot()
    }

    pub(super) fn has_claim(&self, ballot: Ballot) -> bool {
        self.entries.get(&ballot).is_some_and(|entry| entry.claim.is_some())
    }

    /// Whether somebody may still send a value that would count.
    pub(super) fn has_open_claim(&self) -> bool {
        let mut entries = self.entries.values();
        entries.any(|entry| entry.claim.is_some() && entry.value.is_none())
    }

    /// What there is of the value of `ballot`, if the store didn't keep all of it.
    pub(super) fn cut_short(&self, ballot: Ballot) -> Option<CutShort> {
        self.entries.get(&ballot)?.cut_short
    }

    /// The value of `ballot`, if it counts and nobody has taken a higher one.
    pub(super) fn settled(&self, ballot: Ballot) -> Option<&Value> {
        let value = self.entries.get(&ballot)?.value.as_ref()?;
        (self.highest_claim() == Some(ballot)).then_some(value)
    }

    /// What nobody needs any more once the value of `ballot` is firm: all that is below, and every value without its
    /// claim, or that isn't all there. Nobody can take such a value for anything, but if it stayed, and the counters began
    /// again once the key is gone, its ballot could be above all the new ones and nothing would ever take it away.
    ///
    /// Claims above may be of somebody who is about to write.
    pub(super) fn outdated(&self, key: &Key, ballot: Ballot) -> Vec<String> {
        let entries = self.entries.iter();
        entries
            .flat_map(|(other, entry)| {
                let is_useless = *other < ballot || entry.claim.is_none();
                let cut_short = entry.cut_short.filter(|_| !is_useless);
                let names = is_useless.then(|| Self::names(key, *other, entry));
                let cut_short = cut_short.map(|value| key.name(*other, &value.part()));
                names.into_iter().flatten().chain(cut_short)
            })
            .collect()
    }

    /// The names of all of them, none of which has a claim.
    pub(super) fn strays(&self, key: &Key) -> Vec<String> {
        let entries = self.entries.iter();
        entries
            .flat_map(|(ballot, entry)| Self::names(key, *ballot, entry))
            .collect()
    }

    pub(super) fn names_of(&self, key: &Key, ballot: Ballot) -> Vec<String> {
        let entry = self.entries.get(&ballot);
        entry.map_or_else(Vec::new, |entry| Self::names(key, ballot, entry).collect())
    }

    fn names(key: &Key, ballot: Ballot, entry: &Entry) -> impl Iterator<Item = String> {
        let claim = entry.claim.map(Part::Claim);
        entry
            .part()
            .into_iter()
            .chain(claim)
            .map(move |part| key.name(ballot, &part))
    }
}

fn content(key: &Key, object: Listed, is_of_its_writer: bool) -> Result<Content> {
    let stored_at = object.stored_at().filter(|_| is_of_its_writer);
    let Some(etag) = object.etag else {
        // As for a read without one: whoever writes next would have nothing to go by.
        return Err(crate::backend::permanent(anyhow::anyhow!(
            "S3 listed the value of {key} with no ETag, which conditional writes depend on (check the S3 endpoint/proxy)"
        )));
    };
    Ok(Content {
        name: object.key,
        size: u64::try_from(object.size).unwrap_or(0),
        etag,
        stored_at,
    })
}
