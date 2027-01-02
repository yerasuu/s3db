//! The names of the objects that a key is made of, which say all there is to know of it but the value itself.
//!
//! ```text
//! .s3db-ballots/<escaped key>!<counter>-<random>.p<ballot named as firm, or ->    a claim, empty
//! .s3db-ballots/<escaped key>!<counter>-<random>.a<size>-<origin>-<replaced, or ->  a value, as it was given
//! .s3db-ballots/<escaped key>!<counter>-<random>.d<origin>-<replaced, or ->         a deletion, empty
//! ```
//!
//! The counter is inverted, so that the highest ballot is listed first and one page is enough. The size is that of what
//! was sent: stores have been seen to keep only part of it and say that all went well, and a listing tells it by that.
//!
//! What was replaced goes as far back as there is room for. If a key without anything comes before that, the `-` ahead of it
//! is the number of them instead, 0 to 2, and the rest are claims that the first of those writes saw there.

use super::super::{MAX_KEY_BYTES, MAX_SINGLE_PUT_BYTES};
use crate::error::{check, fail};
use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use std::cmp::Reverse;
use std::fmt::{self, Display, Formatter};
use std::iter;

pub(super) const ROOT: &str = ".s3db-ballots/";
/// Where what is being uploaded is until it is copied to its key: not under [`ROOT`], where it would be taken for a key.
pub(super) const UPLOADS: &str = ".s3db-ballots-data/";
/// Comes after every key. Nothing up to [`ESCAPE`] is left as it is in one, so keys are listed in their own order.
pub(super) const SEPARATOR: char = '!';
const ESCAPE: char = '"';
/// Far more than there can ever be, each being one more than another. A name with more is of nobody, and counters never
/// overflow. But somebody can make up a claim with this one, and then the key has no higher ballot: no limit avoids that,
/// as it would be the same with the last one that it lets through.
const MAX_COUNTER: u64 = 1 << 48;
const COUNTER_DIGITS: usize = 16;
const RANDOM_DIGITS: usize = 32;
const BALLOT_LEN: usize = COUNTER_DIGITS + 1 + RANDOM_DIGITS;
/// Always as many, or the key that fits would depend on the value. They reach twelve times what one request can store.
const SIZE_DIGITS: usize = 9;
const _: () = assert!(MAX_SINGLE_PUT_BYTES < 1 << (4 * SIZE_DIGITS));
/// How many of the writes before it a name tells of. Each takes room from the key.
const REMEMBERED: usize = 3;
const REPLACEMENT_BYTES: usize = 9;
/// In base 64, which has no padding to leave out with a multiple of three.
const REPLACEMENT_CHARS: usize = REPLACEMENT_BYTES / 3 * 4;
const _: () = assert!(REPLACEMENT_BYTES.is_multiple_of(3));
/// That of a value with that many before it, from the ballot on. The rest take less.
const LONGEST_END: usize =
    BALLOT_LEN + ".a".len() + SIZE_DIGITS + 1 + RANDOM_DIGITS + 1 + REMEMBERED * REPLACEMENT_CHARS;

/// A key as its caller knows it, and where its objects are.
pub(in crate::s3) struct Key {
    /// What the names of all its objects begin with, and no other.
    pub(super) prefix: String,
    /// For messages: a key can be personal data.
    shown: String,
}

impl Display for Key {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(&self.shown)
    }
}

impl Key {
    /// # Errors
    ///
    /// A [`crate::backend::refused`] one if the names would be longer than the store takes, so that nothing was ever
    /// stored there.
    pub(in crate::s3) fn new(key: &str) -> Result<Self> {
        let mut prefix = String::with_capacity(ROOT.len() + key.len() + 1);
        prefix.push_str(ROOT);
        escape_into(&mut prefix, key);
        prefix.push(SEPARATOR);
        let shown = crate::redact::key(key);
        let longest = prefix.len() + LONGEST_END;
        if longest > MAX_KEY_BYTES {
            return Err(crate::backend::refused(anyhow::anyhow!(
                "{shown}: the key takes up to {longest} bytes in the names of its ballots, and S3 takes at most \
                 {MAX_KEY_BYTES}"
            )));
        }
        Ok(Key { prefix, shown })
    }

    /// The key that the object `name` of any is of, and how its callers know it.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Corrupt`] if this crate wouldn't have given any key a name that begins like that.
    pub(super) fn of_object(name: &str) -> Result<(String, Self)> {
        let escaped = name.strip_prefix(ROOT).and_then(|rest| rest.split_once(SEPARATOR));
        let known = escaped.and_then(|(escaped, _)| unescaped(escaped));
        let Some(known) = known else {
            fail!(
                Corrupt,
                "{}: an object of ballots isn't of any key",
                crate::redact::key(name)
            );
        };
        // Nothing is ever stored for one that doesn't fit.
        let Ok(key) = Key::new(&known) else {
            fail!(
                Corrupt,
                "{}: an object of ballots is of a key that is too long",
                crate::redact::key(name)
            );
        };
        Ok((known, key))
    }

    pub(super) fn name(&self, ballot: Ballot, part: &Part) -> String {
        format!("{}{ballot}{part}", self.prefix)
    }
}

/// Each character up to [`ESCAPE`] becomes that one and another, in the same order.
fn escape_into(escaped: &mut String, key: &str) {
    for c in key.chars() {
        match u8::try_from(c) {
            Ok(low) if c <= ESCAPE => escaped.extend([ESCAPE, char::from(b'0' + low)]),
            _ => escaped.push(c),
        }
    }
}

/// What [`escape_into`] made `escaped` from. `None` for anything that it wouldn't have made: read as a key all the same,
/// it would be one whose objects are elsewhere.
fn unescaped(escaped: &str) -> Option<String> {
    let mut key = String::with_capacity(escaped.len());
    let mut chars = escaped.chars();
    while let Some(c) = chars.next() {
        key.push(match c {
            ESCAPE => {
                let low = u32::from(chars.next()?).checked_sub(u32::from(b'0'))?;
                char::from_u32(low).filter(|low| *low <= ESCAPE)?
            }
            c if c < ESCAPE => return None,
            c => c,
        });
    }
    Some(key)
}

/// What the names of the objects of all the keys under `prefix` begin with, and no others.
pub(super) fn before_objects(prefix: &str) -> String {
    let mut root = String::with_capacity(ROOT.len() + prefix.len());
    root.push_str(ROOT);
    escape_into(&mut root, prefix);
    root
}

/// What comes after the names of all the objects of `key`, and before those of the next.
pub(super) fn past_objects(key: &str) -> String {
    // Ballots begin with a digit or a letter.
    format!("{}{SEPARATOR}~", before_objects(key))
}

/// Of an object for one attempt to upload a file.
#[cfg(feature = "streaming")]
pub(super) fn upload_name() -> Result<String> {
    Ok(format!("{UPLOADS}{:032x}", random()?))
}

/// Whether `name` is one of [`upload_name`]'s.
pub(super) fn is_upload(name: &str) -> bool {
    name.strip_prefix(UPLOADS)
        .is_some_and(|random| hex(random, RANDOM_DIGITS).is_some())
}

fn random() -> Result<u128> {
    let mut random = [0u8; 16];
    getrandom::fill(&mut random).context("generating a name")?;
    Ok(u128::from_be_bytes(random))
}

/// Taken by one attempt to write a key, and never again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Ballot {
    counter: u64,
    pub(super) random: u128,
}

impl Ord for Ballot {
    /// The other way round from how they are listed.
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.counter, Reverse(self.random)).cmp(&(other.counter, Reverse(other.random)))
    }
}

impl PartialOrd for Ballot {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Display for Ballot {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}-{:032x}", u64::MAX - self.counter, self.random)
    }
}

impl Ballot {
    /// A new one, above `highest`.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Corrupt`] if there is none left. Nobody gets that far by writing, so it is for a person to delete
    /// the one that has the last.
    pub(super) fn above(highest: Option<Ballot>, key: &Key) -> Result<Self> {
        let counter = highest.map_or(0, |ballot| ballot.counter) + 1;
        check!(
            Corrupt,
            counter <= MAX_COUNTER,
            "{key}: its ballots are used up, as one of them has the last number there is. No write gets that far, so \
             somebody made it up: if it is a claim without a value, deleting that object makes the key work again"
        );
        Ok(Ballot {
            counter,
            random: random()?,
        })
    }

    fn parse(text: &str) -> Option<Self> {
        let (inverted, random) = text.split_once('-')?;
        let counter = u64::MAX - u64::try_from(hex(inverted, COUNTER_DIGITS)?).ok()?;
        (1..=MAX_COUNTER).contains(&counter).then_some(())?;
        Some(Ballot {
            counter,
            random: hex(random, RANDOM_DIGITS)?,
        })
    }
}

/// Which write a value comes from: the random half of the ballot that it was first sent with. It stays when another
/// ballot finishes it.
pub(super) type Origin = u128;

/// Which write a value is, and which ones were there before it. None of it changes when another ballot finishes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Source {
    pub(super) origin: Origin,
    pub(super) replaced: Replaced,
}

impl Display for Source {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}{}", self.origin, self.replaced)
    }
}

impl Source {
    fn parse(text: &str) -> Option<Self> {
        let (origin, replaced) = text.split_at_checked(RANDOM_DIGITS)?;
        let origin = hex(origin, RANDOM_DIGITS)?;
        let replaced = Replaced::parse(replaced)?;
        // No write goes over itself.
        let is_one = replaced.iter().all(|other| !other.is_of(origin));
        is_one.then_some(Source { origin, replaced })
    }
}

/// The write that a value took the place of, the one that this one had taken the place of, and so on, as far back as names
/// have room for. None if the key had nothing, not even a deletion. They are what tells the writer of one of them, if it was
/// written over before it saw its value there.
///
/// Of two that find a key without anything, the one that loses isn't among them, and has nothing in common with the other
/// but that both saw its claim. So what room is left is for the claims that there were.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Replaced {
    /// The writes, and then the claims.
    all: [Option<Replacement>; REMEMBERED],
    writes: usize,
}

impl Replaced {
    /// For what goes over `last`, if there is any, in a key that has the `claims` of others, from the lowest. Which of them
    /// only matters without any value.
    pub(super) fn by_what_goes_over(last: Option<Source>, claims: &[Ballot]) -> Self {
        let Some(last) = last else {
            // Whoever lost to this one had seen the first ones too, or sent its own shortly before.
            let (first, rest) = claims.split_at(claims.len().min(1));
            let mut seen = first.iter().chain(rest.iter().rev());
            return Replaced {
                all: std::array::from_fn(|_| seen.next().map(|claim| Replacement::of(claim.random))),
                writes: 0,
            };
        };
        let before = last.replaced.all.into_iter().flatten();
        let mut all = iter::once(Replacement::of(last.origin)).chain(before);
        Replaced {
            all: std::array::from_fn(|_| all.next()),
            writes: REMEMBERED.min(last.replaced.writes + 1),
        }
    }

    /// Whether these are all that there were since the key had nothing. With no room left there may be more.
    pub(super) fn are_all(self) -> bool {
        self.writes < REMEMBERED
    }

    /// From the last one back.
    pub(super) fn iter(self) -> impl Iterator<Item = Replacement> {
        self.all.into_iter().flatten().take(self.writes)
    }

    /// The claims that the first write saw in a key without anything, if there is room for any.
    pub(super) fn claims(self) -> impl Iterator<Item = Replacement> {
        self.all.into_iter().flatten().skip(self.writes)
    }

    fn parse(text: &str) -> Option<Self> {
        if text == "--" {
            return Some(Self::default());
        }
        let (writes, all) = text.split_at_checked(1)?;
        let parts = all.as_bytes().chunks(REPLACEMENT_CHARS);
        (1..=REMEMBERED).contains(&parts.len()).then_some(())?;
        let writes = match writes {
            "-" => parts.len(),
            // Only as it is written here: where all are writes there is no number.
            _ => (0..parts.len()).find(|number| number.to_string() == writes)?,
        };
        let mut all = [None; REMEMBERED];
        for (place, part) in all.iter_mut().zip(parts) {
            *place = Some(Replacement::parse(part)?);
        }
        Some(Replaced { all, writes })
    }
}

impl Display for Replaced {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self.claims().next() {
            None => f.write_str("-")?,
            Some(_) => write!(f, "{}", self.writes)?,
        }
        match self.all[0] {
            None => f.write_str("-"),
            Some(_) => self.all.iter().flatten().try_for_each(|one| one.fmt(f)),
        }
    }
}

/// The last bytes of an [`Origin`], at random as the rest. All of it would take almost twice the room, which is taken from
/// the key. That two writes of one key have these in common isn't to be expected: one chance in ten thousand if there are a
/// thousand million, and only a few that follow each other are ever compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Replacement([u8; REPLACEMENT_BYTES]);

impl Replacement {
    fn of(origin: Origin) -> Self {
        let bytes = origin.to_be_bytes();
        Replacement(std::array::from_fn(|at| bytes[bytes.len() - REPLACEMENT_BYTES + at]))
    }

    pub(super) fn is_of(self, origin: Origin) -> bool {
        self == Self::of(origin)
    }

    fn parse(text: &[u8]) -> Option<Self> {
        URL_SAFE_NO_PAD.decode(text).ok()?.try_into().ok().map(Replacement)
    }
}

impl Display for Replacement {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(&URL_SAFE_NO_PAD.encode(self.0))
    }
}

/// What one object of a ballot is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Part {
    /// With the ballot of the value that was firm.
    Claim(Option<Ballot>),
    Value {
        /// Of what was sent, whatever the store has of it.
        size: u64,
        source: Source,
    },
    Deletion(Source),
}

impl Display for Part {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Part::Claim(None) => f.write_str(".p-"),
            Part::Claim(Some(firm)) => write!(f, ".p{firm}"),
            Part::Value { size, source } => write!(f, ".a{size:0SIZE_DIGITS$x}-{source}"),
            Part::Deletion(source) => write!(f, ".d{source}"),
        }
    }
}

/// What the object `name` of `key` is.
///
/// # Errors
///
/// [`crate::ErrorKind::Corrupt`] for any name that this crate wouldn't have given it. It can't be passed over: it may be
/// of a later version, and hold the value.
pub(super) fn parse(key: &Key, name: &str) -> Result<(Ballot, Part)> {
    let parsed = name.strip_prefix(&key.prefix).and_then(parse_end);
    let Some(parsed) = parsed else {
        fail!(Corrupt, "{key}: one of its ballots has a name that isn't one");
    };
    Ok(parsed)
}

fn parse_end(end: &str) -> Option<(Ballot, Part)> {
    let (ballot, part) = end.split_once('.')?;
    let ballot = Ballot::parse(ballot)?;
    let part = match part.split_at_checked(1)? {
        ("p", "-") => Part::Claim(None),
        // It was firm before this ballot was taken.
        ("p", firm) => Part::Claim(Some(Ballot::parse(firm).filter(|firm| *firm < ballot)?)),
        ("a", value) => {
            let (size, source) = value.split_once('-')?;
            Part::Value {
                size: u64::try_from(hex(size, SIZE_DIGITS)?).ok()?,
                source: Source::parse(source)?,
            }
        }
        ("d", source) => Part::Deletion(Source::parse(source)?),
        _ => return None,
    };
    Some((ballot, part))
}

/// Only as it is written here: `from_str_radix` takes capitals and a sign too.
fn hex(text: &str, digits: usize) -> Option<u128> {
    let is_canonical = text.len() == digits && text.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
    is_canonical.then(|| u128::from_str_radix(text, 16).ok())?
}
