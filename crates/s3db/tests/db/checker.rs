//! What a run asked for and what it was told, and whether that is right: guarantees G1 to G4 and G6
//! of part 2 of `docs/s3db-fulldb-roadmap.md`, and the order of the commits of a handle.
//!
//! The truth is the log as the bucket got it, read by [`Witness`] and not through the engine. The
//! database after each position follows from it and from what each batch was asked to write.

use crate::bucket::{Moments, Witness};
use crate::log::{Edit, Txn};
use anyhow::Result;
use s3db::ErrorKind;
use s3db::db::{Batch, Database, Snapshot, Unknown, Version};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::AddAssign;
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const TABLES: [&str; 2] = ["a", "b"];

/// By table and key.
pub type Place = (&'static str, String);
/// A version as the log has it: position and index.
type At = (u64, u32);
type Found = Option<(Vec<u8>, At)>;
type Written = BTreeMap<Place, Option<Vec<u8>>>;
/// The versions of a row, in order. Without a value for a deletion.
type Versions = Vec<(At, Option<Vec<u8>>)>;

fn at(version: Version) -> At {
    (version.lsn(), version.index())
}

/// Every batch writes a row of its own, which tells it from the others in the log. No other key goes
/// before it, so the summary of a large batch begins with it too.
pub fn marker(batch: usize) -> Place {
    (TABLES[0], format!("!{batch:08}"))
}

/// Who does something: the handle, and which of those who use it one call after another.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Who {
    pub handle: usize,
    pub line: usize,
}

/// What a batch does, without its marker. Each value it writes says which batch it is of.
#[derive(Default)]
pub struct Wish {
    pub puts: Vec<Place>,
    pub deletes: Vec<Place>,
    pub conditions: Vec<(Place, Option<Version>)>,
    /// Over what fits in a record.
    pub is_large: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum End {
    /// The process died, or the call was dropped.
    NoAnswer,
    Stored(Version),
    Unknown(Unknown),
    NotStored(ErrorKind),
}

struct Asked {
    who: Who,
    began: u64,
    ended: u64,
    written: Written,
    conditions: Vec<(Place, Option<At>)>,
    end: End,
}

struct Look {
    handle: usize,
    /// Whether it asked for the end of the log, or for what the handle knew.
    is_latest: bool,
    began: u64,
    ended: u64,
    lsn: u64,
    rows: Vec<(Place, Found)>,
}

struct Settled {
    unknown: Unknown,
    is_stored: bool,
    ended: u64,
}

#[derive(Default)]
struct Events {
    asked: Vec<Asked>,
    looks: Vec<Look>,
    settled: Vec<Settled>,
}

/// How often what a run is for happened, so that a test can tell that it wasn't idle.
#[derive(Debug, Default, Clone, Copy)]
pub struct Tally {
    pub stored: usize,
    pub not_stored: usize,
    pub conflicts: usize,
    pub unknown: usize,
    /// Those of `unknown` or without an answer that are in the log.
    pub stored_unknown: usize,
    pub shared: usize,
    pub large: usize,
    pub reads: usize,
    pub flushes: usize,
    pub trimmed: usize,
}

impl AddAssign for Tally {
    fn add_assign(&mut self, other: Self) {
        self.stored += other.stored;
        self.not_stored += other.not_stored;
        self.conflicts += other.conflicts;
        self.unknown += other.unknown;
        self.stored_unknown += other.stored_unknown;
        self.shared += other.shared;
        self.large += other.large;
        self.reads += other.reads;
        self.flushes += other.flushes;
        self.trimmed += other.trimmed;
    }
}

#[derive(Clone, Default)]
pub struct History {
    pub moments: Moments,
    events: Arc<Mutex<Events>>,
}

/// A snapshot whose reads are written down.
pub struct Watched {
    history: History,
    number: usize,
    pub snapshot: Snapshot,
}

impl Watched {
    /// `None` too if the store failed: nothing was seen then.
    pub async fn read(&self, place: &Place) -> Option<(Vec<u8>, Version)> {
        let found = match self.snapshot.get(place.0, &place.1).await {
            Ok(found) => found.map(|row| (row.value, row.version)),
            Err(error) => {
                assert_only_the_store_failed(&error);
                return None;
            }
        };
        let row = found.as_ref().map(|(value, version)| (value.clone(), at(*version)));
        self.history.events.lock().unwrap().looks[self.number]
            .rows
            .push((place.clone(), row));
        found
    }
}

/// For what commits nothing: that a read fails is right, and that it says something wrong isn't.
#[track_caller]
pub fn assert_only_the_store_failed(error: &anyhow::Error) {
    let kind = ErrorKind::of(error);
    assert!(
        matches!(kind, ErrorKind::Unconfirmed | ErrorKind::Refused),
        "{kind:?}: {error:#}"
    );
}

impl History {
    /// Commits what `wish` says. It has to end within `timeout`, whatever the store does.
    pub async fn commit(&self, who: Who, database: &Database, wish: Wish, timeout: Duration) -> End {
        let (number, batch) = self.ask(who, wish);
        let start = tokio::time::Instant::now();
        let result = database.commit(batch, timeout).await;
        // Of room for a machine that is busy, where the clock isn't paused.
        assert!(
            start.elapsed() < timeout + Duration::from_secs(10),
            "it goes on too long"
        );
        let end = match result {
            Ok(version) => End::Stored(version),
            Err(error) => match (error.downcast_ref::<Unknown>(), ErrorKind::of(&error)) {
                (Some(unknown), ErrorKind::Unconfirmed) => End::Unknown(*unknown),
                (None, kind) if kind != ErrorKind::Unconfirmed => End::NotStored(kind),
                _ => panic!("neither known nor unknown: {error:#}"),
            },
        };
        let mut events = self.events.lock().unwrap();
        events.asked[number].end = end;
        events.asked[number].ended = self.moments.now();
        end
    }

    fn ask(&self, who: Who, wish: Wish) -> (usize, Batch) {
        let mut events = self.events.lock().unwrap();
        let number = events.asked.len();
        let value = number.to_string().into_bytes();
        let mut written: Written = BTreeMap::from([(marker(number), Some(value.clone()))]);
        written.extend(wish.puts.into_iter().map(|place| (place, Some(value.clone()))));
        written.extend(wish.deletes.into_iter().map(|place| (place, None)));
        if wish.is_large {
            let mut padding = value;
            padding.resize(64 * 1024, b'x');
            written.insert((TABLES[0], "~padding".to_string()), Some(padding));
        }
        let mut batch = Batch::new();
        for ((table, key), value) in &written {
            match value {
                Some(value) => batch.put(*table, key.as_str(), value.as_slice()),
                None => batch.delete(*table, key.as_str()),
            };
        }
        for ((table, key), version) in &wish.conditions {
            match version {
                Some(version) => batch.require_version(*table, key.as_str(), *version),
                None => batch.require_absent(*table, key.as_str()),
            };
        }
        let conditions = wish.conditions.into_iter();
        events.asked.push(Asked {
            who,
            began: self.moments.now(),
            ended: u64::MAX,
            written,
            conditions: conditions.map(|(place, version)| (place, version.map(at))).collect(),
            end: End::NoAnswer,
        });
        (number, batch)
    }

    /// How many batches were asked for.
    pub fn len(&self) -> usize {
        self.events.lock().unwrap().asked.len()
    }

    pub async fn latest(&self, handle: usize, database: &Database) -> Option<Watched> {
        let began = self.moments.now();
        match database.latest().await {
            Ok(snapshot) => Some(self.watch(handle, true, began, snapshot)),
            Err(error) => {
                assert_only_the_store_failed(&error);
                None
            }
        }
    }

    pub fn snapshot(&self, handle: usize, database: &Database) -> Watched {
        self.watch(handle, false, self.moments.now(), database.snapshot())
    }

    fn watch(&self, handle: usize, is_latest: bool, began: u64, snapshot: Snapshot) -> Watched {
        let mut events = self.events.lock().unwrap();
        let number = events.looks.len();
        events.looks.push(Look {
            handle,
            is_latest,
            began,
            ended: self.moments.now(),
            lsn: snapshot.lsn(),
            rows: Vec::new(),
        });
        Watched {
            history: self.clone(),
            number,
            snapshot,
        }
    }

    pub async fn settle(&self, database: &Database, unknown: &Unknown, timeout: Duration) -> Option<bool> {
        match database.settle(unknown, timeout).await {
            Ok(is_stored) => {
                self.events.lock().unwrap().settled.push(Settled {
                    unknown: *unknown,
                    is_stored,
                    ended: self.moments.now(),
                });
                Some(is_stored)
            }
            Err(error) => {
                assert_eq!(error.downcast_ref::<Unknown>(), Some(unknown), "{error:#}");
                None
            }
        }
    }

    /// Those that nobody has found out about yet.
    pub fn unsettled(&self) -> Vec<Unknown> {
        let events = self.events.lock().unwrap();
        let settled = |unknown: &Unknown| events.settled.iter().any(|settled| settled.unknown == *unknown);
        let ends = events.asked.iter().map(|asked| asked.end);
        ends.filter_map(|end| match end {
            End::Unknown(unknown) if !settled(&unknown) => Some(unknown),
            _ => None,
        })
        .collect()
    }

    /// Reads every row that anybody wrote, as of the end of the log.
    pub async fn read_all(&self, handle: usize, database: &Database) {
        let watched = self.latest(handle, database).await.expect("the store is fine by now");
        let places: BTreeSet<Place> = {
            let events = self.events.lock().unwrap();
            events
                .asked
                .iter()
                .flat_map(|asked| asked.written.keys().cloned())
                .collect()
        };
        for place in &places {
            watched.read(place).await;
        }
        let events = self.events.lock().unwrap();
        assert_eq!(events.looks[watched.number].rows.len(), places.len(), "a read failed");
    }

    /// Panics if anything was lost, reordered, shown halfway or told wrong.
    pub fn check(&self, witness: &Witness) -> Tally {
        let log = Truth::new(witness, &self.events.lock().unwrap().asked);
        let events = self.events.lock().unwrap();
        let mut tally = log.check_ends(&events.asked);
        log.check_order(&events);
        log.check_conditions(&events);
        for settled in &events.settled {
            assert_eq!(
                log.has(&settled.unknown),
                settled.is_stored,
                "{:?} was settled wrong",
                settled.unknown
            );
        }
        for look in &events.looks {
            assert!(look.lsn <= log.end_at(look.ended), "a snapshot of the future");
            for (place, found) in &look.rows {
                let expected = log.row(place, (look.lsn, u32::MAX));
                let shown = |row: &Found| row.as_ref().map(|(value, at)| (value.len(), *at));
                assert!(
                    *found == expected,
                    "{place:?} as of {}: {:?} instead of {:?}",
                    look.lsn,
                    shown(found),
                    shown(&expected)
                );
                tally.reads += 1;
            }
        }
        tally.trimmed = witness.trimmed();
        tally
    }
}

/// What the log says.
struct Truth {
    /// The moment since which each record may have been there, and its identifier.
    records: Vec<(u64, Vec<u8>)>,
    /// Where each batch is.
    stored: BTreeMap<usize, At>,
    rows: BTreeMap<Place, Versions>,
    flushes: usize,
}

impl Truth {
    fn new(witness: &Witness, asked: &[Asked]) -> Self {
        let mut truth = Truth {
            records: Vec::new(),
            stored: BTreeMap::new(),
            rows: BTreeMap::new(),
            flushes: 0,
        };
        for (moment, record) in witness.records() {
            truth.records.push((moment, record.id.into_vec()));
            truth.flushes += record
                .edits
                .iter()
                .filter(|edit| matches!(edit, Edit::Tables { .. }))
                .count();
            for (index, txn) in (0..).zip(&record.txns) {
                let (batch, at) = (batch_of(txn), (record.lsn, index));
                let written = &asked[batch].written;
                assert!(
                    truth.stored.insert(batch, at).is_none(),
                    "batch {batch} is stored twice, the second time at {at:?}"
                );
                assert_says(txn, written);
                for (place, value) in written {
                    let versions = truth.rows.entry(place.clone()).or_default();
                    versions.push((at, value.clone()));
                }
            }
        }
        truth
    }

    /// The position of the last record that may have been there at that moment.
    fn end_at(&self, moment: u64) -> u64 {
        self.records.partition_point(|(since, _)| *since < moment) as u64
    }

    fn has(&self, unknown: &Unknown) -> bool {
        let index = usize::try_from(unknown.lsn() - 1).unwrap();
        self.records.get(index).is_some_and(|(_, id)| *id == unknown.record())
    }

    /// The row with everything up to `last`.
    fn row(&self, place: &Place, last: At) -> Found {
        let versions = self.rows.get(place)?;
        let (at, value) = versions[..versions.partition_point(|(at, _)| *at <= last)].last()?;
        value.clone().map(|value| (value, *at))
    }

    /// G1 and G2: each of the three answers means what it says.
    fn check_ends(&self, asked: &[Asked]) -> Tally {
        let mut tally = Tally {
            flushes: self.flushes,
            shared: self.stored.values().filter(|(_, index)| *index > 0).count(),
            ..Tally::default()
        };
        for (batch, asked) in asked.iter().enumerate() {
            let stored = self.stored.get(&batch).copied();
            tally.large += usize::from(stored.is_some() && asked.is_large());
            match asked.end {
                End::Stored(version) => {
                    assert_eq!(stored, Some(at(version)), "batch {batch} was confirmed");
                    tally.stored += 1;
                }
                End::NotStored(kind) => {
                    assert_eq!(stored, None, "batch {batch} was said not to be stored: {kind:?}");
                    let is_right = match kind {
                        ErrorKind::Conflict => !asked.conditions.is_empty(),
                        ErrorKind::Unavailable | ErrorKind::Refused | ErrorKind::Overloaded => true,
                        _ => false,
                    };
                    assert!(is_right, "batch {batch} failed with {kind:?}");
                    tally.not_stored += 1;
                    tally.conflicts += usize::from(kind == ErrorKind::Conflict);
                }
                End::Unknown(unknown) => {
                    // Only there, whenever it arrived.
                    let expected = self.has(&unknown).then_some(unknown.lsn());
                    assert_eq!(stored.map(|(lsn, _)| lsn), expected, "batch {batch}: {unknown:?}");
                    tally.unknown += 1;
                    tally.stored_unknown += usize::from(stored.is_some());
                }
                End::NoAnswer => tally.stored_unknown += usize::from(stored.is_some()),
            }
        }
        tally
    }

    /// Whatever begins once something was told comes after it: a commit in the log, and a look at the
    /// end of it in what it sees. The commits of one line go in their order even without an answer,
    /// and what a handle shows never goes back.
    fn check_order(&self, events: &Events) {
        let confirmed = events.asked.iter().filter_map(|asked| match asked.end {
            End::Stored(version) => Some((asked.who.handle, asked.ended, version.lsn())),
            _ => None,
        });
        let looks = events.looks.iter().map(|look| (look.handle, look.ended, look.lsn));
        let told: Vec<_> = confirmed.chain(looks).collect();
        let settled = events.settled.iter().filter(|settled| settled.is_stored);
        let settled = settled.map(|settled| (settled.ended, settled.unknown.lsn()));
        let by_all = Known::new(told.iter().map(|(_, ended, lsn)| (*ended, *lsn)).chain(settled));
        let mut by_handle: BTreeMap<usize, Vec<(u64, u64)>> = BTreeMap::new();
        for (handle, ended, lsn) in told {
            by_handle.entry(handle).or_default().push((ended, lsn));
        }
        let by_handle: BTreeMap<usize, Known> = by_handle
            .into_iter()
            .map(|(handle, told)| (handle, Known::new(told)))
            .collect();

        for look in &events.looks {
            let known = match look.is_latest {
                true => by_all.at(look.began),
                false => by_handle[&look.handle].at(look.began),
            };
            assert!(
                look.lsn >= known,
                "handle {} shows {} after {known} was known, with latest: {}",
                look.handle,
                look.lsn,
                look.is_latest
            );
        }

        let mut last: BTreeMap<Who, At> = BTreeMap::new();
        for (batch, at) in &self.stored {
            let asked = &events.asked[*batch];
            // The batches have their numbers in the order they were asked for in.
            if let Some(before) = last.insert(asked.who, *at) {
                assert!(before < *at, "batch {batch} at {at:?} overtook one at {before:?}");
            }
            let known = by_all.at(asked.began);
            assert!(
                at.0 > known,
                "batch {batch} at {at:?} was asked for after {known} was known"
            );
        }
    }

    /// Conditions held right before the batches that were stored, and those of one that wasn't were
    /// broken at some point while it was asked for.
    fn check_conditions(&self, events: &Events) {
        let told = events.asked.iter().filter_map(|asked| match asked.end {
            End::Stored(version) => Some((asked.ended, version.lsn())),
            _ => None,
        });
        let looks = events.looks.iter().map(|look| (look.ended, look.lsn));
        let known = Known::new(told.chain(looks));
        for (batch, asked) in events.asked.iter().enumerate() {
            if let Some((lsn, index)) = self.stored.get(&batch) {
                let before = match index.checked_sub(1) {
                    Some(index) => (*lsn, index),
                    None => (lsn - 1, u32::MAX),
                };
                for (place, required) in &asked.conditions {
                    let found = self.row(place, before).map(|(_, at)| at);
                    assert_eq!(
                        found, *required,
                        "batch {batch} was stored on a condition that didn't hold"
                    );
                }
            }
            if asked.end == End::NotStored(ErrorKind::Conflict) {
                let (from, to) = (known.at(asked.began), self.end_at(asked.ended));
                let is_broken = asked.conditions.iter().any(|(place, required)| {
                    let before = self.row(place, (from, u32::MAX)).map(|(_, at)| at);
                    let versions = self.rows.get(place).into_iter().flatten();
                    let since = versions.filter(|((lsn, _), _)| (from + 1..=to).contains(lsn));
                    let mut since = since.map(|(at, value)| value.is_some().then_some(*at));
                    before != *required || since.any(|version| version != *required)
                });
                assert!(
                    is_broken,
                    "batch {batch} was refused on conditions that held all the time"
                );
            }
        }
    }
}

impl Asked {
    fn is_large(&self) -> bool {
        self.written.contains_key(&(TABLES[0], "~padding".to_string()))
    }
}

/// The last position that was known at each moment.
struct Known(Vec<(u64, u64)>);

impl Known {
    fn new(told: impl IntoIterator<Item = (u64, u64)>) -> Self {
        let mut told: Vec<_> = told.into_iter().collect();
        told.sort_unstable();
        let mut last = 0;
        for (_, lsn) in &mut told {
            last = last.max(*lsn);
            *lsn = last;
        }
        Known(told)
    }

    fn at(&self, moment: u64) -> u64 {
        let before = self.0.partition_point(|(ended, _)| *ended < moment);
        self.0[..before].last().map_or(0, |(_, lsn)| *lsn)
    }
}

fn batch_of(txn: &Txn) -> usize {
    let (table, first) = match (&txn.data, txn.writes.first()) {
        (Some(data), None) => (data.tables[0].0, &data.tables[0].1),
        (None, Some(write)) => (write.0, &write.1),
        _ => panic!("a transaction with nothing, or with both"),
    };
    assert_eq!(table, 1);
    let first = std::str::from_utf8(first).unwrap();
    first.strip_prefix('!').unwrap().parse().unwrap()
}

/// That the record has the whole batch, as it was asked for. Of a large one, what it says of the
/// object; its rows are compared when they are read.
fn assert_says(txn: &Txn, written: &Written) {
    let id = |table: &str| 1 + u32::try_from(TABLES.iter().position(|name| *name == table).unwrap()).unwrap();
    let Some(data) = &txn.data else {
        let expected = written
            .iter()
            .map(|((table, key), value)| (id(table), key.as_bytes(), value.as_deref()));
        let stored = txn.writes.iter();
        let stored = stored.map(|(table, key, value)| (*table, key.as_slice(), value.as_ref().map(|v| v.as_slice())));
        assert!(stored.eq(expected), "a record doesn't say what was asked for");
        return;
    };
    let rows: u64 = data.tables.iter().map(|table| table.3).sum();
    assert_eq!(rows, written.len() as u64);
}

/// Of what isn't a commit but writes to the log too.
pub fn maintenance<T>(result: Result<T>) -> Option<T> {
    match result {
        Ok(done) => Some(done),
        Err(error) => {
            let kind = ErrorKind::of(&error);
            let is_unknown = error.downcast_ref::<Unknown>().is_some();
            assert!(
                matches!(
                    kind,
                    ErrorKind::Unconfirmed | ErrorKind::Refused | ErrorKind::Unavailable
                ) || is_unknown,
                "{kind:?}: {error:#}"
            );
            None
        }
    }
}
