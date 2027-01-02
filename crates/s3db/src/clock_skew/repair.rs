//! Finds the times that a wrong clock has written, and puts them right.

use super::stated::{Explained, WrongClock};
use crate::backend::{Backend, Cas, StoredAt, with_stored_times};
use crate::capped::Capped;
use crate::cipher::Cipher;
use crate::clock;
use crate::collection::{Collection, CreatedAt, HistoryTimestamp, PurgeState, Tombstone};
use crate::compat::Dated;
use crate::error::ErrorKind;
use crate::gc::GcConfig;
use crate::migrate::is_history_pass_missing;
use crate::payload::{open_record, put_json};
use crate::record_keys::{Whose, name_of, stored_as};
use crate::snapshot::{self, Protected};
use crate::store_clock::{self, TOLERATED_MS};
use crate::ttl::{DeadlineRecord, correct_deadline, open_deadline};
use anyhow::{Context, Result};
use futures::{StreamExt, TryStreamExt};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::fmt;
use std::time::Duration;

const PAGE: usize = 1000;
/// Records read at once.
const CONCURRENT: usize = 16;

/// What [`check`] and [`repair`] go by. By default nothing that a sweep would then delete is corrected.
#[derive(Debug, Clone, Copy, Default)]
#[non_exhaustive]
pub struct RepairOptions {
    /// The ages that the application sweeps with, to tell what a corrected time lets a sweep delete. Without them, every
    /// archived version and tombstone counts as one that it would.
    pub gc: Option<GcConfig>,
    /// Corrects also what a sweep would then delete at once, or expire: entries, archived versions, or the tombstones that
    /// [`Collection::restore`] needs.
    pub allows_due: bool,
    /// The clock of the store was right whenever something was stored, and not only now. Of AWS and R2 it is known. Of any
    /// other nobody but you can say it: if it was behind for a while, times that were right look as wrong as these.
    pub is_store_always_right: bool,
    /// Corrects also what was written by a clock that you know to have been wrong, and that nothing proves.
    pub wrong_clock: Option<WrongClock>,
}

impl RepairOptions {
    /// Sets [`Self::gc`].
    #[must_use]
    pub fn with_gc(mut self, config: GcConfig) -> Self {
        self.gc = Some(config);
        self
    }

    /// Sets [`Self::allows_due`].
    #[must_use]
    pub fn allow_due(mut self) -> Self {
        self.allows_due = true;
        self
    }

    /// Sets [`Self::is_store_always_right`].
    #[must_use]
    pub fn with_store_always_right(mut self) -> Self {
        self.is_store_always_right = true;
        self
    }

    /// Sets [`Self::wrong_clock`]. For several clocks, or one that was off by more and more, run it once for each, with a
    /// period that is only of that one.
    #[must_use]
    pub fn with_wrong_clock(mut self, clock: WrongClock) -> Self {
        self.wrong_clock = Some(clock);
        self
    }
}

/// What a time is of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TimeOf {
    /// When a version was archived, by which [`GcConfig::history_max_age`] counts.
    ArchivedVersion,
    /// When an entry was deleted, by which [`GcConfig::tombstone_purge_age`] does.
    Tombstone,
    /// When an entry was created. Nothing is deleted by it.
    Creation,
    /// What a deadline counts from, see [`crate::ttl::set_ttl`].
    Deadline,
    /// When a [`crate::ReadSnapshot`] was opened.
    SnapshotLease,
}

impl fmt::Display for TimeOf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            TimeOf::ArchivedVersion => "archived version",
            TimeOf::Tombstone => "tombstone",
            TimeOf::Creation => "creation time",
            TimeOf::Deadline => "deadline",
            TimeOf::SnapshotLease => "snapshot lease",
        })
    }
}

/// A time that is wrong: it is later than when the store says that the record with it was stored, or it is of the
/// [`RepairOptions::wrong_clock`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SkewedTime {
    pub key: String,
    pub of: TimeOf,
    /// What the record says, in milliseconds since the Unix epoch. Of a deadline, what it was counted from, or the deadline
    /// itself if the record doesn't say that ([`WrongClock::with_unsaid_deadlines`]).
    pub recorded_at_ms: u64,
    /// When it was stored.
    pub stored_at_ms: u64,
    /// What goes in place of [`Self::recorded_at_ms`]: when it was stored, if that proves it wrong.
    pub corrected_at_ms: u64,
    /// When it was stored proves it wrong. If not, only [`RepairOptions::wrong_clock`] says that it is.
    pub is_proven: bool,
    /// A sweep can delete at once what it is of, or expire it, which it wouldn't have by the wrong time: see
    /// [`RepairOptions::gc`].
    pub becomes_due: bool,
}

/// A time that stays as it is.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LeftTime {
    pub key: String,
    pub of: TimeOf,
    /// `None` if it wasn't read, or the record doesn't say it.
    pub recorded_at_ms: Option<u64>,
    /// `None` if the store doesn't say it.
    pub stored_at_ms: Option<u64>,
    pub why: WhyLeft,
}

/// Why [`repair`] leaves a time as it is.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum WhyLeft {
    /// A sweep would then delete something, see [`RepairOptions::allows_due`].
    BecomesDue,
    /// An open [`crate::ReadSnapshot`] may need the version where it is. Run it again once that is over.
    SnapshotOpen,
    /// It is a snapshot's own, which ends by itself, or a tombstone where v0.7.1 put them, which
    /// [`crate::compat::Step::MoveTombstones`] has to move first.
    NotCorrected,
    /// Something is at it. Run it again.
    Changing,
    /// It is earlier than when it was stored. Either a clock was behind, or something wrote the record again later, as a
    /// restore or [`crate::key_rotation::reencrypt`] does: nothing tells which. See [`RepairOptions::wrong_clock`].
    Earlier,
    /// [`repair`] has corrected it before, which it does once.
    Corrected,
    /// It was stored in the period of the [`RepairOptions::wrong_clock`], earlier than it says, but isn't off by what that
    /// clock was: another clock wrote it, or it was on its way for more than five minutes.
    OtherOffset,
    /// It may have been written by the [`RepairOptions::wrong_clock`], but was stored again after the period, as a
    /// restore, [`crate::key_rotation::reencrypt`] or a sweep does. So nothing says when it was written first.
    StoredSince,
    /// A migration of the entries whose [history pass](crate::migrate::migrate_history) never ran came between what it
    /// says and the right time, by which that pass would take the version for one from after it. Run it first.
    HistoryNotMigrated,
    /// The clock of the store isn't proven to be right, or not to have been then: see
    /// [`RepairOptions::is_store_always_right`].
    StoreClock,
    /// The store doesn't say when it was stored, as the `local` engines. Nor does it with
    /// [`crate::S3Params::experimental_arbitration`] if another process finished what one left halfway.
    NotSaid,
    /// It was given as a date, which may have come from anywhere, or set by a release up to 0.8.1, which didn't record
    /// what it counted from.
    GivenDate,
    /// It can't be read: the error, as text.
    Unreadable(String),
}

impl WhyLeft {
    fn is_unproven(&self) -> bool {
        matches!(
            self,
            WhyLeft::Earlier | WhyLeft::Corrected | WhyLeft::StoreClock | WhyLeft::NotSaid | WhyLeft::GivenDate
        )
    }
}

impl fmt::Display for WhyLeft {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            WhyLeft::BecomesDue => "a sweep would delete what it is of at once",
            WhyLeft::SnapshotOpen => "a snapshot that is open may need it",
            WhyLeft::NotCorrected => "it is of a snapshot, or of a tombstone to be moved first",
            WhyLeft::Changing => "something is changing it",
            WhyLeft::Earlier => "a clock was behind, or it was written again later",
            WhyLeft::Corrected => "it was corrected before",
            WhyLeft::OtherOffset => "it was stored in that period, and isn't off by that much",
            WhyLeft::StoredSince => "it may be of that clock, but was stored again after the period",
            WhyLeft::HistoryNotMigrated => "a migration of about then lacks its history pass, to be run first",
            WhyLeft::StoreClock => "the clock of the store may have been the one that was wrong",
            WhyLeft::NotSaid => "the store doesn't say when it was stored",
            WhyLeft::GivenDate => "nothing says what it was counted from",
            WhyLeft::Unreadable(error) => return write!(f, "it can't be read: {error}"),
        })
    }
}

/// What [`check`] or [`repair`] found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "what would be deleted, and what stays wrong, is only said here"]
pub struct RepairReport {
    /// Records with a time, those with one that is right included.
    pub records: u64,
    /// Corrected by [`repair`], or to be by it, for [`check`].
    pub skewed: Capped<SkewedTime>,
    /// How many of those have [`SkewedTime::becomes_due`], the omitted ones included.
    pub becoming_due: u64,
    /// Those that stay and are wrong, or that couldn't be looked at.
    pub left: Capped<LeftTime>,
    /// Those that stay and may be right: [`WhyLeft::Earlier`], [`WhyLeft::Corrected`], [`WhyLeft::StoreClock`],
    /// [`WhyLeft::NotSaid`] and [`WhyLeft::GivenDate`]. There are always some.
    pub unproven: Capped<LeftTime>,
}

/// Looks for times that a clock that was ahead has written in the bucket, and says which [`repair`] would correct with the
/// same `options`. **Writes nothing.**
///
/// Each record that says when something was done is compared with when the store says that it stored it, by its own clock and
/// no other. A time can't be later than that, so one that is, by more than five minutes, is proven wrong. An earlier one
/// proves nothing: see [`WhyLeft::Earlier`]. So **what a clock that was behind has written can't be told**, nor a wrong
/// deadline from a release up to 0.8.1, unless you say how that clock was wrong, and when: [`RepairOptions::wrong_clock`].
/// Then a time is of that clock if it was stored in the period, and is as much earlier than that as the clock was behind, to
/// within five minutes. What isn't is left, and reported.
///
/// It looks at the whole bucket, at history, tombstones, creation times and deadlines of every collection and at snapshot
/// leases, and reads each. Not at transactions and leases of writers, which are over by themselves, nor at backups or
/// [databases](crate::db).
///
/// # Errors
///
/// [`ErrorKind::InvalidInput`] if the period of [`RepairOptions::wrong_clock`] isn't over. When the backend fails. A record
/// that can't be read is in [`RepairReport::left`], and doesn't stop the rest.
pub async fn check(backend: &dyn Backend, cipher: &Cipher, options: &RepairOptions) -> Result<RepairReport> {
    run(backend, cipher, options, false).await
}

/// Corrects what [`check`] finds: the time of a record becomes when it was stored, the latest that it can have been, and a
/// deadline moves by as much, so that it lasts what it was given. One of the [`RepairOptions::wrong_clock`] moves by what that
/// clock was off. Nothing else changes, and nothing is deleted.
///
/// But **a sweep may then delete what it wouldn't have**, since it was kept for longer than it should. That is in
/// [`SkewedTime::becomes_due`], and is only corrected with [`RepairOptions::allows_due`].
///
/// The application can go on meanwhile: a record is only written over as it was read. Cut short or failed, run it again:
/// **no time is ever corrected twice**, also if you state another period or offset. The same write that corrects a record
/// marks it, and the mark stays until something writes a new time there. It is [`WhyLeft::Corrected`] then. Only not while
/// [`crate::key_rotation::reencrypt`] runs, which takes a tombstone that has changed for one of a later delete.
///
/// # Errors
///
/// [`ErrorKind::Config`] with nothing changed, if the clock of the store isn't [proven](super::proven_time) to be right now,
/// and [`ErrorKind::InvalidInput`] as [`check`].
/// When the backend fails: what was corrected until then stays so.
pub async fn repair(backend: &dyn Backend, cipher: &Cipher, options: &RepairOptions) -> Result<RepairReport> {
    if !store_clock::store_trust(backend)
        .await
        .is_some_and(|trust| trust.is_right)
    {
        crate::error::fail!(
            Config,
            "the clock of the store isn't proven to be right, and stored times can't be corrected by it: {}",
            store_clock::status(backend)
        );
    }
    run(backend, cipher, options, true).await
}

async fn run(backend: &dyn Backend, cipher: &Cipher, options: &RepairOptions, writes: bool) -> Result<RepairReport> {
    if let Some(clock) = &options.wrong_clock
        && !clock.is_over_by(clock::to_ms(store_clock::now(backend).await))
    {
        crate::error::fail!(
            InvalidInput,
            "the period in which a clock was wrong isn't over: it can only end by now, and before the clock was put right"
        );
    }
    let mut report = RepairReport::default();
    let mut after = None;
    loop {
        // For each page, since a run over a large bucket is long.
        let trust = store_clock::store_trust(backend).await;
        let now_ms = clock::to_ms(store_clock::now(backend).await);
        let pass = Pass {
            backend,
            cipher,
            options,
            writes,
            is_store_trusted: trust
                .is_some_and(|trust| trust.is_right && (trust.is_kept || options.is_store_always_right)),
            now_ms,
            protected: snapshot::protected(backend, cipher, now_ms).await?,
        };
        let (page, stored) = with_stored_times(backend.list_page("", after.as_deref(), PAGE)).await;
        let page = page?;
        let dated = page.entries.iter().filter_map(|(key, _)| Some((key, Dated::of(key)?)));
        // Gathered first: borrowed lazily, the futures leave this one's not `Send`. Boxed once they start, so that those of a
        // whole page don't take the memory of as many looks.
        let (pass, stored) = (&pass, &stored);
        let looks: Vec<_> = dated
            .map(|(key, dated)| async move { Box::pin(pass.look(key, dated, stored.get(key))).await })
            .collect();
        let mut looks = futures::stream::iter(looks).buffered(CONCURRENT);
        while let Some(found) = looks.try_next().await? {
            match found {
                Found::Gone => continue,
                Found::Right => {}
                Found::Skewed(skewed) => {
                    report.becoming_due += u64::from(skewed.becomes_due);
                    report.skewed.push(skewed);
                }
                Found::Left(left) if left.why.is_unproven() => report.unproven.push(left),
                Found::Left(left) => report.left.push(left),
            }
            report.records += 1;
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None => return Ok(report),
        }
    }
}

enum Found {
    Gone,
    Right,
    Skewed(SkewedTime),
    Left(LeftTime),
}

/// What a sweep does by a time.
#[derive(Clone, Copy)]
enum Use {
    Nothing,
    /// Deletes what is this old.
    Age(Option<Duration>),
    /// Expires what has a deadline that has passed.
    Deadline {
        replaced_ms: u64,
        corrected_ms: u64,
    },
}

/// What is wrong with a time, and what it was.
#[derive(Clone, Copy)]
struct Wrong {
    stored_at_ms: u64,
    corrected_at_ms: u64,
    /// Not proven, and [`RepairOptions::wrong_clock`] was off by this much.
    stated_off_ms: Option<u64>,
}

struct Pass<'a> {
    backend: &'a dyn Backend,
    cipher: &'a Cipher,
    options: &'a RepairOptions,
    writes: bool,
    is_store_trusted: bool,
    now_ms: u64,
    protected: Protected,
}

/// What a record has been read as.
struct Read<'a> {
    key: &'a str,
    of: TimeOf,
    sealed: Vec<u8>,
    etag: String,
    stored: Option<&'a StoredAt>,
}

impl Read<'_> {
    fn left(&self, recorded_at_ms: Option<u64>, why: WhyLeft) -> Found {
        Found::Left(LeftTime {
            key: self.key.to_string(),
            of: self.of,
            recorded_at_ms,
            stored_at_ms: self.stored.map(|stored| stored.at_ms),
            why,
        })
    }
}

impl Pass<'_> {
    async fn look(&self, key: &str, dated: Dated<'_>, stored: Option<&StoredAt>) -> Result<Found> {
        let of = match dated {
            Dated::Archived { .. } => TimeOf::ArchivedVersion,
            Dated::Tombstone { .. } => TimeOf::Tombstone,
            Dated::Creation { .. } => TimeOf::Creation,
            Dated::Deadline { .. } => TimeOf::Deadline,
            Dated::Lease => TimeOf::SnapshotLease,
        };
        let mut read = Read {
            key,
            of,
            sealed: Vec::new(),
            etag: String::new(),
            stored,
        };
        match self.backend.get_uncached(key).await {
            Ok((_, None)) => return Ok(Found::Gone),
            Ok((sealed, Some(etag))) => (read.sealed, read.etag) = (sealed, etag),
            Err(error) => return self.unless_unreadable(&read, error),
        }
        let found = match dated {
            Dated::Archived { prefix } => self.archived(&read, prefix).await,
            Dated::Tombstone { is_shared } => self.tombstone(&read, is_shared).await,
            Dated::Creation { whose } => self.creation(&read, whose).await,
            Dated::Deadline { prefix, whose } => self.deadline(&read, prefix, whose).await,
            Dated::Lease => self.lease(&read),
        };
        found.or_else(|error| self.unless_unreadable(&read, error))
    }

    fn unless_unreadable(&self, read: &Read<'_>, error: anyhow::Error) -> Result<Found> {
        match ErrorKind::of(&error) {
            ErrorKind::Corrupt | ErrorKind::Config => Ok(read.left(None, WhyLeft::Unreadable(format!("{error:#}")))),
            _ => Err(error).with_context(|| format!("looking at the time of {}", read.key)),
        }
    }

    fn open<T: DeserializeOwned + Default>(&self, read: &Read<'_>) -> Result<T> {
        let stored = (read.sealed.clone(), Some(read.etag.clone()));
        Ok(open_record(read.key, stored, self.cipher)?.0)
    }

    /// Whether the times of a record, which is there as `read`, are wrong: `latest_ms` is the latest and `main_ms` the one
    /// that something goes by. The answer to it, or what is wrong if they are.
    fn judge(
        &self,
        read: &Read<'_>,
        (main_ms, latest_ms): (u64, u64),
        corrected_from_ms: Option<u64>,
    ) -> std::result::Result<Wrong, Found> {
        // Nobody knew it, see `HistoryTimestamp::UNKNOWN`.
        if latest_ms == 0 {
            return Err(Found::Right);
        }
        let stored_at_ms = self.stored_at(read, main_ms)?;
        let is_later = latest_ms > stored_at_ms.saturating_add(TOLERATED_MS);
        let is_earlier = main_ms.saturating_add(TOLERATED_MS) < stored_at_ms;
        if !is_later && !is_earlier {
            return Err(Found::Right);
        }
        self.trust_store(read, main_ms, stored_at_ms)?;
        if is_later {
            return Ok(Wrong {
                stored_at_ms,
                corrected_at_ms: stored_at_ms,
                stated_off_ms: None,
            });
        }
        if corrected_from_ms.is_some() {
            return Err(read.left(Some(main_ms), WhyLeft::Corrected));
        }
        let Some(clock) = &self.options.wrong_clock else {
            return Err(read.left(Some(main_ms), WhyLeft::Earlier));
        };
        let why = match clock.explain(main_ms, stored_at_ms) {
            Explained::By(corrected_at_ms) => {
                return Ok(Wrong {
                    stored_at_ms,
                    corrected_at_ms,
                    stated_off_ms: Some(clock.off_ms()),
                });
            }
            Explained::No => WhyLeft::Earlier,
            Explained::OtherOffset => WhyLeft::OtherOffset,
            Explained::StoredSince => WhyLeft::StoredSince,
        };
        Err(read.left(Some(main_ms), why))
    }

    /// When the store says that it stored `read`.
    fn stored_at(&self, read: &Read<'_>, said_ms: u64) -> std::result::Result<u64, Found> {
        match read.stored {
            None => Err(read.left(Some(said_ms), WhyLeft::NotSaid)),
            Some(stored) if !stored.is_of(&read.etag) => Err(read.left(Some(said_ms), WhyLeft::Changing)),
            Some(stored) => Ok(stored.at_ms),
        }
    }

    /// Fails unless `stored_at_ms` can be gone by.
    fn trust_store(&self, read: &Read<'_>, said_ms: u64, stored_at_ms: u64) -> std::result::Result<(), Found> {
        // Stored in the future is a clock of the store that was ahead for a while.
        let is_possible = stored_at_ms <= self.now_ms.saturating_add(TOLERATED_MS);
        match self.is_store_trusted && is_possible {
            true => Ok(()),
            false => Err(read.left(Some(said_ms), WhyLeft::StoreClock)),
        }
    }

    /// Writes `correct` in place of a record with a wrong time, if it may.
    async fn correct(
        &self,
        read: &Read<'_>,
        recorded_at_ms: u64,
        wrong: Wrong,
        used: Use,
        correct: impl Future<Output = Result<Cas>>,
    ) -> Result<Found> {
        let becomes_due = match used {
            Use::Nothing => false,
            Use::Deadline {
                replaced_ms,
                corrected_ms,
            } => corrected_ms <= self.now_ms && self.now_ms < replaced_ms,
            Use::Age(None) => self.options.gc.is_none(),
            Use::Age(Some(age)) => {
                let is_old = |at_ms: u64| u128::from(self.now_ms.saturating_sub(at_ms)) > age.as_millis();
                is_old(wrong.corrected_at_ms) && !is_old(recorded_at_ms)
            }
        };
        if becomes_due && !self.options.allows_due {
            return Ok(read.left(Some(recorded_at_ms), WhyLeft::BecomesDue));
        }
        if self.writes && correct.await? == Cas::Conflict {
            return Ok(read.left(Some(recorded_at_ms), WhyLeft::Changing));
        }
        Ok(Found::Skewed(SkewedTime {
            key: read.key.to_string(),
            of: read.of,
            recorded_at_ms,
            stored_at_ms: wrong.stored_at_ms,
            corrected_at_ms: wrong.corrected_at_ms,
            is_proven: wrong.stated_off_ms.is_none(),
            becomes_due,
        }))
    }

    /// Over `read`, if it is still what is there.
    async fn put<T: Serialize>(&self, read: &Read<'_>, record: &T) -> Result<Cas> {
        put_json(self.backend, read.key, record, Some(&read.etag), self.cipher).await
    }

    async fn archived(&self, read: &Read<'_>, prefix: &str) -> Result<Found> {
        let times: HistoryTimestamp = self.open(read)?;
        let main_ms = times.aged_from_ms();
        let latest_ms = main_ms.max(times.archived_at_ms).max(times.created_at_ms.unwrap_or(0));
        let wrong = match self.judge(read, (main_ms, latest_ms), times.corrected_from_ms) {
            Ok(wrong) => wrong,
            Err(found) => return Ok(found),
        };
        if times.removed_by.is_some() {
            return Ok(read.left(Some(main_ms), WhyLeft::Changing));
        }
        let is_moved_later = wrong.stated_off_ms.is_some();
        let corrected = match is_moved_later {
            true => times.aged_from(wrong.corrected_at_ms),
            false => times.no_later_than(wrong.stored_at_ms),
        };
        let is_wanted = |times: &HistoryTimestamp| self.protected.covers(times.archived_at_ms);
        if is_wanted(&times) || is_wanted(&corrected) {
            return Ok(read.left(Some(main_ms), WhyLeft::SnapshotOpen));
        }
        let moved = (times.archived_at_ms, corrected.archived_at_ms);
        if is_moved_later && is_history_pass_missing(self.backend, self.cipher, prefix, moved).await? {
            return Ok(read.left(Some(main_ms), WhyLeft::HistoryNotMigrated));
        }
        let used = match main_ms > wrong.corrected_at_ms {
            true => Use::Age(self.options.gc.and_then(|config| config.history_max_age)),
            false => Use::Nothing,
        };
        let said_ms = if is_moved_later { main_ms } else { latest_ms };
        self.correct(read, said_ms, wrong, used, self.put(read, &corrected))
            .await
    }

    async fn tombstone(&self, read: &Read<'_>, is_shared: bool) -> Result<Found> {
        let tombstone: Tombstone = self.open(read)?;
        let main_ms = tombstone.deleted_at_ms;
        let latest_ms = main_ms.max(tombstone.read_at_ms);
        let wrong = match self.judge(read, (main_ms, latest_ms), tombstone.corrected_from_ms) {
            Ok(wrong) => wrong,
            Err(found) => return Ok(found),
        };
        if tombstone.removed_by.is_some() || tombstone.is_provisional {
            return Ok(read.left(Some(main_ms), WhyLeft::Changing));
        }
        // The copy that a move makes is told from another delete's by this time.
        if is_shared {
            return Ok(read.left(Some(main_ms), WhyLeft::NotCorrected));
        }
        let age = |config: GcConfig| match tombstone.purge_state {
            PurgeState::Pending => config.tombstone_retry_age.min(config.tombstone_purge_age),
            PurgeState::Purged => config.tombstone_purge_age,
        };
        let used = match main_ms > wrong.corrected_at_ms {
            true => Use::Age(self.options.gc.map(age)),
            false => Use::Nothing,
        };
        let (said_ms, corrected) = match wrong.stated_off_ms {
            Some(by_ms) => (main_ms, tombstone.moved_later(by_ms, wrong.stored_at_ms)),
            None => (latest_ms, tombstone.no_later_than(wrong.stored_at_ms)),
        };
        self.correct(read, said_ms, wrong, used, self.put(read, &corrected))
            .await
    }

    async fn creation(&self, read: &Read<'_>, whose: Whose<'_>) -> Result<Found> {
        let times: CreatedAt = self.open(read)?;
        let last_ms = times.last();
        let latest_ms = last_ms.max(times.first());
        let wrong = match self.judge(read, (last_ms, latest_ms), times.corrected_from_ms) {
            Ok(wrong) => wrong,
            Err(found) => return Ok(found),
        };
        // By the later time, a snapshot opened in between by that same clock would no longer have the entry.
        if wrong.stated_off_ms.is_some() && self.protected.opened_in(last_ms, wrong.corrected_at_ms) {
            return Ok(read.left(Some(last_ms), WhyLeft::SnapshotOpen));
        }
        let name = match whose {
            Whose::Name(_) => None,
            Whose::Hash(hash) => Some(name_of(read.key, &read.sealed, hash, self.cipher)?),
        };
        let (said_ms, corrected) = match wrong.stated_off_ms {
            Some(_) => (last_ms, times.last_at(wrong.corrected_at_ms)),
            None => (latest_ms, times.no_later_than(wrong.stored_at_ms)),
        };
        let corrected = stored_as(name.as_deref(), corrected);
        self.correct(read, said_ms, wrong, Use::Nothing, self.put(read, &corrected))
            .await
    }

    async fn deadline(&self, read: &Read<'_>, prefix: &str, whose: Whose<'_>) -> Result<Found> {
        let DeadlineRecord::At {
            expires_at_ms,
            set_at_ms,
            is_corrected,
        } = open_deadline(read.key, &read.sealed, self.cipher)?
        else {
            return Ok(Found::Right);
        };
        let judged = match set_at_ms {
            Some(set_at_ms) => self.judge(read, (set_at_ms, set_at_ms), is_corrected.then_some(set_at_ms)),
            None if is_corrected => Err(read.left(None, WhyLeft::Corrected)),
            None => self.unsaid_deadline(read, expires_at_ms),
        };
        let wrong = match judged {
            Ok(wrong) => wrong,
            Err(found) => return Ok(found),
        };
        let name = match whose {
            Whose::Name(name) => name.to_string(),
            Whose::Hash(hash) => name_of(read.key, &read.sealed, hash, self.cipher)?,
        };
        let collection = Collection::new_owned(prefix.to_string());
        let (said_ms, corrected_ms) = match set_at_ms {
            // As long after it was really set.
            Some(set_at_ms) => {
                let lasts_ms = expires_at_ms.saturating_sub(set_at_ms);
                (set_at_ms, wrong.corrected_at_ms.saturating_add(lasts_ms))
            }
            None => (expires_at_ms, wrong.corrected_at_ms),
        };
        let written = correct_deadline(
            self.backend,
            self.cipher,
            &collection,
            (&name, &read.etag),
            (expires_at_ms, corrected_ms, set_at_ms.map(|_| wrong.corrected_at_ms)),
        );
        let used = Use::Deadline {
            replaced_ms: expires_at_ms,
            corrected_ms,
        };
        self.correct(read, said_ms, wrong, used, written).await
    }

    /// [`Self::judge`] for a deadline that doesn't say what it was counted from.
    fn unsaid_deadline(&self, read: &Read<'_>, expires_at_ms: u64) -> std::result::Result<Wrong, Found> {
        let given = || Err(read.left(None, WhyLeft::GivenDate));
        let Some(clock) = &self.options.wrong_clock else {
            return given();
        };
        let stored_at_ms = self.stored_at(read, expires_at_ms)?;
        if !clock.moves_unsaid(stored_at_ms) {
            return given();
        }
        self.trust_store(read, expires_at_ms, stored_at_ms)?;
        Ok(Wrong {
            stored_at_ms,
            corrected_at_ms: clock.right(expires_at_ms),
            stated_off_ms: Some(clock.off_ms()),
        })
    }

    fn lease(&self, read: &Read<'_>) -> Result<Found> {
        let lease: snapshot::SnapshotLease = self.open(read)?;
        let opened_ms = lease.timestamp_ms;
        Ok(match self.judge(read, (opened_ms, opened_ms), None) {
            Ok(_) => read.left(Some(opened_ms), WhyLeft::NotCorrected),
            Err(found) => found,
        })
    }
}
