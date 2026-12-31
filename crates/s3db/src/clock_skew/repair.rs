//! Finds the times that a wrong clock has written, and puts them right.

use crate::backend::{Backend, Cas, StoredAt, with_stored_times};
use crate::capped::Capped;
use crate::cipher::Cipher;
use crate::clock;
use crate::collection::{Collection, CreatedAt, HistoryTimestamp, PurgeState, Tombstone};
use crate::compat::Dated;
use crate::error::ErrorKind;
use crate::gc::GcConfig;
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

/// A time proven to be wrong: it is later than when the store says that the record with it was stored.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SkewedTime {
    pub key: String,
    pub of: TimeOf,
    /// What the record says, in milliseconds since the Unix epoch.
    pub recorded_at_ms: u64,
    /// When it was stored, which is what goes in its place.
    pub stored_at_ms: u64,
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
    /// restore, [`crate::key_rotation::reencrypt`] or this very repair does: nothing tells which.
    Earlier,
    /// The clock of the store isn't proven to be right, or not to have been then: see
    /// [`RepairOptions::is_store_always_right`].
    StoreClock,
    /// The store doesn't say when it was stored, as the `local` engines.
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
            WhyLeft::Earlier | WhyLeft::StoreClock | WhyLeft::NotSaid | WhyLeft::GivenDate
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
    /// Those that stay and may be right: [`WhyLeft::Earlier`], [`WhyLeft::StoreClock`], [`WhyLeft::NotSaid`] and
    /// [`WhyLeft::GivenDate`]. There are always some.
    pub unproven: Capped<LeftTime>,
}

/// Looks for times that a clock that was ahead has written in the bucket, and says which [`repair`] would correct with the
/// same `options`. **Writes nothing.**
///
/// Each record that says when something was done is compared with when the store says that it stored it, by its own clock and
/// no other. A time can't be later than that, so one that is, by more than five minutes, is proven wrong. An earlier one
/// proves nothing: see [`WhyLeft::Earlier`]. So **what a clock that was behind has written can't be told**, nor a wrong
/// deadline from a release up to 0.8.1.
///
/// It looks at the whole bucket, at history, tombstones, creation times and deadlines of every collection and at snapshot
/// leases, and reads each. Not at transactions and leases of writers, which are over by themselves, nor at backups or
/// [databases](crate::db).
///
/// # Errors
///
/// When the backend fails. A record that can't be read is in [`RepairReport::left`], and doesn't stop the rest.
pub async fn check(backend: &dyn Backend, cipher: &Cipher, options: &RepairOptions) -> Result<RepairReport> {
    run(backend, cipher, options, false).await
}

/// Corrects what [`check`] finds: the time of a record becomes when it was stored, the latest that it can have been, and a
/// deadline moves by as much, so that it lasts what it was given. Nothing else changes, and nothing is deleted.
///
/// But **a sweep may then delete what it wouldn't have**, since it was kept for longer than it should. That is in
/// [`SkewedTime::becomes_due`], and is only corrected with [`RepairOptions::allows_due`].
///
/// The application can go on meanwhile: a record is only written over as it was read. Cut short or failed, run it again: what
/// was corrected is no longer found, but as [`WhyLeft::Earlier`]. Only not while [`crate::key_rotation::reencrypt`] runs, which
/// takes a tombstone that has changed for one of a later delete.
///
/// # Errors
///
/// [`ErrorKind::Config`] with nothing changed, if the clock of the store isn't [proven](super::proven_time) to be right now.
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
        let looks = dated.map(|(key, dated)| pass.look(key, dated, stored.get(key)));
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
    /// Expires what has this deadline once corrected.
    Deadline(u64),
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
            Dated::Archived => TimeOf::ArchivedVersion,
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
            Dated::Archived => self.archived(&read).await,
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
    /// that something goes by. The answer to it, or when the record was stored if they are proven to be.
    fn judge(&self, read: &Read<'_>, main_ms: u64, latest_ms: u64) -> std::result::Result<u64, Found> {
        // Nobody knew it, see `HistoryTimestamp::UNKNOWN`.
        if latest_ms == 0 {
            return Err(Found::Right);
        }
        let Some(stored) = read.stored else {
            return Err(read.left(Some(main_ms), WhyLeft::NotSaid));
        };
        if !stored.is_of(&read.etag) {
            return Err(read.left(Some(main_ms), WhyLeft::Changing));
        }
        let is_later = latest_ms > stored.at_ms.saturating_add(TOLERATED_MS);
        let is_earlier = main_ms.saturating_add(TOLERATED_MS) < stored.at_ms;
        if !is_later && !is_earlier {
            return Err(Found::Right);
        }
        // Stored in the future is a clock of the store that was ahead for a while.
        let is_possible = stored.at_ms <= self.now_ms.saturating_add(TOLERATED_MS);
        if !self.is_store_trusted || !is_possible {
            return Err(read.left(Some(main_ms), WhyLeft::StoreClock));
        }
        match is_later {
            true => Ok(stored.at_ms),
            false => Err(read.left(Some(main_ms), WhyLeft::Earlier)),
        }
    }

    /// Writes `correct` in place of a record with a wrong time, if it may.
    async fn correct(
        &self,
        read: &Read<'_>,
        (recorded_at_ms, stored_at_ms): (u64, u64),
        used: Use,
        correct: impl Future<Output = Result<Cas>>,
    ) -> Result<Found> {
        let becomes_due = match used {
            Use::Nothing => false,
            Use::Deadline(expires_at_ms) => expires_at_ms <= self.now_ms,
            Use::Age(None) => self.options.gc.is_none(),
            Use::Age(Some(age)) => {
                let is_old = |at_ms: u64| u128::from(self.now_ms.saturating_sub(at_ms)) > age.as_millis();
                is_old(stored_at_ms) && !is_old(recorded_at_ms)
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
            stored_at_ms,
            becomes_due,
        }))
    }

    /// Over `read`, if it is still what is there.
    async fn put<T: Serialize>(&self, read: &Read<'_>, record: &T) -> Result<Cas> {
        put_json(self.backend, read.key, record, Some(&read.etag), self.cipher).await
    }

    async fn archived(&self, read: &Read<'_>) -> Result<Found> {
        let times: HistoryTimestamp = self.open(read)?;
        let main_ms = times.aged_from_ms();
        let latest_ms = main_ms.max(times.archived_at_ms).max(times.created_at_ms.unwrap_or(0));
        let stored_at_ms = match self.judge(read, main_ms, latest_ms) {
            Ok(stored_at_ms) => stored_at_ms,
            Err(found) => return Ok(found),
        };
        if times.removed_by.is_some() {
            return Ok(read.left(Some(main_ms), WhyLeft::Changing));
        }
        let corrected = times.no_later_than(stored_at_ms);
        let is_wanted = |times: &HistoryTimestamp| self.protected.covers(times.archived_at_ms);
        if is_wanted(&times) || is_wanted(&corrected) {
            return Ok(read.left(Some(main_ms), WhyLeft::SnapshotOpen));
        }
        let used = match main_ms > stored_at_ms {
            true => Use::Age(self.options.gc.and_then(|config| config.history_max_age)),
            false => Use::Nothing,
        };
        self.correct(read, (latest_ms, stored_at_ms), used, self.put(read, &corrected))
            .await
    }

    async fn tombstone(&self, read: &Read<'_>, is_shared: bool) -> Result<Found> {
        let tombstone: Tombstone = self.open(read)?;
        let main_ms = tombstone.deleted_at_ms;
        let latest_ms = main_ms.max(tombstone.read_at_ms);
        let stored_at_ms = match self.judge(read, main_ms, latest_ms) {
            Ok(stored_at_ms) => stored_at_ms,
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
        let used = match main_ms > stored_at_ms {
            true => Use::Age(self.options.gc.map(age)),
            false => Use::Nothing,
        };
        let corrected = tombstone.no_later_than(stored_at_ms);
        self.correct(read, (latest_ms, stored_at_ms), used, self.put(read, &corrected))
            .await
    }

    async fn creation(&self, read: &Read<'_>, whose: Whose<'_>) -> Result<Found> {
        let times: CreatedAt = self.open(read)?;
        let last_ms = times.last();
        let latest_ms = last_ms.max(times.first());
        let stored_at_ms = match self.judge(read, last_ms, latest_ms) {
            Ok(stored_at_ms) => stored_at_ms,
            Err(found) => return Ok(found),
        };
        let name = match whose {
            Whose::Name(_) => None,
            Whose::Hash(hash) => Some(name_of(read.key, &read.sealed, hash, self.cipher)?),
        };
        let corrected = stored_as(name.as_deref(), times.no_later_than(stored_at_ms));
        let written = self.put(read, &corrected);
        self.correct(read, (latest_ms, stored_at_ms), Use::Nothing, written)
            .await
    }

    async fn deadline(&self, read: &Read<'_>, prefix: &str, whose: Whose<'_>) -> Result<Found> {
        let (expires_at_ms, set_at_ms) = match open_deadline(read.key, &read.sealed, self.cipher)? {
            DeadlineRecord::Settled => return Ok(Found::Right),
            DeadlineRecord::At { set_at_ms: None, .. } => return Ok(read.left(None, WhyLeft::GivenDate)),
            DeadlineRecord::At {
                expires_at_ms,
                set_at_ms: Some(set_at_ms),
            } => (expires_at_ms, set_at_ms),
        };
        let stored_at_ms = match self.judge(read, set_at_ms, set_at_ms) {
            Ok(stored_at_ms) => stored_at_ms,
            Err(found) => return Ok(found),
        };
        let name = match whose {
            Whose::Name(name) => name.to_string(),
            Whose::Hash(hash) => name_of(read.key, &read.sealed, hash, self.cipher)?,
        };
        let collection = Collection::new_owned(prefix.to_string());
        // As long after it was really set.
        let corrected_ms = stored_at_ms.saturating_add(expires_at_ms.saturating_sub(set_at_ms));
        let written = correct_deadline(
            self.backend,
            self.cipher,
            &collection,
            (&name, &read.etag),
            (corrected_ms, stored_at_ms),
        );
        self.correct(read, (set_at_ms, stored_at_ms), Use::Deadline(corrected_ms), written)
            .await
    }

    fn lease(&self, read: &Read<'_>) -> Result<Found> {
        let lease: snapshot::SnapshotLease = self.open(read)?;
        let opened_ms = lease.timestamp_ms;
        Ok(match self.judge(read, opened_ms, opened_ms) {
            Ok(_) => read.left(Some(opened_ms), WhyLeft::NotCorrected),
            Err(found) => found,
        })
    }
}
