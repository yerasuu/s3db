//! [`apply`]: brings a bucket to what this release writes, one step at a time.

use super::check::{CheckReport, Finding, Kind, WAL_PREFIX, check_records};
use super::move_times::move_times;
use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::collection::Collection;
use crate::error::unreadable_record;
use crate::gc::GcConfig;
use crate::index::{SecondaryIndex, Segment};
use crate::key_rotation::{ReencryptReport, SkipReason, reseal_older_formats};
use crate::multi_index::MultiIndex;
use crate::nesting::warn_if_hidden;
use crate::tombstones::{Moved, move_shared};
use anyhow::{Context, Result};
use std::path::PathBuf;
use std::time::Duration;

/// One thing [`apply`] does. Each is an operation this crate already has, run
/// with what an upgrade needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Step {
    /// [`crate::txn::recover_stale`]: rolls back the `txn::run` batches that
    /// never finished.
    RecoverTransactions,
    /// [`crate::recover_stale_updates`]: finishes or rolls back each
    /// `run_update`, also where v0.7.x named a lock otherwise.
    RecoverUpdates,
    /// [`crate::gc::sweep`] on each collection given, only for the deletes that
    /// aren't confirmed: no tombstone is forgotten and no history pruned.
    SettleDeletes,
    /// Gives a key of its own to each tombstone at the one that, up to v0.7.1, all
    /// the deletes of a name shared: without a conditional delete those can't be
    /// removed for certain. Each is stored at its new key and then deleted at the
    /// old one. Afterwards the releases that wrote them can't restore those entries.
    ///
    /// The new one counts for nothing until the old one was looked at again, since the
    /// entry may have been restored meanwhile. Cut off before that, what is left of it goes
    /// with the next [`crate::gc::sweep`] or is finished by running this again. It takes
    /// three writes for each one moved, one of them to mark the old one.
    ///
    /// On a store without [`Backend::delete_cas`] (R2, MinIO), one that a call had begun to
    /// remove when it died is removed, not moved.
    MoveTombstones,
    /// Moves to their usual keys the creation times and deadlines that the `files` engine
    /// put elsewhere because the record of another name was in the way, as with `a` and
    /// `a.json/b`. For a bucket copied to S3, R2 or any other store, which doesn't look
    /// for them there: **run it on the copy before anything uses it**, see the
    /// [module documentation](super#before-copying-a-bucket-of-the-files-engine-to-another-store).
    /// It never runs unless asked for, since the local engines need none of it.
    ///
    /// On the `files` engine those that still have no place are left where they are, and
    /// work there as before. Each is in [`ApplyReport::unmigrated`].
    MoveTimes,
    /// Writes again, in the current format, each object sealed in one this
    /// release only reads. Afterwards the releases that wrote them can't open
    /// them. So too the writes that the spool under the backend set aside (see
    /// [`crate::spool`]), each in its file. The ones still queued there in such a
    /// format are left, and reported by the path of their spool file: take them out of
    /// the queue with [`crate::SpooledBackend::recover_pending`] and run this again. So are the
    /// files that can't be looked into, because another process has them open or they
    /// changed less than a minute ago.
    ///
    /// It can't be done in a bucket that holds a database of [`crate::db`], as
    /// [`crate::key_rotation::reencrypt`] can't: see
    /// [`Issue::NewEngineDatabase`](super::Issue::NewEngineDatabase).
    ResealOlderFormats,
    /// Deletes the records under `.conf/wal/`. Needs
    /// [`ApplyOptions::allow_delete`].
    RemoveWalRecords,
    /// `copy_to_hashed` on each index in [`ApplyOptions::hashed_indexes`]: gives
    /// every entry a twin named by a keyed hash, so that the application can
    /// move to [`Segment::Hashed`]. No release stored an index otherwise, so
    /// this is never needed to upgrade, and never runs unless asked for.
    ///
    /// It only adds. Deleting the old layout is `clear_unhashed`, to be called
    /// once the application reads the hashed index; replacing the secret is
    /// [`crate::IndexHasher::begin_rehash`]. Neither is done here.
    HashIndexes,
}

/// An index for [`Step::HashIndexes`]: as it will be, with
/// [`Segment::Hashed`], the segment its entries have now, and the bytes of a
/// value it has now (`as_bytes()` of a `&str`,
/// [`IndexKey::key_bytes`](crate::IndexKey::key_bytes) of a typed one), without
/// which nothing would tell that the rest is right: see
/// [`SecondaryIndex::copy_to_hashed`].
///
/// Built with [`HashedIndex::secondary`] and [`HashedIndex::multi`]: a later
/// release can then add a field without breaking the callers.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum HashedIndex<'a> {
    #[non_exhaustive]
    Secondary {
        index: &'a SecondaryIndex,
        from: Segment,
        known: &'a [u8],
    },
    #[non_exhaustive]
    Multi {
        index: &'a MultiIndex,
        from: Segment,
        known: &'a [u8],
    },
}

impl<'a> HashedIndex<'a> {
    /// A [`HashedIndex::Secondary`].
    pub fn secondary(index: &'a SecondaryIndex, from: Segment, known: &'a [u8]) -> Self {
        HashedIndex::Secondary { index, from, known }
    }

    /// A [`HashedIndex::Multi`].
    pub fn multi(index: &'a MultiIndex, from: Segment, known: &'a [u8]) -> Self {
        HashedIndex::Multi { index, from, known }
    }
}

impl Step {
    /// In the order [`apply`] runs them.
    pub const ALL: [Step; 8] = [
        Step::RecoverTransactions,
        Step::RecoverUpdates,
        Step::SettleDeletes,
        Step::MoveTombstones,
        Step::MoveTimes,
        Step::ResealOlderFormats,
        Step::RemoveWalRecords,
        Step::HashIndexes,
    ];

    /// The name the `s3db-inspect compat` command takes.
    pub fn name(self) -> &'static str {
        match self {
            Step::RecoverTransactions => "recover-transactions",
            Step::RecoverUpdates => "recover-updates",
            Step::SettleDeletes => "settle-deletes",
            Step::MoveTombstones => "move-tombstones",
            Step::MoveTimes => "move-times",
            Step::ResealOlderFormats => "reseal",
            Step::RemoveWalRecords => "remove-wal",
            Step::HashIndexes => "hash-indexes",
        }
    }

    /// Whether it only finishes what was already decided, and so runs before
    /// the preflight instead of behind it.
    fn is_recovery(self) -> bool {
        matches!(self, Step::RecoverTransactions | Step::RecoverUpdates)
    }
}

impl std::str::FromStr for Step {
    type Err = anyhow::Error;

    fn from_str(name: &str) -> Result<Self> {
        Step::ALL
            .into_iter()
            .find(|step| step.name() == name)
            .ok_or_else(|| crate::error::ErrorKind::InvalidInput.tag(anyhow::anyhow!("unknown step {name:?}")))
    }
}

/// What [`apply`] may do.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ApplyOptions<'a> {
    /// The steps to run. They always run in the order of [`Step::ALL`].
    /// By default all but [`Step::MoveTimes`], [`Step::RemoveWalRecords`] and
    /// [`Step::HashIndexes`].
    pub steps: Vec<Step>,
    /// How old a transaction has to be before a recovery step takes it for
    /// abandoned. A younger one may belong to a process still running: it is
    /// left, and blocks the steps behind the preflight. Five minutes by
    /// default; with every writer stopped, zero is right.
    ///
    /// The record of a `txn::run` goes one such age after the sweep that rolled
    /// it back. Up to two seconds, [`Step::RecoverTransactions`] waits that out;
    /// with more, run [`apply`] again later.
    pub transaction_max_age: Duration,
    /// The collections of [`Step::SettleDeletes`]. Nothing in a bucket names
    /// them, nor says how their keys are built.
    pub collections: Vec<&'a Collection>,
    /// Lets [`Step::RemoveWalRecords`] delete. Nothing else in [`apply`]
    /// deletes anything that wasn't already deleted by its owner.
    pub allow_delete: bool,
    /// [`Step::ResealOlderFormats`] leaves larger objects for a run with more:
    /// each is held in memory about three times over.
    pub max_object_bytes: u64,
    /// The indexes of [`Step::HashIndexes`].
    pub hashed_indexes: Vec<HashedIndex<'a>>,
}

impl Default for ApplyOptions<'_> {
    fn default() -> Self {
        ApplyOptions {
            steps: Step::ALL
                .into_iter()
                .filter(|step| !matches!(step, Step::MoveTimes | Step::RemoveWalRecords | Step::HashIndexes))
                .collect(),
            transaction_max_age: Duration::from_secs(300),
            collections: Vec::new(),
            allow_delete: false,
            max_object_bytes: 64 * 1024 * 1024,
            hashed_indexes: Vec::new(),
        }
    }
}

impl<'a> ApplyOptions<'a> {
    #[must_use]
    pub fn with_steps(mut self, steps: impl IntoIterator<Item = Step>) -> Self {
        self.steps = steps.into_iter().collect();
        self
    }

    #[must_use]
    pub fn with_transaction_max_age(mut self, transaction_max_age: Duration) -> Self {
        self.transaction_max_age = transaction_max_age;
        self
    }

    #[must_use]
    pub fn with_collections(mut self, collections: impl IntoIterator<Item = &'a Collection>) -> Self {
        self.collections = collections.into_iter().collect();
        self
    }

    #[must_use]
    pub fn with_allow_delete(mut self, allow_delete: bool) -> Self {
        self.allow_delete = allow_delete;
        self
    }

    #[must_use]
    pub fn with_hashed_indexes(mut self, hashed_indexes: impl IntoIterator<Item = HashedIndex<'a>>) -> Self {
        self.hashed_indexes = hashed_indexes.into_iter().collect();
        self
    }

    #[must_use]
    pub fn with_max_object_bytes(mut self, max_object_bytes: u64) -> Self {
        self.max_object_bytes = max_object_bytes;
        self
    }
}

/// How a [`Step`] ended.
///
/// Matched with `..`, since a later release can add a field to any of them. The
/// constructors are for comparing with one, or for reporting a step of the
/// caller's own next to those of [`apply`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum StepOutcome {
    /// It ran to its end. `changed` counts what it finished, settled, rewrote
    /// or removed; what it had to leave is in [`ApplyReport::unmigrated`].
    #[non_exhaustive]
    Done { changed: u64 },
    /// It didn't run, and nothing was written by it.
    #[non_exhaustive]
    Refused { reason: String },
    /// It stopped at an error. What it had done stays done, and running it
    /// again goes on from there.
    #[non_exhaustive]
    Failed { error: String },
}

impl StepOutcome {
    /// A [`StepOutcome::Done`].
    pub const fn done(changed: u64) -> Self {
        StepOutcome::Done { changed }
    }

    /// A [`StepOutcome::Refused`].
    pub fn refused(reason: impl Into<String>) -> Self {
        StepOutcome::Refused { reason: reason.into() }
    }

    /// A [`StepOutcome::Failed`].
    pub fn failed(error: impl Into<String>) -> Self {
        StepOutcome::Failed { error: error.into() }
    }
}

/// Something [`apply`] couldn't bring up to date.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Unmigrated {
    pub step: Step,
    /// Of an object, or the path of a file of the spool: one with a write set aside, with
    /// queued ones, or one that couldn't be looked into.
    pub key: String,
    pub reason: String,
}

/// What one [`apply`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[must_use = "a step may have been refused or have failed"]
#[non_exhaustive]
pub struct ApplyReport {
    /// One for each step asked for, in the order they ran.
    pub steps: Vec<(Step, StepOutcome)>,
    /// What stopped the steps behind the preflight, if anything did.
    pub blocked_by: Vec<Finding>,
    pub unmigrated: Vec<Unmigrated>,
}

impl ApplyReport {
    /// Whether every step asked for ran to its end and left nothing behind.
    pub fn is_complete(&self) -> bool {
        self.unmigrated.is_empty()
            && self
                .steps
                .iter()
                .all(|(_, outcome)| matches!(outcome, StepOutcome::Done { .. }))
    }

    pub fn outcome(&self, step: Step) -> Option<&StepOutcome> {
        self.steps
            .iter()
            .find_map(|(ran, outcome)| (*ran == step).then_some(outcome))
    }
}

/// Runs the steps in `options` over the bucket behind `backend`. [`check`](super::check()) says
/// beforehand what they would find, without writing.
///
/// **Order.** The recovery steps first. Then a preflight: [`check`](super::check()) again, and
/// if any [`Severity::Blocker`](super::Severity::Blocker) is left (a
/// transaction too young to be taken for abandoned, a migration or a restore
/// halfway, records of a later release, a database of [`crate::db`]) the remaining steps are
/// [`StepOutcome::Refused`] and [`ApplyReport::blocked_by`] says why. Those
/// rewrite objects that an unfinished operation may recognise by their exact
/// bytes.
///
/// **Safe to interrupt and to run again.** No step keeps a cursor: each looks
/// at the bucket and does what is still missing, so a run that was killed, or
/// that failed, is resumed by calling this again. A step that fails doesn't
/// stop the ones after it, unless it is a recovery step, whose failure the
/// preflight then finds. What it failed to write is never written later by
/// itself.
///
/// **Nothing is deleted** except by [`Step::RemoveWalRecords`], and that only
/// with [`ApplyOptions::allow_delete`]. Finishing a delete that a caller asked
/// for, moving a tombstone or a time to another key, and rolling back a transaction that never
/// committed, are not counted as deleting.
///
/// **Stop the writers of older releases first.** They can't read what
/// [`Step::ResealOlderFormats`] writes nor find the tombstones that
/// [`Step::MoveTombstones`] has moved, and v0.7.x doesn't see the lock that this
/// release takes on a key over 187 bytes.
///
/// **It goes by what the store lists.** Where [`Backend::hides_nested_keys`], as on MinIO, an object
/// left out of the listings isn't in the report either, and a step can be
/// [`StepOutcome::Done`] without it: a warning is logged. Nothing is recorded as done, so once
/// whatever hides it is deleted, running this again finds it. [`Step::HashIndexes`] fails
/// where it can tell.
///
/// # Errors
///
/// Only if the preflight can't read the bucket. What goes wrong inside a step
/// is in the report.
pub async fn apply(backend: &dyn Backend, cipher: &Cipher, options: &ApplyOptions<'_>) -> Result<ApplyReport> {
    let mut report = ApplyReport::default();
    let wanted = |step: &Step| options.steps.contains(step);

    for step in Step::ALL.into_iter().filter(|step| step.is_recovery()).filter(wanted) {
        let recovered = match step {
            Step::RecoverTransactions => recover_transactions(backend, cipher, options.transaction_max_age).await,
            _ => crate::recover_stale_updates(backend, cipher, options.transaction_max_age).await,
        };
        let outcome = match recovered {
            Ok(changed) => StepOutcome::Done {
                changed: changed as u64,
            },
            Err(error) => failed(&error),
        };
        report.steps.push((step, outcome));
    }

    let rewriting: Vec<Step> = Step::ALL
        .into_iter()
        .filter(|step| !step.is_recovery())
        .filter(wanted)
        .collect();
    if rewriting.is_empty() {
        return Ok(report);
    }
    // A step would only find what is hidden once those before it had run. Nor can this be left to
    // `check`, which doesn't write, as asking a store for the first time does.
    let may_hide =
        rewriting.contains(&Step::ResealOlderFormats) && !matches!(backend.hides_nested_keys().await, Ok(false));
    let preflight = check_records(backend, cipher, may_hide).await?;
    report.blocked_by = preflight.blockers().cloned().collect();
    for step in rewriting {
        let outcome = if report.blocked_by.is_empty() {
            run_rewriting(backend, cipher, options, step, &mut report.unmigrated).await
        } else {
            StepOutcome::Refused {
                reason: blocked_reason(&preflight),
            }
        };
        report.steps.push((step, outcome));
    }
    Ok(report)
}

/// The longest [`recover_transactions`] waits for its second sweep.
const SECOND_SWEEP_WAIT: Duration = Duration::from_secs(2);

/// `recover_stale`, twice where that settles it: the first sweep rolls a batch
/// back and marks its record, and only one that comes `max_age` later removes
/// the record, in case the process that wrote it is still running. With a
/// longer `max_age` the record stays, as a blocker, for the next run.
async fn recover_transactions(backend: &dyn Backend, cipher: &Cipher, max_age: Duration) -> Result<usize> {
    let rolled_back = crate::txn::recover_stale(backend, cipher, max_age).await?;
    if max_age <= SECOND_SWEEP_WAIT {
        // The sweep compares whole milliseconds.
        tokio::time::sleep(max_age + Duration::from_millis(2)).await;
        crate::txn::recover_stale(backend, cipher, max_age).await?;
    }
    Ok(rolled_back)
}

fn failed(error: &anyhow::Error) -> StepOutcome {
    StepOutcome::Failed {
        error: format!("{error:#}"),
    }
}

fn blocked_reason(preflight: &CheckReport) -> String {
    let issues: Vec<String> = preflight
        .blockers()
        .map(|finding| format!("{:?} ({})", finding.issue, finding.count))
        .collect();
    format!(
        "the bucket has unfinished work, or something that can't be rewritten: {}",
        issues.join(", ")
    )
}

async fn run_rewriting(
    backend: &dyn Backend,
    cipher: &Cipher,
    options: &ApplyOptions<'_>,
    step: Step,
    unmigrated: &mut Vec<Unmigrated>,
) -> StepOutcome {
    match step {
        Step::SettleDeletes => settle_deletes(backend, cipher, &options.collections, unmigrated).await,
        Step::MoveTombstones => match move_tombstones(backend, cipher, unmigrated).await {
            Ok(changed) => StepOutcome::Done { changed },
            Err(error) => failed(&error),
        },
        Step::MoveTimes => match move_times(backend, cipher, unmigrated).await {
            Ok(changed) => StepOutcome::Done { changed },
            Err(error) => failed(&error),
        },
        Step::ResealOlderFormats => match reseal_older_formats(backend, cipher, options.max_object_bytes).await {
            Ok(resealed) => {
                let changed = resealed.rewritten + resealed.set_aside_rewritten;
                unmigrated.extend(left_by_reseal(resealed));
                StepOutcome::Done { changed }
            }
            Err(error) => failed(&error),
        },
        Step::RemoveWalRecords if !options.allow_delete => StepOutcome::Refused {
            reason: "it deletes objects, which needs ApplyOptions::allow_delete".to_string(),
        },
        Step::RemoveWalRecords => match crate::payload::sweep_prefix(backend, WAL_PREFIX).await {
            Ok(swept) if swept.is_complete() => StepOutcome::Done {
                changed: swept.confirmed as u64,
            },
            Ok(swept) => StepOutcome::Failed {
                error: format!("{} of the records under {WAL_PREFIX} are still there", swept.remaining),
            },
            Err(error) => failed(&error),
        },
        Step::HashIndexes => hash_indexes(backend, cipher, &options.hashed_indexes, unmigrated).await,
        // Run before the preflight.
        Step::RecoverTransactions | Step::RecoverUpdates => StepOutcome::Done { changed: 0 },
    }
}

/// Only the pass of a sweep that retries deletes: a tombstone is never old
/// enough to be forgotten, and no archived version is pruned.
fn settle_only() -> GcConfig {
    GcConfig::default()
        .with_tombstone_retry_age(Duration::ZERO)
        // The sweep compares ages in milliseconds, as a `u64`.
        .with_tombstone_purge_age(Duration::from_millis(u64::MAX))
        .with_history_max_age(None)
}

async fn settle_deletes(
    backend: &dyn Backend,
    cipher: &Cipher,
    collections: &[&Collection],
    unmigrated: &mut Vec<Unmigrated>,
) -> StepOutcome {
    if collections.is_empty() {
        return StepOutcome::Refused {
            reason: "it needs the collections to sweep, in ApplyOptions::collections".to_string(),
        };
    }
    warn_if_hidden(backend, "this step").await;
    let mut changed = 0;
    let mut first_failure = None;
    for collection in collections {
        match crate::gc::sweep(backend, cipher, collection, &settle_only()).await {
            Ok(swept) => {
                changed += swept.tombstones_purged_now as u64;
                if swept.tombstones_in_doubt > 0 {
                    unmigrated.push(Unmigrated {
                        step: Step::SettleDeletes,
                        key: format!("{}/.deleted/", collection.prefix),
                        reason: format!(
                            "{} deletes may be of the entry now there or of an earlier one, and nothing tells: \
                             see GcReport::tombstones_in_doubt",
                            swept.tombstones_in_doubt
                        ),
                    });
                }
                let left = swept
                    .tombstones_retried
                    .saturating_sub(swept.tombstones_purged_now)
                    .saturating_sub(swept.tombstones_in_doubt);
                if left > 0 {
                    unmigrated.push(Unmigrated {
                        step: Step::SettleDeletes,
                        key: format!("{}/.deleted/", collection.prefix),
                        reason: format!("{left} deletes are still not confirmed"),
                    });
                }
                unmigrated.extend(swept.unreadable.into_iter().map(|left| Unmigrated {
                    step: Step::SettleDeletes,
                    key: left.key,
                    reason: left.error,
                }));
            }
            // A sweep also fails over a single tombstone that the store didn't give, which
            // is no reason to leave the other collections for later.
            Err(error) => {
                first_failure.get_or_insert(error.context(format!("sweeping {}", collection.prefix)));
            }
        }
    }
    first_failure.map_or(StepOutcome::Done { changed }, |error| failed(&error))
}

async fn move_tombstones(backend: &dyn Backend, cipher: &Cipher, unmigrated: &mut Vec<Unmigrated>) -> Result<u64> {
    warn_if_hidden(backend, "this step").await;
    let mut changed = 0;
    for key in crate::payload::list_all_keys(backend, "").await? {
        // Exactly those `check` reports, so not what a backup holds: that is its own,
        // in the layout it has.
        if !matches!(Kind::of(&key), Some(Kind::Tombstone { is_shared: true, .. })) {
            continue;
        }
        let moved = match move_shared(backend, cipher, &key).await {
            // Nothing that running this again changes, nor a reason to leave the others.
            Err(error) if unreadable_record(&error).is_some() => {
                Ok(Moved::Left("a newer version of s3db has just written it or its copy"))
            }
            moved => moved,
        };
        match moved.with_context(|| format!("moving {key}"))? {
            Moved::Done => changed += 1,
            Moved::Vanished => {}
            Moved::Left(reason) => unmigrated.push(Unmigrated {
                step: Step::MoveTombstones,
                key,
                reason: reason.to_string(),
            }),
        }
    }
    Ok(changed)
}

async fn hash_indexes(
    backend: &dyn Backend,
    cipher: &Cipher,
    indexes: &[HashedIndex<'_>],
    unmigrated: &mut Vec<Unmigrated>,
) -> StepOutcome {
    if indexes.is_empty() {
        return StepOutcome::Refused {
            reason: "it needs the indexes to copy, in ApplyOptions::hashed_indexes".to_string(),
        };
    }
    let mut changed = 0;
    for index in indexes {
        let copied = match index {
            HashedIndex::Secondary { index, from, known } => {
                index.copy_to_hashed(backend, cipher, from.clone(), *known).await
            }
            HashedIndex::Multi { index, from, known } => {
                index.copy_to_hashed(backend, cipher, from.clone(), *known).await
            }
        };
        let copied = match copied {
            Ok(copied) => copied,
            Err(error) => return failed(&error),
        };
        changed += copied.copied;
        let conflicts = copied
            .conflicts
            .into_iter()
            .map(|key| (key, "its hashed name holds another value"));
        let skipped = copied
            .skipped
            .into_iter()
            .map(|key| (key, "not an entry of the index as described, or it can't be read"));
        unmigrated.extend(conflicts.chain(skipped).map(|(key, reason)| Unmigrated {
            step: Step::HashIndexes,
            key,
            reason: reason.to_string(),
        }));
    }
    StepOutcome::Done { changed }
}

fn left_by_reseal(resealed: ReencryptReport) -> impl Iterator<Item = Unmigrated> {
    let file = |path: PathBuf| path.display().to_string();
    let files_skipped = resealed.set_aside_skipped.into_iter();
    let files_skipped = files_skipped.map(move |(path, reason)| (file(path), reason));
    let skipped = resealed.skipped.into_iter().chain(files_skipped).map(|(key, reason)| {
        let reason = match reason {
            SkipReason::InTransaction => "part of an unfinished transaction",
            SkipReason::PendingDelete => "its delete isn't confirmed: run the settle-deletes step on its collection",
            SkipReason::HeldLease => "an LSM writer lease in use",
            SkipReason::TooLarge => "larger than ApplyOptions::max_object_bytes",
            SkipReason::Contended => "other writers kept changing it",
            SkipReason::ExpiryClaimed => {
                "an expiry sweep was deleting its entry: run ttl::expire_due on its collection, then this again"
            }
        };
        (key, reason)
    });
    let set_aside_unreadable = resealed.set_aside_unreadable.into_iter().map(file);
    let unreadable = resealed.unreadable.into_iter().chain(set_aside_unreadable).map(|key| {
        (
            key,
            "the cipher doesn't open it, or the store can't give it or its version",
        )
    });
    let queued = resealed.queued_files.into_iter().map(move |path| {
        (
            file(path),
            "a spool file with writes queued in an older format, or that can't be read: call \
             SpooledBackend::recover_pending, which delivers them or sets them aside, then run this again",
        )
    });
    let unseen = resealed.unseen_files.into_iter().map(move |path| {
        (
            file(path),
            "a spool file in use, or changed less than a minute ago, that may hold writes in an older format: \
             stop the application that has it open, wait a minute, then run this again",
        )
    });
    let left = skipped.chain(unreadable).chain(queued).chain(unseen);
    left.map(|(key, reason)| Unmigrated {
        step: Step::ResealOlderFormats,
        key,
        reason: reason.to_string(),
    })
}
