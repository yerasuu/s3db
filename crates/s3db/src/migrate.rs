//! Schema versioning and a rewrite runner for one [`Collection`].
//!
//! The wire format is MessagePack of the caller's own struct, with no
//! envelope and no version stamp, which handles the easy half of schema
//! evolution for free: adding an `Option` field, or dropping one, is
//! tolerated by `serde` on both sides. The other half — renaming a field,
//! changing its type, splitting one into two, backfilling a value that can't
//! be a `Default` — needs every stored entry rewritten, and needs somebody to
//! remember which rewrites already ran. A relational deployment gets that
//! second part from its migration table; a bucket had nothing.
//!
//! This is that bookkeeping, per collection, at
//! `<prefix>/.schema.json`:
//!
//! - [`SchemaState::version`] — the highest migration applied.
//! - [`SchemaState::applied`] — the audit trail, one record per migration.
//! - [`SchemaState::in_progress`] — the resume cursor, updated after every
//!   entry rewritten.
//!
//! **Why a cursor and not just a version.** A rewrite pass over a large
//! collection will sometimes die halfway. Without a cursor the only options
//! are re-running the whole pass — which means feeding already-migrated
//! entries back through a `Old -> New` transform that has no reason to accept
//! them — or bumping the version anyway and leaving the tail unmigrated. With
//! a cursor, a resumed run skips what landed and continues from where it
//! stopped, so the transform only sees `Old` values.
//!
//! **One entry can still be seen twice.** An entry and the cursor are two
//! objects, so a run that dies after rewriting one and before recording it
//! (killed, or on a storage error that hides a write that landed) leaves that
//! single entry looking unmigrated. Only the transform can cover that case, by
//! recognizing an already-migrated value and answering [`Rewrite::Keep`] or an
//! error.
//!
//! **Writers should be stopped.** This rewrites entries under CAS, so a
//! concurrent writer's update is never silently clobbered — but an entry
//! that keeps losing to one stops the pass there, unfinished, and lands in
//! [`MigrationReport::conflicted`]. Migrating a live collection is possible
//! (re-run until the report is clean); migrating a quiet one is what this is
//! for.

use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::collection::Collection;
use crate::payload::{get_json, put_json};
use anyhow::{Context, Result, bail};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Entry names listed at a time, so a large collection's names are never all
/// in memory at once.
const MIGRATE_PAGE: usize = 200;

/// CAS attempts per entry before it's recorded as conflicted.
const MAX_ENTRY_ATTEMPTS: u32 = 3;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before unix epoch")
        .as_millis() as u64
}

/// One migration that ran to completion.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppliedMigration {
    pub version: u32,
    pub name: String,
    pub applied_at_ms: u64,
    pub entries_rewritten: u64,
}

/// A migration that started and hasn't finished — the resume cursor.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InProgress {
    pub version: u32,
    pub name: String,
    pub started_at_ms: u64,
    /// Last entry name dealt with, rewritten or not. A resume continues
    /// strictly after this one.
    pub last_name: Option<String>,
    pub entries_rewritten: u64,
}

/// One collection's migration bookkeeping, at `<prefix>/.schema.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaState {
    /// Highest migration version applied in full. `0` means "no migration
    /// has ever run here", which is also what an untouched collection reads
    /// as — see [`baseline`] for adopting this on a collection whose data is
    /// already at a later shape.
    pub version: u32,
    pub applied: Vec<AppliedMigration>,
    pub in_progress: Option<InProgress>,
}

/// What [`migrate_entries`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MigrationReport {
    /// `false` when the recorded version already covered this migration and
    /// nothing was read or written.
    pub ran: bool,
    pub scanned: u64,
    pub rewritten: u64,
    /// Entries an unchanged transform left alone (`Rewrite::Keep`).
    pub unchanged: u64,
    /// The entry that lost its CAS race every attempt — a concurrent writer —
    /// and stopped the pass, so never more than one. The migration is not
    /// recorded as applied: re-run it to continue from this entry.
    pub conflicted: Vec<String>,
    /// Entries that vanished between the listing and the read.
    pub vanished: u64,
}

impl MigrationReport {
    /// `true` when nothing needs a re-run. `false` means the migration is
    /// still unfinished, whatever else was rewritten.
    pub fn is_clean(&self) -> bool {
        self.conflicted.is_empty()
    }
}

/// What a transform decided for one entry.
#[derive(Debug, Clone)]
pub enum Rewrite<New> {
    /// Store this value in place of the old one.
    Write(New),
    /// Leave the entry exactly as it is — for a migration that only needs to
    /// touch some entries, so the rest cost no write at all.
    Keep,
}

/// Where a collection's schema bookkeeping lives.
fn state_key(collection: &Collection) -> String {
    format!("{}/.schema.json", collection.prefix)
}

/// Reads a collection's migration bookkeeping. A collection that has never
/// been migrated reads as [`SchemaState::default`] (version 0).
pub async fn schema_state(backend: &dyn Backend, cipher: &Cipher, collection: &Collection) -> Result<SchemaState> {
    Ok(get_json::<SchemaState>(backend, &state_key(collection), cipher)
        .await?
        .0)
}

/// Refuses if `collection`'s persisted migration version is higher than
/// `max_known_version` -- the highest migration this running binary's code
/// actually understands (the caller's own compile-time constant).
///
/// Call this once per collection at startup, before serving any traffic
/// through it. Nothing below this module can catch the risk it guards
/// against: [`Collection::get`]/[`Collection::put`] deserialize whatever's
/// stored directly into the caller's own struct, with no envelope and no
/// version stamp (see this module's own doc comment on why serde tolerates
/// that for a *forward*-compatible field addition/removal). An old binary
/// started up again after a migration already ran -- a rollback -- has no
/// way to notice on its own that the shape it's about to deserialize has
/// moved on: serde will happily leave a renamed-away field at its
/// `Default` instead of erroring, silently misinterpreting the row rather
/// than refusing it. `migrate_entries` can't be that checkpoint either --
/// an old binary that predates a migration never calls it, by definition.
/// This is the one place a caller actually can check, so it's on the
/// caller to call it, the same way [`crate::key_rotation`]'s `KDF_VERSION`
/// is checked once at cipher construction rather than on every read.
pub async fn require_max_known_version(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    max_known_version: u32,
) -> Result<()> {
    let state = schema_state(backend, cipher, collection).await?;
    if state.version > max_known_version {
        bail!(
            "{}: migration version {} is newer than this binary understands (up to {max_known_version}) -- this \
             looks like a rollback to older code after a migration already ran here; reading or writing entries \
             with a stale struct shape would silently misinterpret them, refusing to proceed",
            collection.prefix,
            state.version,
        );
    }
    Ok(())
}

/// Declares a collection to already be at `version` without rewriting
/// anything — for adopting this mechanism on data that predates it. Refuses
/// to lower a recorded version, since that would re-run migrations over
/// already-migrated entries.
///
/// # Errors
///
/// Nothing was recorded if the bookkeeping changed while this ran, since the
/// other writer may have just moved the version past this one.
pub async fn baseline(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    version: u32,
    note: &str,
) -> Result<SchemaState> {
    let key = state_key(collection);
    let (mut state, etag) = get_json::<SchemaState>(backend, &key, cipher).await?;
    if state.version > version {
        bail!(
            "baseline: {key} is already at version {}, refusing to lower it to {version}",
            state.version
        );
    }
    state.version = version;
    state.applied.push(AppliedMigration {
        version,
        name: format!("baseline: {note}"),
        applied_at_ms: now_ms(),
        entries_rewritten: 0,
    });
    state.in_progress = None;
    if put_json(backend, &key, &state, etag.as_deref(), cipher).await? == Cas::Conflict {
        bail!("baseline: {key} changed underneath this call, nothing was recorded -- read it again before retrying");
    }
    Ok(state)
}

/// Rewrites every entry of `collection` from `Old` to `New`, once.
///
/// Skips entirely (`ran: false`) if the recorded version already covers
/// `version`. Resumes from the stored cursor if a previous run of this same
/// version stopped partway. Records the migration as applied only after the
/// pass reaches the end of the collection: a pass stopped by a conflicting
/// writer returns `Ok` with a report that isn't [`MigrationReport::is_clean`],
/// and has to be run again.
///
/// `transform` sees one deserialized `Old` and returns [`Rewrite`]. It runs
/// once per entry per attempt, so — like [`Collection::update`]'s mutator —
/// it must be a function of its argument rather than something that
/// accumulates into captured state.
pub async fn migrate_entries<Old, New, F>(
    backend: &Arc<dyn Backend>,
    cipher: &Arc<Cipher>,
    collection: &Collection,
    version: u32,
    name: &str,
    transform: F,
) -> Result<MigrationReport>
where
    Old: DeserializeOwned + Default + Send + 'static,
    New: Serialize,
    F: Fn(Old) -> Result<Rewrite<New>>,
{
    if version == 0 {
        bail!("migrate_entries: version 0 is the never-migrated baseline, migrations start at 1");
    }
    let key = state_key(collection);
    let (mut state, mut state_etag) = get_json::<SchemaState>(backend.as_ref(), &key, cipher).await?;
    if state.version >= version {
        return Ok(MigrationReport::default());
    }

    // A cursor left by an interrupted run of *this* version is a resume
    // point; one left by a different version belongs to a migration that
    // never finished and isn't this pass's business, so it's reported by
    // being left alone rather than silently discarded.
    let resumed = state.in_progress.take_if(|progress| progress.version == version);
    if let Some(other) = &state.in_progress {
        bail!(
            "migrate_entries: {key} has an unfinished migration for version {} ({}), finish or clear it first",
            other.version,
            other.name
        );
    }
    let mut report = MigrationReport {
        ran: true,
        ..MigrationReport::default()
    };
    let mut progress = resumed.unwrap_or(InProgress {
        version,
        name: name.to_string(),
        started_at_ms: now_ms(),
        last_name: None,
        entries_rewritten: 0,
    });

    let mut after = progress.last_name.clone();
    loop {
        let (names, next_after) = collection
            .list_names_page(backend.as_ref(), after.as_deref(), MIGRATE_PAGE)
            .await?;
        let mut unsaved = false;
        for entry in names {
            report.scanned += 1;
            let outcome = rewrite_one::<Old, New, _>(backend.as_ref(), cipher, collection, &entry, &transform).await?;
            match outcome {
                EntryOutcome::Rewritten => {
                    report.rewritten += 1;
                    progress.entries_rewritten += 1;
                }
                EntryOutcome::Unchanged => report.unchanged += 1,
                EntryOutcome::Vanished => report.vanished += 1,
                EntryOutcome::Conflicted => {
                    // The cursor is a single position, so going on would
                    // either skip this entry for good or, on the re-run, put
                    // everything rewritten after it through the transform
                    // again. Stopping short of it is the only safe place.
                    report.conflicted.push(entry);
                    state.in_progress = Some(progress);
                    checkpoint(backend.as_ref(), cipher, &key, &state, state_etag.as_deref()).await?;
                    return Ok(report);
                }
            }
            progress.last_name = Some(entry);
            unsaved = true;
            // Saved per rewritten entry, not per page: whatever the cursor
            // doesn't cover when a run dies gets transformed a second time.
            if matches!(outcome, EntryOutcome::Rewritten) {
                state.in_progress = Some(progress.clone());
                state_etag = checkpoint(backend.as_ref(), cipher, &key, &state, state_etag.as_deref()).await?;
                unsaved = false;
            }
        }
        // Entries left alone are safe to look at again, so once per page is
        // enough for them.
        if unsaved {
            state.in_progress = Some(progress.clone());
            state_etag = checkpoint(backend.as_ref(), cipher, &key, &state, state_etag.as_deref()).await?;
        }

        match next_after {
            Some(next) => after = Some(next),
            None => break,
        }
    }

    state.version = version;
    state.applied.push(AppliedMigration {
        version,
        name: name.to_string(),
        applied_at_ms: now_ms(),
        entries_rewritten: progress.entries_rewritten,
    });
    state.in_progress = None;
    checkpoint(backend.as_ref(), cipher, &key, &state, state_etag.as_deref()).await?;
    Ok(report)
}

/// Writes the bookkeeping object and returns its new etag.
///
/// A conflict here means a second migration runner is working on the same
/// collection, which is not something to retry into: two runners rewriting
/// the same entries would each see the other's output as input.
async fn checkpoint(
    backend: &dyn Backend,
    cipher: &Cipher,
    key: &str,
    state: &SchemaState,
    expected_etag: Option<&str>,
) -> Result<Option<String>> {
    if put_json(backend, key, state, expected_etag, cipher).await? == Cas::Conflict {
        bail!("migrate: {key} changed underneath this run -- another migration runner is active");
    }
    // Taking whatever etag is there now without looking would let this run
    // carry on over another runner's checkpoint.
    let (stored, etag) = get_json::<SchemaState>(backend, key, cipher).await?;
    if stored != *state {
        bail!("migrate: {key} changed underneath this run -- another migration runner is active");
    }
    Ok(etag)
}

enum EntryOutcome {
    Rewritten,
    Unchanged,
    Vanished,
    Conflicted,
}

async fn rewrite_one<Old, New, F>(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    transform: &F,
) -> Result<EntryOutcome>
where
    Old: DeserializeOwned + Default,
    New: Serialize,
    F: Fn(Old) -> Result<Rewrite<New>>,
{
    let entry_key = collection.key(name)?;
    for _attempt in 0..MAX_ENTRY_ATTEMPTS {
        let (old, etag) = get_json::<Old>(backend, &entry_key, cipher).await?;
        let Some(etag) = etag else {
            return Ok(EntryOutcome::Vanished);
        };
        let new = match transform(old).with_context(|| format!("migrating {entry_key}"))? {
            Rewrite::Write(new) => new,
            Rewrite::Keep => return Ok(EntryOutcome::Unchanged),
        };
        if put_json(backend, &entry_key, &new, Some(&etag), cipher).await? == Cas::Ok {
            return Ok(EntryOutcome::Rewritten);
        }
    }
    Ok(EntryOutcome::Conflicted)
}

#[cfg(test)]
#[path = "../tests/unit/migrate.rs"]
mod tests;
