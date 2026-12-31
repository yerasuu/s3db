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
//! - [`SchemaState::in_progress`] — the resume cursor, updated before every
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
//! **Why the cursor names the rewrite it is about to do.** An entry and the
//! cursor are two objects, so a run can die between writing one and the
//! other. [`InProgress::pending`] is stored first, with a digest of what is
//! about to be written: a resume that finds that content knows the rewrite
//! landed, and one that finds any other makes it. The digest is of the value,
//! not of the stored bytes, so encrypting the entry again in between doesn't
//! change the answer, as it would for an etag.
//!
//! **One runner at a time.** A run stores the cursor before it reads any entry,
//! so starting one takes the migration over: a run still active on the same
//! collection fails at its next checkpoint. The only write that one may still
//! have on its way is the pending one, whose digest the new run keeps next to
//! its own, so it recognizes that write whenever it lands.
//!
//! **Writers should be stopped.** This rewrites entries under CAS, so a
//! concurrent writer's update is never silently clobbered — but an entry
//! that keeps losing to one stops the pass there, unfinished, and lands in
//! [`MigrationReport::conflicted`]. Migrating a live collection is possible
//! (re-run until the report is clean); migrating a quiet one is what this is
//! for. Whoever does write has to keep to the old shape until the migration is
//! recorded as applied: an entry the pass still has to deal with is an `Old`
//! unless it holds exactly what the pass wrote. That includes the one a run died
//! on, even if its rewrite had landed: replaced since by a value in the new
//! shape, it goes through the transform again.
//!
//! **What is queued counts as a writer.** A write that [`crate::SpooledBackend::enqueue`]
//! accepted in the old shape would land after the migration was recorded, and nothing
//! would transform it. So [`migrate_entries`] refuses to begin, and to finish, while any
//! process that shares the spool directory has one queued for an entry.
//!
//! **What was rewritten stays on record for a while.** A [`Collection::delete`]
//! can fail right after recording that it is for a version already rewritten, and
//! nothing else would tell a sweep that the entry is still the one to delete. Each
//! rewrite is kept in the cursor and then, 50 at a time, in an object under
//! `<prefix>/.rewrites/`. [`crate::gc::sweep`] deletes those a day later, once no
//! delete is pending, and notes until when in `pruned.json` there. Nothing else does,
//! so a collection that is never swept keeps them. A delete from before then that is
//! recorded later still is left pending if the nonce of the entry doesn't tell either:
//! see [`crate::GcReport::tombstones_in_doubt`].
//!
//! **Archived versions are a separate, explicit pass.** [`migrate_entries`]
//! leaves everything under `.history/` as it was written, because an archive is
//! the only copy of the value it holds and rewriting it destroys the original.
//! [`migrate_history`] does it for a caller that accepts that, with its own
//! cursor and its own record in [`SchemaState`]. Every collection written with
//! [`Collection::put`] or [`Collection::update`] has archives, unless it is
//! [`Collection::without_history`]. The passes themselves archive nothing.

use crate::backend::{Backend, Cas};
use crate::cipher::{Cipher, CompressionStrategy, EncryptionMode};
use crate::collection::{Collection, StoredTimes};
use crate::db::refuse_databases_in;
use crate::error::ErrorKind;
use crate::payload::{encode, get_cached_record, get_named_record_or_default, put_json};
use crate::queued_at::queued_under;
use crate::record_format::RecordFormat;
use crate::spool::Wanted;
use crate::store_clock::now_ms;
use crate::tombstones::{self, Filed};
use anyhow::{Context, Result};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::Read;

mod listing;
pub(crate) mod rewrites;

/// Entries left alone, at most, between two saves of the cursor.
const UNSAVED_ENTRIES: usize = 200;

/// CAS attempts per entry before it's recorded as conflicted.
const MAX_ENTRY_ATTEMPTS: usize = 3;

/// How [`baseline`] marks the records that rewrote nothing.
pub(crate) const BASELINE_NAME: &str = "baseline: ";

/// One migration that ran to completion.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct AppliedMigration {
    pub version: u32,
    pub name: String,
    pub applied_at_ms: u64,
    pub entries_rewritten: u64,
}

/// The rewrite a run was about to make when it stored its cursor, or one it made
/// (see [`InProgress::recent`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PendingRewrite {
    /// Same naming as [`InProgress::last_name`].
    pub name: String,
    /// The entry's etag before the last attempt at the rewrite. Only good for
    /// noticing that something else wrote the entry since: encrypting it again
    /// changes it too.
    pub old_etag: String,
    /// SHA-256 of the object [`Self::old_etag`] names, in hex and as it was stored,
    /// encryption included. Empty in a record from before v0.8.0.
    #[serde(default)]
    pub old_sealed: String,
    /// SHA-256 of every value sent for this entry and not confirmed, in hex and
    /// before encryption. The entry holding one of them means the rewrite landed.
    ///
    /// Several, because each attempt may send another value and any of them can
    /// still land. No `#[serde(default)]`: without it nothing tells whether the
    /// rewrite landed, and guessing would transform an entry twice or never.
    pub new_digests: Vec<String>,
    /// As [`Self::old_sealed`], of the objects sent in place of that one. Unlike
    /// [`Self::new_digests`], tells them from an equal value of somebody else's.
    #[serde(default)]
    pub new_sealed: Vec<String>,
}

/// A migration that started and hasn't finished — the resume cursor.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct InProgress {
    pub version: u32,
    pub name: String,
    /// When the run now working on this began. Every resume moves it forward,
    /// because its first save has to change the record: on a store whose etags
    /// come from the content, an identical one wouldn't stop another runner.
    pub started_at_ms: u64,
    /// Last entry name dealt with, rewritten or not -- for a
    /// [`migrate_history`] pass, the archive's object key. A resume continues
    /// strictly after this one, or after [`Self::pending`] if that landed.
    pub last_name: Option<String>,
    /// Doesn't count [`Self::pending`].
    pub entries_rewritten: u64,
    /// `None` between rewrites.
    ///
    /// Always stored, `None` included: a record without it comes from a version
    /// that moved the cursor once per page, and is refused for that reason (see
    /// [`migrate_entries`]).
    #[serde(default)]
    pub pending: Option<PendingRewrite>,
    /// The last rewrites of [`migrate_entries`] that aren't yet in an object under
    /// `.rewrites/` (see the module doc).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recent: Vec<PendingRewrite>,
}

/// One collection's migration bookkeeping, at `<prefix>/.schema.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SchemaState {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    pub format: RecordFormat,
    /// Highest migration version applied in full. `0` means "no migration
    /// has ever run here", which is also what an untouched collection reads
    /// as — see [`baseline`] for adopting this on a collection whose data is
    /// already at a later shape.
    pub version: u32,
    pub applied: Vec<AppliedMigration>,
    pub in_progress: Option<InProgress>,
    /// The migrations whose archived versions were rewritten too, by
    /// [`migrate_history`]. Empty in a record stored before that existed,
    /// which is accurate: nothing had touched an archive.
    #[serde(default)]
    pub history_applied: Vec<AppliedMigration>,
    /// Apart from [`Self::in_progress`], so that an unfinished history pass
    /// doesn't stop the entries from moving on to the next version.
    #[serde(default)]
    pub history_in_progress: Option<InProgress>,
}

/// What [`migrate_entries`] or [`migrate_history`] did. For the latter an
/// "entry" is one archived version, named by its object key.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "entries that couldn't be migrated are only reported here"]
pub struct MigrationReport {
    /// `false` when this migration was already recorded as done and no entry
    /// was read or written.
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
#[non_exhaustive]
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
    Ok(
        get_cached_record::<SchemaState>(backend, &state_key(collection), cipher)
            .await?
            .0,
    )
}

/// The bookkeeping object, checked for a cursor this version can't resume.
struct Stored {
    state: SchemaState,
    etag: Option<String>,
    /// [`SchemaState::in_progress`] was stored without [`InProgress::pending`].
    page_cursor: bool,
}

impl Stored {
    async fn read(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Result<Self> {
        let (stored, etag) = get_cached_record::<serde_json::Value>(backend, key, cipher).await?;
        if etag.is_none() {
            return Ok(Stored {
                state: SchemaState::default(),
                etag,
                page_cursor: false,
            });
        }
        let page_cursor = stored
            .get("in_progress")
            .is_some_and(|cursor| cursor.is_object() && cursor.get("pending").is_none());
        let state = serde_json::from_value(stored)
            .map_err(crate::decode_error::json)
            .map_err(|e| ErrorKind::Corrupt.context(e, format!("{key} is invalid")))?;
        Ok(Stored {
            state,
            etag,
            page_cursor,
        })
    }

    /// Refuses a cursor that was moved once per page, unless no entry is left
    /// after it: those may be rewritten already, and nothing says which.
    ///
    /// Both passes ask, whichever cursor they own, because saving the record
    /// stores this one again in the current format.
    async fn ensure_resumable(&self, backend: &dyn Backend, collection: &Collection) -> Result<()> {
        let Some(progress) = self.state.in_progress.as_ref().filter(|_| self.page_cursor) else {
            return Ok(());
        };
        let mut after = match &progress.last_name {
            Some(name) => Some(collection.key(name)?),
            None => None,
        };
        let next = loop {
            let (left, next_after) = listing::entry_names(backend, collection, after.as_deref()).await?;
            if let Some(next) = left.into_iter().next() {
                break next;
            }
            if next_after.is_none() {
                return Ok(());
            }
            after = next_after;
        };
        crate::error::fail!(
            Conflict,
            "{}: the unfinished migration for version {} ({}) was started by s3db 0.6.3 or older, which doesn't record \
             each rewrite: entries from {next:?} on may be migrated already, and resuming would transform them again. \
             Nothing was changed. Finish it with the version that started it, after checking those entries, because \
             that version transforms them again too",
            state_key(collection),
            progress.version,
            progress.name,
        )
    }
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
        crate::error::fail!(
            Config,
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
/// already-migrated entries, and refuses while a migration is unfinished, since
/// forgetting its cursor would transform the entries it already rewrote again:
/// finish it, or give it up with [`abandon_migration`].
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
    let (mut state, etag) = get_cached_record::<SchemaState>(backend, &key, cipher).await?;
    if state.version > version {
        crate::error::fail!(
            InvalidInput,
            "baseline: {key} is already at version {}, refusing to lower it to {version}",
            state.version
        );
    }
    if let Some(unfinished) = &state.in_progress {
        crate::error::fail!(
            Conflict,
            "baseline: {key} has an unfinished migration for version {} ({}), finish it with migrate_entries or give \
             it up with abandon_migration",
            unfinished.version,
            unfinished.name
        );
    }
    state.version = version;
    state.applied.push(AppliedMigration {
        version,
        name: format!("{BASELINE_NAME}{note}"),
        applied_at_ms: now_ms(backend).await,
        entries_rewritten: 0,
    });
    if put_json(backend, &key, &state, etag.as_deref(), cipher).await? == Cas::Conflict {
        crate::error::fail!(
            Conflict,
            "baseline: {key} changed underneath this call, nothing was recorded -- read it again before retrying"
        );
    }
    Ok(state)
}

/// Gives up the unfinished migration for `version`: forgets its cursor and
/// returns it. No entry is touched and the recorded version doesn't move.
///
/// The entries up to the cursor stay in the new shape and the rest in the old
/// one, and nothing stored says so afterwards. A later run for this version
/// starts from the first entry, so bring the collection to one shape first (by
/// restoring a backup, say) unless its transform recognises a migrated value and
/// answers [`Rewrite::Keep`]. A run still active fails at its next save.
///
/// A [`Collection::delete`] still owed for the entry the run stopped at stays
/// owed, as [`migrate_entries`] describes.
///
/// # Errors
///
/// No migration for `version` is unfinished, that entry or its delete can't be
/// read, or the bookkeeping changed while this ran; nothing was abandoned then.
pub async fn abandon_migration(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    version: u32,
) -> Result<InProgress> {
    let key = state_key(collection);
    let (mut state, etag) = get_cached_record::<SchemaState>(backend, &key, cipher).await?;
    let Some(abandoned) = state.in_progress.take_if(|progress| progress.version == version) else {
        crate::error::fail!(
            NotFound,
            "abandon_migration: {key} has no unfinished migration for version {version}"
        );
    };
    // Before the cursor goes, since it is what tells what the entry was rewritten
    // from.
    let mut kept = abandoned.clone();
    if let Some(pending) = kept.pending.take() {
        keep_delete_owed(backend, cipher, collection, &pending.name, &pending, None).await?;
        rewrites::remember(backend, cipher, collection, &mut kept, pending).await?;
    }
    rewrites::store_recent(backend, cipher, collection, &mut kept).await?;
    if put_json(backend, &key, &state, etag.as_deref(), cipher).await? == Cas::Conflict {
        crate::error::fail!(
            Conflict,
            "abandon_migration: {key} changed underneath this call, nothing was abandoned"
        );
    }
    Ok(abandoned)
}

/// Rewrites every entry of `collection` from `Old` to `New`, once.
///
/// **Archived versions keep the old shape.** Afterwards
/// [`Collection::get_version`] as `New` can return a value whose renamed or
/// retyped fields are empty, with no error, and [`Collection::restore`] as
/// `New` writes that value over the live entry. Either restore as `Old` and
/// convert, or run [`migrate_history`] right after this, before anything
/// archives a value in the new shape.
///
/// Skips entirely (`ran: false`) if the recorded version already covers
/// `version`. Resumes from the stored cursor if a previous run of this same
/// version stopped partway. Records the migration as applied only after the
/// pass reaches the end of the collection: a pass stopped by a conflicting
/// writer returns `Ok` with a report that isn't [`MigrationReport::is_clean`],
/// and has to be run again. Calling this while another run of it is active takes
/// the migration over, and that run ends in an error.
///
/// `transform` sees one deserialized `Old` and returns [`Rewrite`]. It runs
/// once per entry per attempt, so — like [`Collection::update`]'s mutator —
/// it must be a function of its argument rather than something that
/// accumulates into captured state.
///
/// Anything else that writes to the collection meanwhile, between an
/// interrupted run and its resume included, has to write the old shape (see the
/// module doc). Re-encrypting it is fine at any point.
///
/// A [`Collection::delete`] that isn't confirmed when its entry is rewritten,
/// from before the migration or during it, is still owed afterwards: the next
/// [`crate::gc::sweep`] finishes it, and [`Collection::restore`] brings back the
/// value as it was before the migration, like any other archive. That holds too
/// if this is killed, or if other migrations rewrite the entry again before the
/// sweep runs, which goes by what they recorded (see the module doc). A value that
/// somebody else writes stays, also if it is equal to the migrated one.
///
/// # Errors
///
/// [`ErrorKind::Refused`] if the store left entries out of a listing, or may have, as
/// MinIO does with a whole collection while there is an object at its prefix (`users`), or what a
/// conditional delete left of one: they would keep the old shape for good. The migration stays
/// unfinished, with what it had rewritten. Delete that object and run it again. To find
/// out, this may write and remove a small object in the collection, only where
/// [`Backend::hides_nested_keys`].
///
/// **It can't tell of an entry hidden by another one** (`a.json/b` next to `a`), or by an object
/// at a directory within the collection. On such a store it logs a warning, and may be
/// recorded as applied without them. Look for those with [`Collection::find_hidden`] first.
///
/// [`ErrorKind::Conflict`] while a write of one of the entries is
/// [queued](crate::SpooledBackend::enqueue), by any process that shares the spool directory, as it
/// would land in the old shape afterwards. With nothing written if it was queued before this began:
/// call [`crate::SpooledBackend::recover_pending`], in the process that queued it if that is running,
/// and run this again. If it was queued meanwhile the migration stays unfinished, and the error names
/// an entry. One that sorts after those already dealt with is migrated once it has been delivered.
/// **An earlier one wouldn't be**: deliver it, store that entry again in the new shape, and only then
/// run this. A write that 0.8.x left queued in a process that is
/// running can't be seen: it is only logged that there may be some.
///
/// Also [`ErrorKind::Refused`], with nothing written, if the collection would take the objects of
/// a database of [`crate::db`] for entries, or what is left of one. Only one whose suffix is
/// empty, or could end such a key, as `.sst` could, with a database below its prefix.
///
/// Refuses, with nothing rewritten, if a migration for another version is
/// unfinished, or if one started by s3db 0.6.3 or older still has entries left.
/// Those versions recorded progress once per 200 entries, so some of what is
/// left may be rewritten already; and one that died within its first 200 left
/// no record at all, which can't be told from a migration that never ran:
/// [`crate::compat::check`] looks for the signs of one
/// ([`crate::compat::Issue::MixedEntryFields`]).
pub async fn migrate_entries<Old, New, F>(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    version: u32,
    name: &str,
    transform: F,
) -> Result<MigrationReport>
where
    Old: DeserializeOwned + Default,
    New: Serialize,
    F: Fn(Old) -> Result<Rewrite<New>>,
{
    if version == 0 {
        crate::error::fail!(
            InvalidInput,
            "migrate_entries: version 0 is the never-migrated baseline, migrations start at 1"
        );
    }
    let key = state_key(collection);
    let stored = Stored::read(backend, cipher, &key).await?;
    if stored.state.version >= version {
        return Ok(MigrationReport::default());
    }
    stored.ensure_resumable(backend, collection).await?;
    refuse_databases_in(
        backend,
        cipher,
        collection,
        "this collection takes its objects for entries, and rewriting one would break the database. Nothing was changed",
    )
    .await?;
    crate::nesting::warn_if_hidden(backend, listing::WHAT).await;
    let Stored {
        mut state,
        etag: state_etag,
        ..
    } = stored;

    // A cursor left by an interrupted run of *this* version is a resume
    // point; one left by a different version belongs to a migration that
    // never finished and isn't this pass's business, so it's reported by
    // being left alone rather than silently discarded.
    let resumed = state.in_progress.take_if(|progress| progress.version == version);
    if let Some(other) = &state.in_progress {
        crate::error::fail!(
            Conflict,
            "migrate_entries: {key} has an unfinished migration for version {} ({}), finish it or give it up with abandon_migration",
            other.version,
            other.name
        );
    }
    let progress = resumed.unwrap_or_else(|| InProgress::start(version, name));
    refuse_queued(backend, collection, progress.last_name.as_deref()).await?;
    let mut record = Record {
        backend,
        cipher,
        key,
        state,
        etag: state_etag,
        target: Target::Entries,
    };
    let (report, finished) = run_pass(&mut record, progress, collection, name, &transform).await?;
    if let Some(applied) = finished {
        // Whoever queued one since goes by the version recorded, which is still the old one.
        let progress = record.state.in_progress.as_ref();
        refuse_queued(
            backend,
            collection,
            progress.and_then(|progress| progress.last_name.as_deref()),
        )
        .await?;
        record.state.version = version;
        record.state.applied.push(applied);
        record.state.in_progress = None;
        record.save().await?;
    }
    Ok(report)
}

/// Fails if a write of an entry of `collection` is queued. Updates too: one of an entry that the transform keeps as it is
/// finds the version that it expects. `last_name` is that of the last entry already dealt with.
async fn refuse_queued(backend: &dyn Backend, collection: &Collection, last_name: Option<&str>) -> Result<()> {
    let directory = format!("{}/", collection.prefix);
    let mut queued = queued_under(backend, &directory, Wanted::All).await?;
    queued.retain(|key| collection.name_from_key(key, &directory).is_some());
    let Some(first) = queued.first() else {
        return Ok(());
    };
    // Past the cursor, nothing would look at it again.
    if let Some(last_name) = last_name
        && *first <= collection.key(last_name)?
    {
        crate::error::fail!(
            Conflict,
            "migrate_entries: a write of {first} was queued after this migration had gone past that entry, and going on \
             would not transform it. Deliver it with SpooledBackend::recover_pending, store the entry again in the new \
             shape, and only then run this again"
        );
    }
    crate::error::fail!(
        Conflict,
        "migrate_entries: {} entries of {} have writes queued ({first} for one), which would land in the old shape \
         after the migration. Deliver them with SpooledBackend::recover_pending, each in the process that queued it if \
         that is running, and run this again",
        queued.len(),
        collection.prefix
    )
}

/// Rewrites every archived version of `collection` from `Old` to `New`, once,
/// so that [`Collection::get_version`] and [`Collection::restore`] work as
/// `New` after [`migrate_entries`] ran for the same `version`. Covers the
/// archives of deleted entries, which is what `restore` reads.
///
/// **This replaces the originals.** An archive is the only copy of the value it
/// holds: whatever `transform` drops is gone. Back the bucket up first if that
/// matters. Nothing else in this crate calls this.
///
/// **The caller vouches for the shape.** An archive carries no schema version,
/// so nothing here can check that it holds an `Old`, and one that doesn't goes
/// through `transform` all the same, usually as an `Old` with empty fields. The
/// one case that shows is an archive from before an earlier migration that had
/// no history pass, and that is refused (see below). Concretely:
///
/// - Writers have to be stopped from before `migrate_entries` until this
///   reports [`MigrationReport::is_clean`], across any interrupted run. An
///   entry overwritten or deleted in between is archived in the new shape.
/// - If that can't be promised, `transform` has to recognise a value that isn't
///   an `Old` and answer [`Rewrite::Keep`], or fail.
///
/// Resumes and reports exactly as `migrate_entries` does, and is recorded in
/// [`SchemaState::history_applied`]: once there, a further call returns
/// `ran: false`. `transform` has the same obligations as there.
///
/// # Errors
///
/// [`ErrorKind::Refused`] if the store left archives out of a listing, or may have, as with
/// the entries in [`migrate_entries`]. Here the object that hides them is at `<prefix>/.history`.
///
/// Refuses, with nothing rewritten, if the entries haven't reached `version`
/// yet, if they are halfway through a migration `migrate_entries` refuses to
/// resume, if a history pass for another version is unfinished, or if one for a
/// later version already ran, since the archives are past `Old` by then.
///
/// Also refuses if an earlier migration was never followed by its history pass
/// and some archive is as old as it, or has no date: that one is still in the
/// shape before `Old`. Run the earlier version's history pass first. If there
/// are archives from after that migration too, its `transform` has to answer
/// [`Rewrite::Keep`] for those.
///
/// A date that can't be read counts as none. If that is the only reason to refuse,
/// the error is [`crate::ErrorKind::Corrupt`], or [`crate::ErrorKind::Config`] for a date that a
/// newer version of this crate wrote. The way out is the same, and that pass reads
/// no dates unless a still earlier one is missing too.
pub async fn migrate_history<Old, New, F>(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    version: u32,
    name: &str,
    transform: F,
) -> Result<MigrationReport>
where
    Old: DeserializeOwned + Default,
    New: Serialize,
    F: Fn(Old) -> Result<Rewrite<New>>,
{
    if version == 0 {
        crate::error::fail!(
            InvalidInput,
            "migrate_history: version 0 is the never-migrated baseline, migrations start at 1"
        );
    }
    let key = state_key(collection);
    let stored = Stored::read(backend, cipher, &key).await?;
    let applied = &stored.state.history_applied;
    if applied.iter().any(|done| done.version == version) {
        return Ok(MigrationReport::default());
    }
    stored.ensure_resumable(backend, collection).await?;
    crate::nesting::warn_if_hidden(backend, listing::WHAT).await;
    let Stored {
        mut state,
        etag: state_etag,
        ..
    } = stored;
    if let Some(later) = state.history_applied.iter().find(|done| done.version > version) {
        crate::error::fail!(
            InvalidInput,
            "migrate_history: {key} already had its history rewritten for version {} ({}), which is past version \
             {version}",
            later.version,
            later.name
        );
    }
    // Until then the live entries are still in the old shape, and so is
    // everything they'd be archived as after this pass.
    if state.version < version {
        crate::error::fail!(
            InvalidInput,
            "migrate_history: {key} is at version {}, run migrate_entries for version {version} to the end first",
            state.version
        );
    }
    let resumed = state
        .history_in_progress
        .take_if(|progress| progress.version == version);
    if let Some(other) = &state.history_in_progress {
        crate::error::fail!(
            Conflict,
            "migrate_history: {key} has an unfinished history pass for version {} ({}), finish it first",
            other.version,
            other.name
        );
    }
    ensure_no_older_archives(backend, cipher, collection, &state, version).await?;
    let progress = resumed.unwrap_or_else(|| InProgress::start(version, name));
    let mut record = Record {
        backend,
        cipher,
        key,
        state,
        etag: state_etag,
        target: Target::History,
    };
    let (report, finished) = run_pass(&mut record, progress, collection, name, &transform).await?;
    if let Some(applied) = finished {
        record.state.history_applied.push(applied);
        record.state.history_in_progress = None;
        record.save().await?;
    }
    Ok(report)
}

/// Whether a migration of the collection at `prefix` whose history pass never ran was applied in `from_ms..to_ms`. An
/// archive from before it that is dated later would pass [`ensure_no_older_archives`], in the older shape.
pub(crate) async fn is_history_pass_missing(
    backend: &dyn Backend,
    cipher: &Cipher,
    prefix: &str,
    (from_ms, to_ms): (u64, u64),
) -> Result<bool> {
    let collection = Collection::new_owned(prefix.to_string());
    let (state, _) = get_named_record_or_default::<SchemaState>(backend, &state_key(&collection), cipher).await?;
    Ok(without_history_pass(&state).any(|done| (from_ms..to_ms).contains(&done.applied_at_ms)))
}

fn without_history_pass(state: &SchemaState) -> impl Iterator<Item = &AppliedMigration> {
    state
        .applied
        .iter()
        .filter(|done| !done.name.starts_with(BASELINE_NAME))
        .filter(|done| !state.history_applied.iter().any(|pass| pass.version == done.version))
}

/// Refuses if an archive may date from before a migration below `version` whose
/// history pass never ran, and so be in a shape older than the caller's.
async fn ensure_no_older_archives(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    state: &SchemaState,
    version: u32,
) -> Result<()> {
    let skipped = without_history_pass(state)
        .filter(|done| done.version < version)
        .max_by_key(|done| done.applied_at_ms);
    let Some(skipped) = skipped else {
        return Ok(());
    };
    let mut unreadable = None;
    let mut after = None;
    loop {
        let (archives, next_after) = listing::archive_keys(backend, collection, after.as_deref()).await?;
        // A key this crate didn't write tells no date.
        for archive in archives.iter().filter_map(|key| collection.history_object(key)) {
            let name = archive.name;
            let archived_at_ms = match collection.stored_times(backend, cipher, name, archive.version).await? {
                StoredTimes::Found { times, .. } if times.first_seen_at_ms.is_none() => Some(times.archived_at_ms),
                StoredTimes::Found { .. } | StoredTimes::Missing => None,
                // Not refused for yet: another archive may be known to be too old,
                // which says more than this.
                StoredTimes::Damaged { error, .. } | StoredTimes::NewerFormat(error) => {
                    unreadable.get_or_insert((name.to_string(), error));
                    continue;
                }
            };
            if archived_at_ms.is_none_or(|at| at <= skipped.applied_at_ms) {
                crate::error::fail!(
                    InvalidInput,
                    "migrate_history: {} has archived versions of {name:?} from before version {} ({}), whose history \
                     pass never ran, so they are not in the shape version {version} starts from. Run migrate_history \
                     for version {} first",
                    collection.prefix,
                    skipped.version,
                    skipped.name,
                    skipped.version,
                );
            }
        }
        match next_after {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    let Some((name, error)) = unreadable else {
        return Ok(());
    };
    Err(error.context(format!(
        "migrate_history: {} has an archived version of {name:?} whose date can't be read, so it may be from before \
         version {} ({}), whose history pass never ran. Run migrate_history for version {} first, with a transform \
         that keeps what is already in its shape",
        collection.prefix, skipped.version, skipped.name, skipped.version,
    )))
}

/// Which objects a pass goes over, and so which cursor it owns.
#[derive(Clone, Copy)]
enum Target {
    Entries,
    History,
}

impl Target {
    /// History is named by whole object keys: the entries it belongs to may be
    /// deleted, so listing the collection's names would miss them.
    fn object_key(self, collection: &Collection, name: &str) -> Result<String> {
        match self {
            Target::Entries => collection.key(name),
            Target::History => Ok(name.to_string()),
        }
    }

    /// `after` is an object key, as the one returned to go on from.
    async fn page(
        self,
        backend: &dyn Backend,
        collection: &Collection,
        after: Option<&str>,
    ) -> Result<(Vec<String>, Option<String>)> {
        match self {
            Target::Entries => listing::entry_names(backend, collection, after).await,
            Target::History => listing::archive_keys(backend, collection, after).await,
        }
    }
}

impl InProgress {
    fn start(version: u32, name: &str) -> Self {
        InProgress {
            version,
            name: name.to_string(),
            ..InProgress::default()
        }
    }
}

/// Takes `progress` to the end of its target. `None` instead of the finished
/// migration means a conflict stopped it short.
async fn run_pass<Old, New, F>(
    record: &mut Record<'_>,
    mut progress: InProgress,
    collection: &Collection,
    name: &str,
    transform: &F,
) -> Result<(MigrationReport, Option<AppliedMigration>)>
where
    Old: DeserializeOwned + Default,
    New: Serialize,
    F: Fn(Old) -> Result<Rewrite<New>>,
{
    let mut report = MigrationReport {
        ran: true,
        ..MigrationReport::default()
    };
    // Before any entry is read: from here on no other runner can store a new
    // pending rewrite, so what it left in the record is all it can still write.
    progress.started_at_ms = now_ms(record.backend)
        .await
        .max(progress.started_at_ms.saturating_add(1));
    record.save_progress(&progress).await?;

    // First, because an entry created since may sort before it, and rewriting
    // that one would replace what the record says about this one.
    if let Some(pending) = &progress.pending {
        let entry = pending.name.clone();
        if !step(record, &mut progress, &mut report, collection, entry, transform).await? {
            return Ok((report, None));
        }
    }

    let mut after = match &progress.last_name {
        Some(name) => Some(record.target.object_key(collection, name)?),
        None => None,
    };
    loop {
        let (names, next_after) = record.target.page(record.backend, collection, after.as_deref()).await?;
        for some in names.chunks(UNSAVED_ENTRIES) {
            for entry in some {
                if !step(record, &mut progress, &mut report, collection, entry.clone(), transform).await? {
                    return Ok((report, None));
                }
            }
            // Every rewrite already stored the cursor on its way in. This is for
            // entries left alone, which are safe to look at again.
            record.save_progress(&progress).await?;
        }

        match next_after {
            Some(next) => after = Some(next),
            None => break,
        }
    }

    // Whoever finishes the migration drops the cursor, and these with it.
    rewrites::store_recent(record.backend, record.cipher, collection, &mut progress).await?;
    let applied = AppliedMigration {
        version: progress.version,
        name: name.to_string(),
        applied_at_ms: now_ms(record.backend).await,
        entries_rewritten: progress.entries_rewritten,
    };
    Ok((report, Some(applied)))
}

/// Deals with one entry and moves the cursor past it. `false` means the pass has
/// to stop here.
async fn step<Old, New, F>(
    record: &mut Record<'_>,
    progress: &mut InProgress,
    report: &mut MigrationReport,
    collection: &Collection,
    entry: String,
    transform: &F,
) -> Result<bool>
where
    Old: DeserializeOwned + Default,
    New: Serialize,
    F: Fn(Old) -> Result<Rewrite<New>>,
{
    let outcome = rewrite_one::<Old, New, _>(record, progress, collection, &entry, transform).await?;
    if !matches!(outcome, EntryOutcome::RewrittenBefore) {
        report.scanned += 1;
    }
    match outcome {
        EntryOutcome::Rewritten => {
            report.rewritten += 1;
            progress.entries_rewritten += 1;
        }
        EntryOutcome::RewrittenBefore => progress.entries_rewritten += 1,
        EntryOutcome::Unchanged => report.unchanged += 1,
        EntryOutcome::Vanished => {
            report.vanished += 1;
            // The cursor stays: if the entry comes back, it is still to be done.
            return Ok(true);
        }
        EntryOutcome::Conflicted => {
            // The cursor is a single position, so going on would either skip
            // this entry for good or, on the re-run, put everything rewritten
            // after it through the transform again. Stopping short of it is the
            // only safe place. `pending` stays in the record, because what this
            // run sent may still land.
            report.conflicted.push(entry);
            record.save_progress(progress).await?;
            return Ok(false);
        }
    }
    progress.last_name = Some(entry);
    Ok(true)
}

/// The bookkeeping object as this run last stored it.
///
/// A conflict here means a second migration runner is working on the same
/// collection, which is not something to retry into: two runners rewriting
/// the same entries would each see the other's output as input.
struct Record<'a> {
    backend: &'a dyn Backend,
    cipher: &'a Cipher,
    key: String,
    state: SchemaState,
    etag: Option<String>,
    target: Target,
}

impl Record<'_> {
    async fn save_progress(&mut self, progress: &InProgress) -> Result<()> {
        let slot = match self.target {
            Target::Entries => &mut self.state.in_progress,
            Target::History => &mut self.state.history_in_progress,
        };
        *slot = Some(progress.clone());
        self.save().await
    }

    async fn save(&mut self) -> Result<()> {
        let key = &self.key;
        if put_json(self.backend, key, &self.state, self.etag.as_deref(), self.cipher).await? == Cas::Conflict {
            crate::error::fail!(
                Conflict,
                "migrate: {key} changed underneath this run -- another migration runner is active"
            );
        }
        // Taking whatever etag is there now without looking would let this run
        // carry on over another runner's checkpoint.
        let (stored, etag) = get_cached_record::<SchemaState>(self.backend, key, self.cipher).await?;
        if stored != self.state {
            crate::error::fail!(
                Conflict,
                "migrate: {key} changed underneath this run -- another migration runner is active"
            );
        }
        self.etag = etag;
        Ok(())
    }
}

enum EntryOutcome {
    Rewritten,
    /// By the run that left it pending, not by this one.
    RewrittenBefore,
    Unchanged,
    Vanished,
    /// The only one that leaves [`InProgress::pending`] set.
    Conflicted,
}

pub(crate) fn digest(bytes: &[u8]) -> String {
    hex(Sha256::digest(bytes).as_slice())
}

/// [`digest`] of all that `source` has, without holding it in memory.
pub(crate) fn digest_of(mut source: impl Read) -> std::io::Result<String> {
    let mut digest = Sha256::new();
    let mut part = vec![0; 64 * 1024];
    loop {
        match source.read(&mut part) {
            Ok(0) => return Ok(hex(digest.finalize().as_slice())),
            Ok(read) => digest.update(&part[..read]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
}

fn hex(digest: &[u8]) -> String {
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

async fn rewrite_one<Old, New, F>(
    record: &mut Record<'_>,
    progress: &mut InProgress,
    collection: &Collection,
    name: &str,
    transform: &F,
) -> Result<EntryOutcome>
where
    Old: DeserializeOwned + Default,
    New: Serialize,
    F: Fn(Old) -> Result<Rewrite<New>>,
{
    let (backend, cipher) = (record.backend, record.cipher);
    let entry_key = record.target.object_key(collection, name)?;
    let resumed = progress.pending.take().filter(|pending| pending.name == name);
    let mut pending = resumed.unwrap_or_else(|| PendingRewrite {
        name: name.to_string(),
        ..PendingRewrite::default()
    });
    let mut attempts = 0;
    loop {
        // Uncached, or an entry another process has created since it was last
        // looked for would be passed over, and keep the old shape for good.
        let (sealed, etag) = backend.get_uncached(&entry_key).await?;
        let Some(etag) = etag else {
            return Ok(EntryOutcome::Vanished);
        };
        let stored = cipher
            .open(&entry_key, &sealed)
            .map_err(|e| ErrorKind::Corrupt.context(e, format!("couldn't open {entry_key}")))?;
        // Before anything else, on every read: a conflict doesn't prove that
        // somebody else wrote. When a write's reply is lost, its retry meets
        // what it stored, and the layer that retried may not manage to tell.
        // Unrecognized, that `New` would go through `transform` as an `Old`.
        if pending.new_digests.contains(&digest(&stored)) {
            if matches!(record.target, Target::Entries) {
                keep_delete_owed(backend, cipher, collection, name, &pending, None).await?;
                rewrites::remember(backend, cipher, collection, progress, pending).await?;
            }
            return Ok(if attempts == 0 {
                EntryOutcome::RewrittenBefore
            } else {
                EntryOutcome::Rewritten
            });
        }
        if attempts == MAX_ENTRY_ATTEMPTS {
            progress.pending = Some(pending);
            return Ok(EntryOutcome::Conflicted);
        }
        if attempts == 0 && !pending.new_digests.is_empty() && pending.old_etag != etag {
            tracing::warn!(target: "s3db::migrate", collection = %collection.prefix, name = %crate::redact::name(name), "the entry an interrupted migration stopped at was written since, taking it for one in the old shape");
        }
        let old = crate::msgpack::from_slice(&stored)
            .map_err(|e| ErrorKind::Corrupt.context(e, format!("{entry_key} is invalid")))?;
        let new = match transform(old).with_context(|| format!("migrating {entry_key}"))? {
            Rewrite::Write(new) => encode(&entry_key, &new)?,
            Rewrite::Keep => return Ok(EntryOutcome::Unchanged),
        };
        let new_digest = digest(&new);
        if !pending.new_digests.contains(&new_digest) {
            pending.new_digests.push(new_digest);
        }
        // Not just sealed: a delete still owed names the version replaced, and
        // this lets a sweep tell that the new one came from it.
        let resealed = cipher.seal(&entry_key, &new, CompressionStrategy::None)?;
        let resealed = cipher.reseal_version(&entry_key, &resealed, &etag)?;
        if pending.old_etag != etag {
            // Whatever was sent to replace another version can't land any more.
            pending.new_sealed.clear();
        }
        let new_sealed = digest(&resealed);
        if !pending.new_sealed.contains(&new_sealed) {
            pending.new_sealed.push(new_sealed);
        }
        pending.old_etag = etag.clone();
        pending.old_sealed = digest(&sealed);
        progress.pending = Some(pending.clone());
        record.save_progress(progress).await?;
        progress.pending = None;
        if backend.put_cas(&entry_key, resealed, Some(&etag)).await? == Cas::Ok {
            if matches!(record.target, Target::Entries) {
                keep_delete_owed(backend, cipher, collection, name, &pending, Some(&sealed)).await?;
                rewrites::remember(backend, cipher, collection, progress, pending).await?;
            }
            return Ok(EntryOutcome::Rewritten);
        }
        attempts += 1;
    }
}

/// Whether `entry`, stored at `key`, is what `rewrite` left there. The nonce tells,
/// also after a `reencrypt`. With encryption off there is none, and a cursor from
/// before v0.8.0 only has the contents.
fn is_made_by(cipher: &Cipher, key: &str, entry: &[u8], rewrite: &PendingRewrite) -> bool {
    match cipher.mode() {
        EncryptionMode::Disabled if !rewrite.new_sealed.is_empty() => rewrite.new_sealed.contains(&digest(entry)),
        EncryptionMode::Disabled => cipher
            .open(key, entry)
            .is_ok_and(|plain| rewrite.new_digests.contains(&digest(&plain))),
        _ => cipher
            .is_reseal_of_version(key, entry, &rewrite.old_etag)
            .unwrap_or(false),
    }
}

/// Makes a delete of `name` that wasn't confirmed be for what the entry has just
/// been rewritten as. The etag it names is gone, and a sweep would take that for
/// the delete being done.
///
/// Looked for after the write and not before: a delete reads its entry again once
/// its tombstone is stored, so one that isn't seen here sees the rewrite there.
/// If it dies before that, [`rewrites`] has what a sweep needs.
///
/// `replaced` is the object that was rewritten, if this run did it.
async fn keep_delete_owed(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    rewrite: &PendingRewrite,
    replaced: Option<&[u8]>,
) -> Result<()> {
    let filings = match tombstones::load_any(backend, cipher, collection, name).await {
        Ok(filings) => filings,
        Err(error) if crate::backend::is_permanent(&error) => {
            tracing::warn!(target: "s3db::migrate", collection = %collection.prefix, name = %crate::redact::name(name), cause = %crate::redact::cause(error.as_ref()), "couldn't look for an unconfirmed delete of a migrated entry");
            return Ok(());
        }
        Err(error) => return Err(error.context(format!("looking for an unconfirmed delete of {name}"))),
    };
    for filed in filings.into_oldest_first() {
        // One that doesn't open is for the sweep to report.
        if filed.is_newer {
            filed.record?;
        } else if filed.is_pending() {
            keep_owed(backend, cipher, collection, name, rewrite, replaced, &filed).await?;
        }
    }
    Ok(())
}

/// [`keep_delete_owed`] for the pending tombstone `filed`.
async fn keep_owed(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
    name: &str,
    rewrite: &PendingRewrite,
    replaced: Option<&[u8]>,
    filed: &Filed,
) -> Result<()> {
    let Some(deleted) = filed
        .record
        .as_ref()
        .ok()
        .and_then(|tombstone| tombstone.restore_etag.as_deref())
    else {
        return Ok(());
    };
    let entry_key = collection.key(name)?;
    // Either directly, or by way of a `reencrypt` that was killed.
    let is_for_replaced = deleted == rewrite.old_etag
        || replaced.is_some_and(|replaced| {
            cipher
                .is_reseal_of_version(&entry_key, replaced, deleted)
                .unwrap_or(false)
        });
    if !is_for_replaced {
        return Ok(());
    }
    let (entry, Some(etag)) = backend.get_uncached(&entry_key).await? else {
        return Ok(());
    };
    // The same value may also be somebody else's, who wants it to stay.
    if !is_made_by(cipher, &entry_key, &entry, rewrite) {
        return Ok(());
    }
    // In the old shape, as the rest of the history until `migrate_history`.
    let archive_key = collection.history_key(name, deleted)?;
    let (archive, _) = backend.get_uncached(&archive_key).await?;
    let Ok(archived) = cipher.open(&archive_key, &archive) else {
        return Ok(());
    };
    collection
        .repoint_delete(backend, cipher, name, filed, etag, archived)
        .await?;
    Ok(())
}
