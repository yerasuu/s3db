//! [`check`]: reads a bucket and says what it needs, writing nothing.

use super::apply::Step;
use super::detect::{Detection, Family, MAX_EXAMPLES};
use super::move_times::HashedTimes;
use super::release::{Era, Release, V0_1_0, V0_2_1, V0_3_0, V0_4_0, V0_6_3, V0_7_0, V0_7_1};
use super::shapes::first_entries;
use crate::backend::Backend;
use crate::cipher::{Cipher, SealedFormat, SealedLayout, SealedWith};
use crate::collection::{Collection, PurgeState, Tombstone};
use crate::db::{trace_in_key, trace_in_store};
use crate::history_times::dated_version;
use crate::key_rotation::leftovers::is_leftover;
use crate::key_rotation::{queue, set_aside};
use crate::migrate::{BASELINE_NAME, SchemaState};
use crate::payload::{StoredObject, damaged_body, read_object};
use crate::record_format::{decode_readable, ensure_known};
use crate::record_keys::{Whose, may_lack_room, name_in, recorded};
use crate::sharded_index::open_claim;
use crate::snapshot;
use crate::tombstones::{Place, parse_key};
use crate::txn_update::ensure_recoverable;
use anyhow::Result;
use serde::Deserialize;
use serde::de::IgnoredAny;
use std::collections::{BTreeSet, HashMap, HashSet};

const ENCRYPTION_CONFIG_KEY: &str = ".conf/encryption.json";
const BACKUPS_PREFIX: &str = ".conf/backups/";
const TXN_PREFIX: &str = ".conf/txn/";
const TXN_ABORTED_PREFIX: &str = ".conf/txn-aborted/";
const UPDATE_PREFIX: &str = ".conf/txn-update/";
const UPDATE_LOCKS_PREFIX: &str = ".conf/txn-update/.locks/";
const UPDATE_SET_ASIDE_PREFIX: &str = ".conf/txn-update-aborted/";
const UPDATE_REPLACED_PREFIX: &str = ".conf/txn-update-replaced/";
pub(super) const WAL_PREFIX: &str = ".conf/wal/";
const SNAPSHOTS_PREFIX: &str = ".conf/snapshots/";
const REENCRYPTED_PREFIX: &str = ".conf/reencrypted/";
const DELETE_PROBES_PREFIX: &str = ".conf/s3-delete-probe/";
/// Every prefix under `.conf/` that some release has kept records at. The rest of
/// it belongs to the application, apart from single objects of this crate whose
/// keys look like no record of a collection. The first that matches counts.
const OWN_PREFIXES: [&str; 12] = [
    BACKUPS_PREFIX,
    UPDATE_LOCKS_PREFIX,
    UPDATE_SET_ASIDE_PREFIX,
    UPDATE_REPLACED_PREFIX,
    UPDATE_PREFIX,
    TXN_ABORTED_PREFIX,
    TXN_PREFIX,
    WAL_PREFIX,
    SNAPSHOTS_PREFIX,
    snapshot::UNREADABLE_PREFIX,
    REENCRYPTED_PREFIX,
    DELETE_PROBES_PREFIX,
];
/// Enough of an object for [`Cipher::sealed_format`], also behind the length
/// that comes before the first block of an SSTable.
const HEAD_LEN: u64 = 64;
const SSTABLE_BLOCK_LEN_PREFIX: usize = 4;
/// What a sweep stores as the deadline of an entry while it deletes it.
const CLAIMED_FOR_PURGE_MS: u64 = u64::MAX;

/// What is wrong, or merely old, in a bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Issue {
    /// `.conf/encryption.json` of v0.3.0 or older: the data key is derived from
    /// the passphrase instead of stored wrapped. No current call opens the
    /// bucket until [`crate::bootstrap::migrate_unwrapped_meta`] (or
    /// `s3db-inspect migrate-bootstrap`) has rewritten it, which touches no
    /// other object.
    UnwrappedEncryptionConfig,
    /// Records in a format of a later release than this one.
    NewerRecords,
    /// Records the given cipher doesn't open, or that aren't what their key
    /// says. Also those that the store has and can't give, as the `files` engine if the
    /// `.s3dbrev` of the record is damaged. What such a one holds is reported as well,
    /// if it can be told.
    UnreadableRecords,
    /// A [`crate::txn::run`] that didn't finish, written by v0.7.0 or later.
    UnfinishedTransactions,
    /// One of v0.6.3 or older. Its record doesn't say which keys it created, so
    /// [`crate::txn::recover_stale`] removes the record and leaves the keys:
    /// the examples name them, to be looked at by hand.
    LegacyUnfinishedTransactions,
    /// A [`crate::run_update`] that didn't finish.
    UnfinishedUpdates,
    /// A `migrate_entries` or `migrate_history` with its cursor still stored.
    /// The scope is the collection's prefix.
    UnfinishedMigration,
    /// One begun by v0.6.3 or older, whose cursor doesn't say which rewrite it
    /// was making. This release finishes it only if no entry is left after the
    /// cursor, or none at all if the cursor names none, and refuses otherwise.
    /// `check` doesn't know how the collection builds its keys, so it reports
    /// both the same way.
    LegacyUnfinishedMigration,
    /// The first entries of a collection don't all have the same fields, in a
    /// bucket that v0.6.3 or older may have migrated. The scope is the
    /// collection's prefix, and the examples are entries unlike the last one read.
    ///
    /// Those releases stored no cursor before they had gone through 200 entries.
    /// A `migrate_entries` that died earlier left no other trace than this, and
    /// run again it transforms a second time the entries it had rewritten. But
    /// optional fields that aren't always stored look the same, so this is
    /// something to look at, not proof.
    ///
    /// **Not found:** a migration that had rewritten every entry when it died, or
    /// that keeps the names of the fields. Nothing in the bucket shows those.
    MixedEntryFields,
    /// A `restore_collection` that didn't finish.
    UnfinishedRestore,
    /// Archived versions older than the migrations applied to the entries.
    HistoryBehindSchema,
    /// Deletes recorded and not confirmed.
    PendingDeletes,
    /// Tombstones at the key that, up to v0.7.1, all the deletes of a name shared.
    SharedTombstones,
    /// Creation times and deadlines at the key where the `files`
    /// engine puts them if the record of another name is in the way (`a` and `a.json/b`).
    /// Only the local engines look for them there: in any other store those entries have
    /// no creation time and don't expire. Not found without a cipher.
    TimesAtHashedKeys,
    /// Objects sealed in a format this release reads and no longer writes, and
    /// writes that the spool under the backend set aside or still has queued in one (see
    /// [`crate::spool`]). The examples of the latter are the paths of their files. A
    /// file of its queue counts once, and also if it can't be read. Those that can't be
    /// looked into are [`Issue::UnseenSpoolFiles`].
    OlderSealedFormats,
    /// Files of the spool under the backend that couldn't be looked into, because another
    /// process has them open or they changed less than a minute ago. They may hold writes
    /// queued in an older format. The examples are their paths. Looked for together with
    /// [`Issue::OlderSealedFormats`].
    UnseenSpoolFiles,
    /// Leftovers of the `wal` module, removed in v0.8.0.
    WriteAheadRecords,
    /// Values a committed `run_update` could never write, kept under
    /// `.conf/txn-update-aborted/` for a person to resolve.
    SetAsideValues,
    /// Values that a plain write stored while a `run_update` was writing their key, and that
    /// it replaced: the copies it kept under `.conf/txn-update-replaced/`.
    ReplacedValues,
    /// Entries an expiry sweep was deleting when it stopped.
    ClaimedExpiries,
    /// Archived versions without the record of when they were archived, which
    /// no `gc::sweep` up to v0.7.1 ever pruned.
    UndatedHistory,
    /// Entries of hashed indexes that don't have their value: written by a build of
    /// v0.8.0 from before they did, or directly at their key. They answer like any
    /// other, but [`rehash`](crate::index_hash::rehash) can only report them.
    /// Reading each entry finds them, so not without
    /// [`CheckOptions::sealed_formats`].
    HashedWithoutValue,
    /// A database of [`crate::db`], or what is left of one, which [`Step::ResealOlderFormats`]
    /// refuses to go over. It counts databases, each with one of its keys as the example. An
    /// object named `FORMAT` that can't be read is taken for one.
    ///
    /// Without a cipher, one that has nothing but its `FORMAT` isn't found: an entry of a
    /// collection can be called that too. Nor does [`check`] find one that the store leaves
    /// out of its listings (see [`Backend::hides_nested_keys`]), as asking whether it does so
    /// may take writing. [`apply`](super::apply()) asks, if it is to run that step.
    NewEngineDatabase,
}

/// What an [`Issue`] asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum Severity {
    /// [`apply`](super::apply()) rewrites nothing while it is there.
    Blocker,
    /// Something only the caller can do: `advice` says what.
    Action,
    /// [`apply`](super::apply()) can deal with it, and nothing breaks if it doesn't.
    Optional,
    /// Dealt with by the ordinary calls of this release as they come to it.
    Info,
}

/// One [`Issue`] found, in the whole bucket or in one collection.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Finding {
    pub issue: Issue,
    pub severity: Severity,
    /// The prefix of the collection it is about, or empty for the bucket.
    pub scope: String,
    pub count: u64,
    /// Up to [`MAX_EXAMPLES`] keys, or paths of spool files.
    pub examples: Vec<String>,
    /// The step of [`apply`](super::apply()) that deals with it, if one does.
    pub fixed_by: Option<Step>,
    pub advice: &'static str,
}

/// What [`check`] reads.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CheckOptions<'a> {
    /// Read the start of every object to tell the format it is sealed in: one
    /// small ranged request each. With a cipher, hashed index entries are read whole
    /// too. Without it, [`Issue::OlderSealedFormats`], [`Issue::UnseenSpoolFiles`] and
    /// [`Issue::HashedWithoutValue`] are never found and [`Family::SealedObjects`] and
    /// [`Family::Streams`] stay empty.
    pub sealed_formats: bool,
    /// Collections to look for [`Issue::MixedEntryFields`] in, which takes the
    /// cipher and reads up to 201 entries of each. Those that v0.6.3 or older
    /// recorded a migration of are found without this, if their entries are at
    /// `<prefix>/<name>.json`. Any other has to be given: nothing in a bucket
    /// names one that was never migrated, nor says how its keys are built.
    pub collections: Vec<&'a Collection>,
}

impl Default for CheckOptions<'_> {
    fn default() -> Self {
        CheckOptions {
            sealed_formats: true,
            collections: Vec::new(),
        }
    }
}

impl<'a> CheckOptions<'a> {
    #[must_use]
    pub fn with_sealed_formats(mut self, sealed_formats: bool) -> Self {
        self.sealed_formats = sealed_formats;
        self
    }

    #[must_use]
    pub fn with_collections(mut self, collections: impl IntoIterator<Item = &'a Collection>) -> Self {
        self.collections = collections.into_iter().collect();
        self
    }
}

/// What [`check`] found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CheckReport {
    pub detection: Detection,
    /// Sorted by severity, blockers first.
    pub findings: Vec<Finding>,
}

impl CheckReport {
    pub fn blockers(&self) -> impl Iterator<Item = &Finding> {
        self.findings
            .iter()
            .filter(|finding| finding.severity == Severity::Blocker)
    }

    /// The steps of [`apply`](super::apply()) that would find something to do, in
    /// the order it runs them.
    pub fn plan(&self) -> Vec<Step> {
        Step::ALL
            .into_iter()
            .filter(|step| self.findings.iter().any(|finding| finding.fixed_by == Some(*step)))
            .collect()
    }

    /// Whether nothing is left to do, by [`apply`](super::apply()) or by hand.
    pub fn is_clean(&self) -> bool {
        self.findings.iter().all(|finding| finding.severity == Severity::Info)
    }

    pub fn of(&self, issue: Issue) -> impl Iterator<Item = &Finding> {
        self.findings.iter().filter(move |finding| finding.issue == issue)
    }
}

/// Reads the bucket behind `backend` and reports which releases wrote what it
/// holds and what that asks for. **Writes nothing**: it is the dry run of
/// [`apply`](super::apply()).
///
/// With `cipher`, the crate's own records are opened too. Without one, only
/// what needs no key is found: the encryption config, key names and the
/// formats objects are sealed in. That is the way to look at a bucket of v0.3.0
/// or older, which no cipher can be opened for before
/// [`Issue::UnwrappedEncryptionConfig`] is dealt with.
///
/// It lists the whole bucket and reads each record this crate keeps, plus the
/// first bytes of every object unless [`CheckOptions::sealed_formats`] is off. With it on,
/// it does so once more if a spool file that couldn't be looked into was let go of
/// meanwhile, as what it held may have landed behind it.
/// Collections aren't named anywhere, so they are found by the records next to
/// their entries (`.schema.json`, `.deleted/`, `.history/`, `.expiry-at/`), and
/// one that has none isn't reported on, unless it is in
/// [`CheckOptions::collections`].
///
/// A collection may be under `.conf/`, next to what this crate keeps there, and is
/// checked like any other. Not so under a prefix that is this crate's own, such as
/// `.conf/backups/` or `.conf/txn/`: a backup holds the same records as a
/// collection, so there the two can't be told apart, and neither [`check`] nor
/// [`apply`](super::apply()) takes anything for a collection's.
///
/// # Errors
///
/// Only if the backend fails, or a file its spool set aside can't be read. A record that
/// can't be opened or decoded, or that the backend has and can't give, is a finding.
///
/// **What isn't a record isn't read whole**, apart from the first entries of some
/// collections: that every entry, archived version and blob can be read is for
/// [`scan_key_usage`](crate::key_rotation::scan_key_usage) or
/// [`reencrypt`](crate::key_rotation::reencrypt) to say.
pub async fn check(backend: &dyn Backend, cipher: Option<&Cipher>, options: &CheckOptions<'_>) -> Result<CheckReport> {
    let mut scan = scan(backend, cipher, options.sealed_formats, false).await?;
    if let Some(cipher) = cipher {
        scan.entry_fields(backend, cipher, &options.collections).await?;
    }
    Ok(scan.finish())
}

/// [`check`] without what only reading objects that aren't records would find,
/// none of which blocks [`apply`](super::apply()). `may_hide` is whether to look for databases
/// that the store may leave out of its listings.
pub(super) async fn check_records(backend: &dyn Backend, cipher: &Cipher, may_hide: bool) -> Result<CheckReport> {
    Ok(scan(backend, Some(cipher), false, may_hide).await?.finish())
}

async fn scan(backend: &dyn Backend, cipher: Option<&Cipher>, sealed_formats: bool, may_hide: bool) -> Result<Scan> {
    if !sealed_formats {
        return scan_stored(backend, cipher, false, may_hide).await;
    }
    // Before listing: what is delivered from then on isn't in the list.
    let mut queued = queue::in_older_formats(backend).await?;
    let mut scan = scan_stored(backend, cipher, true, may_hide).await?;
    // As in `scan_key_usage`: a file let go of meanwhile may have been delivered to a key
    // already gone over, and once more is enough, as there may always be such a file.
    if queued.files.is_empty() && !queued.not_seen.is_empty() {
        let later = queue::in_older_formats(backend).await?;
        if later.files.is_empty() && queued.may_have_landed(&later) {
            scan = scan_stored(backend, cipher, true, may_hide).await?;
        }
        queued = later;
    }
    for (issue, files) in [
        (Issue::OlderSealedFormats, queued.files),
        (Issue::UnseenSpoolFiles, queued.not_seen),
    ] {
        let omitted = files.omitted();
        for path in files.into_kept() {
            scan.find(issue, "", &path.display().to_string());
        }
        scan.count(issue, "", omitted);
    }
    Ok(scan)
}

/// [`scan`] of the bucket and of what the spool set aside, but not of its queue.
async fn scan_stored(
    backend: &dyn Backend,
    cipher: Option<&Cipher>,
    sealed_formats: bool,
    may_hide: bool,
) -> Result<Scan> {
    let mut scan = Scan::default();
    scan.detection.records_read = cipher.is_some();
    scan.reads_entries = sealed_formats;
    for (key, size) in backend.list_prefix("").await? {
        scan.detection.objects += 1;
        if key == ENCRYPTION_CONFIG_KEY {
            scan.encryption_config(backend, size).await?;
            continue;
        }
        if sealed_formats {
            scan.sealed_format(backend, &key, size).await?;
        }
        scan.database(backend, cipher, &key, size, may_hide).await?;
        scan.record(backend, cipher, &key, size).await?;
    }
    if sealed_formats {
        set_aside::in_older_formats(backend, |path| {
            scan.find(Issue::OlderSealedFormats, "", &path.display().to_string());
        })
        .await?;
    }
    Ok(scan)
}

/// The fields of a record, whatever they hold.
type Fields = HashMap<String, IgnoredAny>;

#[derive(Deserialize)]
struct TxnKeys {
    ops: Vec<TxnKey>,
}

#[derive(Deserialize)]
struct TxnKey {
    key: String,
}

#[derive(Deserialize)]
struct ExpiryMark {
    expires_at_ms: u64,
}

#[derive(Default)]
struct History {
    versions: HashSet<String>,
    dated: HashSet<String>,
}

#[derive(Default)]
struct Scan {
    /// Whether to read what isn't a record of this crate, which never blocks.
    reads_entries: bool,
    detection: Detection,
    /// One for each issue and scope.
    findings: Vec<Finding>,
    history: HashMap<String, History>,
    /// Collections whose migrations got ahead of their archives' own.
    history_behind: HashSet<String>,
    /// Collections whose last migration v0.6.3 or older recorded.
    migrated_before_v0_7: BTreeSet<String>,
    /// Collections with nothing for [`Issue::MixedEntryFields`] to add: a
    /// migration has its cursor stored, or this release recorded a `baseline`,
    /// which is how the caller says that the entries are as they should be.
    fields_explained: HashSet<String>,
    /// No release up to v0.6.3 opens the bucket.
    closed_to_v0_6: bool,
    /// The roots of those found, as each has many objects and counts once.
    databases: HashSet<String>,
    /// The last [`Issue::UnreadableRecords`]: a record may be so in several ways, and
    /// counts once.
    last_unreadable: String,
}

impl Scan {
    async fn entry_fields(&mut self, backend: &dyn Backend, cipher: &Cipher, given: &[&Collection]) -> Result<()> {
        if self.closed_to_v0_6 {
            return Ok(());
        }
        let is_given = |prefix: &String| given.iter().any(|collection| collection.prefix == prefix.as_str());
        let found: Vec<_> = std::mem::take(&mut self.migrated_before_v0_7)
            .into_iter()
            .filter(|prefix| !is_given(prefix))
            .map(Collection::new_owned)
            .collect();
        for collection in given.iter().copied().chain(&found) {
            if self.fields_explained.contains(collection.prefix.as_ref()) {
                continue;
            }
            let entries = first_entries(backend, cipher, collection).await?;
            for key in entries.unlike_the_last {
                self.find(Issue::MixedEntryFields, &collection.prefix, &key);
            }
            for key in entries.damaged {
                self.find_unreadable(&key);
            }
        }
        Ok(())
    }

    /// Adds `more` to what was found of `issue`, without their keys.
    fn count(&mut self, issue: Issue, scope: &str, more: u64) {
        let found = self
            .findings
            .iter_mut()
            .find(|finding| finding.issue == issue && finding.scope == scope);
        // Only past the first ones, which [`Self::find`] was given.
        if let Some(finding) = found {
            finding.count = finding.count.saturating_add(more);
        }
    }

    fn find(&mut self, issue: Issue, scope: &str, example: &str) {
        let (severity, fixed_by, advice) = triage(issue);
        let found = self
            .findings
            .iter()
            .position(|finding| finding.issue == issue && finding.scope == scope);
        let at = found.unwrap_or_else(|| {
            self.findings.push(Finding {
                issue,
                severity,
                scope: scope.to_string(),
                count: 0,
                examples: Vec::new(),
                fixed_by,
                advice,
            });
            self.findings.len() - 1
        });
        let finding = &mut self.findings[at];
        finding.count += 1;
        if finding.examples.len() < MAX_EXAMPLES {
            finding.examples.push(example.to_string());
        }
    }

    fn find_unreadable(&mut self, key: &str) {
        if self.last_unreadable != key {
            self.last_unreadable = key.to_string();
            self.find(Issue::UnreadableRecords, "", key);
        }
    }

    /// What is stored at `key`, `None` if it is gone. One that the store can't give
    /// is a finding, and is looked into all the same: an unfinished operation blocks
    /// [`apply`](super::apply()) whatever is wrong with its record.
    async fn stored_record(&mut self, backend: &dyn Backend, key: &str, size: u64) -> Result<Option<Vec<u8>>> {
        match read_object(backend, key).await? {
            StoredObject::Gone => Ok(None),
            StoredObject::Found { sealed, .. } => Ok(Some(sealed)),
            StoredObject::Damaged => {
                self.find_unreadable(key);
                damaged_body(backend, key, size).await
            }
        }
    }

    /// The config is JSON in the clear, and its fields say who wrote it. A
    /// release never rewrites one into a newer shape on its own, so this is the
    /// release that created the bucket or last migrated it.
    async fn encryption_config(&mut self, backend: &dyn Backend, size: u64) -> Result<()> {
        let stored = self.stored_record(backend, ENCRYPTION_CONFIG_KEY, size).await?;
        let bytes = stored.unwrap_or_default();
        let Ok(serde_json::Value::Object(config)) = serde_json::from_slice(&bytes) else {
            self.find_unreadable(ENCRYPTION_CONFIG_KEY);
            return Ok(());
        };
        let has = |field: &str| config.get(field).is_some_and(|value| !value.is_null() && value != "");
        let keyring = has("active_key_id");
        self.closed_to_v0_6 = has("format");
        let (era, mark) = if self.closed_to_v0_6 {
            (Era::since(V0_7_0), "has a format number and a bucket id")
        } else if has("wrapped_key") || keyring || config.get("mode").is_some_and(|mode| mode == "disabled") {
            (Era::between(V0_4_0, V0_6_3), "wrapped data key, no format number")
        } else {
            self.find(Issue::UnwrappedEncryptionConfig, "", ENCRYPTION_CONFIG_KEY);
            (Era::between(V0_1_0, V0_3_0), "data key derived from the passphrase")
        };
        self.detection
            .add(Family::EncryptionConfig, era, mark, ENCRYPTION_CONFIG_KEY);
        Ok(())
    }

    async fn sealed_format(&mut self, backend: &dyn Backend, key: &str, size: u64) -> Result<()> {
        if size == 0 {
            return Ok(());
        }
        // Gone or shorter since it was listed: nothing to say about it.
        let Ok(head) = backend.get_range(key, 0, size.min(HEAD_LEN)).await else {
            return Ok(());
        };
        let sealed = if key.ends_with(".sst") && !Cipher::is_stream_sealed(&head) {
            head.get(SSTABLE_BLOCK_LEN_PREFIX..).unwrap_or_default()
        } else {
            &head
        };
        let Some(format) = Cipher::sealed_format(sealed) else {
            return Ok(());
        };
        let (family, era, mark) = sealed_era(format);
        self.detection.add(family, era, mark, key);
        if !format.is_current() {
            self.find(Issue::OlderSealedFormats, "", key);
        }
        Ok(())
    }

    async fn database(
        &mut self,
        backend: &dyn Backend,
        cipher: Option<&Cipher>,
        key: &str,
        size: u64,
        may_hide: bool,
    ) -> Result<()> {
        let found = match (trace_in_key(key), cipher) {
            (None, Some(cipher)) => trace_in_store(backend, cipher, key, size, may_hide).await?,
            (found, _) => found,
        };
        if let Some(found) = found
            && self.databases.insert(found.root)
        {
            self.find(Issue::NewEngineDatabase, "", &found.key);
        }
        Ok(())
    }

    /// Looks at whether the hashed index entry at `key` has its value next to it,
    /// without which a rehash can't move it. `false` if what is there turns out to be
    /// no entry, so that it isn't counted as one.
    async fn hashed_entry(&mut self, backend: &dyn Backend, cipher: &Cipher, key: &str, size: u64) -> Result<bool> {
        let Some(sealed) = self.stored_record(backend, key, size).await? else {
            return Ok(true);
        };
        // The witness of a listing check is written in the clear, and can stay in an index directory.
        if is_leftover(key, &sealed) {
            return Ok(false);
        }
        match open_claim(cipher, key, &sealed) {
            Ok(Some(claim)) if claim.indexed.is_none() => self.find(Issue::HashedWithoutValue, "", key),
            Ok(_) => {}
            Err(_) => self.find_unreadable(key),
        }
        Ok(true)
    }

    async fn record(&mut self, backend: &dyn Backend, cipher: Option<&Cipher>, key: &str, size: u64) -> Result<()> {
        let Some(kind) = Kind::of(key) else {
            return Ok(());
        };
        // What needs no reading.
        match &kind {
            Kind::HistoryVersion { prefix, version } => {
                let history = self.history.entry(prefix.to_string()).or_default();
                history.versions.insert(version.to_string());
                return Ok(());
            }
            Kind::HistoryDate { prefix, version } => {
                let history = self.history.entry(prefix.to_string()).or_default();
                history.dated.insert(version.to_string());
                return Ok(());
            }
            Kind::WriteAhead => {
                self.detection.add(
                    Family::WriteAheadRecords,
                    Era::between(V0_1_0, V0_7_1),
                    "under .conf/wal/",
                    key,
                );
                self.find(Issue::WriteAheadRecords, "", key);
                return Ok(());
            }
            Kind::UpdateLock => {
                let name = key.strip_prefix(UPDATE_LOCKS_PREFIX).unwrap_or_default();
                let (era, mark) = if name.starts_with("sha256.") {
                    (Era::since(Release::CURRENT), "lock named by the hash of a long key")
                } else if name.len() > 255 {
                    (Era::between(V0_4_0, V0_7_1), "lock name over 255 bytes")
                } else {
                    (Era::since(V0_4_0), "lock named by its key")
                };
                self.detection.add(Family::UpdateTransactions, era, mark, key);
                return Ok(());
            }
            Kind::SetAside => {
                self.find(Issue::SetAsideValues, "", key);
                return Ok(());
            }
            Kind::Replaced => {
                self.find(Issue::ReplacedValues, "", key);
                return Ok(());
            }
            Kind::HashedIndexEntry => {
                // What a sharded index keeps of its own there, whether or not it holds any entry.
                if key.ends_with("/.shard-epoch.json") {
                    return Ok(());
                }
                // Where entries aren't read, the key is all there is to go by.
                let is_entry = match cipher.filter(|_| self.reads_entries) {
                    Some(cipher) => self.hashed_entry(backend, cipher, key, size).await?,
                    None => true,
                };
                if is_entry {
                    self.detection.add(
                        Family::IndexEntries,
                        Era::since(Release::CURRENT),
                        "named by a keyed hash",
                        key,
                    );
                }
                return Ok(());
            }
            Kind::RewriteRecord => {
                self.detection.add(
                    Family::RewriteRecords,
                    Era::since(Release::CURRENT),
                    "kept by a migration or a reencrypt",
                    key,
                );
                return Ok(());
            }
            Kind::UnreadableLease => {
                self.detection.add(
                    Family::SnapshotLeases,
                    Era::since(Release::CURRENT),
                    "when a sweep first saw a lease it couldn't read",
                    key,
                );
                return Ok(());
            }
            // Read all the same, further down, for what is wrong with it.
            Kind::SnapshotLease if snapshot::window_in_key(key).is_some() => self.detection.add(
                Family::SnapshotLeases,
                Era::since(Release::CURRENT),
                "named after its time and duration",
                key,
            ),
            Kind::RestoreProgress { prefix } => {
                self.find(Issue::UnfinishedRestore, prefix, key);
                return Ok(());
            }
            _ => {}
        }
        let Some(cipher) = cipher else {
            // Still worth saying that they are there.
            match kind {
                Kind::Transaction => self.find(Issue::UnfinishedTransactions, "", key),
                Kind::Update => self.find(Issue::UnfinishedUpdates, "", key),
                _ => {}
            }
            return Ok(());
        };
        let Some(sealed) = self.stored_record(backend, key, size).await? else {
            return Ok(());
        };
        let Ok(plain) = cipher.open(key, &sealed) else {
            self.find_unreadable(key);
            return Ok(());
        };
        if ensure_known(key, &plain).is_err() {
            self.find(Issue::NewerRecords, "", key);
            return Ok(());
        }
        let Ok(fields) = crate::msgpack::from_slice::<Fields>(&plain) else {
            self.find_unreadable(key);
            return Ok(());
        };
        if let Some(times) = HashedTimes::of(key) {
            match name_in(&plain, times.name_hash) {
                Some(name) if !may_lack_room(&name) => self.find(Issue::TimesAtHashedKeys, times.prefix, key),
                // Looked for at both keys by every store.
                Some(_) => {}
                None => self.find_unreadable(key),
            }
        }
        let current = fields.contains_key("format");
        let era_of = |since: Release, marked: Option<(&str, Release)>| -> (Era, &'static str) {
            if current {
                return (Era::since(Release::CURRENT), "has a format number");
            }
            match marked {
                Some((field, release)) if fields.contains_key(field) => {
                    (Era::between(release, V0_7_1), "no format number")
                }
                Some((_, release)) => (
                    Era::between(since, previous(release)),
                    "no format number, nor the fields of v0.7.0",
                ),
                None => (Era::between(since, V0_7_1), "no format number"),
            }
        };
        match kind {
            Kind::Transaction => {
                let (era, mark) = era_of(V0_1_0, Some(("sealed_hashes", V0_7_0)));
                self.detection.add(Family::Transactions, era, mark, key);
                if era.until.is_some_and(|until| until < V0_7_0) {
                    match crate::msgpack::from_slice::<TxnKeys>(&plain) {
                        Ok(record) => {
                            for op in record.ops {
                                self.find(Issue::LegacyUnfinishedTransactions, "", &op.key);
                            }
                        }
                        Err(_) => self.find_unreadable(key),
                    }
                } else {
                    self.find(Issue::UnfinishedTransactions, "", key);
                }
            }
            Kind::Update => {
                let (era, mark) = era_of(V0_4_0, None);
                self.detection.add(Family::UpdateTransactions, era, mark, key);
                match ensure_recoverable(key, &plain) {
                    Ok(()) => self.find(Issue::UnfinishedUpdates, "", key),
                    Err(_) => self.find_unreadable(key),
                }
            }
            // Its key has told already.
            Kind::SnapshotLease if snapshot::window_in_key(key).is_some() => {}
            Kind::SnapshotLease => {
                let (era, mark) = era_of(V0_1_0, None);
                self.detection.add(Family::SnapshotLeases, era, mark, key);
            }
            Kind::BackupManifest => {
                let (era, mark) = era_of(V0_1_0, Some(("includes_history", V0_7_0)));
                self.detection.add(Family::BackupManifests, era, mark, key);
            }
            Kind::LsmManifest => {
                let (era, mark) = era_of(V0_3_0, Some(("generation", V0_7_0)));
                self.detection.add(Family::LsmManifests, era, mark, key);
            }
            Kind::Tombstone { prefix, is_shared } => {
                let (era, mark) = if is_shared {
                    self.find(Issue::SharedTombstones, prefix, key);
                    (Era::between(V0_1_0, V0_7_1), "one key for every delete of a name")
                } else {
                    (Era::since(Release::CURRENT), "a key for each delete")
                };
                self.detection.add(Family::Tombstones, era, mark, key);
                match decode_readable::<Tombstone>(key, &plain) {
                    Ok(Some(tombstone))
                        if tombstone.purge_state == PurgeState::Pending && !tombstone.is_provisional =>
                    {
                        self.find(Issue::PendingDeletes, prefix, key);
                    }
                    Ok(Some(_)) => {}
                    Ok(None) | Err(_) => self.find_unreadable(key),
                }
            }
            Kind::ExpiryMark { prefix } => {
                let (era, mark) = era_of(V0_4_0, None);
                self.detection.add(Family::ExpiryMarks, era, mark, key);
                let claimed = crate::msgpack::from_slice::<ExpiryMark>(&plain)
                    .is_ok_and(|mark| mark.expires_at_ms == CLAIMED_FOR_PURGE_MS);
                if claimed {
                    self.find(Issue::ClaimedExpiries, prefix, key);
                }
            }
            Kind::CreationAtHash => {}
            Kind::Schema { prefix } => {
                let (era, mark) = era_of(V0_4_0, Some(("history_applied", V0_7_0)));
                self.detection.add(Family::SchemaState, era, mark, key);
                let Ok(Some(state)) = decode_readable::<SchemaState>(key, &plain) else {
                    self.find_unreadable(key);
                    return Ok(());
                };
                // Before v0.7.0 the cursor only said where the run had got to,
                // so an entry rewritten after it can't be told apart. Told as
                // `migrate_entries` tells it: by the `pending` field, which the
                // decoded state no longer shows as missing.
                let page_cursor = has_page_cursor(&plain);
                for (cursor, is_entries) in [(&state.in_progress, true), (&state.history_in_progress, false)] {
                    if cursor.is_none() {
                        continue;
                    }
                    let issue = if is_entries && page_cursor {
                        Issue::LegacyUnfinishedMigration
                    } else {
                        Issue::UnfinishedMigration
                    };
                    self.find(issue, prefix, key);
                }
                let has_baseline = state
                    .applied
                    .last()
                    .is_some_and(|applied| applied.name.starts_with(BASELINE_NAME));
                if state.in_progress.is_some() || (current && has_baseline) {
                    self.fields_explained.insert(prefix.to_string());
                }
                if !mark_is_v0_7(&fields) {
                    self.migrated_before_v0_7.insert(prefix.to_string());
                }
                let archives_at = state.history_applied.iter().map(|applied| applied.version).max();
                if state.version > archives_at.unwrap_or(0) {
                    self.history_behind.insert(prefix.to_string());
                }
            }
            // Dealt with above.
            Kind::HistoryVersion { .. }
            | Kind::HistoryDate { .. }
            | Kind::WriteAhead
            | Kind::UpdateLock
            | Kind::SetAside
            | Kind::Replaced
            | Kind::HashedIndexEntry
            | Kind::RewriteRecord
            | Kind::UnreadableLease
            | Kind::RestoreProgress { .. } => {}
        }
        Ok(())
    }

    fn finish(mut self) -> CheckReport {
        let history = std::mem::take(&mut self.history);
        for (prefix, history) in history {
            if self.history_behind.contains(&prefix) && !history.versions.is_empty() {
                self.find(Issue::HistoryBehindSchema, &prefix, &format!("{prefix}/.schema.json"));
            }
            let mut undated: Vec<_> = history.versions.difference(&history.dated).collect();
            undated.sort();
            for version in undated {
                self.find(
                    Issue::UndatedHistory,
                    &prefix,
                    &format!("{prefix}/.history/{version}.json"),
                );
            }
        }
        self.detection.sort();
        // Stable, so that findings of one severity stay in the order found.
        self.findings
            .sort_by(|a, b| (a.severity, &a.scope).cmp(&(b.severity, &b.scope)));
        CheckReport {
            detection: self.detection,
            findings: self.findings,
        }
    }
}

/// Whether the cursor of the entries was stored without `pending`, which
/// releases up to v0.6.3 didn't have. Every later one stores it, `nil` included.
fn has_page_cursor(plain: &[u8]) -> bool {
    #[derive(Deserialize)]
    struct State {
        in_progress: Option<Fields>,
    }
    crate::msgpack::from_slice::<State>(plain)
        .is_ok_and(|state| state.in_progress.is_some_and(|cursor| !cursor.contains_key("pending")))
}

fn mark_is_v0_7(fields: &Fields) -> bool {
    fields.contains_key("history_applied") || fields.contains_key("format")
}

/// The last release before `release` changed a format.
fn previous(release: Release) -> Release {
    if release == V0_7_0 { V0_6_3 } else { release }
}

fn triage(issue: Issue) -> (Severity, Option<Step>, &'static str) {
    use Severity::{Action, Blocker, Info, Optional};
    match issue {
        Issue::UnwrappedEncryptionConfig => (
            Blocker,
            None,
            "keep a copy of .conf/encryption.json, then run bootstrap::migrate_unwrapped_meta or \
             `s3db-inspect migrate-bootstrap --apply` with the passphrase: no other object is rewritten",
        ),
        Issue::NewerRecords => (
            Blocker,
            None,
            "a later release of s3db wrote them: upgrade before touching this bucket",
        ),
        Issue::UnreadableRecords => (
            Action,
            None,
            "not opened by this cipher, or not what the key says: check the passphrase and key ring, \
             then look at each with `s3db-inspect get`. If that says `invalid version counter`, \
             the `.s3dbrev` file next to the object is damaged: `LocalBackend::repair_counters` gives it a new one",
        ),
        Issue::UnfinishedTransactions => (
            Blocker,
            Some(Step::RecoverTransactions),
            "stop the writers and run txn::recover_stale, twice: its record goes one max_age after \
             the sweep that rolled it back",
        ),
        Issue::LegacyUnfinishedTransactions => (
            Blocker,
            Some(Step::RecoverTransactions),
            "v0.6.3 or older left these batches halfway: the examples are their keys, which \
             txn::recover_stale leaves as they are. Note them before it removes the record, and \
             delete by hand those that shouldn't be there",
        ),
        Issue::UnfinishedUpdates => (
            Blocker,
            Some(Step::RecoverUpdates),
            "stop the writers and run recover_stale_updates",
        ),
        Issue::UnfinishedMigration => (
            Blocker,
            None,
            "run the same migrate_entries or migrate_history again with its transform, or give it \
             up with migrate::abandon_migration",
        ),
        Issue::LegacyUnfinishedMigration => (
            Blocker,
            None,
            "begun by v0.6.3 or older, which didn't record each rewrite. If no entry is left after its \
             cursor, run the same migrate_entries again and this release finishes it. Otherwise it \
             refuses: those entries may be rewritten already, so check them, then finish with the release \
             that began it (which transforms them again) or give it up with migrate::abandon_migration",
        ),
        Issue::MixedEntryFields => (
            Action,
            None,
            "compare the examples with the rest. If a migration of v0.6.3 or older died there, don't run \
             it again as it was: its transform has to recognise the entries it had rewritten and answer \
             Rewrite::Keep. If they are as they should be, migrate::baseline at the version the \
             collection is at settles this",
        ),
        Issue::UnfinishedRestore => (
            Blocker,
            None,
            "run the same restore_collection again, or backup::abandon_restore",
        ),
        Issue::HistoryBehindSchema => (
            Action,
            None,
            "migrate_entries left the archived versions in the old shape: run migrate_history with \
             the same transforms if ReadSnapshot, get_version or restore must read them in the new one",
        ),
        Issue::PendingDeletes => (
            Optional,
            Some(Step::SettleDeletes),
            "gc::sweep on the collection finishes them",
        ),
        Issue::SharedTombstones => (
            Optional,
            Some(Step::MoveTombstones),
            "still read and swept. Moved, each can be removed without a conditional delete, and the \
             releases that wrote them can't restore those entries",
        ),
        Issue::TimesAtHashedKeys => (
            Optional,
            Some(Step::MoveTimes),
            "nothing to do while the bucket stays in a local engine, which finds them. In any other store \
             they aren't looked at: run the step on the copy of the bucket before using it. On the `files` \
             engine it leaves those whose place another name's record still takes",
        ),
        Issue::OlderSealedFormats => (
            Optional,
            Some(Step::ResealOlderFormats),
            "still read. Written again in the current format they can't be opened by the releases \
             that wrote them. The writes queued in a spool file (.redb) have to be taken out of it first, with \
             SpooledBackend::recover_pending",
        ),
        Issue::UnseenSpoolFiles => (
            Action,
            None,
            "in use, or changed less than a minute ago, so they may hold queued writes in an older format: \
             stop the application that has them open, wait a minute and check again",
        ),
        Issue::WriteAheadRecords => (
            Optional,
            Some(Step::RemoveWalRecords),
            "nothing reads them since v0.8.0 and they hold no data",
        ),
        Issue::SetAsideValues => (
            Action,
            None,
            "each holds a committed value that couldn't be written to its key: read it with \
             `s3db-inspect get`, store it where it belongs and delete the object",
        ),
        Issue::ReplacedValues => (
            Action,
            None,
            "each is a copy of a value that a plain write stored and a transaction then replaced: read it with \
             `s3db-inspect get`, store again what is still needed and delete the object",
        ),
        Issue::ClaimedExpiries => (
            Action,
            None,
            "the next ttl::expire_due finishes it. Until then the reseal step leaves the entry as it is",
        ),
        Issue::UndatedHistory => (
            Info,
            None,
            "the next gc::sweep of this release gives them a time, and prunes them a history_max_age \
             later. Stop the sweeps of older releases first: they would prune them at once",
        ),
        Issue::HashedWithoutValue => (
            Info,
            None,
            "nothing to do unless the index hash secret is replaced: a rehash reports them, for you to \
             claim again. The reindex of their index gives them their value, and so does writing them \
             again through it",
        ),
        Issue::NewEngineDatabase => (
            Blocker,
            None,
            "a database of s3db::db, or an object named FORMAT that can't be told from one: sealing its log again \
             in place would break it, so no step runs here. This release has no way to do it yet",
        ),
    }
}

fn sealed_era(format: SealedFormat) -> (Family, Era, &'static str) {
    match (format.layout, format.sealed_with) {
        (SealedLayout::Object, SealedWith::Aes256GcmLooseNonce) => (
            Family::SealedObjects,
            Era::between(V0_2_1, V0_7_1),
            "AES-256-GCM, nonce field partly unauthenticated",
        ),
        (SealedLayout::Object, SealedWith::Aes256Gcm) => (
            Family::SealedObjects,
            Era::since(Release::CURRENT),
            "AES-256-GCM, whole nonce field authenticated",
        ),
        (SealedLayout::Object, SealedWith::Nothing) => (Family::SealedObjects, Era::since(V0_2_1), "not encrypted"),
        (SealedLayout::Object, _) => (Family::SealedObjects, Era::since(V0_1_0), "XChaCha20-Poly1305"),
        (SealedLayout::UnboundStream, SealedWith::XChaCha20Poly1305) => (
            Family::Streams,
            Era::between(V0_1_0, V0_6_3),
            "chunks not bound to their stream",
        ),
        (SealedLayout::UnboundStream, _) => (
            Family::Streams,
            Era::between(V0_2_1, V0_6_3),
            "chunks not bound to their stream",
        ),
        (_, SealedWith::Aes256GcmLooseNonce) => (
            Family::Streams,
            Era::between(V0_7_0, V0_7_1),
            "bound chunks, AES-256-GCM nonce field partly unauthenticated",
        ),
        (_, SealedWith::Aes256Gcm) => (
            Family::Streams,
            Era::since(Release::CURRENT),
            "bound chunks, AES-256-GCM",
        ),
        (_, _) => (Family::Streams, Era::since(V0_7_0), "bound chunks"),
    }
}

/// What a key is, for the ones this crate keeps records at.
pub(super) enum Kind<'a> {
    Transaction,
    Update,
    UpdateLock,
    SetAside,
    Replaced,
    WriteAhead,
    HashedIndexEntry,
    RewriteRecord,
    SnapshotLease,
    UnreadableLease,
    BackupManifest,
    LsmManifest,
    CreationAtHash,
    Schema { prefix: &'a str },
    Tombstone { prefix: &'a str, is_shared: bool },
    ExpiryMark { prefix: &'a str },
    RestoreProgress { prefix: &'a str },
    HistoryVersion { prefix: &'a str, version: &'a str },
    HistoryDate { prefix: &'a str, version: &'a str },
}

impl<'a> Kind<'a> {
    pub(super) fn of(key: &'a str) -> Option<Self> {
        if let Some(own) = OWN_PREFIXES.into_iter().find(|own| key.starts_with(own)) {
            return match own {
                // It holds copies of a collection's records, which belong to the
                // backup and not to a collection of this bucket.
                BACKUPS_PREFIX => key.ends_with(".manifest.json").then_some(Kind::BackupManifest),
                UPDATE_LOCKS_PREFIX => Some(Kind::UpdateLock),
                UPDATE_SET_ASIDE_PREFIX => Some(Kind::SetAside),
                UPDATE_REPLACED_PREFIX => Some(Kind::Replaced),
                UPDATE_PREFIX => Some(Kind::Update),
                TXN_PREFIX => Some(Kind::Transaction),
                WAL_PREFIX => Some(Kind::WriteAhead),
                SNAPSHOTS_PREFIX => Some(Kind::SnapshotLease),
                snapshot::UNREADABLE_PREFIX => Some(Kind::UnreadableLease),
                REENCRYPTED_PREFIX => Some(Kind::RewriteRecord),
                _ => None,
            };
        }
        if key.contains("/.h1/") || key.contains("/.h1-") {
            return Some(Kind::HashedIndexEntry);
        }
        if key.contains("/.rewrites/") {
            return Some(Kind::RewriteRecord);
        }
        if let Some(prefix) = key.strip_suffix("/.schema.json") {
            return Some(Kind::Schema { prefix });
        }
        if let Some(prefix) = key.strip_suffix("/.restore.json") {
            return Some(Kind::RestoreProgress { prefix });
        }
        if key.ends_with("/MANIFEST.json") {
            return Some(Kind::LsmManifest);
        }
        if let Some((prefix, _name)) = key.split_once("/.deleted/") {
            let is_shared = matches!(parse_key(key), Some((_, Place::Shared { .. })));
            return Some(Kind::Tombstone { prefix, is_shared });
        }
        if let Some((prefix, _name)) = key.split_once("/.expiry-at/") {
            return Some(Kind::ExpiryMark { prefix });
        }
        // A deadline is an `ExpiryMark` at either key.
        if HashedTimes::of(key).is_some() {
            return Some(Kind::CreationAtHash);
        }
        let (prefix, rest) = key.split_once("/.history/")?;
        Some(match dated_version(rest) {
            Some(version) => Kind::HistoryDate { prefix, version },
            None => Kind::HistoryVersion {
                prefix,
                version: rest.strip_suffix(".json")?,
            },
        })
    }
}

/// A record that says when something was, for [`crate::clock_skew::repair`].
#[derive(Debug, Clone, Copy)]
pub(crate) enum Dated<'a> {
    Archived { prefix: &'a str },
    Tombstone { is_shared: bool },
    Creation { whose: Whose<'a> },
    Deadline { prefix: &'a str, whose: Whose<'a> },
    Lease,
}

impl<'a> Dated<'a> {
    /// `None` for any other key, those of what a backup holds included.
    pub(crate) fn of(key: &'a str) -> Option<Self> {
        match Kind::of(key) {
            Some(Kind::HistoryDate { prefix, .. }) => Some(Dated::Archived { prefix }),
            Some(Kind::Tombstone { is_shared, .. }) => Some(Dated::Tombstone { is_shared }),
            Some(Kind::ExpiryMark { prefix }) => {
                let whose = recorded(key, &format!("{prefix}/.expiry-at/"))?;
                Some(Dated::Deadline { prefix, whose })
            }
            Some(Kind::SnapshotLease) => Some(Dated::Lease),
            Some(Kind::CreationAtHash) | None => {
                if OWN_PREFIXES.into_iter().any(|own| key.starts_with(own)) {
                    return None;
                }
                let (prefix, _) = key.split_once("/.created/")?;
                let whose = recorded(key, &format!("{prefix}/.created/"))?;
                Some(Dated::Creation { whose })
            }
            Some(_) => None,
        }
    }
}
