//! [`Backend`] over a single `redb` file — `LocalParams { engine: Redb,
//! .. }`. Real ACID transactions from an embedded engine instead of
//! [`crate::local::files`]'s hand-rolled `flock` + version-counter sidecar:
//! `put_cas` is a real compare-and-swap inside one write transaction, not
//! two separate file operations racing each other under a lock.
//!
//! One table, `(key: &str) -> (version: u64, body: &[u8])`, at
//! `{bucket}/s3db.redb`. `list_prefix` is a native B-tree range scan, not a
//! recursive `read_dir` walk — ordered by construction, and it never has to
//! skip bookkeeping sidecars because there are none: the version lives
//! alongside the body in the same row, not a second file.
//!
//! A second table holds one number: the highest version any delete has
//! removed, committed with the delete itself. A key created later starts
//! above it, so an etag never comes back (see [`super::next_version`]). An
//! older version opens the same file and simply doesn't look at that table.
//!
//! `redb::Database` is safe to share across threads but its own operations
//! are synchronous — every method here runs its actual redb call inside
//! [`tokio::task::spawn_blocking`] so a contended write transaction (redb
//! serializes its own writers internally) stalls a blocking-pool thread,
//! never the async runtime.
//!
//! Several processes may have the same directory open and all of them write,
//! one write transaction at a time — see [`super::shared_database`].
//! A write whose process was killed before it returned may still come up, whole,
//! with the next write of another one.
//!
//! Also implements [`AtomicBackend`]: a real write transaction can commit
//! several keys — updates included, not just creates — as one all-or-
//! nothing unit, which is exactly the guarantee [`crate::txn::run`] can
//! only approximate over S3-like backends with a durable record and crash
//! recovery. See that trait's module doc for why no other backend here
//! implements it.
//!
//! And [`RangeBackend`]: `list_prefix` above is already a native scan for
//! prefix matches, and `range` extends the same B-tree traversal to an
//! arbitrary `[start, end)` bound — the primitive
//! [`crate::index::SecondaryIndex::resolve_range`] uses.

mod migration;

use super::shared_database::SharedDatabase;
use super::{DB_FILENAME, MAX_VERSION, clock_version, files, next_version};
use crate::atomic::{AtomicBackend, BatchOp, BatchOutcome};
use crate::backend::{Backend, Cas, DeleteOutcome, at_second_key, permanent, second_key_of};
use crate::config::LocalParams;
#[cfg(feature = "streaming")]
use crate::download::Download;
use crate::durable_dir;
use crate::error::ErrorKind;
use crate::range::RangeBackend;
use anyhow::{Context, Result};
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, Table, TableDefinition};
#[cfg(feature = "streaming")]
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::OnceCell;

const TABLE: TableDefinition<&str, (u64, &[u8])> = TableDefinition::new("s3db");
const FLOOR_TABLE: TableDefinition<(), u64> = TableDefinition::new("s3db_etag_floor");

/// The page cache of a database opened to be filled. Its transaction is as big as the
/// bucket, and what doesn't fit here is written out before the commit: with `redb`'s own
/// default, 1 GiB, that is how much memory a migration could take.
const MIGRATION_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Whether opening a database that holds nothing yet may ignore what the
/// `files` engine left in the directory: only the migration off it may.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FilesData {
    Refuse,
    Migrating,
}

fn refusal(root: &std::path::Path) -> anyhow::Error {
    ErrorKind::Config.tag(permanent(anyhow::anyhow!(
        "{} holds `files` engine data and no `redb` data: opening it with engine = \"redb\" would show an empty \
         bucket. Migrate it with s3db-local-migrate, or set engine = \"files\"",
        root.display()
    )))
}

/// The version the next write of `key` gets. A row can have one above [`MAX_VERSION`] from
/// a damaged counter of the `files` engine: the version before the damage was one of the
/// clock's, or of the floor's.
fn version_after(table: &Table<&str, (u64, &[u8])>, floor: &Table<(), u64>, key: &str) -> Result<u64> {
    let current = table.get(key).context("reading from redb")?.map(|row| row.value().0);
    match current.filter(|version| *version <= MAX_VERSION) {
        Some(version) => next_version(version),
        None => next_version(read_floor(floor)?),
    }
}

/// The clock stands in for a floor above [`MAX_VERSION`], as the delete of a row with such a
/// version left it: nothing could be created any more.
fn read_floor(floor: &Table<(), u64>) -> Result<u64> {
    let recorded = recorded_floor(floor)?;
    Ok(if recorded <= MAX_VERSION {
        recorded
    } else {
        clock_version()
    })
}

fn recorded_floor(floor: &Table<(), u64>) -> Result<u64> {
    Ok(floor
        .get(())
        .context("reading the redb etag floor")?
        .map_or(0, |row| row.value()))
}

fn raise_floor(floor: &mut Table<(), u64>, version: u64) -> Result<()> {
    // What the version was before the damage can't be told, only that the clock is above it.
    let version = if version <= MAX_VERSION {
        version
    } else {
        clock_version()
    };
    let raised = version.max(read_floor(floor)?);
    if raised != recorded_floor(floor)? {
        floor.insert((), raised).context("writing the redb etag floor")?;
    }
    Ok(())
}

/// Every removal goes through here, so none can skip the floor. A missing
/// key isn't an error: "this key is gone" is the outcome either way.
fn remove_row(table: &mut Table<&str, (u64, &[u8])>, floor: &mut Table<(), u64>, key: &str) -> Result<()> {
    let removed = table
        .remove(key)
        .context("removing from redb")?
        .map(|row| row.value().0);
    match removed {
        Some(version) => raise_floor(floor, version),
        None => Ok(()),
    }
}

/// Creates `dir` for good, owner-only on unix — same reasoning as
/// [`crate::local::files`] applies per key-directory there: object *keys*
/// describe what a deployment holds (`repos/acme/private-thing`), and the
/// default `0755` hands that map to every account on the machine. Applies
/// only to the directory this driver creates; one that already exists
/// keeps whatever mode it was made with.
fn create_dir_private(dir: &std::path::Path) -> std::io::Result<()> {
    durable_dir::create_dir(dir, &super::owner_only())
}

/// [`SharedDatabase::create`] writes a new file with whatever the process
/// umask leaves it (typically `0644`, world-readable) -- every row's body
/// is sealed regardless, but a key name is not nothing either, so this
/// closes the one part of a fresh local bucket that was readable without
/// the passphrase, same as [`create_dir_private`] does for the directory.
/// Harmless against a file that already existed under some other mode —
/// chmod is idempotent, and this runs once per process, the first time
/// [`RedbBackend::database`] opens it.
fn restrict_to_owner(path: &std::path::Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// Whether anything was ever committed to `db`'s object table.
pub(super) fn has_table(db: &impl ReadableDatabase) -> Result<bool> {
    let read_txn = db.begin_read().context("beginning redb read transaction")?;
    match read_txn.open_table(TABLE) {
        Ok(_) => Ok(true),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(false),
        Err(e) => Err(e).context("opening redb table"),
    }
}

#[derive(Debug)]
pub struct RedbBackend {
    /// Directory holding `s3db.redb` — kept rather than the open `Database`
    /// itself so construction stays synchronous and infallible, deferring
    /// the real filesystem work to first use: opening a redb file is a
    /// blocking call, not an async one, but the "don't fail at
    /// construction" principle is the same as every other driver's `new()`.
    root: PathBuf,
    db: OnceCell<Opened>,
}

#[derive(Debug)]
struct Opened {
    db: Arc<SharedDatabase>,
    /// Whether the file system syncs directories. Where it doesn't, the name of the database
    /// may never have got to disk, and no commit can be confirmed. Reading it is fine.
    takes_writes: bool,
}

impl RedbBackend {
    pub fn new(cfg: &LocalParams) -> Self {
        RedbBackend {
            root: PathBuf::from(&cfg.bucket),
            db: OnceCell::new(),
        }
    }

    async fn database(&self) -> Result<&Arc<SharedDatabase>> {
        Ok(&self.open(FilesData::Refuse).await?.db)
    }

    /// [`Self::database`], to write to it.
    async fn writable_database(&self) -> Result<&Arc<SharedDatabase>> {
        self.open_to_write(FilesData::Refuse).await
    }

    async fn open_to_write(&self, files_data: FilesData) -> Result<&Arc<SharedDatabase>> {
        let opened = self.open(files_data).await?;
        if opened.takes_writes {
            Ok(&opened.db)
        } else {
            Err(durable_dir::refusal(&self.root))
        }
    }

    async fn open(&self, files_data: FilesData) -> Result<&Opened> {
        self.db
            .get_or_try_init(|| async {
                let root = self.root.clone();
                tokio::task::spawn_blocking(move || {
                    let path = root.join(DB_FILENAME);
                    let is_missing = || std::fs::metadata(&path).map_or(true, |found| found.len() == 0);
                    let syncs = durable_dir::require_sync(&root);
                    let takes_writes = syncs.is_ok();
                    // Before creating anything: the next attempt would take it for one that
                    // was there.
                    if is_missing() {
                        syncs?;
                    }
                    create_dir_private(&root).with_context(|| format!("creating {}", root.display()))?;
                    let refuses = files_data == FilesData::Refuse;
                    // Before creating anything: the new file would make the
                    // `files` engine's side look migrated.
                    let missing = is_missing();
                    if refuses && missing && files::holds_data(&root)? {
                        return Err(refusal(&root));
                    }
                    // `SharedDatabase::create` opens the file if it's already a
                    // valid redb database, and initializes a fresh one if
                    // it's missing or empty -- there's no separate
                    // "does this already exist" branch to write here.
                    let cache = (files_data == FilesData::Migrating).then_some(MIGRATION_CACHE_BYTES);
                    let db =
                        SharedDatabase::create(&path, cache).with_context(|| format!("opening {}", path.display()))?;
                    restrict_to_owner(&path)
                        .with_context(|| format!("restricting permissions on {}", path.display()))?;
                    // Its commits only sync the file, not its name. One that was there may be
                    // of a process that died before it got here.
                    let synced = if missing {
                        durable_dir::sync_dir(&root)
                    } else {
                        durable_dir::sync_found(&root)
                    };
                    synced.with_context(|| format!("syncing {}", root.display()))?;
                    // A file left by a migration that never committed, or by
                    // a version that did create it over `files` data.
                    if refuses && !missing && !has_table(&*db)? && files::holds_data(&root)? {
                        return Err(refusal(&root));
                    }
                    Ok(Opened {
                        db: Arc::new(db),
                        takes_writes,
                    })
                })
                .await
                .context("redb open task panicked")?
            })
            .await
    }

    /// [`Self::bulk_load_with_etags`] for entries with no etag worth keeping:
    /// each gets a fresh one.
    ///
    /// Refuses to run against a table that already has rows in it, rather
    /// than silently merging — a migration target should be a fresh
    /// location, and a non-empty table here almost certainly means the
    /// caller pointed this at the wrong directory or ran the tool twice.
    pub async fn bulk_load_fresh(&self, entries: Vec<(String, Vec<u8>)>) -> Result<usize> {
        let entries = entries.into_iter().map(|(key, body)| (key, body, None)).collect();
        self.bulk_load_with_etags(entries, 0).await
    }

    /// Loads every `(key, body, etag)` into this database's table in one
    /// write transaction — the primitive behind `s3db-local-migrate` (see
    /// that binary): a bulk load is a one-time, offline operation, never a
    /// live [`Backend::put_cas`], so there's no CAS to honor.
    ///
    /// The etags do have to survive it: tombstones, `.history/` keys and
    /// update records name versions by etag, and `etag_floor` (see
    /// [`crate::FilesBackend::etag_floor`]) is what keeps the ones already
    /// deleted or lost from being issued again here. An entry without an etag gets a
    /// fresh one.
    ///
    /// Refuses a table that already has rows, like [`Self::bulk_load_fresh`].
    ///
    /// # Errors
    ///
    /// An etag this engine could not have issued (not a decimal `u64`), or
    /// any storage failure; nothing is loaded in either case.
    pub async fn bulk_load_with_etags(
        &self,
        entries: Vec<(String, Vec<u8>, Option<String>)>,
        etag_floor: u64,
    ) -> Result<usize> {
        let db = self.open_to_write(FilesData::Migrating).await?.clone();
        tokio::task::spawn_blocking(move || load(&db, etag_floor, entries.into_iter().map(Ok)))
            .await
            .context("redb bulk-load task panicked")?
    }
}

/// Fills an empty table in one write transaction, taking one entry at a time. An entry
/// that is an error ends it with nothing committed.
fn load(
    db: &SharedDatabase,
    etag_floor: u64,
    entries: impl Iterator<Item = Result<(String, Vec<u8>, Option<String>)>>,
) -> Result<usize> {
    let write_txn = db.begin_write().context("beginning redb write transaction")?;
    let mut inserted = 0;
    {
        let mut table = write_txn.open_table(TABLE).context("opening redb table")?;
        let existing = table.len().context("reading redb table size")?;
        if existing > 0 {
            crate::error::fail!(
                Conflict,
                "refusing to bulk-load: this redb table already has {existing} row(s) -- \
                 point the migration at a fresh location, or confirm this table is meant \
                 to be overwritten before deleting it yourself"
            );
        }
        let mut floor = write_txn.open_table(FLOOR_TABLE).context("opening redb floor table")?;
        raise_floor(&mut floor, etag_floor)?;
        for entry in entries {
            let (key, body, etag) = entry?;
            let version = match etag {
                Some(etag) => etag
                    .parse()
                    .with_context(|| format!("{key}: etag {etag:?} is not a version number"))?,
                None => version_after(&table, &floor, &key)?,
            };
            table
                .insert(key.as_str(), (version, body.as_slice()))
                .with_context(|| format!("writing {key}"))?;
            inserted += 1;
        }
    }
    write_txn.commit().context("committing bulk load")?;
    Ok(inserted)
}

/// Fails if what `key`, which has nothing, is for is at `second`, see
/// [`crate::backend::or_at_second_key`]. Every key fits here, but a bucket that was in the
/// `files` engine has them where that one put them.
fn refuse_at_second_key(
    table: &impl ReadableTable<&'static str, (u64, &'static [u8])>,
    key: &str,
    second: Option<&str>,
) -> Result<()> {
    if let Some(second) = second
        && table.get(second).context("reading from redb")?.is_some()
    {
        return Err(at_second_key(key, second));
    }
    Ok(())
}

#[async_trait::async_trait]
impl Backend for RedbBackend {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    /// A key is only text here.
    async fn hides_nested_keys(&self) -> Result<bool> {
        Ok(false)
    }

    fn as_atomic(&self) -> Option<&dyn crate::atomic::AtomicBackend> {
        Some(self)
    }

    fn as_range(&self) -> Option<&dyn crate::range::RangeBackend> {
        Some(self)
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        let db = self.database().await?.clone();
        let key = key.to_string();
        let second = second_key_of(&key);
        tokio::task::spawn_blocking(move || {
            let read_txn = db.begin_read().context("beginning redb read transaction")?;
            let table = match read_txn.open_table(TABLE) {
                Ok(table) => table,
                // No write has ever happened yet -- an empty bucket, not an
                // error; every other driver's `get` on a missing key
                // returns the same (empty bytes, no etag).
                Err(redb::TableError::TableDoesNotExist(_)) => return Ok((Vec::new(), None)),
                Err(e) => return Err(e).context("opening redb table"),
            };
            match table.get(key.as_str()).context("reading from redb")? {
                Some(guard) => {
                    let (version, body) = guard.value();
                    Ok((body.to_vec(), Some(version.to_string())))
                }
                None => {
                    refuse_at_second_key(&table, &key, second.as_deref())?;
                    Ok((Vec::new(), None))
                }
            }
        })
        .await
        .context("redb read task panicked")?
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        let db = self.database().await?.clone();
        let key = key.to_string();
        tokio::task::spawn_blocking(move || {
            let read_txn = db.begin_read().context("beginning redb read transaction")?;
            let table = match read_txn.open_table(TABLE) {
                Ok(table) => table,
                Err(redb::TableError::TableDoesNotExist(_)) => crate::error::fail!(NotFound, "{key} doesn't exist"),
                Err(e) => return Err(e).context("opening redb table"),
            };
            let Some(guard) = table.get(key.as_str()).context("reading from redb")? else {
                crate::error::fail!(NotFound, "{key} doesn't exist");
            };
            let (_, body) = guard.value();
            // Compared as `u64`: the range comes from a stored manifest or block index, and cast to `usize` first a
            // 32-bit target keeps only the low half, then answers with the wrong bytes or panics on the slice.
            let Some(end) = offset.checked_add(len).filter(|end| *end <= body.len() as u64) else {
                crate::error::fail!(
                    InvalidInput,
                    "{key}: {len} bytes at offset {offset} are past the end of its {} bytes",
                    body.len()
                );
            };
            // Both are at most `body.len()` here, so neither cast drops anything.
            Ok(body[offset as usize..end as usize].to_vec())
        })
        .await
        .context("redb range task panicked")?
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let db = self.writable_database().await?.clone();
        let key = key.to_string();
        let expected_etag = expected_etag.map(str::to_string);
        let second = second_key_of(&key).filter(|_| expected_etag.is_none());
        tokio::task::spawn_blocking(move || {
            let write_txn = db.begin_write().context("beginning redb write transaction")?;
            let outcome = {
                let mut table = write_txn.open_table(TABLE).context("opening redb table")?;
                let floor = write_txn.open_table(FLOOR_TABLE).context("opening redb floor table")?;
                let current_etag = table
                    .get(key.as_str())
                    .context("reading from redb")?
                    .map(|g| g.value().0.to_string());
                if expected_etag.as_deref() != current_etag.as_deref() {
                    Cas::Conflict
                } else {
                    refuse_at_second_key(&table, &key, second.as_deref())?;
                    let next = version_after(&table, &floor, &key)?;
                    table
                        .insert(key.as_str(), (next, body.as_slice()))
                        .context("writing to redb")?;
                    Cas::Ok
                }
            };
            // A conflict must not commit the transaction at all -- `abort`
            // is the explicit way to say "discard whatever this
            // transaction staged," same principle as the files backend
            // never renaming its temp file into place on a losing CAS.
            match outcome {
                Cas::Ok => write_txn.commit().context("committing redb write")?,
                Cas::Conflict => write_txn.abort().context("aborting redb write")?,
            }
            Ok(outcome)
        })
        .await
        .context("redb write task panicked")?
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        let db = self.writable_database().await?.clone();
        let key = key.to_string();
        let key_for_log = key.clone();
        let result = tokio::task::spawn_blocking(move || -> Result<()> {
            let write_txn = db.begin_write().context("beginning redb write transaction")?;
            {
                let mut table = write_txn.open_table(TABLE).context("opening redb table")?;
                let mut floor = write_txn.open_table(FLOOR_TABLE).context("opening redb floor table")?;
                remove_row(&mut table, &mut floor, &key)?;
            }
            write_txn.commit().context("committing redb delete")?;
            Ok(())
        })
        .await
        .context("redb delete task panicked")?;
        match result {
            Ok(()) => Ok(DeleteOutcome {
                attempted: 1,
                confirmed: 1,
            }),
            Err(e) => {
                tracing::warn!(target: "s3db::local::redb", key = %crate::redact::key(&key_for_log), cause = %crate::redact::cause(e.as_ref()), "couldn't delete key");
                Ok(DeleteOutcome {
                    attempted: 1,
                    confirmed: 0,
                })
            }
        }
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        let db = self.writable_database().await?.clone();
        let key = key.to_string();
        let expected_etag = expected_etag.to_string();
        tokio::task::spawn_blocking(move || {
            let write_txn = db.begin_write().context("beginning redb write transaction")?;
            let outcome = {
                let mut table = write_txn.open_table(TABLE).context("opening redb table")?;
                let current_version = table
                    .get(key.as_str())
                    .context("reading from redb")?
                    .map(|g| g.value().0);
                if current_version.map(|v| v.to_string()).as_deref() == Some(expected_etag.as_str()) {
                    let mut floor = write_txn.open_table(FLOOR_TABLE).context("opening redb floor table")?;
                    remove_row(&mut table, &mut floor, &key)?;
                    Cas::Ok
                } else {
                    Cas::Conflict
                }
            };
            match outcome {
                Cas::Ok => write_txn.commit().context("committing redb delete")?,
                Cas::Conflict => write_txn.abort().context("aborting redb delete")?,
            }
            Ok(outcome)
        })
        .await
        .context("redb delete task panicked")?
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        if keys.is_empty() {
            return Ok(DeleteOutcome::default());
        }
        let db = self.writable_database().await?.clone();
        let attempted = keys.len();
        let keys = keys.to_vec();
        // Unlike every other driver, this doesn't need to chunk at a
        // provider-side batch limit: one redb write transaction can remove
        // any number of keys, so the whole batch commits (or, on an error,
        // fails) as a single real transaction -- strictly stronger than the
        // "best-effort, per-key" contract this method documents elsewhere.
        let result = tokio::task::spawn_blocking(move || -> Result<usize> {
            let write_txn = db.begin_write().context("beginning redb write transaction")?;
            let mut confirmed = 0;
            {
                let mut table = write_txn.open_table(TABLE).context("opening redb table")?;
                let mut floor = write_txn.open_table(FLOOR_TABLE).context("opening redb floor table")?;
                for key in &keys {
                    remove_row(&mut table, &mut floor, key)?;
                    confirmed += 1;
                }
            }
            write_txn.commit().context("committing redb delete")?;
            Ok(confirmed)
        })
        .await
        .context("redb delete task panicked")?;
        match result {
            Ok(confirmed) => Ok(DeleteOutcome { attempted, confirmed }),
            Err(e) => {
                tracing::warn!(target: "s3db::local::redb", attempted, cause = %crate::redact::cause(e.as_ref()), "couldn't delete a batch of keys");
                Ok(DeleteOutcome {
                    attempted,
                    confirmed: 0,
                })
            }
        }
    }

    /// The one engine where a cursor is native: keys live in a B-tree, so
    /// `range(after..)` starts the scan at the page boundary instead of
    /// walking to it, and the scan stops as soon as the page is full.
    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<crate::backend::ListPage> {
        let db = self.database().await?.clone();
        let prefix = prefix.to_string();
        let after = after.map(str::to_string);
        tokio::task::spawn_blocking(move || {
            let read_txn = db.begin_read().context("beginning redb read transaction")?;
            let table = match read_txn.open_table(TABLE) {
                Ok(table) => table,
                Err(redb::TableError::TableDoesNotExist(_)) => return Ok(crate::backend::ListPage::default()),
                Err(e) => return Err(e).context("opening redb table"),
            };
            // Start at whichever is later: the prefix itself, or just past
            // the cursor. `after` is exclusive, and redb's range start is
            // inclusive, so the cursor key is skipped explicitly below
            // rather than by constructing a successor key.
            let start = match &after {
                Some(after) if after.as_str() > prefix.as_str() => after.as_str(),
                _ => prefix.as_str(),
            };
            let mut entries = Vec::new();
            let mut next_after = None;
            for entry in table.range(start..).context("scanning redb")? {
                let (key, value) = entry.context("reading redb range entry")?;
                let key = key.value();
                if !key.starts_with(prefix.as_str()) {
                    break;
                }
                if after.as_deref().is_some_and(|after| key <= after) {
                    continue;
                }
                if entries.len() == limit {
                    // One entry past the page: proof that more remain,
                    // without fetching another page to find out.
                    next_after = entries.last().map(|(key, _): &(String, u64)| key.clone());
                    break;
                }
                let (_, body) = value.value();
                entries.push((key.to_string(), body.len() as u64));
            }
            Ok(crate::backend::ListPage { entries, next_after })
        })
        .await
        .context("redb page task panicked")?
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let db = self.database().await?.clone();
        let prefix = prefix.to_string();
        tokio::task::spawn_blocking(move || {
            let read_txn = db.begin_read().context("beginning redb read transaction")?;
            let table = match read_txn.open_table(TABLE) {
                Ok(table) => table,
                Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
                Err(e) => return Err(e).context("opening redb table"),
            };
            let mut out = Vec::new();
            // Every key sharing `prefix` forms one contiguous run in
            // lexicographic order (the first byte where two keys differ
            // either falls inside the prefix, ruling one of them out
            // entirely, or falls after it) -- so `range(prefix..)` plus
            // "stop at the first non-matching key" visits exactly the
            // matching keys and nothing past them, no full-table scan.
            for entry in table.range(prefix.as_str()..).context("scanning redb")? {
                let (key, value) = entry.context("reading redb range entry")?;
                let key = key.value();
                if !key.starts_with(prefix.as_str()) {
                    break;
                }
                let (_, body) = value.value();
                out.push((key.to_string(), body.len() as u64));
            }
            Ok(out)
        })
        .await
        .context("redb range task panicked")?
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        // No chunked write path into redb -- the whole object is buffered
        // in memory once here, unlike the files backend's bounded-memory
        // copy. Acceptable for what this mode is for (see the crate's
        // local-mode design doc): a caller that genuinely needs bounded
        // memory for very large blobs on `Local` should stay on the
        // `Files` engine.
        let body = tokio::fs::read(source)
            .await
            .with_context(|| format!("reading {}", source.display()))?;
        let db = self.writable_database().await?.clone();
        let key = key.to_string();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let write_txn = db.begin_write().context("beginning redb write transaction")?;
            {
                let mut table = write_txn.open_table(TABLE).context("opening redb table")?;
                // `put_stream` has no CAS variant (see the trait doc) --
                // same unconditional bump-and-overwrite the files backend
                // does for it.
                let floor = write_txn.open_table(FLOOR_TABLE).context("opening redb floor table")?;
                let next = version_after(&table, &floor, &key)?;
                table
                    .insert(key.as_str(), (next, body.as_slice()))
                    .context("writing to redb")?;
            }
            write_txn.commit().context("committing redb write")?;
            Ok(())
        })
        .await
        .context("redb write task panicked")?
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        let (body, etag) = self.get(key).await?;
        if etag.is_none() {
            crate::error::fail!(NotFound, "{key} doesn't exist in local storage");
        }
        let writing = || format!("writing {}", dest.display());
        let download = Download::begin(dest, None).await.with_context(writing)?;
        let mut file = download.file().with_context(writing)?;
        tokio::task::spawn_blocking(move || std::io::Write::write_all(&mut file, &body))
            .await
            .context("redb download task panicked")?
            .with_context(writing)?;
        download.finish().with_context(writing)
    }

    /// Buffers the whole object, for the reason given in [`Self::put_stream`].
    #[cfg(feature = "streaming")]
    async fn get_stream_to(&self, key: &str, dest: &mut (dyn tokio::io::AsyncWrite + Send + Unpin)) -> Result<()> {
        use tokio::io::AsyncWriteExt;
        let (body, etag) = self.get(key).await?;
        if etag.is_none() {
            crate::error::fail!(NotFound, "{key} doesn't exist in local storage");
        }
        dest.write_all(&body)
            .await
            .with_context(|| format!("passing on the body of {key}"))?;
        dest.flush()
            .await
            .with_context(|| format!("passing on the body of {key}"))
    }
}

#[async_trait::async_trait]
impl AtomicBackend for RedbBackend {
    /// Two passes inside one write transaction: first every `Put`'s
    /// condition is checked against the table as it stands *before this
    /// batch touched anything*, and only if every single one holds does the
    /// second pass actually write. A condition that fails aborts the whole
    /// transaction — nothing from this batch lands, including `Put`s whose
    /// own condition did hold and every `Delete`, exactly the "all or
    /// nothing" [`AtomicBackend`] promises.
    async fn commit_batch(&self, ops: Vec<BatchOp>) -> Result<BatchOutcome> {
        let db = self.writable_database().await?.clone();
        tokio::task::spawn_blocking(move || -> Result<BatchOutcome> {
            let write_txn = db.begin_write().context("beginning redb write transaction")?;
            let outcome = {
                let mut table = write_txn.open_table(TABLE).context("opening redb table")?;
                let mut conflict = false;
                for op in &ops {
                    if let BatchOp::Put { key, expected_etag, .. } = op {
                        let current_etag = table
                            .get(key.as_str())
                            .context("reading from redb")?
                            .map(|g| g.value().0.to_string());
                        if expected_etag.as_deref() != current_etag.as_deref() {
                            conflict = true;
                            break;
                        }
                    }
                }
                if conflict {
                    BatchOutcome::Conflict
                } else {
                    let mut floor = write_txn.open_table(FLOOR_TABLE).context("opening redb floor table")?;
                    for op in &ops {
                        match op {
                            BatchOp::Put { key, body, .. } => {
                                // Re-reading the version here (rather than
                                // reusing the check above) is what makes a
                                // `Put` a real read-modify-write and not
                                // just a validated blind write -- the two
                                // happen in the same transaction either
                                // way, so there's no window for it to have
                                // changed between them.
                                let next = version_after(&table, &floor, key)?;
                                table
                                    .insert(key.as_str(), (next, body.as_slice()))
                                    .with_context(|| format!("writing {key}"))?;
                            }
                            BatchOp::Delete { key } => {
                                remove_row(&mut table, &mut floor, key).with_context(|| format!("removing {key}"))?;
                            }
                        }
                    }
                    BatchOutcome::Applied
                }
            };
            match outcome {
                BatchOutcome::Applied => write_txn.commit().context("committing redb batch")?,
                BatchOutcome::Conflict => write_txn.abort().context("aborting redb batch")?,
            }
            Ok(outcome)
        })
        .await
        .context("redb batch task panicked")?
    }
}

#[async_trait::async_trait]
impl RangeBackend for RedbBackend {
    /// `[start_key, end_key)` maps directly onto redb's own
    /// `RangeBounds<&str>` — no big-endian/bias encoding tricks needed the
    /// way an S3-backed range query would (see `docs/s3db-fulldb-roadmap.md`):
    /// redb's B-tree already orders keys by their raw bytes, so a caller's
    /// own sortable string (a zero-padded id, an ISO-8601 timestamp) just
    /// works.
    async fn range(&self, start_key: &str, end_key: &str) -> Result<Vec<(String, Vec<u8>)>> {
        let db = self.database().await?.clone();
        let (start, end) = (start_key.to_string(), end_key.to_string());
        tokio::task::spawn_blocking(move || {
            let read_txn = db.begin_read().context("beginning redb read transaction")?;
            let table = match read_txn.open_table(TABLE) {
                Ok(table) => table,
                Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
                Err(e) => return Err(e).context("opening redb table"),
            };
            let mut out = Vec::new();
            for entry in table.range(start.as_str()..end.as_str()).context("scanning redb")? {
                let (key, value) = entry.context("reading redb range entry")?;
                let (_, body) = value.value();
                out.push((key.value().to_string(), body.to_vec()));
            }
            Ok(out)
        })
        .await
        .context("redb range task panicked")?
    }
}
