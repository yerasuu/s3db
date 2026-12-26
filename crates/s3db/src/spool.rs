//! Local durability for a single [`Backend::put_cas`] call: the record of
//! intent lives in a local `redb` file, committed (`fsync`'d by redb's own
//! transaction) *before* the remote attempt, and cleared only once that
//! attempt returns `Ok`. A crash anywhere between "intent recorded" and
//! "cleared" leaves the write on local disk for [`SpooledBackend::recover_pending`]
//! to finish, instead of losing it silently.
//!
//! [`SpooledBackend::recover_pending`] replays the *exact* original
//! `(key, expected_etag, body)` as a compare-and-swap, after checking whether
//! the key already holds that exact body (then the write landed and only its
//! record is left to clear). A replay that comes back `Cas::Conflict` means
//! the key has moved past `expected_etag`: this write landed and was then
//! overwritten, or another writer won the race under the usual CAS rules.
//! Either way there's nothing left to redo, so both `Ok` and `Conflict` clear
//! the intent, the latter with a warning in the log. A write queued earlier isn't
//! such a winner, see below. An `Err` leaves it for the next sweep, also one that retrying
//! alone won't fix (a `403`, say), which is logged as a warning: credentials or a
//! clock can be put right, and the write is still owed then.
//!
//! A queued creation never replaces anything. If its key has another value by then, whoever
//! put it there, the creation is set aside like a write that the store can never hold (see
//! below), with a warning. So a unique index claim that was delivered stays with whoever
//! has it, also if another process queued one for the same value. Of several creations
//! queued for one key, the first to be delivered stays. One that is set aside may even have
//! landed and been replaced since, so look at what the key has before using it.
//!
//! Of several updates left queued for one key, the last one asked for is the one that
//! stays, whichever process queued each and whichever sweeps first. They usually expect the
//! same etag, since none of their callers saw another land, so once one is delivered the
//! others would conflict. One queued later goes over it instead, and one queued earlier is
//! dropped. For this:
//!
//! - Every write gets a number from a counter in the `order` directory of the spool, which
//!   all the processes that share it take turns to raise. No clock has a say. It costs one
//!   more `fsync` per write.
//! - A write that stays queued also leaves a line in that directory, in a file for its key:
//!   its number, the etag it expected and the SHA-256 of its body, as nobody can look into
//!   the queue of a running process. A sweep goes by it to tell what an earlier write left
//!   from what anybody else stored, over which nothing queued ever goes. The files of keys
//!   with nothing queued go with the first sweep that finds no other queue in the directory.
//! - A conflict is left for a later sweep while there are spool files too new to be looked
//!   into (see below): one may hold the write that explains it.
//! - Writes queued by earlier versions have no number. They count as older than any that
//!   has one. Which of two of them for one key came first can't be known: the one that is
//!   delivered first stays, as before.
//!
//! Don't delete the `order` directory while anything is queued. If the counter is ever
//! damaged, writes fail with an error that says so instead of being queued out of order.
//!
//! Another exception is a write that the store can never hold, such as one to a key
//! too long for S3, or one that the server rejects for its shape (RustFS and MinIO
//! take at most 255 bytes between slashes), or one to a key that is a directory of
//! others in the `files` engine, which never removes one. `put_cas` returns the error and
//! doesn't queue it. One found in the queue, left there by an earlier version or
//! by a process that died before it had the answer, is set aside: a sweep moves it
//! to a file of its own in the `rejected` directory of the spool, logs that file as
//! a warning and counts it in [`RecoveryReport::set_aside`]. No sweep looks at that
//! file again and nothing deletes it; sweeps only delete there a
//! `.s3db-rejected-*.tmp` that a process which died left half written. It is JSON,
//! with the `key`, the `expected_etag` (`null` for a creation) and the `body` in
//! base64, exactly as `put_cas` was given them, and on `s3`/`r2` a `store` that says
//! whose write it is; a sealed body only opens under that same key
//! ([`crate::Cipher::open`]).
//! After a key rotation, [`crate::key_rotation::reencrypt`] seals the body again
//! under the new data key, and [`crate::key_rotation::forget_key`] refuses while a
//! file still needs the old one, while a write is queued, or while a file of the queue
//! can't be looked into. Both only see the spool
//! that the backend they get answers with ([`Backend::as_spool`]). They go by what a
//! file of that directory holds, so it can be renamed. One that can't be read as a write
//! counts as unreadable if its name ends in `.json` or still has the 32 hexadecimal digits
//! it was given, or if it starts as a write does or has the name of its fields in it
//! (`"body"`, `"expected_etag"`), as a damaged one does; any other is left out with a
//! warning.
//! For a creation whose key was taken, compare it with the value that is there. Otherwise
//! store its value under another key, or call `put_cas` with it again if the server
//! takes the key by now, and then delete the file.
//!
//! A write below a key that the `files` engine has an object at (`a.json/b` with an
//! `a.json`), or that a transaction is writing, is refused too, but stays queued: it can
//! land once that object is deleted or the transaction undone. Not so if the caller stores
//! it at another key instead.
//!
//! A creation (`expected_etag = None`) isn't kept either once the store has
//! answered it with a conflict, even if [`crate::resilience::RetryBackend`]
//! reports an error because it couldn't read whose value was there. The key
//! existed, so the creation had landed or lost to another writer's, and
//! delivering it could only bring the key back after a deletion. The caller has
//! the error, and re-reads the key to know which it was. An update that ends the
//! same way stays queued: its replay conflicts unless its etag is still current.
//!
//! What keeps a replay from applying a write twice:
//!
//! - An intent is replayed only when nobody in this process owns it. A live
//!   `put_cas` claims its op id before recording the intent and releases it
//!   only after the intent is cleared or the call has returned (or was
//!   cancelled), and a sweep claims the same id before acting on it, then
//!   re-reads the intent under the claim. A sweep therefore never races the
//!   write it would be replaying: replaying an in-flight write lets the
//!   replay land first and hands the original caller a `Conflict` for its own
//!   landed write, which a read-modify-write retry loop then applies again.
//!   Another process's intents are only reachable once its file is adopted,
//!   which `redb`'s lock allows only after that process let go of it.
//! - When the remote call fails, `put_cas` reads the key back before
//!   returning: if it holds this call's exact body, the write landed (only
//!   the reply was lost), so the intent is cleared and the caller gets
//!   `Ok(Cas::Ok)` instead of an error that would leave the write queued.
//! - A [`Backend::delete`]/[`Backend::delete_many`] through this backend
//!   first drops every intent this instance still holds for those keys: the
//!   delete was issued after those writes returned, so replaying one later
//!   would undo it.
//! - A [`Backend::delete_cas`] holds every intent this instance has for the
//!   key while it runs and drops them only if the delete lands; on a
//!   `Conflict` or an error they stay queued, since nothing was superseded.
//!   The conditional delete itself is never spooled: replaying it later could
//!   match a key recreated under the same etag (identical bytes, where the
//!   etag is a content hash) and delete a newer value. An `Err` from it leaves
//!   its outcome to the caller, who re-reads.
//!
//! - A write or a delete of a key that the store confirms, through any backend that shares
//!   the spool directory, makes what was queued for that key before it too old: no sweep
//!   of any of them delivers it. Not so for what a process that died was sending, until a
//!   sweep has found it in its file, nor for a write that a sweep of another process is
//!   sending at that very moment.
//!
//! Not every write is spooled. A transaction ([`crate::txn`],
//! [`crate::txn_update`]) keeps its own record of what to finish or undo, and
//! its recovery may roll back a write that reported an error: replaying that
//! write afterwards would bring back half a transaction, or a lock nobody
//! holds. So its records, its locks, the keys [`crate::txn::run`] creates and
//! those [`crate::recover_stale_updates`] finishes leave no intent here; they
//! still get the read-back above. Neither does what [`crate::key_rotation::reencrypt`],
//! [`crate::compat::apply`], [`crate::migrate`], [`crate::backup`], a rebalance of a
//! [`crate::ShardedIndex`] and [`crate::ttl::expire_due`] write: running them again does what
//! is missing. Nor these, each of which would do harm to a caller who was told that it failed
//! and went on without it:
//!
//! - `.conf/encryption.json` and `.conf/index-hash.json`. A key rotation applied days later
//!   would leave the caller with a passphrase that no longer opens the bucket, and a late
//!   change of the index hash secret would hide the entries made since.
//! - A tombstone, or a deadline of [`crate::ttl`]: the next sweep would delete an entry that
//!   is there to stay.
//! - What [`crate::Blob::put`] writes. The parts may be gone as orphans by the time the
//!   manifest lands, in place of a blob that is whole.
//! - The lease, the manifest and the SSTables of an [LSM table](crate::lsm), whose rows stay
//!   in its log, and the lease of a [`crate::ReadSnapshot`]: nobody would hold those.
//!
//! What has a key of its own among these isn't queued whoever writes it: those two objects
//! under `.conf/`, what is under `.conf/backups/`, `.conf/snapshots/`, `/.deleted/`,
//! `/.expiry/` and `/.expiry-at/`, and any key that ends in `/.schema.json`, `/.restore.json`
//! or `/.shard-epoch.json`. That includes the entries of a [`crate::Collection`] made with
//! such a suffix. Up to v0.7.1 all of it was queued. A sweep that finds one of those keys drops
//! the write with a warning, without delivering it, and counts it in
//! [`RecoveryReport::resolved`]: whoever asked for it was told that it failed, or died before
//! having an answer. Three things to know about what those releases left:
//!
//! - One of them that shares the spool directory still delivers it.
//! - So does this one if a decorator over this backend renames keys (to add a prefix, say) in
//!   a way that hides what they are; what is written now through such a decorator isn't
//!   queued.
//! - The lease and the manifest of an LSM table, the parts and the manifest of a blob, and an
//!   entry that a migration or [`crate::run_update`] wrote have keys that any entry may have,
//!   so they are still delivered, though only where nothing has changed since. Run
//!   [`SpooledBackend::recover_pending`] before [`crate::Blob::sweep_all_orphan_parts`] and
//!   before [`crate::migrate::abandon_migration`] the first time.
//!
//! - A creation whose value the key's history already holds is not replayed: the
//!   write landed, its reply was lost, and the value was overwritten or deleted
//!   since. [`crate::Collection`] archives a value before replacing or deleting it,
//!   under the etag it had, and on `s3`/`r2` that etag is the MD5 of the body. Every
//!   sealed body has a nonce of its own, so no other write leaves that version. If
//!   the history can't be read for a reason that may pass, the creation stays
//!   queued.
//!
//! **Known limit, left for 0.9.0**: a queued creation can bring back a key that was deleted
//! from another machine, or through another spool directory, because the store looks the
//! same as if the creation had never arrived. Where that matters, share one spool directory,
//! or don't put the spool under what creates those keys.
//!
//! In detail, what it can't rule out, if whoever deletes the key doesn't share the spool directory: a
//! creation whose outcome stayed unknown (every attempt
//! at the remote call failed without an answer and so did the read-back, or the
//! process died or the call was cancelled mid-request) that did land, and whose
//! key another process deleted before the next sweep without leaving that version
//! behind. It looks the same as one that never reached the store and is still
//! owed, so it stays queued, and its replay finds the key absent and creates it
//! again. That is the case of:
//!
//! - a key that no `Collection` deletes: an index claim, a
//!   [`crate::collection::Singleton`], a direct [`Backend::delete`];
//! - [`crate::Collection::delete_without_archive`], and an expiry that isn't `soft`;
//! - an entry that [`crate::key_rotation::reencrypt`] or [`crate::migrate`] stored
//!   again before the delete, under another etag;
//! - a version already removed, by [`crate::GcConfig::history_max_age`] or
//!   [`crate::Collection::forget_history_version`]: keep history for longer than
//!   writes stay queued;
//! - a store whose etags aren't the MD5 of the body, as S3 with SSE-KMS or SSE-C;
//! - a collection whose suffix is neither `.json` nor starts with `/.`.
//!
//! Nor does it tell when a creation never landed because somebody else's got there
//! first, if that value was deleted by the time of the sweep: the replay creates
//! the key. A tombstone can't settle it. Its time is from the clock of whoever
//! deleted, and one from just before the creation would pass for a later one, which
//! would lose a write that is owed.
//!
//! The other way round, a caller that stores the very bytes of a sealed value that
//! was already archived, through [`Backend::put_cas`] and not by sealing it again,
//! can have that creation dropped if it fails and is left to the queue. Every drop
//! for this reason is logged.
//!
//! An update has a narrower gap: a replay whose `expected_etag` is a version the
//! key returns to with the same etag (identical bytes on a content-hashed etag)
//! applies again, which takes a caller that stores bytes it didn't seal. And whoever got an
//! error has to count with the write landing later. If they retry it through a backend that
//! shares the directory, whichever lands first keeps the other out; a retry from anywhere
//! else may find the key taken by the replay, or be deleted and then replaced by it.
//!
//! Not run automatically: like [`crate::txn_update::recover_stale_updates`],
//! calling [`SpooledBackend::recover_pending`] at startup and periodically is the
//! embedding application's job — this crate has no scheduler of its own.
//!
//! One `redb` file per [`SpooledBackend`] instance, not one per directory:
//! `redb` locks its file exclusively, so a second opener — another backend in
//! the same process, a CLI run beside a server, two short-lived hook
//! processes — would fail every `put_cas` with "database already open" if
//! they shared one. Each instance names its own file on first write, and
//! [`SpooledBackend::recover_pending`] also adopts every sibling file nobody
//! holds open any more (a crashed or exited process's), replays it and
//! deletes it once empty.
//!
//! A sibling younger than a minute is not opened at all, since it may still be on
//! its way to being locked by its creator, and one somebody holds open is its
//! holder's to replay. A sweep can't tell what either holds, so it counts them in
//! [`RecoveryReport::skipped_files`]: run another one later.
//!
//! Damage stays contained: a file that can't be opened or an entry that can't
//! be decoded is logged, left where it is and counted as still pending, and
//! the sweep goes on. The writes in the other files are owed all the same.
//!
//! `s3`/`r2` backends may share a spool directory: each file is named after the
//! endpoint and bucket its writes are for, and only a backend for the same ones
//! adopts it. Writes left under an endpoint or bucket that the configuration no
//! longer names wait there until it does again.
//!
//! Otherwise the directory belongs to exactly one backend: recovery replays a
//! sibling's intents onto *this* instance's `inner`. That goes for a driver
//! from outside this crate, for an `s3`/`r2` one wrapped before it gets here,
//! and for files written before owners were named, which any backend adopts.

use crate::backend::{Backend, Cas, DeleteOutcome, ListPage};
use crate::bootstrap::ENCRYPTION_META_KEY;
use crate::collection::Collection;
use crate::durable_dir;
use crate::index_hash::INDEX_HASH_KEY;
use anyhow::{Context, Result};
use md5::{Digest, Md5};
use redb::{Database, DatabaseError, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};
use tokio::sync::{Notify, OnceCell};

mod order;
mod queued;
mod rejected;

use order::{Left, LeftOnDrop, Order};
pub(crate) use queued::{Counts, Queued};
pub(crate) use rejected::Rejected;

const TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("pending_writes");
const DB_EXTENSION: &str = "redb";

/// Whether `key` is of an object that a sweep must not write, because whoever asked for it was
/// told that it failed and goes on with what was there before: what the bucket's data is
/// opened with, and what this crate keeps about an operation.
///
/// By name, as the body is sealed. No entry can have such a key, since no part of a name
/// starts with a dot. The lease and the manifest of an LSM table and the manifest of a blob
/// aren't here because an entry can have theirs.
fn is_never_late(key: &str) -> bool {
    [ENCRYPTION_META_KEY, INDEX_HASH_KEY].contains(&key)
        || [".conf/backups/", ".conf/snapshots/"]
            .iter()
            .any(|area| key.starts_with(area))
        || ["/.schema.json", "/.restore.json", "/.shard-epoch.json"]
            .iter()
            .any(|state| key.ends_with(state))
        || ["/.deleted/", "/.expiry/", "/.expiry-at/"]
            .iter()
            .any(|records| key.contains(records))
}

/// A sibling file younger than this is left alone by recovery even when it
/// opens: `redb` creates the file before it takes the lock, so a brand-new
/// one may belong to an owner still between those two steps.
const MIN_ORPHAN_AGE: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PendingWrite {
    key: String,
    expected_etag: Option<String>,
    body: Vec<u8>,
    /// Higher than that of every write queued before it in the same directory, by any
    /// process. Zero if an earlier version queued it, which is before all of those.
    #[serde(default)]
    order: u64,
}

/// How many times a sweep looks again at a key that somebody else is writing.
const MAX_REDO_ATTEMPTS: u32 = 5;

/// Digits of [`random_op_id`].
const OP_ID_LEN: usize = 32;

fn random_op_id() -> Result<String> {
    let mut bytes = [0u8; OP_ID_LEN / 2];
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("generating spool op id: {e}"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// This instance's pending-write file, created under `root` on first use —
/// a directory root, same convention as [`crate::local::RedbBackend`], not a
/// `RedbBackend` itself: this holds write *intent*, never the data these
/// writes are destined for.
struct WriteSpool {
    root: PathBuf,
    /// The store the writes are for, when the backend can name it. It leads
    /// this instance's file name, and recovery leaves other owners' files be.
    owner: Option<String>,
    order: Order,
    own: OnceCell<(PathBuf, Arc<Database>)>,
    /// Op ids a task of this process is acting on, and the files it has adopted (see
    /// [`file_claim`]) — see [`Claim`]. A plain lock over a set: held only for one
    /// insert or remove, never across an `.await`.
    claimed: Mutex<HashSet<String>>,
    /// Woken whenever a [`Claim`] is released, for [`Self::claim_waiting`].
    released: Notify,
}

/// What to claim for a whole file: a path, which no op id looks like.
fn file_claim(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

/// Exclusive right to act on one intent, or one file, within this process, released on
/// drop — including when the future holding it is cancelled, which leaves the
/// intent as a crash would: pending, and replayable by the next sweep.
struct Claim<'a> {
    spool: &'a WriteSpool,
    op_id: String,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        self.spool
            .claimed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.op_id);
        self.spool.released.notify_waiters();
    }
}

impl WriteSpool {
    fn new(root: impl Into<PathBuf>, owner: Option<String>) -> Self {
        let root = root.into();
        WriteSpool {
            order: Order::new(root.clone(), owner.clone()),
            root,
            owner,
            own: OnceCell::new(),
            claimed: Mutex::new(HashSet::new()),
            released: Notify::new(),
        }
    }

    /// `None` while another task of this process holds `op_id`.
    fn claim(&self, op_id: &str) -> Option<Claim<'_>> {
        let inserted = self
            .claimed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(op_id.to_string());
        inserted.then(|| Claim {
            spool: self,
            op_id: op_id.to_string(),
        })
    }

    async fn claim_waiting(&self, op_id: &str) -> Claim<'_> {
        loop {
            // Registered before trying, so a release between the failed try
            // and the `.await` still wakes this task.
            let released = self.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            if let Some(claim) = self.claim(op_id) {
                return claim;
            }
            released.await;
        }
    }

    fn owned_name(&self, id: &str) -> String {
        match &self.owner {
            Some(owner) => format!("{owner}-{id}"),
            None => id.to_string(),
        }
    }

    async fn database(&self) -> Result<&Arc<Database>> {
        let (_, db) = self
            .own
            .get_or_try_init(|| async {
                let stem = self.owned_name(&random_op_id()?);
                let path = self.root.join(format!("{stem}.{DB_EXTENSION}"));
                let root = self.root.clone();
                tokio::task::spawn_blocking(move || -> Result<(PathBuf, Arc<Database>)> {
                    durable_dir::create_dir(&root, &std::fs::DirBuilder::new())
                        .with_context(|| format!("creating {}", root.display()))?;
                    let db = Database::create(&path).with_context(|| format!("opening {}", path.display()))?;
                    // Database::create leaves the umask's mode (typically 0644); the spool holds
                    // pending write bodies and key names, so keep it owner-only.
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
                            .with_context(|| format!("restricting {}", path.display()))?;
                    }
                    // Its commits only sync the file, not its name.
                    durable_dir::sync_dir(&root).with_context(|| format!("syncing {}", root.display()))?;
                    Ok((path, Arc::new(db)))
                })
                .await
                .context("spool open task panicked")?
            })
            .await?;
        Ok(db)
    }

    /// Returns the number the write got, see [`PendingWrite::order`].
    async fn record_intent(&self, op_id: &str, key: &str, expected_etag: Option<&str>, body: &[u8]) -> Result<u64> {
        let db = Arc::clone(self.database().await?);
        let op_id = op_id.to_string();
        let order = self.order.clone();
        let mut pending = PendingWrite {
            key: key.to_string(),
            expected_etag: expected_etag.map(str::to_string),
            body: body.to_vec(),
            order: 0,
        };
        tokio::task::spawn_blocking(move || -> Result<u64> {
            let write_txn = db.begin_write().context("beginning spool write transaction")?;
            // Inside the transaction, so that `Order::forget` never misses a write that has
            // its number and isn't in the table yet.
            pending.order = order.next()?;
            let serialized = rmp_serde::to_vec_named(&pending).context("serializing pending write")?;
            {
                let mut table = write_txn.open_table(TABLE).context("opening spool table")?;
                table
                    .insert(op_id.as_str(), serialized.as_slice())
                    .context("recording pending write")?;
            }
            write_txn.commit().context("committing spool write")?;
            Ok(pending.order)
        })
        .await
        .context("spool record task panicked")?
    }

    async fn clear_intent(&self, op_id: &str) -> Result<()> {
        clear_intent_in(Arc::clone(self.database().await?), op_id.to_string()).await
    }

    /// A file with no owner in its name may be anyone's: it was written by
    /// an earlier version, or by a backend that can't name its store. Those
    /// are replayed as they always were.
    fn may_adopt(&self, path: &Path) -> bool {
        may_be_adopted(self.owner.as_deref(), path)
    }

    /// Sibling spool files under `root` old enough to be adopted — see
    /// [`MIN_ORPHAN_AGE`] —, each with its modification time; the younger ones
    /// are added to `skipped`. Whether a candidate is actually abandoned is only
    /// known once opening it succeeds.
    async fn orphan_candidates(&self, skipped: &mut Vec<PathBuf>) -> Result<Vec<(PathBuf, SystemTime)>> {
        let own = self.own.get().map(|(path, _)| path.clone());
        let mut entries = match tokio::fs::read_dir(&self.root).await {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e).with_context(|| format!("listing {}", self.root.display())),
        };
        let mut out = Vec::new();
        while let Some(entry) = entries
            .next_entry()
            .await
            .with_context(|| format!("listing {}", self.root.display()))?
        {
            let path = entry.path();
            if Some(&path) == own.as_ref() || !self.may_adopt(&path) {
                continue;
            }
            let old_enough = entry
                .metadata()
                .await
                .ok()
                .and_then(|m| m.modified().ok())
                .filter(|modified| modified.elapsed().is_ok_and(|age| age >= MIN_ORPHAN_AGE));
            match old_enough {
                Some(modified) => out.push((path, modified)),
                None => skipped.push(path),
            }
        }
        Ok(out)
    }
}

/// Whether `path` is a spool file that a backend of `owner` may take over.
fn may_be_adopted(owner: Option<&str>, path: &Path) -> bool {
    let stem = path.file_stem().and_then(|stem| stem.to_str()).unwrap_or_default();
    path.extension().is_some_and(|extension| extension == DB_EXTENSION)
        && stem.rsplit_once('-').is_none_or(|(named, _)| owner == Some(named))
}

impl Drop for WriteSpool {
    /// Removes this instance's file when nothing is left pending in it, so a
    /// short-lived process doesn't leave one empty file per run behind for
    /// the next recovery sweep to clean up.
    fn drop(&mut self) {
        let Some((path, db)) = self.own.take() else {
            return;
        };
        // Still shared with an in-flight blocking task: not ours to close.
        let Ok(db) = Arc::try_unwrap(db) else {
            return;
        };
        let empty = db.begin_read().ok().is_some_and(|txn| match txn.open_table(TABLE) {
            Ok(table) => table.is_empty().unwrap_or(false),
            Err(redb::TableError::TableDoesNotExist(_)) => true,
            Err(_) => false,
        });
        drop(db);
        if empty && let Err(e) = std::fs::remove_file(&path) {
            tracing::warn!(target: "s3db::spool", path = %path.display(), error = %e, "removing empty spool file");
        }
    }
}

async fn clear_intent_in(db: Arc<Database>, op_id: String) -> Result<()> {
    tokio::task::spawn_blocking(move || -> Result<()> {
        let write_txn = db.begin_write().context("beginning spool write transaction")?;
        {
            let mut table = write_txn.open_table(TABLE).context("opening spool table")?;
            table.remove(op_id.as_str()).context("clearing pending write")?;
        }
        write_txn.commit().context("committing spool clear")
    })
    .await
    .context("spool clear task panicked")?
}

/// What a scan of one spool file found.
#[derive(Default)]
struct Scan {
    /// In the order they were queued.
    pending: Vec<(String, PendingWrite)>,
    /// Entries that don't decode: writes nobody can replay, but not a reason
    /// to give up on the ones next to them.
    undecodable: usize,
}

async fn pending_in(db: Arc<Database>) -> Result<Scan> {
    tokio::task::spawn_blocking(move || -> Result<Scan> {
        let read_txn = db.begin_read().context("beginning spool read transaction")?;
        let table = match read_txn.open_table(TABLE) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Scan::default()),
            Err(e) => return Err(e).context("opening spool table"),
        };
        let mut scan = Scan::default();
        for entry in table.iter().context("scanning spool")? {
            let (op_id, value) = entry.context("reading spool entry")?;
            let op_id = op_id.value();
            match crate::msgpack::from_slice(value.value()) {
                Ok(pending) => scan.pending.push((op_id.to_string(), pending)),
                Err(e) => {
                    tracing::warn!(target: "s3db::spool", op_id, cause = %crate::redact::cause(&e), "skipping an undecodable pending write");
                    scan.undecodable += 1;
                }
            }
        }
        scan.pending.sort_by(|a, b| (a.1.order, &a.0).cmp(&(b.1.order, &b.0)));
        Ok(scan)
    })
    .await
    .context("spool scan task panicked")?
}

async fn pending_one(db: Arc<Database>, op_id: String) -> Result<Option<PendingWrite>> {
    tokio::task::spawn_blocking(move || -> Result<Option<PendingWrite>> {
        let read_txn = db.begin_read().context("beginning spool read transaction")?;
        let table = match read_txn.open_table(TABLE) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(e).context("opening spool table"),
        };
        let Some(value) = table.get(op_id.as_str()).context("reading spool entry")? else {
            return Ok(None);
        };
        crate::msgpack::from_slice(value.value())
            .map(Some)
            .context("deserializing pending write")
    })
    .await
    .context("spool read task panicked")?
}

/// `None` when another owner still holds `path` open — a live process's
/// spool, not an orphan.
async fn open_if_unlocked(path: PathBuf) -> Result<Option<Arc<Database>>> {
    tokio::task::spawn_blocking(move || match Database::open(&path) {
        Ok(db) => Ok(Some(Arc::new(db))),
        Err(DatabaseError::DatabaseAlreadyOpen) => Ok(None),
        Err(e) => Err(e).with_context(|| format!("opening orphaned spool {}", path.display())),
    })
    .await
    .context("spool open task panicked")?
}

/// `redb` can panic while closing a damaged file, so the last handle is dropped
/// where that turns into an error for this file alone.
async fn close(db: Arc<Database>) -> Result<()> {
    tokio::task::spawn_blocking(move || drop(db))
        .await
        .context("closing the spool file panicked, it is damaged")
}

/// Puts back the time an orphan had before it was opened: `redb` rewrites a file
/// on open, and one that looks new is left alone by the next sweep. The file was
/// old enough already, so this exposes no owner that [`MIN_ORPHAN_AGE`] protects.
async fn restore_modified(path: &Path, modified: SystemTime) {
    let file = path.to_path_buf();
    let restored =
        tokio::task::spawn_blocking(move || std::fs::File::options().write(true).open(file)?.set_modified(modified))
            .await
            .map_err(std::io::Error::other)
            .flatten();
    match restored {
        // Drained and removed.
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            tracing::warn!(target: "s3db::spool", path = %path.display(), error = %e, "couldn't restore a spool file's age, sweeps skip it for a while");
        }
        Ok(()) | Err(_) => {}
    }
}

/// Where a [`Collection`] archives `body` once it is no longer the value of `key`,
/// on a store whose etags are the MD5 of the body, quoted as S3 returns them.
///
/// The queue only has the key, which doesn't say where the collection's prefix
/// ends, so there is one for each place it can. A wrong one finds nothing: no
/// other body has that etag.
fn archives_of(key: &str, body: &[u8]) -> Vec<String> {
    let digest: String = Md5::digest(body).iter().map(|byte| format!("{byte:02x}")).collect();
    let etag = format!("\"{digest}\"");
    let mut archives = Vec::new();
    for (end, _) in key.match_indices('/') {
        let collection = Collection::new_owned(key[..end].to_string());
        let rest = &key[end + 1..];
        // No component of a name starts with a dot, so one that does is the suffix's.
        let name = rest.split_once("/.").map(|(name, _)| name);
        let Some(name) = name.or_else(|| rest.strip_suffix(".json")) else {
            continue;
        };
        // What may be the bucket of `Collection::with_hash_prefix`.
        let unhashed = name
            .split_once('/')
            .filter(|(bucket, _)| (4..=8).contains(&bucket.len()) && bucket.bytes().all(|b| b.is_ascii_hexdigit()))
            .map(|(_, name)| name);
        let names = std::iter::once(name).chain(unhashed);
        archives.extend(names.filter_map(|name| collection.history_key(name, &etag).ok()));
    }
    archives
}

/// The store `driver` writes to, if it is one that can tell.
pub(crate) fn owner_of(driver: &dyn Backend) -> Option<String> {
    driver
        .as_any()
        .downcast_ref::<crate::s3::S3Backend>()
        .map(|s3| s3.spool_owner().to_string())
}

tokio::task_local! {
    /// Set around a write that must not be replayed. Not a parameter of
    /// [`Backend::put_cas`]: every decorator, those outside this crate
    /// included, would have to pass it down, and one that didn't would
    /// silently bring the replay back.
    static NO_REPLAY: ();
}

/// Runs `write`, whose `put_cas` calls no [`SpooledBackend`] under it will
/// ever replay.
pub(crate) async fn without_replay<F: Future>(write: F) -> F::Output {
    NO_REPLAY.scope((), write).await
}

/// What came of delivering one queued write.
enum Redone {
    /// It is stored, or there is no longer any use for it.
    Settled,
    /// It was to create a key that has another value, or had one when it was sent.
    KeyTaken,
}

/// Result of one [`SpooledBackend::recover_pending`] sweep. Nothing is known to
/// be left only when both [`Self::still_pending`] and [`Self::skipped_files`] are
/// zero.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "writes that couldn't be replayed are only reported here"]
pub struct RecoveryReport {
    /// Pending writes that landed this sweep (or were already resolved and
    /// just needed their intent record cleared). Includes those dropped because they
    /// must not land late, which the log warns of: see the [module documentation](self).
    pub resolved: usize,
    /// Pending writes still unresolved after this sweep — a real error on
    /// retry, not a conflict. Left in place for the next sweep. Includes
    /// entries that can't be decoded, and a spool file that can't be read
    /// counts as one: it may hold more, or none. Those don't resolve by
    /// themselves, the log names them.
    pub still_pending: usize,
    /// Pending writes that the store can never hold, and creations of a key that
    /// already had another value, moved out of the queue this sweep. Each is now a file in the `rejected` directory of the spool, which
    /// the log names, and waits there for a person: later sweeps neither retry
    /// nor count it. See the [module documentation](self).
    pub set_aside: usize,
    /// Sibling spool files this sweep did not look into: modified less than a
    /// minute ago, so possibly still being set up by their creator, or held open
    /// by a running backend or another sweep. Files, not writes: each may hold
    /// any number of them, or none. A later sweep gets those whose owner is gone.
    ///
    /// Files named for another endpoint or bucket are not this backend's and are
    /// not counted.
    pub skipped_files: usize,
}

impl RecoveryReport {
    /// Turns a failure confined to one spool file into a count, so that the
    /// sweep reaches the files after it.
    fn contain(&mut self, path: &Path, outcome: Result<()>) {
        if let Err(e) = outcome {
            tracing::warn!(target: "s3db::spool", path = %path.display(), cause = %crate::redact::cause(e.as_ref()), "couldn't recover a spool file");
            self.still_pending += 1;
        }
    }
}

/// [`Backend::put_cas`], wrapped with a durable local write-intent record —
/// see this module's doc comment. Every other method delegates straight to
/// `inner`, unchanged.
pub struct SpooledBackend {
    inner: Arc<dyn Backend>,
    spool: WriteSpool,
}

impl std::fmt::Debug for SpooledBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpooledBackend").field("inner", &self.inner).finish()
    }
}

impl SpooledBackend {
    /// `spool_root` may be shared by `s3`/`r2` backends, each replaying only
    /// its own writes. Any other `inner` needs a directory to itself — see this
    /// module's doc comment.
    pub fn new(inner: Arc<dyn Backend>, spool_root: impl Into<PathBuf>) -> Self {
        let owner = owner_of(inner.as_ref());
        Self::with_owner(inner, spool_root, owner)
    }

    /// [`Self::new`] for an `inner` that wraps the driver, which then can't be
    /// asked for the owner.
    pub(crate) fn with_owner(inner: Arc<dyn Backend>, spool_root: impl Into<PathBuf>, owner: Option<String>) -> Self {
        SpooledBackend {
            inner,
            spool: WriteSpool::new(spool_root, owner),
        }
    }

    /// Replays every write this instance, or an earlier owner of a sibling
    /// file that no longer holds it open, never confirmed landed — never one
    /// whose `put_cas` is still running in this process. See this module's
    /// doc comment for why replaying the original `(key, expected_etag, body)`
    /// is safe, what it can't detect, and why this isn't called
    /// automatically. Safe to run concurrently with writes and with itself.
    pub async fn recover_pending(&self) -> Result<RecoveryReport> {
        let mut report = RecoveryReport::default();
        let mut skipped = Vec::new();
        let candidates = self.spool.orphan_candidates(&mut skipped).await;
        let has_unseen = !skipped.is_empty();
        if let Some((_, db)) = self.spool.own.get() {
            self.leave_own(db).await;
        }
        for (path, modified) in candidates.iter().flatten() {
            self.leave_orphan(path, *modified).await;
        }
        if let Some((path, db)) = self.spool.own.get() {
            let replayed = self.replay(Arc::clone(db), has_unseen, &mut report).await;
            report.contain(path, replayed.map(drop));
        }
        report.skipped_files += skipped.len();
        for (path, modified) in candidates? {
            let adopted = self.adopt(&path, modified, has_unseen, &mut report).await;
            report.contain(&path, adopted);
        }
        self.remove_unfinished_files().await;
        self.forget_order().await;
        Ok(report)
    }

    /// Records the order of the writes of this instance that nobody has in hand. A call
    /// that fails does it itself, so this is for what it couldn't record.
    async fn leave_own(&self, db: &Arc<Database>) {
        let left = async {
            let mut claims = Vec::new();
            for (op_id, _) in pending_in(Arc::clone(db)).await?.pending {
                claims.extend(self.spool.claim(&op_id));
            }
            // Again, now that they can't change: one that its caller was told is stored
            // must not be there, or an older version could go over it.
            let mut pending = pending_in(Arc::clone(db)).await?.pending;
            pending.retain(|(op_id, _)| claims.iter().any(|claim| claim.op_id == *op_id));
            self.leave(pending).await
        };
        if let Err(e) = left.await {
            tracing::warn!(target: "s3db::spool", cause = %crate::redact::cause(e.as_ref()), "couldn't record the order of the queued writes");
        }
    }

    /// Records the order of the writes in the file of a process that is gone, before any is
    /// delivered: it may have died with one of them stored. What fails here is for
    /// [`Self::adopt`] to report.
    async fn leave_orphan(&self, path: &Path, modified: SystemTime) {
        let Some(_claim) = self.spool.claim(&file_claim(path)) else {
            return;
        };
        let left = async {
            let Some(db) = open_if_unlocked(path.to_path_buf()).await? else {
                return Ok(());
            };
            let scan = pending_in(Arc::clone(&db)).await;
            close(db).await?;
            restore_modified(path, modified).await;
            self.leave(scan?.pending).await
        };
        if let Err(e) = left.await {
            tracing::debug!(target: "s3db::spool", path = %path.display(), error = %e, "couldn't record the order of an orphan's writes");
        }
    }

    async fn leave(&self, pending: Vec<(String, PendingWrite)>) -> Result<()> {
        let mut by_key: BTreeMap<String, Vec<Left>> = BTreeMap::new();
        for (op_id, pending) in pending {
            let left = Left::of(&op_id, &pending);
            by_key.entry(pending.key).or_default().push(left);
        }
        self.spool
            .ordering(move |order| {
                by_key
                    .into_iter()
                    .try_for_each(|(key, left)| order.leave_missing(&key, left))
            })
            .await
    }

    /// Forgets the order of what is no longer queued anywhere. Nothing depends on it, so a
    /// failure is only logged.
    async fn forget_order(&self) {
        let own = self.spool.own.get().cloned();
        let owner = self.spool.owner.clone();
        let forgotten = self
            .spool
            .ordering(move |order| order.forget(own, |path| may_be_adopted(owner.as_deref(), path)));
        if let Err(e) = forgotten.await {
            tracing::warn!(target: "s3db::spool", cause = %crate::redact::cause(e.as_ref()), "couldn't clear the order of delivered writes");
        }
    }

    /// Replays the spool file at `path`, unless somebody still holds it open.
    async fn adopt(
        &self,
        path: &Path,
        modified: SystemTime,
        has_unseen: bool,
        report: &mut RecoveryReport,
    ) -> Result<()> {
        // So that whoever checks what is queued can wait for this, see `queued`.
        let Some(_claim) = self.spool.claim(&file_claim(path)) else {
            report.skipped_files += 1;
            return Ok(());
        };
        let outcome = match open_if_unlocked(path.to_path_buf()).await {
            Ok(None) => {
                report.skipped_files += 1;
                return Ok(());
            }
            Ok(Some(db)) => self.drain(path, db, has_unseen, report).await,
            Err(e) => Err(e),
        };
        restore_modified(path, modified).await;
        outcome
    }

    /// Replays an orphan's entries and deletes it once empty.
    async fn drain(&self, path: &Path, db: Arc<Database>, has_unseen: bool, report: &mut RecoveryReport) -> Result<()> {
        let replayed = self.replay(Arc::clone(&db), has_unseen, report).await;
        close(db).await?;
        if replayed? == 0 {
            tokio::fs::remove_file(path)
                .await
                .with_context(|| format!("removing drained spool {}", path.display()))?;
        }
        Ok(())
    }

    /// Replays one spool file's entries; returns how many are still pending. `has_unseen`
    /// is that of [`Self::redo`].
    async fn replay(&self, db: Arc<Database>, has_unseen: bool, report: &mut RecoveryReport) -> Result<usize> {
        let scan = pending_in(Arc::clone(&db)).await?;
        let mut still_pending = scan.undecodable;
        for (op_id, _) in scan.pending {
            // Held by a `put_cas` still in flight, or by another sweep or a
            // delete: theirs to finish.
            let Some(_claim) = self.spool.claim(&op_id) else {
                continue;
            };
            // The scan above may predate the owner clearing it.
            let Some(pending) = pending_one(Arc::clone(&db), op_id.clone()).await? else {
                continue;
            };
            let key = crate::redact::key(&pending.key);
            match self.redo(&op_id, &pending, has_unseen).await {
                Ok(Redone::Settled) => {
                    clear_intent_in(Arc::clone(&db), op_id).await?;
                    report.resolved += 1;
                }
                Ok(Redone::KeyTaken) => match self.spool.set_aside(&op_id, pending).await {
                    Ok(path) => {
                        tracing::warn!(target: "s3db::spool", op_id, key, set_aside = %path.display(), "set aside a queued creation, never confirmed to whoever made it: its key already had another value, to be resolved by hand");
                        clear_intent_in(Arc::clone(&db), op_id).await?;
                        report.set_aside += 1;
                    }
                    Err(e) => {
                        tracing::warn!(target: "s3db::spool", op_id, key, cause = %crate::redact::cause(e.as_ref()), "couldn't set aside a queued creation whose key already had another value: it stays queued");
                        still_pending += 1;
                    }
                },
                Err(e) if crate::backend::never_lands(&e) => match self.spool.set_aside(&op_id, pending).await {
                    Ok(path) => {
                        tracing::warn!(target: "s3db::spool", op_id, key, set_aside = %path.display(), cause = %crate::redact::cause(e.as_ref()), "set aside a pending write that the store can never hold, to be resolved by hand");
                        clear_intent_in(Arc::clone(&db), op_id).await?;
                        report.set_aside += 1;
                    }
                    Err(e) => {
                        tracing::warn!(target: "s3db::spool", op_id, key, cause = %crate::redact::cause(e.as_ref()), "couldn't set aside a pending write that the store can never hold: it stays queued");
                        still_pending += 1;
                    }
                },
                Err(e) if crate::backend::is_permanent(&e) => {
                    tracing::warn!(target: "s3db::spool", op_id, key, cause = %crate::redact::cause(e.as_ref()), "pending write rejected: it stays queued, but retrying alone won't fix it");
                    still_pending += 1;
                }
                Err(e) => {
                    tracing::debug!(target: "s3db::spool", op_id, error = %e, "pending write still unresolved");
                    still_pending += 1;
                }
            }
        }
        report.still_pending += still_pending;
        Ok(still_pending)
    }

    /// Delivers one queued write, unless the key is past it. `has_unseen` says that there
    /// are files that this sweep can't look into yet, whose writes may explain a conflict.
    async fn redo(&self, op_id: &str, pending: &PendingWrite, has_unseen: bool) -> Result<Redone> {
        let key = pending.key.as_str();
        // Queued by an earlier release. If it did land there is nothing to do either, so
        // this doesn't wait for the store to answer.
        if is_never_late(key) {
            tracing::warn!(target: "s3db::spool", key = %crate::redact::key(key), "dropped a queued write of the bucket's configuration, or of the state of an operation, never confirmed to whoever made it: applied now, it could undo what they have done since. Run that operation again if it is still wanted");
            return Ok(Redone::Settled);
        }
        let creates = pending.expected_etag.is_none();
        let mut has_conflicted = false;
        for _ in 0..MAX_REDO_ATTEMPTS {
            let owned = key.to_string();
            let past = self.spool.ordering(move |order| order.past(&owned)).await?;
            let is_behind = past.is_behind(pending);
            if is_behind && !creates {
                return Ok(Self::outdated(key));
            }
            // Uncached, or its etag could be of a version that is no longer there.
            let stored = match self.inner.get_uncached(key).await {
                Ok((body, etag)) => etag.map(|etag| (body, etag)),
                // S3 rejects even the read of a key it can't hold, and only the
                // write tells that from a rejection that can be put right. Being
                // conditional, it is safe without this check.
                Err(e) if crate::backend::is_permanent(&e) => None,
                Err(e) if creates && has_conflicted => {
                    // The key existed, perhaps by this very write. The next sweep has to
                    // know, or it could undo a deletion.
                    self.meet_another(op_id, pending).await?;
                    return Err(e);
                }
                Err(e) => return Err(e),
            };
            if stored.as_ref().is_some_and(|(body, _)| *body == pending.body) {
                self.spool.settle(key, pending.order).await;
                return Ok(Redone::Settled);
            }
            // A newer value that was queued as well was confirmed to nobody, so this one
            // is kept for whoever has to choose.
            if is_behind && !stored.as_ref().is_some_and(|(body, _)| past.was_queued(body)) {
                return Ok(Self::outdated(key));
            }
            // After the read above: a write gone by then had been archived by then.
            if creates && self.is_archived(key, &pending.body).await? {
                tracing::info!(target: "s3db::spool", key = %crate::redact::key(key), "a pending creation had landed and its value was replaced or deleted since: dropped");
                return Ok(Redone::Settled);
            }
            // Never over another value, not even one that was queued before it: whoever
            // claimed the key with that one may have seen by now that it is theirs.
            if creates && (stored.is_some() || has_conflicted || past.has_met_another(op_id)) {
                return Ok(Redone::KeyTaken);
            }
            let under = stored
                .as_ref()
                .and_then(|(body, etag)| Some((etag.as_str(), past.under(pending, body)?)));
            let expected_etag = match under {
                Some((etag, below)) => {
                    // Before it is sent, or a crash would leave the next one without a way to
                    // tell what this one replaced.
                    let left = Left::of(op_id, pending).over(etag, below);
                    let owned = key.to_string();
                    self.spool.ordering(move |order| order.leave(&owned, [left])).await?;
                    Some(etag)
                }
                None if has_conflicted && stored.is_some() && has_unseen => {
                    anyhow::bail!("{key}: a spool file that can't be looked into yet may tell whose value is there");
                }
                None if has_conflicted => {
                    tracing::warn!(target: "s3db::spool", key = %crate::redact::key(key), "dropped a queued write, never confirmed to whoever made it: another one got ahead of it");
                    return Ok(Redone::Settled);
                }
                None => pending.expected_etag.as_deref(),
            };
            match self.inner.put_cas(key, pending.body.clone(), expected_etag).await {
                Ok(Cas::Ok) => {
                    self.spool.settle(key, pending.order).await;
                    return Ok(Redone::Settled);
                }
                Err(e) if !(creates && crate::backend::is_unexplained_conflict(&e)) => return Err(e),
                Ok(Cas::Conflict) | Err(_) => has_conflicted = true,
            }
        }
        anyhow::bail!("{key}: others kept writing it")
    }

    fn outdated(key: &str) -> Redone {
        tracing::info!(target: "s3db::spool", key = %crate::redact::key(key), "dropped a queued write of a key that has been written or deleted since");
        Redone::Settled
    }

    /// Records that the key of a queued creation was there when it was sent.
    async fn meet_another(&self, op_id: &str, pending: &PendingWrite) -> Result<()> {
        let left = Left::of(op_id, pending).met_another();
        let key = pending.key.clone();
        self.spool.ordering(move |order| order.leave(&key, [left])).await
    }

    /// Whether `key` currently stores exactly `body`. A sealed body carries a
    /// random nonce, so a match means this very write landed; for an
    /// unsealed one it means the key is already in the state the write
    /// would have produced.
    async fn holds(&self, key: &str, body: &[u8]) -> Result<bool> {
        let (stored, etag) = self.inner.get(key).await?;
        Ok(etag.is_some() && stored == body)
    }

    /// Whether `body` was once stored at `key` and archived when it was replaced or
    /// deleted, see this module's doc comment. An error is one that may pass:
    /// history that can't be read at all is no reason to keep a write for good.
    async fn is_archived(&self, key: &str, body: &[u8]) -> Result<bool> {
        for archive in archives_of(key, body) {
            // Uncached, or an earlier look could hide what others have archived.
            match self.inner.get_uncached(&archive).await {
                Ok((_, Some(_))) => return Ok(true),
                Err(e) if !crate::backend::is_permanent(&e) => return Err(e),
                Ok((_, None)) | Err(_) => {}
            }
        }
        Ok(false)
    }

    /// After the remote call failed: `true` if it landed anyway and its
    /// intent is cleared. Any failure to tell leaves the intent pending.
    async fn landed_despite_error(&self, op_id: &str, key: &str) -> Result<bool> {
        let Some((_, db)) = self.spool.own.get() else {
            return Ok(false);
        };
        let Some(pending) = pending_one(Arc::clone(db), op_id.to_string()).await? else {
            return Ok(false);
        };
        if !self.holds(key, &pending.body).await? {
            return Ok(false);
        }
        clear_intent_in(Arc::clone(db), op_id.to_string()).await?;
        Ok(true)
    }

    /// `put_cas` for a write that must not outlive its own call: no intent, only
    /// the read-back that tells a lost reply from a failed write.
    async fn put_unspooled(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let number = self.number_unspooled(key).await;
        let outcome = match self.inner.put_cas(key, body.clone(), expected_etag).await {
            Err(_) if self.holds(key, &body).await.unwrap_or(false) => Ok(Cas::Ok),
            outcome => outcome,
        };
        if let (Ok(Cas::Ok), Some(number)) = (&outcome, number) {
            self.spool.settle(key, number).await;
        }
        outcome
    }

    /// Drops this instance's pending intents for every key `doomed` accepts.
    /// Waits out an intent another task holds, so a sweep's replay that is
    /// already under way lands before the delete that follows, not after it.
    async fn supersede(&self, doomed: impl Fn(&str) -> bool) -> Result<()> {
        let Some((_, db)) = self.spool.own.get() else {
            return Ok(());
        };
        for (op_id, pending) in pending_in(Arc::clone(db)).await?.pending {
            if !doomed(&pending.key) {
                continue;
            }
            let _claim = self.spool.claim_waiting(&op_id).await;
            clear_intent_in(Arc::clone(db), op_id).await?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Backend for SpooledBackend {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    /// Forwards the capability: this layer only guards `put_cas`, so a call
    /// that goes straight to the inner backend loses nothing this layer adds
    /// — see [`Backend::as_atomic`].
    fn as_atomic(&self) -> Option<&dyn crate::atomic::AtomicBackend> {
        self.inner.as_atomic()
    }

    fn as_range(&self) -> Option<&dyn crate::range::RangeBackend> {
        self.inner.as_range()
    }

    fn as_spool(&self) -> Option<&SpooledBackend> {
        Some(self)
    }

    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }

    fn evict(&self, key: &str) {
        self.inner.evict(key);
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }

    async fn get_uncached(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get_uncached(key).await
    }

    /// Records the intent, then forwards to `inner`. On `Err`, reads the key
    /// back first: a write that landed with its reply lost returns
    /// `Ok(Cas::Ok)`, and only one whose outcome is still unknown, or that
    /// didn't land, stays queued for [`SpooledBackend::recover_pending`]. Three are
    /// not: a creation the store answered with a conflict, as the key already
    /// existed, a write that the store can never hold, and one that this crate gives up
    /// when it clashes with another key, see this module's doc comment.
    /// Nor is the state that this crate keeps of the bucket and of its own operations, see
    /// this module's doc comment.
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        // By key too, for an application that puts a copy back itself, and for a decorator
        // that runs its writes in another task, where `NO_REPLAY` isn't set.
        if NO_REPLAY.try_with(|()| ()).is_ok() || is_never_late(key) {
            return self.put_unspooled(key, body, expected_etag).await;
        }
        let op_id = random_op_id()?;
        // Before the intent exists, so no sweep ever sees it unowned while
        // this call can still act on it.
        let _claim = self
            .spool
            .claim(&op_id)
            .context("spool op id already in use (random id collision)")?;
        let order = self.spool.record_intent(&op_id, key, expected_etag, &body).await?;
        let left = Left::new(&op_id, order, expected_etag, &body);
        let mut left = LeftOnDrop::new(&self.spool, key, left);
        match self.inner.put_cas(key, body, expected_etag).await {
            Ok(cas) => {
                self.spool.clear_intent(&op_id).await?;
                left.disarm();
                if cas == Cas::Ok {
                    self.spool.settle(key, order).await;
                }
                Ok(cas)
            }
            // A replay could only be turned down again, or bring back what the caller,
            // told that nothing was written, has undone or stored elsewhere.
            Err(e)
                if crate::backend::never_lands(&e)
                    || (crate::backend::is_clash(&e) && crate::backend::second_key_of(key).is_some()) =>
            {
                self.spool.clear_intent(&op_id).await?;
                left.disarm();
                Err(e)
            }
            Err(e) => match self.landed_despite_error(&op_id, key).await {
                Ok(true) => {
                    left.disarm();
                    self.spool.settle(key, order).await;
                    Ok(Cas::Ok)
                }
                checked => {
                    if let Err(check) = checked {
                        tracing::debug!(target: "s3db::spool", key, error = %check, "could not check a failed write");
                    }
                    // The key existed, so a replay could only undo a deletion.
                    if expected_etag.is_none() && crate::backend::is_unexplained_conflict(&e) {
                        self.spool.clear_intent(&op_id).await?;
                        left.disarm();
                    }
                    left.record().await;
                    Err(e)
                }
            },
        }
    }

    /// Drops this instance's queued writes to `key` before deleting it — see
    /// this module's doc comment.
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.supersede(|pending| pending == key).await?;
        self.outdate(vec![key.to_string()]).await?;
        self.inner.delete(key).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let doomed: HashSet<&str> = keys.iter().map(String::as_str).collect();
        self.supersede(|pending| doomed.contains(pending)).await?;
        self.outdate(keys.to_vec()).await?;
        self.inner.delete_many(keys).await
    }

    /// Claims this instance's queued writes to `key` before deleting, so no
    /// sweep replays one in between, and clears them only once the delete
    /// landed — see this module's doc comment. Claims are taken in the
    /// order of the queue, so two of these on one key can't deadlock.
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        let own = self.spool.own.get().map(|(_, db)| db);
        let mut held = Vec::new();
        if let Some(db) = own {
            for (op_id, pending) in pending_in(Arc::clone(db)).await?.pending {
                if pending.key == key {
                    held.push((db, self.spool.claim_waiting(&op_id).await));
                }
            }
        }
        let number = self.number_unspooled(key).await;
        let outcome = self.inner.delete_cas(key, expected_etag).await?;
        if outcome == Cas::Ok {
            if let Some(number) = number {
                self.spool.settle(key, number).await;
            }
            for (db, claim) in &held {
                clear_intent_in(Arc::clone(db), claim.op_id.clone()).await?;
            }
        }
        Ok(outcome)
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        self.inner.list_page(prefix, after, limit).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        // No CAS semantics to protect here -- see `Backend::put_stream`'s own
        // doc comment -- so nothing for this layer to add.
        self.inner.put_stream(key, source).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream_to(&self, key: &str, dest: &mut (dyn tokio::io::AsyncWrite + Send + Unpin)) -> Result<()> {
        self.inner.get_stream_to(key, dest).await
    }
}

#[cfg(test)]
#[path = "../tests/unit/spool.rs"]
mod tests;
