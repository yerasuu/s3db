//! A durable local queue for writes that have to be accepted while the store can't be
//! reached. Nothing gets into it unless it is asked for by name:
//!
//! - [`Backend::put_cas`] through a [`SpooledBackend`] reaches the store or returns an error,
//!   and **is never applied later**. After an error it looks at the key once: if that holds
//!   this call's exact body, only the reply was lost, and the caller gets `Ok(Cas::Ok)`. If it
//!   can't tell, the write may have landed, as with any store, but nothing repeats it. If the
//!   caller gives up on it, by dropping its future or with a timeout around it, the write goes on
//!   to its end in the background, with the retries of the layers below: it was sent, and only its
//!   answer tells when it can't land any more. While those that were given up take 256 MiB of
//!   memory, others fail with [`crate::ErrorKind::Overloaded`], and nothing of them is sent.
//! - So does any other change: a `put_stream`, a batch or a delete. One without a condition could
//!   land over what is stored next, so until one that was given up ends, other changes of its keys
//!   through the same backend wait for it, and sweeps leave their queued writes for later. A
//!   `put_cas` doesn't wait for another one. A `put_stream` that was given up goes on reading its
//!   file.
//! - A delete, also a [`Backend::delete_cas`], waits for every write of its key that was given up: a creation that lands
//!   after it would bring the key back. So does what finds nothing to remove, as [`crate::Collection::delete`] may, and
//!   what removes all there is under a prefix, as [`crate::delete_prefix`], for the creations of keys under it. The
//!   `clear_unhashed` of an index and [`crate::ShardedIndex::complete_rebalance`] do for those of the layout they empty.
//! - They all wait as well for a sweep of the same backend that is delivering a queued write there, whoever queued it.
//!   Sweeps don't wait: they leave the queued writes of a key that is being removed for later.
//! - Whoever has to wait for another call, [`crate::key_rotation::forget_key`] included, fails with
//!   [`crate::ErrorKind::Conflict`] after some 5 seconds if nobody goes on with that one: its future
//!   isn't polled any more, or its runtime isn't driven.
//! - A runtime that is shut down takes the changes on their way in it along, also those that were given up, and the
//!   store may still apply what it got of them. For 31 minutes after that, longer than S3 and R2 take a signed request
//!   for, what they could undo or be needed by fails with [`crate::ErrorKind::Conflict`] through the same backend:
//!   [`crate::key_rotation::forget_key`], as a value sealed under the key could be about to land, and the changes of
//!   their keys, as with those that were given up. These go on: a `put_cas` after others or after a
//!   `delete_cas`, and a delete after anything but a creation, a `put_stream` or a batch that creates or deletes something,
//!   as only those can bring the key back. Sweeps leave the queued writes that it could undo for later.
//!   Other backends that share the directory, one made after a restart included, learn of it from its `unanswered`
//!   directory, and fail likewise for up to 32 minutes. With the `s3` and `r2` drivers they go by what those say, see
//!   [`crate::S3Backend`], which keeps them from less.
//!   **Who doesn't share the directory doesn't know of it, and nobody knows of what was on its way when a process was
//!   killed**: let the changes end before shutting a runtime down.
//! - [`SpooledBackend::enqueue`] returns once the write is in a local `redb` file, `fsync`ed.
//!   It is then *accepted*, not *confirmed*: it reaches the store when
//!   [`SpooledBackend::recover_pending`] delivers it, and is lost if that disk is.
//!
//! What is queued is the exact `(key, expected_etag, body)`, and it is delivered as a
//! compare-and-swap when its turn comes, not as of when it was accepted. So it is a creation
//! or the replacement of one version, and what happens elsewhere in between counts:
//!
//! - The key already holds that very body: it had landed, and only its record is cleared.
//! - The condition fails, because somebody else has written the key: the write is **set aside**
//!   in a file for a person to look at (see below), and nothing is replaced. So a unique index
//!   claim that was delivered stays with whoever has it, also if another process queued one
//!   for the same value. The write may even have landed and been replaced since, so look at
//!   what the key has before using it.
//! - The key was deleted, also with all that was under a prefix of it ([`crate::delete_prefix`],
//!   [`crate::MultiIndex::clear`]), or a later update queued for it is there, through a backend that
//!   shares the spool directory: the write is older than that, and is dropped. So it is if the removal found nothing at
//!   the key, as [`crate::Collection::delete`] of an entry that is only queued. One of a single version, as
//!   [`Backend::delete_cas`], deletes nothing then and drops nothing, and
//!   [`crate::SecondaryIndex::release_if_held_by`] drops the claims of that holder alone.
//! - The store fails: it stays queued for the next sweep, also if retrying alone won't fix
//!   it (a `403`, say), which is logged as a warning: credentials or a clock can be put
//!   right, and the write is still owed then.
//!
//! The queue has a limit for a whole spool directory, [`DEFAULT_MAX_QUEUED_BYTES`] unless
//! [`SpooledBackend::with_max_queued_bytes`] or [`crate::ResilienceConfig::max_queued_bytes`]
//! sets another; past that `enqueue` returns [`crate::ErrorKind::Overloaded`] and queues nothing.
//!
//! `enqueue` refuses the keys that this crate keeps its own state in, since applied late they
//! would undo what was done meanwhile: `.conf/encryption.json`, `.conf/index-hash.json`, what
//! is under `.conf/backups/`, `.conf/snapshots/`, `/.deleted/`, `/.expiry/`, `/.expiry-at/` and `/.history/`,
//! any key that ends in `/.schema.json`, `/.restore.json` or `/.shard-epoch.json`, and those that the rows and the log
//! of a database of [`crate::db`] have.
//!
//! # A queued creation can bring back a deleted key
//!
//! This is the weaker guarantee that comes with `enqueue`. A creation whose delivery got no
//! answer stays queued, since it may not have landed. If it had, and the key is deleted
//! before the next sweep by somebody who doesn't share the spool directory, the store looks
//! as if it had never arrived, and it is created again. The same goes for one that lost to
//! somebody else's value if that is deleted by then. Where that matters, use `put_cas`, or
//! have whoever deletes those keys share the directory. An update can't do this: it needs the
//! version it is to replace.
//!
//! One case is told apart. A creation whose value the key's history already holds is not
//! delivered: [`crate::Collection`] archives a value before replacing or deleting it, under the
//! etag it had, and on `s3`/`r2` that etag is the MD5 of the body. Every sealed body has a
//! nonce of its own, so no other write leaves that version. If the history can't be read for
//! a reason that may pass, the creation stays queued. That is of no help for:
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
//! The other way round, a caller that queues the very bytes of a sealed value that was already
//! archived, and not that value sealed again, has that creation dropped. Every drop for this
//! reason is logged.
//!
//! An update has a narrower gap: one whose `expected_etag` is a version the key returns to
//! with the same etag (identical bytes on a content-hashed etag) applies again, which takes
//! a caller that stores bytes it didn't seal.
//!
//! # Order
//!
//! Of several updates queued for one key, the last one accepted is the one that stays,
//! whichever process queued each and whichever sweeps first. They usually expect the same
//! etag, since none has landed, so once one is delivered the others would conflict. One queued
//! later goes over it instead, and one queued earlier is dropped. Of several creations, the
//! first to be delivered stays and the others are set aside. For this:
//!
//! - Every queued write gets a number from a counter in the `order` directory of the spool,
//!   which all the processes that share it take turns to raise. No clock has a say while it is there.
//! - It also leaves a line in that directory, in a file for its key: the key, its number, the etag it
//!   expects, the SHA-256 of its body, and the body itself if it is a creation of up to 4 KiB, as an index claim is, as nobody can look into the queue of a running
//!   process. A sweep goes by it to tell what an earlier write left from what anybody else
//!   stored, over which nothing queued ever goes. The files of keys with nothing queued go
//!   with the first sweep that finds no other queue in the directory. Until then each is compacted as it grows: what is
//!   left out is of writes that are out of their queue, and no queued one needs. An update queued later that expects a
//!   version from further back than any queued one did may then be set aside instead of going over the later ones, as
//!   once the files have gone.
//! - A write or a delete of a key that the store confirms, through any backend that shares the
//!   directory, is recorded there too, and what was queued for the key before it is too old
//!   from then on. One that returns an error changes nothing: what is queued is still owed.
//!   Nor does it stop what a sweep of another process is sending at that very moment.
//! - A [`Backend::delete_cas`] of a version that the key has just before is noted there before it is sent, if something
//!   was queued. Without an answer nobody knows whether it was done, and whoever finds the key gone later may take it for
//!   that. So a creation queued before it is set aside if the key has nothing when its turn comes.
//! - So is, in one line for the whole prefix, the removal of all there is under one: nobody can tell which keys another
//!   process has queued. It is only recorded while something is queued.
//! - So is the delivery of a queued write. If its record then stays in the queue, as after a
//!   crash, the next sweep clears it and doesn't send it again, whatever the key has by then.
//! - A conflict is left for a later sweep while there are spool files too new to be looked
//!   into (see below): one may hold the write that explains it.
//!
//! Don't delete the `order` directory while anything is queued. If the counter is ever
//! damaged, `enqueue` fails with an error that says so instead of queuing out of order. Once it
//! is deleted, as that error says to, numbers go on above every one that the directory has
//! recorded, and above the microseconds since 1970, for those that it couldn't record. That is
//! the only use of a clock here.
//!
//! Don't put back an older copy of the counter either. This version notices when it is to number a
//! change of a key that has a higher number recorded, and goes on as above. It can't notice a
//! number that wasn't recorded, and 0.8.x doesn't look: a delete through that version could then
//! leave an older creation queued, and that would be delivered.
//!
//! # Writes set aside
//!
//! A sweep moves a write that it won't deliver to a file of its own in the `rejected`
//! directory of the spool, logs that file as a warning and counts it in
//! [`RecoveryReport::set_aside`]. Besides those whose condition failed, that is one that the
//! store can never hold, such as one to a key too long for S3, or one that the server rejects
//! for its shape (RustFS and MinIO take at most 255 bytes between slashes), or one to a key
//! that is a directory of others in the `files` engine, which never removes one. No sweep looks
//! at that file again and nothing deletes it; sweeps only delete there a
//! `.s3db-rejected-*.tmp` that a process which died left half written. It is JSON, with the
//! `key`, the `expected_etag` (`null` for a creation) and the `body` in base64, exactly as they
//! were given, on `s3`/`r2` a `store` that says whose write it is, and an `order` that is
//! higher the later it was queued; a sealed body only opens under that same key
//! ([`crate::Cipher::open`]).
//!
//! Compare it with the value that is at the key now. If it is still wanted, call `put_cas`
//! with it, under the etag that the key has now or under another key, and then delete the file.
//!
//! After a key rotation, [`crate::key_rotation::reencrypt`] seals the body again
//! under the new data key, and [`crate::key_rotation::forget_key`] refuses while a
//! file still needs the old one, while a write is queued, or while a file of the queue
//! can't be looked into. Both only see the spool
//! that the backend they get answers with ([`Backend::as_spool`]). They go by what a
//! file of that directory holds, so it can be renamed. One that can't be read as a write
//! counts as unreadable if its name ends in `.json` or still has the 32 hexadecimal digits
//! it was given, or if it starts as a write does or has the name of its fields in it
//! (`"body"`, `"expected_etag"`), as a damaged one does; any other is left out with a
//! warning. So does one too large to be a write of this queue, which isn't read: more than the limit
//! of the queue, or its default if that is higher, takes in base64. Raise the limit to have it read.
//!
//! A write below a key that the `files` engine has an object at (`a.json/b` with an
//! `a.json`), or that a transaction is writing, is refused too, but stays queued: it can
//! land once that object is deleted or the transaction undone. So is one to a key that a
//! MinIO server says is a directory of others, until those are deleted, or below an object, until
//! that is.
//!
//! # What 0.8.x left queued
//!
//! Up to 0.8.x every write went through the queue, and one stayed there when its caller got an
//! error or died before having an answer. Applying those now is what this version is not to do,
//! so a sweep sets them aside, each with a warning, unless it finds that they had landed (the
//! key or its history has that value) or that the key was deleted since through the same
//! directory. That version may have started the numbers again, so a higher one isn't enough for
//! that: if the directory doesn't tell which came first, the write is set aside. For the same
//! reason an update from [`SpooledBackend::enqueue`] doesn't go over the value of such a write that
//! had landed, unless that one was recorded first, and is set aside instead. Nothing is lost and nothing is applied by itself: see the section above for
//! what to do with the files. To have them delivered as before, run `recover_pending` with
//! 0.8.x, until nothing is left, before upgrading.
//!
//! A write of one of the keys that `enqueue` refuses, which releases up to v0.7.1 queued, is
//! dropped with a warning, and counted in [`RecoveryReport::resolved`].
//!
//! A process that still runs 0.8.x and shares the directory can't read the bodies that this version
//! queues, as they are stored in another form. It counts them as still pending, and leaves them for this
//! one. But it goes on delivering, by its own rules, what 0.8.x queued. Upgrade them all.
//!
//! # Sweeps and files
//!
//! Not run automatically: like [`crate::txn_update::recover_stale_updates`],
//! calling [`SpooledBackend::recover_pending`] at startup and periodically is the
//! embedding application's job — this crate has no scheduler of its own. A queued write is
//! acted on by one task of a process at a time, and one in the file of another process only
//! once that file is adopted, which `redb`'s lock allows only after that process let go of it.
//!
//! One `redb` file per [`SpooledBackend`] instance, not one per directory:
//! `redb` locks its file exclusively, so a second opener — another backend in
//! the same process, a CLI run beside a server, two short-lived hook
//! processes — would fail every `enqueue` with "database already open" if
//! they shared one. Each instance names its own file the first time it queues, and
//! [`SpooledBackend::recover_pending`] also adopts every sibling file nobody
//! holds open any more (a crashed or exited process's), delivers it and
//! deletes it once empty.
//!
//! A sibling younger than a minute is not opened at all, since it may still be on
//! its way to being locked by its creator, and one somebody holds open is its
//! holder's to deliver. A sweep can't tell what either holds, so it counts them in
//! [`RecoveryReport::skipped_files`]: run another one later.
//!
//! A process that is killed while it creates its file leaves a `.s3db-spool-*.tmp`, in which nothing was
//! queued yet, and sweeps delete it. One that 0.8.x left half made has the name of any other. It is deleted
//! too if it shows that nothing was ever written after its header.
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
//! Otherwise the directory belongs to exactly one backend: recovery delivers a
//! sibling's writes to *this* instance's `inner`. That goes for a driver
//! from outside this crate, for an `s3`/`r2` one wrapped before it gets here,
//! and for files written before owners were named, which any backend adopts.

use crate::atomic::{AtomicBackend, BatchOp, BatchOutcome};
use crate::backend::{Backend, Cas, DeleteOutcome, ListPage};
use crate::blocking::{self, Reach};
use crate::bootstrap::ENCRYPTION_META_KEY;
use crate::collection::Collection;
use crate::error::{ErrorKind, check};
use crate::index_hash::INDEX_HASH_KEY;
use crate::landing::Shared;
use crate::redb_file;
use anyhow::{Context, Result};
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use serde::{Deserialize, Serialize};
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, SystemTime};
use tokio::sync::Notify;

mod body;
mod dropping;
mod file;
mod order;
mod pulse;
mod queued;
mod rejected;
mod sending;
mod turns;

use file::SpoolFile;
pub(crate) use order::Wanted;
use order::{Left, Order};
use pulse::{Pulse, Waiting, watched};
pub(crate) use queued::{Counts, Queued};
pub(crate) use rejected::Rejected;
use sending::{CUT_OFF, Change, CutOffs, Kind, LateByKey, NotedCutOffs};
use turns::{DeliveryTurn, Doomed, Turns};

const TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("pending_writes");
const DB_EXTENSION: &str = "redb";

/// How much [`SpooledBackend::enqueue`] lets a spool directory hold, 256 MiB, unless
/// [`SpooledBackend::with_max_queued_bytes`] says otherwise.
pub const DEFAULT_MAX_QUEUED_BYTES: NonZeroU64 = NonZeroU64::new(256 * 1024 * 1024).unwrap();

/// Whether `key` is of an object that must not be written late: what the bucket's data is
/// opened with, and what this crate keeps about an operation. Whoever asked for it goes on
/// with what was there before.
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

/// Whether [`SpooledBackend::enqueue`] refuses `key`: besides those of [`is_never_late`], what is removed by going over
/// its directory, and only in part ([`Collection::forget_deleted_history`], [`crate::db::Database::destroy`]). One that is
/// queued isn't seen there, and would come back once delivered. Only this crate writes them, never through the queue.
///
/// Apart from the others, as those are dropped if they are found queued: 0.8.x left the copies of history whose
/// write failed there, and a person may want them.
fn is_never_queued(key: &str) -> bool {
    is_never_late(key) || key.contains("/.history/") || crate::db::is_data_key(key)
}

/// A sibling file younger than this is left alone by recovery even when it
/// opens: `redb` creates the file before it takes the lock, so a brand-new
/// one may belong to an owner still between those two steps.
const MIN_ORPHAN_AGE: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PendingWrite {
    key: String,
    expected_etag: Option<String>,
    #[serde(with = "body")]
    body: Vec<u8>,
    /// Higher than that of every write queued before it in the same directory, by any
    /// process. Zero if an earlier version queued it, which is before all of those.
    #[serde(default)]
    order: u64,
    /// Whether [`SpooledBackend::enqueue`] accepted it. Otherwise 0.8.x or older left it here
    /// behind the back of a caller who was told that it failed.
    ///
    /// A field, and not a table of its own: a sweep of 0.8.x takes a file without its table
    /// for an empty one, and deletes it.
    #[serde(default)]
    accepted: bool,
}

/// How many times a sweep looks again at a key that somebody else is writing.
const MAX_REDO_ATTEMPTS: u32 = 5;

/// Digits of [`random_op_id`].
const OP_ID_LEN: usize = 32;

pub(crate) fn random_op_id() -> Result<String> {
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
    /// Set by the job that creates it, so that the file isn't lost for this instance if whoever asked
    /// for it goes away meanwhile: the next one would make another, and leave that one to be swept.
    own: Arc<OnceLock<SpoolFile>>,
    /// Held by the job that creates it.
    creating: Arc<Mutex<()>>,
    /// Op ids a task of this process is acting on, the writes on their way, and the files it has adopted (see
    /// [`file_claim`]) — see [`Claim`].
    claims: Arc<Claims>,
}

#[derive(Default)]
struct Claims {
    /// Each with the call that took it. A plain lock: held only for one insert or remove, never
    /// across an `.await`.
    held: Mutex<HashMap<String, Arc<Pulse>>>,
    /// Woken whenever a [`Claim`] is released, for [`WriteSpool::claim_waiting`], and when a change of
    /// `late` or a delivery of `turns` ends.
    released: Notify,
    /// What the changes that nobody waits for any more take, see [`sending`].
    given_up_bytes: AtomicUsize,
    /// Those changes.
    late: Mutex<LateByKey>,
    cut_off: Mutex<CutOffs>,
    noted_cut_offs: NotedCutOffs,
    turns: Mutex<Turns>,
}

/// What the claim of a write that is on its way to the store starts with.
const WRITING: &str = "writing-";

/// What to claim for a whole file: a path, which no op id looks like.
fn file_claim(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

/// Exclusive right to act on one intent, or one file, within this process, released on
/// drop — including when the future holding it is cancelled, which leaves the
/// intent as a crash would: pending, and replayable by the next sweep.
///
/// A job that changes something under a claim, or a write that was sent, has a share of it, as it goes on
/// after its future is dropped: it could otherwise undo what somebody else has done with the intent
/// since, such as bring back the file of a write that a person had dealt with.
struct Claim {
    claims: Arc<Claims>,
    op_id: String,
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.claims
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.op_id);
        self.claims.released.notify_waiters();
    }
}

impl WriteSpool {
    fn new(root: PathBuf, owner: Option<String>, noted_cut_offs: NotedCutOffs) -> Self {
        // From the start: what an earlier process left there is waiting to be sent.
        blocking::keep_out(&root, Reach::Below);
        WriteSpool {
            order: Order::new(root.clone(), owner.clone()),
            root,
            owner,
            own: Arc::default(),
            creating: Arc::default(),
            claims: Arc::new(Claims {
                noted_cut_offs,
                ..Claims::default()
            }),
        }
    }

    /// `None` while another task of this process holds `op_id`.
    fn claim(&self, op_id: &str) -> Option<Arc<Claim>> {
        self.claim_or_holder(op_id).ok()
    }

    /// If it is held already, by whom.
    fn claim_or_holder(&self, op_id: &str) -> Result<Arc<Claim>, Arc<Pulse>> {
        let mut held = self.claims.held.lock().unwrap_or_else(PoisonError::into_inner);
        match held.entry(op_id.to_string()) {
            Entry::Occupied(holder) => Err(Arc::clone(holder.get())),
            Entry::Vacant(free) => {
                free.insert(pulse::current());
                Ok(Arc::new(Claim {
                    claims: Arc::clone(&self.claims),
                    op_id: op_id.to_string(),
                }))
            }
        }
    }

    /// Waits until nobody else holds `op_id`. Fails if nobody goes on with the call that does.
    async fn claim_waiting(&self, op_id: &str) -> Result<Arc<Claim>> {
        let mut waiting = Waiting::new(&self.claims);
        loop {
            let released = waiting.released();
            tokio::pin!(released);
            released.as_mut().enable();
            match self.claim_or_holder(op_id) {
                Ok(claim) => return Ok(claim),
                Err(holder) => waiting.for_a_while(&holder, released).await?,
            }
        }
    }

    /// Waits for the writes that are on their way to the store, but not for those that begin
    /// meanwhile, or in a busy process it would never end. Fails if nobody goes on with one, and while one that was
    /// cut off may still get there.
    async fn writes_ended(&self) -> Result<()> {
        let writing: Vec<String> = {
            let claimed = self.claims.held.lock().unwrap_or_else(PoisonError::into_inner);
            claimed.keys().filter(|id| id.starts_with(WRITING)).cloned().collect()
        };
        for id in writing {
            self.claim_waiting(&id).await?;
        }
        // After waiting: it could have happened to one of them.
        self.learn_cut_offs().await;
        self.ensure_none_cut_off()
    }

    fn owned_name(&self, id: &str) -> String {
        match &self.owner {
            Some(owner) => format!("{owner}-{id}"),
            None => id.to_string(),
        }
    }

    /// The file of this instance, with a name of its own if it has to be created.
    async fn own_file(&self) -> Result<&SpoolFile> {
        if self.own.get().is_none() {
            let stem = self.owned_name(&random_op_id()?);
            let path = self.root.join(format!("{stem}.{DB_EXTENSION}"));
            let (own, creating) = (Arc::clone(&self.own), Arc::clone(&self.creating));
            blocking::run(move || {
                let _turn = creating.lock().unwrap_or_else(PoisonError::into_inner);
                if own.get().is_none() {
                    // Nobody else sets it while the lock is held.
                    let _ = own.set(SpoolFile::create(path)?);
                }
                anyhow::Ok(())
            })
            .await
            .context("spool open task panicked")??;
        }
        self.own.get().context("the spool file of this instance is missing")
    }

    /// Queues a write, and records its order for the processes that can't look in here. All in
    /// one blocking task, so that a caller that is dropped leaves neither half done. `mark` is that of a
    /// write on its way, kept until it is in the queue, where whoever waits for those looks next.
    async fn record_intent(
        &self,
        (claim, mark): (Arc<Claim>, Arc<Claim>),
        key: &str,
        expected_etag: Option<&str>,
        body: Vec<u8>,
        max_queued_bytes: u64,
    ) -> Result<()> {
        let file = self.own_file().await?;
        let own = file.path().to_path_buf();
        let order = self.order.clone();
        let root = self.root.clone();
        let mut pending = PendingWrite {
            key: key.to_string(),
            expected_etag: expected_etag.map(str::to_string),
            body,
            order: 0,
            accepted: true,
        };
        file.run_if_there(move |db| -> Result<()> {
            let _mark = mark;
            let others = size_of_others(&root, &own)?;
            let write_txn = redb_file::begin_write(db)?;
            // Inside the transaction, so that `Order::forget` never misses a write that has
            // its number and isn't in the table yet.
            pending.order = order.next(std::slice::from_ref(&pending.key))?;
            let serialized = rmp_serde::to_vec_named(&pending).context("serializing pending write")?;
            let size = serialized.len() as u64;
            let mut queued = db.queued_bytes();
            // Not `Overloaded`: that asks for another try, and this never fits.
            check!(
                InvalidInput,
                size <= max_queued_bytes,
                "a write of {size} bytes can't be queued in {}: the whole queue holds {max_queued_bytes} at most",
                root.display()
            );
            check!(
                Overloaded,
                others.saturating_add(*queued).saturating_add(size) <= max_queued_bytes,
                "the write queue in {} is full: {} bytes queued here, {others} in the files of others, {size} more \
                 asked for, {max_queued_bytes} at most. Nothing was queued: deliver what there is with \
                 SpooledBackend::recover_pending",
                root.display(),
                *queued
            );
            {
                let mut table = write_txn.open_table(TABLE).context("opening spool table")?;
                table
                    .insert(claim.op_id.as_str(), serialized.as_slice())
                    .context("recording pending write")?;
            }
            let committed = redb_file::commit(write_txn, "queueing a write");
            match &committed {
                Ok(()) => *queued += size,
                // It may be queued, and then what is done to its key from now on has to find it.
                Err(e) if ErrorKind::of(e) == ErrorKind::Unconfirmed => {}
                Err(_) => return committed,
            }
            drop(queued);
            // Not an error: the write is queued, and whoever got one would think it isn't.
            if let Err(e) = order.leave(&pending.key, [Left::of(&claim.op_id, &pending)]) {
                tracing::warn!(target: "s3db::spool", key = %crate::redact::key(&pending.key), cause = %crate::redact::cause(e.as_ref()), "couldn't record the order of a queued write, the next sweep of this process does");
            }
            committed
        })
        .await
    }

    /// Takes a write out of `file`, this instance's or one it has adopted.
    async fn clear_intent(&self, file: &SpoolFile, claim: &Arc<Claim>) -> Result<()> {
        let held = Arc::clone(claim);
        let key = file
            .run(move |db| -> Result<Option<String>> {
                let claim = held;
                let write_txn = redb_file::begin_write(db)?;
                let (size, key) = {
                    let mut table = write_txn.open_table(TABLE).context("opening spool table")?;
                    let removed = table.remove(claim.op_id.as_str()).context("clearing pending write")?;
                    removed.map_or((0, None), |write| {
                        let write = write.value();
                        let pending = crate::msgpack::from_slice::<PendingWrite>(write).ok();
                        (write.len() as u64, pending.map(|pending| pending.key))
                    })
                };
                redb_file::commit(write_txn, "clearing a queued write")?;
                let mut queued = db.queued_bytes();
                *queued = queued.saturating_sub(size);
                Ok(key)
            })
            .await?;
        // Only once it is gone for good. Without this line the log of the key just keeps more than it has to.
        if let Some(key) = key {
            let op_id = claim.op_id.clone();
            let logged = crate::redact::key(&key);
            let cleared = self.ordering_under([claim], move |order| order.cleared(&key, &op_id));
            if let Err(e) = cleared.await {
                tracing::warn!(target: "s3db::spool", key = %logged, cause = %crate::redact::cause(e.as_ref()), "couldn't record that a write left its queue");
            }
        }
        Ok(())
    }

    /// Sibling spool files under `root` old enough to be adopted — see
    /// [`MIN_ORPHAN_AGE`] —, each with its modification time; the younger ones
    /// are added to `skipped`. Whether a candidate is actually abandoned is only
    /// known once opening it succeeds.
    async fn orphan_candidates(&self, skipped: &mut Vec<PathBuf>) -> Result<Vec<(PathBuf, SystemTime)>> {
        let own = self.own.get().map(|file| file.path().to_path_buf());
        let (root, owner) = (self.root.clone(), self.owner.clone());
        let (found, young) = blocking::run(move || {
            let mut young = Vec::new();
            let found = list_orphans(&root, owner.as_deref(), own.as_deref(), &mut young);
            (found, young)
        })
        .await
        .context("spool listing task panicked")?;
        skipped.extend(young);
        found
    }
}

/// See [`WriteSpool::orphan_candidates`]. `young` has those it saw, also after an error.
fn list_orphans(
    root: &Path,
    owner: Option<&str>,
    own: Option<&Path>,
    young: &mut Vec<PathBuf>,
) -> Result<Vec<(PathBuf, SystemTime)>> {
    let listing = || format!("listing {}", root.display());
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e).with_context(listing),
    };
    let mut out = Vec::new();
    for entry in entries {
        let entry = entry.with_context(listing)?;
        let path = entry.path();
        if Some(path.as_path()) == own || !may_be_adopted(owner, &path) {
            continue;
        }
        let old_enough = entry
            .metadata()
            .ok()
            .and_then(|m| m.modified().ok())
            .filter(|modified| modified.elapsed().is_ok_and(|age| age >= MIN_ORPHAN_AGE));
        match old_enough {
            Some(modified) => out.push((path, modified)),
            None => young.push(path),
        }
    }
    Ok(out)
}

/// Whether `path` is a spool file that a backend of `owner` may take over. One with no
/// owner in its name may be anyone's: it was written by an earlier version, or by a
/// backend that can't name its store. Those are replayed as they always were.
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
        // With a job still creating it, nothing was queued in it, and a sweep gets it.
        if let Some(file) = Arc::get_mut(&mut self.own).and_then(OnceLock::take) {
            file.close_and_tidy();
        }
    }
}

/// What the spool files in `root` take on disk, but for `own`.
fn size_of_others(root: &Path, own: &Path) -> Result<u64> {
    let listing = || format!("listing {}", root.display());
    let mut size = 0;
    for entry in std::fs::read_dir(root).with_context(listing)? {
        let entry = entry.with_context(listing)?;
        let path = entry.path();
        if path == own || path.extension().is_none_or(|extension| extension != DB_EXTENSION) {
            continue;
        }
        size += match entry.metadata() {
            Ok(metadata) => metadata.len(),
            // Drained since it was listed.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        };
    }
    Ok(size)
}

/// Whether nothing is queued in `db`.
fn is_empty(db: &redb::Database) -> Result<bool> {
    let read_txn = db.begin_read().context("beginning spool read transaction")?;
    match read_txn.open_table(TABLE) {
        Ok(table) => table.is_empty().context("looking for queued writes"),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(true),
        Err(e) => Err(e).context("opening spool table"),
    }
}

/// How many writes [`SpooledBackend::leave`] records at a time.
const LEFT_AT_ONCE: usize = 256;

/// What a scan of one spool file found, without the writes themselves: a file may hold as much as the
/// limit of the queue, so they are taken out one by one with [`pending_one`].
#[derive(Default)]
struct Scan {
    /// The op ids of those that count, in the order they were queued.
    op_ids: Vec<String>,
    /// Entries that don't decode: writes nobody can replay, but not a reason
    /// to give up on the ones next to them.
    undecodable: usize,
}

/// The writes in `file` that `counts` accepts.
async fn scan(file: &SpoolFile, counts: impl Fn(&PendingWrite) -> bool + Send + 'static) -> Result<Scan> {
    file.run(move |db| -> Result<Scan> {
        let read_txn = db.begin_read().context("beginning spool read transaction")?;
        let table = match read_txn.open_table(TABLE) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Scan::default()),
            Err(e) => return Err(e).context("opening spool table"),
        };
        let mut undecodable = 0;
        let mut found = Vec::new();
        for entry in table.iter().context("scanning spool")? {
            let (op_id, value) = entry.context("reading spool entry")?;
            let op_id = op_id.value();
            match crate::msgpack::from_slice::<PendingWrite>(value.value()) {
                Ok(pending) if counts(&pending) => found.push((pending.order, op_id.to_string())),
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!(target: "s3db::spool", op_id, cause = %crate::redact::cause(&e), "skipping an undecodable pending write");
                    undecodable += 1;
                }
            }
        }
        found.sort_unstable();
        let op_ids = found.into_iter().map(|(_, op_id)| op_id).collect();
        Ok(Scan { op_ids, undecodable })
    })
    .await
}

/// What is to be recorded of the writes `op_ids`, by key, for those that are still in `file`.
async fn left_by_key(file: &SpoolFile, op_ids: Vec<String>) -> Result<BTreeMap<String, Vec<Left>>> {
    file.run(move |db| {
        let mut by_key: BTreeMap<String, Vec<Left>> = BTreeMap::new();
        for op_id in op_ids {
            if let Some(pending) = read_one(db, &op_id)? {
                let left = Left::of(&op_id, &pending);
                by_key.entry(pending.key).or_default().push(left);
            }
        }
        Ok(by_key)
    })
    .await
}

async fn pending_one(file: &SpoolFile, op_id: String) -> Result<Option<PendingWrite>> {
    file.run(move |db| read_one(db, &op_id)).await
}

fn read_one(db: &redb::Database, op_id: &str) -> Result<Option<PendingWrite>> {
    let read_txn = db.begin_read().context("beginning spool read transaction")?;
    let table = match read_txn.open_table(TABLE) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e).context("opening spool table"),
    };
    let Some(value) = table.get(op_id).context("reading spool entry")? else {
        return Ok(None);
    };
    crate::msgpack::from_slice(value.value())
        .map(Some)
        .context("deserializing pending write")
}

/// Puts back the time an orphan had before it was opened: `redb` rewrites a file
/// on open, and one that looks new is left alone by the next sweep. The file was
/// old enough already, so this exposes no owner that [`MIN_ORPHAN_AGE`] protects.
async fn restore_modified(path: &Path, modified: SystemTime) {
    let file = path.to_path_buf();
    let restored = blocking::run(move || std::fs::File::options().write(true).open(file)?.set_modified(modified))
        .await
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
    let etag = crate::doubt::md5_etag(body);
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

/// Whether `driver` can have queued writes delivered.
pub(crate) fn takes_queued(driver: &dyn Backend) -> bool {
    let s3 = driver.as_any().downcast_ref::<crate::s3::S3Backend>();
    s3.is_none_or(crate::s3::S3Backend::takes_queued)
}

/// What came of delivering one queued write.
enum Redone {
    /// It is stored, or there is no longer any use for it.
    Settled,
    /// Never to be delivered, for this reason, but not to be lost either.
    SetAside(&'static str),
}

/// Result of one [`SpooledBackend::recover_pending`] sweep. Nothing is known to
/// be left only when both [`Self::still_pending`] and [`Self::skipped_files`] are
/// zero.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "writes that couldn't be replayed are only reported here"]
pub struct RecoveryReport {
    /// Queued writes that landed this sweep, that had landed before and just needed their
    /// record cleared, or that a later write or delete of their key made too old. See the
    /// [module documentation](self).
    pub resolved: usize,
    /// Pending writes still unresolved after this sweep — a real error on
    /// retry, not a conflict, or a key that was being removed through this
    /// backend just then. Left in place for the next sweep. Includes
    /// entries that can't be decoded, and a spool file that can't be read
    /// counts as one: it may hold more, or none. Those don't resolve by
    /// themselves, the log names them.
    pub still_pending: usize,
    /// Queued writes that won't be delivered, moved out of the queue this sweep: those
    /// whose key somebody else has written, those that the store can never hold, and those that
    /// 0.8.x or older left queued after an error. Each is now a file in the `rejected` directory
    /// of the spool, which the log names, and waits there for a person: later sweeps neither
    /// retry nor count it. See the [module documentation](self).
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

/// A backend with a durable local queue beside it, for [`Self::enqueue`]. Every call of
/// [`Backend`] goes to `inner` and is never applied later: see this module's doc comment.
pub struct SpooledBackend {
    pub(crate) inner: Arc<dyn Backend>,
    /// Shared with the changes that go on after their caller gives up on them.
    spool: Arc<WriteSpool>,
    max_queued_bytes: NonZeroU64,
    /// For a driver that [`takes_queued`] says can't have any.
    refuses_to_queue: bool,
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
        let refuses = !takes_queued(inner.as_ref());
        Self::with_owner(inner, spool_root, owner).refusing_to_queue(refuses)
    }

    /// [`Self::new`] for an `inner` that wraps the driver, which then can't be
    /// asked for the owner.
    pub(crate) fn with_owner(inner: Arc<dyn Backend>, spool_root: impl Into<PathBuf>, owner: Option<String>) -> Self {
        let root = spool_root.into();
        let noted_cut_offs = match crate::landing::offer(&root, inner.as_ref()) {
            true => None,
            false => Some(Arc::new(Shared::new(&root, CUT_OFF))),
        };
        SpooledBackend {
            inner,
            spool: Arc::new(WriteSpool::new(root, owner, noted_cut_offs)),
            max_queued_bytes: DEFAULT_MAX_QUEUED_BYTES,
            refuses_to_queue: false,
        }
    }

    pub(crate) fn refusing_to_queue(mut self, refuses: bool) -> Self {
        self.refuses_to_queue = refuses;
        self
    }

    fn ensure_queues(&self) -> Result<()> {
        check!(
            Refused,
            !self.refuses_to_queue,
            "no write can be queued or delivered from the queue yet with `experimental_arbitration`. Nothing was done"
        );
        Ok(())
    }

    /// Sets how much [`Self::enqueue`] lets the spool directory hold, instead of
    /// [`DEFAULT_MAX_QUEUED_BYTES`]. In the stack of [`crate::build_resilient_backend`] it is
    /// [`crate::ResilienceConfig::max_queued_bytes`].
    ///
    /// What counts is the writes queued by this backend, as they are stored, plus the whole
    /// size of the files of the others in the directory, as nobody can look into those. Such a
    /// file takes some 70 KiB to begin with, and may not shrink when its writes are delivered,
    /// so leave room for what each process may have had queued. A write takes the size of its body
    /// and some 100 bytes more, and one that doesn't fit in the limit by itself is refused however empty
    /// the queue is. Processes that queue at the same moment may go over the limit by a write each.
    ///
    /// **Give every process that shares the directory the same value.** It isn't stored there:
    /// each goes by its own, over what they all have queued. With different ones, the directory
    /// can grow up to the highest, and those with a lower one are refused meanwhile, even if
    /// they have queued nothing themselves.
    ///
    /// A lower limit than what is already queued drops nothing: `enqueue` refuses until enough
    /// is delivered.
    #[must_use]
    pub fn with_max_queued_bytes(mut self, max_queued_bytes: NonZeroU64) -> Self {
        self.max_queued_bytes = max_queued_bytes;
        self
    }

    /// Accepts a write to be delivered later by [`Self::recover_pending`], and returns once
    /// it is on local disk. It isn't sent now, even if the store is there.
    ///
    /// **This is a weaker promise than [`Backend::put_cas`]'s**, for writes that are better
    /// late than refused:
    ///
    /// - It is lost if this disk is before it is delivered, and nobody reads it until then.
    /// - The condition is checked on delivery. `expected_etag` is as in `put_cas`: `None`
    ///   creates, `Some` replaces that version. If it fails, the write ends in a file in the
    ///   `rejected` directory of the spool, which somebody has to look at
    ///   ([`RecoveryReport::set_aside`]).
    /// - A creation can bring back a key that was deleted from another machine, or through
    ///   another spool directory. See the [module documentation](self).
    ///
    /// The body is stored as given, so seal it first, under this same key. Nothing that goes
    /// with an entry (its history, its creation time, its index claims) is written, not even on delivery.
    ///
    /// Until it is delivered, reads, listings, [`crate::ReadSnapshot`], backups and `reindex` go by what the store has, and
    /// don't see it. What would lose it, or be undone by it, does: removals drop it, and
    /// [`crate::migrate::migrate_entries`] and a restore into an empty collection fail until it is delivered.
    ///
    /// ```
    /// use s3db::{Cipher, CompressionStrategy, SpooledBackend};
    ///
    /// async fn log(spool: &SpooledBackend, cipher: &Cipher, id: &str, line: &[u8]) -> anyhow::Result<()> {
    ///     let key = format!("audit/{id}.bin");
    ///     let sealed = cipher.seal(&key, line, CompressionStrategy::None)?;
    ///     spool.enqueue(&key, sealed, None).await
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::InvalidInput`] if the write alone is over the limit of the queue,
    /// [`crate::ErrorKind::Overloaded`] if the queue is full ([`Self::with_max_queued_bytes`]), and
    /// [`crate::ErrorKind::InvalidInput`] for a key that this crate keeps its own state in. Any other
    /// is of the local disk: [`crate::ErrorKind::Unconfirmed`] if it was the commit to disk that
    /// failed, and then the write may be queued or not. After any other error it isn't. A disk
    /// that was full or failed stops nothing for good: the next call opens the file again. If the
    /// file is no longer in its directory, or is another one, this is
    /// [`crate::ErrorKind::Config`]. If the call is cancelled the write may be queued.
    pub async fn enqueue(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<()> {
        self.ensure_queues()?;
        check!(
            InvalidInput,
            !is_never_queued(key),
            "{key} can't be queued: applied late, it could undo what was done meanwhile"
        );
        watched(async {
            let mark = self.spool.mark_writing()?;
            let op_id = random_op_id()?;
            // Before it is in the queue, so that no sweep delivers it without its order.
            let claim = self
                .spool
                .claim(&op_id)
                .context("spool op id already in use (random id collision)")?;
            let max_queued_bytes = self.max_queued_bytes.get();
            self.spool
                .record_intent((claim, mark), key, expected_etag, body, max_queued_bytes)
                .await
        })
        .await
    }

    /// Delivers every write that this instance has queued, or an earlier owner of a sibling
    /// file that no longer holds it open. See this module's doc comment for what becomes of
    /// each, and why this isn't called automatically. Safe to run concurrently with writes
    /// and with itself.
    pub async fn recover_pending(&self) -> Result<RecoveryReport> {
        self.ensure_queues()?;
        watched(self.sweep()).await
    }

    async fn sweep(&self) -> Result<RecoveryReport> {
        let mut report = RecoveryReport::default();
        let mut skipped = Vec::new();
        let candidates = self.spool.orphan_candidates(&mut skipped).await;
        let has_unseen = !skipped.is_empty();
        if let Some(own) = self.spool.own.get() {
            self.leave_own(own).await;
        }
        for (path, modified) in candidates.iter().flatten() {
            self.leave_orphan(path, *modified).await;
        }
        if let Some(own) = self.spool.own.get() {
            let replayed = self.replay(own, has_unseen, &mut report).await;
            report.contain(own.path(), replayed.map(drop));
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

    /// Records the order of the writes of this instance that nobody has in hand:
    /// [`Self::enqueue`] does it, so this is for what it couldn't record.
    async fn leave_own(&self, own: &SpoolFile) {
        let left = async {
            for op_ids in scan(own, |_| true).await?.op_ids.chunks(LEFT_AT_ONCE) {
                let claims: Vec<_> = op_ids.iter().filter_map(|op_id| self.spool.claim(op_id)).collect();
                // Read once they can't change: one that was delivered since the scan must not be
                // there, or an older version could go over it.
                let held = claims.iter().map(|claim| claim.op_id.clone()).collect();
                self.leave(own, held, &claims).await?;
            }
            anyhow::Ok(())
        };
        if let Err(e) = left.await {
            tracing::warn!(target: "s3db::spool", cause = %crate::redact::cause(e.as_ref()), "couldn't record the order of the queued writes");
        }
    }

    /// Records the order of the writes in the file of a process that is gone, before any is
    /// delivered: it may have died with one of them stored. What fails here is for
    /// [`Self::adopt`] to report.
    async fn leave_orphan(&self, path: &Path, modified: SystemTime) {
        let Some(claim) = self.spool.claim(&file_claim(path)) else {
            return;
        };
        let left = async {
            let Some(file) = SpoolFile::open_if_unlocked(path.to_path_buf()).await? else {
                return Ok(());
            };
            let left = async {
                for op_ids in scan(&file, |_| true).await?.op_ids.chunks(LEFT_AT_ONCE) {
                    self.leave(&file, op_ids.to_vec(), [&claim]).await?;
                }
                anyhow::Ok(())
            };
            let left = left.await;
            file.close().await?;
            restore_modified(path, modified).await;
            left
        };
        if let Err(e) = left.await {
            tracing::debug!(target: "s3db::spool", path = %path.display(), error = %e, "couldn't record the order of an orphan's writes");
        }
    }

    /// Records the order of the writes `op_ids` of `file`, which `claims` hold.
    async fn leave(
        &self,
        file: &SpoolFile,
        op_ids: Vec<String>,
        claims: impl IntoIterator<Item = &Arc<Claim>>,
    ) -> Result<()> {
        let by_key = left_by_key(file, op_ids).await?;
        self.spool
            .ordering_under(claims, move |order| {
                by_key
                    .into_iter()
                    .try_for_each(|(key, left)| order.leave_missing(&key, left))
            })
            .await
    }

    /// Forgets the order of what is no longer queued anywhere. Nothing depends on it, so a
    /// failure is only logged.
    async fn forget_order(&self) {
        let owner = self.spool.owner.clone();
        let is_spool = move |path: &Path| may_be_adopted(owner.as_deref(), path);
        let forgotten = match self.spool.own.get() {
            Some(own) => {
                let (order, path) = (self.spool.order.clone(), own.path().to_path_buf());
                own.run(move |db| order.forget(Some((&path, db)), is_spool)).await
            }
            None => self.spool.ordering(move |order| order.forget(None, is_spool)).await,
        };
        if let Err(e) = forgotten {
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
        let outcome = match SpoolFile::open_if_unlocked(path.to_path_buf()).await {
            Ok(None) => {
                report.skipped_files += 1;
                return Ok(());
            }
            Ok(Some(file)) => self.drain(file, has_unseen, report).await,
            Err(e) => Err(e),
        };
        restore_modified(path, modified).await;
        outcome
    }

    /// Replays an orphan's entries and deletes it once empty.
    async fn drain(&self, file: SpoolFile, has_unseen: bool, report: &mut RecoveryReport) -> Result<()> {
        let path = file.path().to_path_buf();
        let replayed = self.replay(&file, has_unseen, report).await;
        // Asked of the file itself: a sweep that was given up may have left a write in the hand of
        // a job of its own, and that one isn't counted, but it is still queued here alone.
        let is_empty = file.run(|db| is_empty(db)).await;
        file.close().await?;
        let left = replayed?;
        if is_empty? {
            blocking::on_path(&path, std::fs::remove_file)
                .await
                .with_context(|| format!("removing drained spool {}", path.display()))?;
        } else if left == 0 {
            // Nobody else reports what is left in this one.
            report.still_pending += 1;
        }
        Ok(())
    }

    /// Replays one spool file's entries; returns how many are still pending. `has_unseen`
    /// is that of [`Self::redo`].
    async fn replay(&self, file: &SpoolFile, has_unseen: bool, report: &mut RecoveryReport) -> Result<usize> {
        let scan = scan(file, |_| true).await?;
        let mut still_pending = scan.undecodable;
        for op_id in scan.op_ids {
            // Held by another sweep or a delete, or being queued right now: theirs to
            // finish.
            let Some(claim) = self.spool.claim(&op_id) else {
                continue;
            };
            // The scan above may predate the owner clearing it.
            let Some(pending) = pending_one(file, op_id.clone()).await? else {
                continue;
            };
            let key = crate::redact::key(&pending.key);
            // It isn't waited for, as it may be waiting for what this sweep holds.
            let Some(turn) = self.spool.delivery_turn(&pending) else {
                tracing::debug!(target: "s3db::spool", op_id, "the key of a pending write is being removed");
                still_pending += 1;
                continue;
            };
            let redone = self.redo((&claim, &turn), &pending, has_unseen).await;
            drop(turn);
            match redone {
                Ok(Redone::Settled) => {
                    self.spool.clear_intent(file, &claim).await?;
                    report.resolved += 1;
                }
                Ok(Redone::SetAside(reason)) => match self.spool.set_aside(&claim, pending).await {
                    Ok(path) => {
                        tracing::warn!(target: "s3db::spool", op_id, key, set_aside = %path.display(), reason, "set aside a queued write, to be resolved by hand");
                        self.spool.clear_intent(file, &claim).await?;
                        report.set_aside += 1;
                    }
                    Err(e) => {
                        tracing::warn!(target: "s3db::spool", op_id, key, cause = %crate::redact::cause(e.as_ref()), "couldn't set aside a queued write that won't be delivered: it stays queued");
                        still_pending += 1;
                    }
                },
                Err(e) if crate::backend::never_lands(&e) => match self.spool.set_aside(&claim, pending).await {
                    Ok(path) => {
                        tracing::warn!(target: "s3db::spool", op_id, key, set_aside = %path.display(), cause = %crate::redact::cause(e.as_ref()), "set aside a pending write that the store can never hold, to be resolved by hand");
                        self.spool.clear_intent(file, &claim).await?;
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
    async fn redo(
        &self,
        (claim, turn): (&Arc<Claim>, &Arc<DeliveryTurn>),
        pending: &PendingWrite,
        has_unseen: bool,
    ) -> Result<Redone> {
        let op_id = claim.op_id.as_str();
        let key = pending.key.as_str();
        // Queued by an earlier release. If it did land there is nothing to do either, so
        // this doesn't wait for the store to answer.
        if is_never_late(key) {
            tracing::warn!(target: "s3db::spool", key = %crate::redact::key(key), "dropped a queued write of the bucket's configuration, or of the state of an operation, never confirmed to whoever made it: applied now, it could undo what they have done since. Run that operation again if it is still wanted");
            return Ok(Redone::Settled);
        }
        // One without a condition, which could undo this delivery. Looked at even before finding out that it had landed, as
        // its record would be gone by then.
        let delivery = Change::delivery(pending);
        anyhow::ensure!(
            self.spool.late_before(&delivery).is_none(),
            "{key}: a change that its caller gave up on hasn't ended yet"
        );
        self.spool.learn_cut_offs().await;
        self.spool.ensure_lands_last(&delivery)?;
        let creates = pending.expected_etag.is_none();
        let mut has_conflicted = false;
        for _ in 0..MAX_REDO_ATTEMPTS {
            let owned = key.to_string();
            let past = self.spool.ordering(move |order| order.past(&owned)).await?;
            // Its record outlived it, by a crash or a failure to clear it. Whatever became of the key
            // since, sending it again could only undo that.
            if past.has_landed(op_id) {
                tracing::info!(target: "s3db::spool", key = %crate::redact::key(key), "cleared a queued write that had been delivered already");
                return Ok(Redone::Settled);
            }
            if past.was_dropped(op_id) {
                return Ok(Self::outdated(key));
            }
            let is_behind = past.is_behind(pending);
            // Uncached, or its etag could be of a version that is no longer there.
            let stored = match self.inner.get_uncached(key).await {
                Ok((body, etag)) => etag.map(|etag| (body, etag)),
                // S3 rejects even the read of a key it can't hold, and only the
                // write tells that from a rejection that can be put right. Being
                // conditional, it is safe without this check.
                Err(e) if crate::backend::is_permanent(&e) && !is_behind => None,
                Err(e) if creates && has_conflicted => {
                    // The key existed, perhaps by this very write. The next sweep has to
                    // know, or it could undo a deletion.
                    self.meet_another(claim, pending).await?;
                    return Err(e);
                }
                Err(e) => return Err(e),
            };
            if stored.as_ref().is_some_and(|(body, _)| *body == pending.body) {
                self.spool.land(claim, pending).await;
                return Ok(Redone::Settled);
            }
            if is_behind {
                return Ok(match &stored {
                    None if past.is_overtaken(op_id, pending) => Self::outdated(key),
                    None => Redone::SetAside(
                        "0.8.x or older left it queued, and it can't be told whether its key was written or deleted before or after",
                    ),
                    Some((body, _)) if pending.accepted && !creates && past.was_queued(body) => Self::outdated(key),
                    Some(_) => Redone::SetAside("its key has been written since"),
                });
            }
            // After the read above: a write gone by then had been archived by then.
            if creates && self.is_archived(key, &pending.body).await? {
                tracing::info!(target: "s3db::spool", key = %crate::redact::key(key), "a pending creation had landed and its value was replaced or deleted since: dropped");
                return Ok(Redone::Settled);
            }
            // With something there it is set aside as well, below.
            if creates && stored.is_none() && past.may_be_removed(pending) {
                return Ok(Redone::SetAside(
                    "its key had another value that somebody was deleting, with no answer from the store, and has none now",
                ));
            }
            // Its caller was told that it failed, or died without an answer, and may have acted
            // on that since: only a person can tell whether it is still wanted.
            if !pending.accepted {
                return Ok(Redone::SetAside(
                    "0.8.x or older left it queued after an error, and this version doesn't apply those",
                ));
            }
            // Never over another value, not even one that was queued before it: whoever
            // claimed the key with that one may have seen by now that it is theirs.
            if creates && (stored.is_some() || has_conflicted || past.has_met_another(op_id)) {
                return Ok(Redone::SetAside("its key already had another value"));
            }
            let under = stored
                .as_ref()
                .and_then(|(body, etag)| Some((etag.as_str(), past.under(op_id, pending, body)?)));
            let expected_etag = match under {
                Some((etag, below)) => {
                    // Before it is sent, or a crash would leave the next one without a way to
                    // tell what this one replaced.
                    let left = Left::of(op_id, pending).over(etag, below);
                    let owned = key.to_string();
                    self.spool
                        .ordering_under([claim], move |order| order.leave(&owned, [left]))
                        .await?;
                    Some(etag)
                }
                None if has_conflicted && stored.is_some() && has_unseen => {
                    anyhow::bail!("{key}: a spool file that can't be looked into yet may tell whose value is there");
                }
                None if has_conflicted => {
                    return Ok(Redone::SetAside("the version it was to replace isn't there any more"));
                }
                None => pending.expected_etag.as_deref(),
            };
            match self.deliver((claim, turn), pending, expected_etag).await {
                Ok(Cas::Ok) => {
                    self.spool.land(claim, pending).await;
                    return Ok(Redone::Settled);
                }
                Err(e) if !(creates && crate::backend::is_unexplained_conflict(&e)) => return Err(e),
                Ok(Cas::Conflict) | Err(_) => has_conflicted = true,
            }
        }
        anyhow::bail!("{key}: others kept writing it")
    }

    /// Sends a queued write. Its claim and its turn are held until that ends, also if the sweep is given up: a delete
    /// of the key has to wait for it, and a sweep not to take the write for one that nobody sent.
    async fn deliver(
        &self,
        (claim, turn): (&Arc<Claim>, &Arc<DeliveryTurn>),
        pending: &PendingWrite,
        expected_etag: Option<&str>,
    ) -> Result<Cas> {
        let held = (self.spool.mark_writing()?, Arc::clone(claim), Arc::clone(turn));
        let (inner, key, body) = (Arc::clone(&self.inner), pending.key.clone(), pending.body.clone());
        let expected_etag = expected_etag.map(str::to_string);
        let write = async move { inner.put_cas(&key, body, expected_etag.as_deref()).await };
        self.spool.send(Change::delivery(pending), held, write)?.await
    }

    fn outdated(key: &str) -> Redone {
        tracing::info!(target: "s3db::spool", key = %crate::redact::key(key), "dropped a queued write of a key that has been written or deleted since");
        Redone::Settled
    }

    /// Records that the key of a queued creation was there when it was sent.
    async fn meet_another(&self, claim: &Arc<Claim>, pending: &PendingWrite) -> Result<()> {
        let left = Left::of(&claim.op_id, pending).met_another();
        let key = pending.key.clone();
        self.spool
            .ordering_under([claim], move |order| order.leave(&key, [left]))
            .await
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

    /// Sends `change`, which is what `work` does, and once `is_done` says that it was applied, records that its
    /// keys are past what was queued for them before.
    ///
    /// Every write that this instance has queued for one of `doomed`, the keys it deletes, is held until it
    /// ends, and none that a sweep adopts is delivered to them meanwhile. Only once the keys are gone are those writes:
    /// one that was accepted isn't lost to a delete that failed. Claims are taken in the order of the queue, so two of
    /// these can't deadlock.
    async fn change<T: Send + 'static>(
        &self,
        change: Change,
        doomed: HashSet<String>,
        work: impl Future<Output = Result<T>> + Send + 'static,
        is_done: impl FnOnce(&T) -> bool + Send + 'static,
    ) -> Result<T> {
        watched(self.number_and_send((change, None), doomed, work, is_done)).await
    }

    /// Whether each of `keys` has that `version` now. Only then is a creation that was queued before of no use, whatever
    /// becomes of the delete: its caller may have got to know the version long ago, and the key been free since.
    async fn has_version(&self, keys: &[String], version: &str) -> bool {
        for key in keys {
            let read = self.inner.get_uncached(key).await;
            if !read.is_ok_and(|(_, etag)| etag.as_deref() == Some(version)) {
                return false;
            }
        }
        true
    }

    /// `removed` is the version that a [`Kind::Remove`] is to delete.
    async fn number_and_send<T: Send + 'static>(
        &self,
        (change, removed): (Change, Option<&str>),
        doomed: HashSet<String>,
        work: impl Future<Output = Result<T>> + Send + 'static,
        is_done: impl FnOnce(&T) -> bool + Send + 'static,
    ) -> Result<T> {
        // From the first moment: what it brings may be sealed already, under a key about to be forgotten.
        let mark = self.spool.mark_writing()?;
        self.spool.late_ended(&change).await?;
        let doomed = Arc::new(doomed);
        // Not to take back: nobody asked for the key to be without a value, so what is delivered to it may stay.
        let turn = match doomed.is_empty() || change.kind == Kind::TakeBack {
            true => None,
            false => Some(self.spool.removal_turn(Doomed::Keys(Arc::clone(&doomed))).await?),
        };
        let mut held = Vec::new();
        if let Some(own) = self.spool.own.get()
            && !doomed.is_empty()
        {
            for op_id in scan(own, move |pending| doomed.contains(&pending.key)).await?.op_ids {
                held.push(self.spool.claim_waiting(&op_id).await?);
            }
        }
        self.spool.learn_cut_offs().await;
        let number = self.number(&change.keys).await;
        let (spool, keys) = (Arc::clone(&self.spool), Arc::clone(&change.keys));
        // Before it is sent: if this process dies then, or nobody is told what became of it, what is queued for the key
        // would otherwise be delivered after a delete that others may find done.
        let removal = match removed {
            Some(version) if number.is_some() && self.has_version(&keys, version).await => number,
            _ => None,
        };
        if let Some(number) = removal {
            spool.order.note_removals(&keys, number, false).await;
        }
        let work = async move {
            let outcome = work.await;
            let has_failed = match &outcome {
                Ok(outcome) => !is_done(outcome),
                Err(e) => crate::backend::is_permanent(e),
            };
            if let Some(number) = removal.filter(|_| has_failed) {
                spool.order.note_removals(&keys, number, true).await;
            }
            let outcome = outcome?;
            if has_failed {
                return Ok(outcome);
            }
            if let Some(number) = number {
                spool.order.settle_all(&keys, number, &held).await;
            }
            if let Some(own) = spool.own.get() {
                for claim in &held {
                    // Whatever kept it there: the keys are gone, so it can't say that nothing was done.
                    let cleared = spool.clear_intent(own, claim).await;
                    cleared.map_err(|e| {
                        ErrorKind::Unconfirmed.context(e, "deleted, but a queued write of it may remain")
                    })?;
                }
            }
            Ok(outcome)
        };
        self.spool.send(change, (mark, turn), work)?.await
    }

    /// Runs `read`, a read of `key`. See [`crate::queued_at`] for what it does more if it comes from there, besides
    /// [`Self::read_in_turn`].
    async fn read<F>(&self, key: &str, read: impl Fn() -> F) -> Result<(Vec<u8>, Option<String>)>
    where
        F: Future<Output = Result<(Vec<u8>, Option<String>)>>,
    {
        if let Some(which) = crate::queued_at::dropping() {
            return watched(self.drop_queued(key, &which, read())).await;
        }
        match crate::queued_at::looks_for_queued() {
            Some(look) => watched(self.read_noticing(key, look, read)).await,
            None => self.read_in_turn(key, read).await,
        }
    }

    /// See [`crate::backend::before_removing`] and [`crate::backend::noticing_late`] for what it does more than `read` if it
    /// comes from there.
    async fn read_in_turn<F>(&self, key: &str, read: impl Fn() -> F) -> Result<(Vec<u8>, Option<String>)>
    where
        F: Future<Output = Result<(Vec<u8>, Option<String>)>>,
    {
        let (is_removing, is_noticing) = (crate::backend::is_before_removing(), crate::backend::is_noticing_late());
        if !is_removing && !is_noticing {
            return read().await;
        }
        self.spool.learn_cut_offs().await;
        let removal = Change {
            keys: Arc::new([key.to_string()]),
            len: 0,
            kind: Kind::Remove,
        };
        if is_noticing {
            // Before reading, as below.
            let (has_late, has_creation) = (
                self.spool.late_before(&removal).is_some(),
                self.spool.has_late_creation(key),
            );
            let found = read().await?;
            let is_waited_for = if found.1.is_some() { has_late } else { has_creation };
            if is_waited_for || self.spool.ensure_lands_last(&removal).is_err() {
                crate::backend::notice_late();
            }
            return Ok(found);
        }
        loop {
            // Before reading: one that ends in between may have stored its value after that.
            let has_late = self.spool.late_before(&removal).is_some() || self.spool.is_being_created(key);
            let found = read().await?;
            if found.1.is_some() {
                return Ok(found);
            }
            if !has_late {
                self.spool.ensure_lands_last(&removal)?;
                return Ok(found);
            }
            // In this order: a delivery may be given up meanwhile, or cut off, which the next round looks at.
            self.spool.creation_delivered(key).await?;
            self.spool.late_ended(&removal).await?;
        }
    }

    /// See [`crate::backend::before_removing`], for a listing. Before it, as one that ends meanwhile may have stored a
    /// value that it doesn't show.
    async fn before_listing(&self, prefix: &str) -> Result<()> {
        if !crate::backend::is_before_removing() {
            return Ok(());
        }
        self.spool.creations_delivered(prefix).await?;
        self.spool.late_creations_ended(prefix).await?;
        self.spool.learn_cut_offs().await;
        self.spool.ensure_no_creation_cut_off(prefix)
    }

    /// Runs `list`, a listing of `prefix` from its start. See [`crate::backend::removing_all`] and
    /// [`crate::backend::creations_ended`] for what it does more if it comes from there.
    async fn list_from_start<T>(
        &self,
        prefix: &str,
        list: impl Future<Output = Result<T>>,
        is_empty: impl FnOnce(&T) -> bool,
    ) -> Result<T> {
        if crate::backend::is_noticing_creations() {
            self.spool.learn_cut_offs().await;
            crate::backend::notice_creations(self.spool.creations_on_their_way(prefix));
        }
        if crate::backend::is_removing_all() {
            return watched(self.list_removing_all(prefix, list, is_empty)).await;
        }
        self.before_listing(prefix).await?;
        list.await
    }

    /// As [`Self::change`] for a delete: every write queued here for a key under `prefix` is held meanwhile, and none
    /// that a sweep adopts is delivered, as the listing wouldn't show it. They are dropped, and those of other processes
    /// with them, only if nothing is left there.
    ///
    /// Unlike there, it fails if it can't record that: whoever removes a prefix can do it again, and nothing else would
    /// tell that a key under it comes back.
    async fn list_removing_all<T>(
        &self,
        prefix: &str,
        list: impl Future<Output = Result<T>>,
        is_empty: impl FnOnce(&T) -> bool,
    ) -> Result<T> {
        let may_remain = |e| {
            let what =
                format!("{prefix}: what is queued for keys under it couldn't be dropped, and may be delivered yet");
            ErrorKind::Unconfirmed.context(e, what)
        };
        let _turn = self.spool.removal_turn(Doomed::Under(prefix.to_string())).await?;
        let mut held = Vec::new();
        if let Some(own) = self.spool.own.get() {
            let under = prefix.to_string();
            let queued = scan(own, move |pending| pending.key.starts_with(&under)).await;
            for op_id in queued.map_err(may_remain)?.op_ids {
                held.push(self.spool.claim_waiting(&op_id).await?);
            }
        }
        // After that: a delivery that was given up has its claim until it ends, and may be cut off instead.
        self.before_listing(prefix).await?;
        let has_own = !held.is_empty();
        // Before listing, so that what is queued from here on isn't older.
        let numbered = self.spool.ordering(move |order| order.next_if_any_left(has_own)).await;
        let number = numbered.map_err(may_remain)?;
        let listed = list.await?;
        if !is_empty(&listed) {
            return Ok(listed);
        }
        if let Some(number) = number {
            let owned = prefix.to_string();
            let swept = self
                .spool
                .ordering_under(&held, move |order| order.sweep(&owned, number));
            swept.await.map_err(may_remain)?;
        }
        if let Some(own) = self.spool.own.get() {
            for claim in &held {
                self.spool.clear_intent(own, claim).await.map_err(may_remain)?;
            }
        }
        Ok(listed)
    }

    /// [`Self::change`] for a delete of `keys`, whatever they have.
    async fn delete_keys<T: Send + 'static>(
        &self,
        keys: Vec<String>,
        delete: impl Future<Output = Result<T>> + Send + 'static,
        is_gone: impl FnOnce(&T) -> bool + Send + 'static,
    ) -> Result<T> {
        let doomed = keys.iter().cloned().collect();
        let change = Change {
            keys: keys.into(),
            len: 0,
            kind: Kind::Delete,
        };
        self.change(change, doomed, delete, is_gone).await
    }
}

/// Whether `key` currently stores exactly `body`. A sealed body carries a
/// random nonce, so a match means this very write landed; for an
/// unsealed one it means the key is already in the state the write
/// would have produced.
async fn holds(store: &dyn Backend, key: &str, body: &[u8]) -> Result<bool> {
    let (stored, etag) = store.get(key).await?;
    Ok(etag.is_some() && stored == body)
}

#[async_trait::async_trait]
impl Backend for SpooledBackend {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    /// Claims the capability for this layer if the inner backend has it: whoever waits for the writes on
    /// their way, and the queue, have to know of a batch as of any other change. See [`Backend::as_atomic`].
    fn as_atomic(&self) -> Option<&dyn AtomicBackend> {
        self.inner.as_atomic().map(|_| self as &dyn AtomicBackend)
    }

    fn as_range(&self) -> Option<&dyn crate::range::RangeBackend> {
        self.inner.as_range()
    }

    fn as_spool(&self) -> Option<&SpooledBackend> {
        Some(self)
    }

    fn max_list_bytes(&self) -> u64 {
        self.inner.max_list_bytes()
    }

    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }

    fn evict(&self, key: &str) {
        self.inner.evict(key);
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.read(key, || self.inner.get(key)).await
    }

    async fn get_uncached(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.read(key, || self.inner.get_uncached(key)).await
    }

    /// Reaches `inner` or fails, and is never applied later. On `Err`, reads the key back: a
    /// write that landed with its reply lost returns `Ok(Cas::Ok)`. Once sent it goes on to its end, also
    /// if this future is dropped: see this module's doc comment.
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let change = Change {
            keys: Arc::new([key.to_string()]),
            // Twice, as one is kept to compare it with what the store has.
            len: body.len().saturating_mul(2),
            kind: Kind::of_put(expected_etag),
        };
        let (inner, key) = (Arc::clone(&self.inner), key.to_string());
        let expected_etag = expected_etag.map(str::to_string);
        let write = async move {
            match inner.put_cas(&key, body.clone(), expected_etag.as_deref()).await {
                Err(_) if holds(inner.as_ref(), &key, &body).await.unwrap_or(false) => Ok(Cas::Ok),
                outcome => outcome,
            }
        };
        let is_done = |outcome: &Cas| *outcome == Cas::Ok;
        self.change(change, HashSet::new(), write, is_done).await
    }

    /// What was queued for `key` before is dropped once it is deleted — see this module's doc
    /// comment.
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        let (inner, key) = (Arc::clone(&self.inner), key.to_string());
        let keys = vec![key.clone()];
        let delete = async move { inner.delete(&key).await };
        self.delete_keys(keys, delete, DeleteOutcome::all_confirmed).await
    }

    /// As [`Self::delete`], if all of them are: which ones are gone isn't told otherwise.
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let (inner, owned) = (Arc::clone(&self.inner), keys.to_vec());
        let delete = async move { inner.delete_many(&owned).await };
        self.delete_keys(keys.to_vec(), delete, DeleteOutcome::all_confirmed)
            .await
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        let (inner, key, etag) = (Arc::clone(&self.inner), key.to_string(), expected_etag.to_string());
        let owned = key.clone();
        let delete = async move { inner.delete_cas(&key, &etag).await };
        let kind = match crate::backend::is_taking_back() {
            true => Kind::TakeBack,
            false => Kind::Remove,
        };
        let change = Change {
            keys: Arc::new([owned.clone()]),
            len: 0,
            kind,
        };
        let removed = (kind == Kind::Remove).then_some(expected_etag);
        let doomed = HashSet::from([owned]);
        watched(self.number_and_send((change, removed), doomed, delete, |outcome| *outcome == Cas::Ok)).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.list_from_start(prefix, self.inner.list_prefix(prefix), Vec::is_empty)
            .await
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        let list = self.inner.list_page(prefix, after, limit);
        if after.is_some() {
            self.before_listing(prefix).await?;
            return list.await;
        }
        let is_empty = |page: &ListPage| page.entries.is_empty() && page.next_after.is_none();
        self.list_from_start(prefix, list, is_empty).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        let change = Change {
            keys: Arc::new([key.to_string()]),
            len: 0,
            kind: Kind::Unconditional,
        };
        let (inner, key, source) = (Arc::clone(&self.inner), key.to_string(), source.to_path_buf());
        let write = async move { inner.put_stream(&key, &source).await };
        self.change(change, HashSet::new(), write, |()| true).await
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

#[async_trait::async_trait]
impl AtomicBackend for SpooledBackend {
    /// What was queued before for the keys it changes is too old once it is applied, as after
    /// [`Backend::put_cas`] and [`Backend::delete`].
    async fn commit_batch(&self, ops: Vec<BatchOp>) -> Result<BatchOutcome> {
        let mut change = Change {
            keys: ops.iter().map(|op| op.key().to_string()).collect(),
            len: 0,
            kind: Kind::Replace,
        };
        let mut doomed = HashSet::new();
        for op in &ops {
            match op {
                BatchOp::Put {
                    body, expected_etag, ..
                } => {
                    change.len = change.len.saturating_add(body.len());
                    if expected_etag.is_none() && change.kind == Kind::Replace {
                        change.kind = Kind::Create;
                    }
                }
                BatchOp::Delete { key } => {
                    change.kind = Kind::Unconditional;
                    doomed.insert(key.clone());
                }
            }
        }
        let inner = Arc::clone(&self.inner);
        let commit = async move {
            // `as_atomic` only claims this capability when the inner backend has it.
            let inner = inner
                .as_atomic()
                .context("SpooledBackend::commit_batch: the wrapped backend has no native transaction")?;
            inner.commit_batch(ops).await
        };
        let is_done = |outcome: &BatchOutcome| *outcome == BatchOutcome::Applied;
        self.change(change, doomed, commit, is_done).await
    }
}

#[cfg(test)]
#[path = "../tests/unit/spool.rs"]
mod tests;
