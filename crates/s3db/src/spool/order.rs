//! In which order the writes of a spool directory were queued, for every process that
//! shares it. See the notes of [`super`].
//!
//! Both things kept here are in its `order` directory, as no process can look into the
//! queue of another that is running:
//!
//! - `counter`: the last number given to a write, so no clock is needed to tell which of
//!   two came later.
//! - `<SHA-256 of a key>.log`, only for keys with writes that were left queued: one line for
//!   each, with what it takes to recognise its value in the store.

use super::{PendingWrite, SpooledBackend, TABLE, WriteSpool};
use crate::durable_dir;
use anyhow::{Context, Result, bail};
use redb::{Database, ReadableTable};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const ORDER_DIR: &str = "order";
const COUNTER: &str = "counter";
const EXTENSION: &str = "log";
/// A number and its complement, which tells one that was written whole.
const SLOT_LEN: usize = 16;

/// A write that was left queued, without its value.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct Left {
    op_id: String,
    /// See [`PendingWrite::order`].
    order: u64,
    expected_etag: Option<String>,
    /// SHA-256 of its body.
    digest: String,
    /// If it was sent to replace a write queued before it: the etag that one had, and
    /// its op id.
    over: Option<(String, String)>,
    /// Whether the key was there when it was sent, so that it can't be a creation that is
    /// still owed.
    has_met_another: bool,
}

impl Left {
    pub(super) fn new(op_id: &str, order: u64, expected_etag: Option<&str>, body: &[u8]) -> Self {
        Left {
            op_id: op_id.to_string(),
            order,
            expected_etag: expected_etag.map(str::to_string),
            digest: digest(body),
            ..Left::default()
        }
    }

    pub(super) fn of(op_id: &str, pending: &PendingWrite) -> Self {
        Left::new(op_id, pending.order, pending.expected_etag.as_deref(), &pending.body)
    }

    pub(super) fn over(mut self, etag: &str, op_id: &str) -> Self {
        self.over = Some((etag.to_string(), op_id.to_string()));
        self
    }

    pub(super) fn met_another(mut self) -> Self {
        self.has_met_another = true;
        self
    }
}

#[derive(Serialize, Deserialize)]
enum Line {
    /// The last one of each op id counts.
    Left(Left),
    /// The key holds, or held, what a write with this number or a later one left there.
    Settled(u64),
}

/// What is known of the writes to one key.
#[derive(Debug, Default)]
pub(super) struct Past {
    left: BTreeMap<String, Left>,
    settled: u64,
}

impl Past {
    /// Whether the key has been through a state newer than `pending`, which can only undo
    /// it by now.
    pub(super) fn is_behind(&self, pending: &PendingWrite) -> bool {
        pending.order < self.settled
    }

    pub(super) fn has_met_another(&self, op_id: &str) -> bool {
        self.left.get(op_id).is_some_and(|left| left.has_met_another)
    }

    /// Whether `stored` is what a write that was left queued put there.
    pub(super) fn was_queued(&self, stored: &[u8]) -> bool {
        let digest = digest(stored);
        self.left.values().any(|left| left.digest == digest)
    }

    /// The write that `pending`, an update, has to go on top of, if `stored` is what one queued before
    /// it left, and only such writes have replaced the version that `pending` was to
    /// replace. Anybody else's is a conflict as any other.
    pub(super) fn under(&self, pending: &PendingWrite, stored: &[u8]) -> Option<&str> {
        let digest = digest(stored);
        let found = self
            .left
            .values()
            .find(|left| left.order < pending.order && left.digest == digest)?;
        let mut left = found;
        loop {
            if left.expected_etag == pending.expected_etag {
                return Some(&found.op_id);
            }
            let (etag, below) = left.over.as_ref()?;
            if pending.expected_etag.as_ref() == Some(etag) {
                return Some(&found.op_id);
            }
            // Always an older one, so this ends even if the file was tampered with.
            left = self.left.get(below).filter(|below| below.order < left.order)?;
        }
    }
}

fn digest(body: &[u8]) -> String {
    hex(&Sha256::digest(body))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The `order` directory of a spool. Everything here blocks.
#[derive(Debug, Clone)]
pub(super) struct Order {
    root: PathBuf,
    owner: Option<String>,
}

impl Order {
    pub(super) fn new(root: PathBuf, owner: Option<String>) -> Self {
        Order { root, owner }
    }

    fn dir(&self) -> PathBuf {
        self.root.join(ORDER_DIR)
    }

    fn log(&self, key: &str) -> PathBuf {
        self.dir().join(format!("{}.{EXTENSION}", self.log_stem(key)))
    }

    /// Hashed, as a key may not fit in the name of a file. Stores that share the directory
    /// have the same keys.
    fn log_stem(&self, key: &str) -> String {
        let hash = hex(&Sha256::digest(key));
        match &self.owner {
            Some(owner) => format!("{owner}-{hash}"),
            None => hash,
        }
    }

    /// The counter, for this process alone until it is dropped. That is also what keeps two
    /// of them from changing a log at once.
    fn lock(&self) -> Result<Counter> {
        let dir = self.dir();
        let path = dir.join(COUNTER);
        let open = || {
            owner_only()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)
        };
        let file = match open() {
            Err(e) if e.kind() == ErrorKind::NotFound => {
                durable_dir::create_dir(&dir, &DirBuilder::new())
                    .with_context(|| format!("creating {}", dir.display()))?;
                open()
            }
            opened => opened,
        }
        .with_context(|| format!("opening {}", path.display()))?;
        match file.lock() {
            // As `redb` does: such a file system can't be shared by processes anyway.
            Err(e) if e.kind() == ErrorKind::Unsupported => {}
            locked => locked.with_context(|| format!("locking {}", path.display()))?,
        }
        Ok(Counter { file, path })
    }

    /// A number higher than any given before in this directory, by any process.
    pub(super) fn next(&self) -> Result<u64> {
        self.lock()?.next(&self.dir())
    }

    /// [`Self::next`] if any write to one of `keys` was left queued: only then is there
    /// something to [settle](Self::settle).
    pub(super) fn next_if_left(&self, keys: &[String]) -> Result<Option<u64>> {
        for key in keys {
            if self.has_left(key)? {
                return self.next().map(Some);
            }
        }
        Ok(None)
    }

    fn has_left(&self, key: &str) -> Result<bool> {
        let path = self.log(key);
        path.try_exists()
            .with_context(|| format!("looking for {}", path.display()))
    }

    pub(super) fn past(&self, key: &str) -> Result<Past> {
        let path = self.log(key);
        let log = match std::fs::read(&path) {
            Ok(log) => log,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Past::default()),
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        };
        let mut past = Past::default();
        for line in log.split(|byte| *byte == b'\n') {
            // One that a power cut left halfway says nothing, like the empty ones between.
            match serde_json::from_slice(line) {
                Ok(Line::Left(left)) => {
                    past.left.insert(left.op_id.clone(), left);
                }
                Ok(Line::Settled(order)) => past.settled = past.settled.max(order),
                Err(_) => {}
            }
        }
        Ok(past)
    }

    /// Records writes to `key` that stay queued.
    pub(super) fn leave(&self, key: &str, left: impl IntoIterator<Item = Left>) -> Result<()> {
        let _lock = self.lock()?;
        self.append(key, left.into_iter().map(Line::Left))
    }

    /// Those of `left` that aren't recorded yet.
    pub(super) fn leave_missing(&self, key: &str, mut left: Vec<Left>) -> Result<()> {
        let past = self.past(key)?;
        left.retain(|left| !past.left.contains_key(&left.op_id));
        if left.is_empty() {
            return Ok(());
        }
        self.leave(key, left)
    }

    /// Records that `key` is in a state that the writes queued before `order` are older
    /// than. Of no use, and not done, if none was left queued.
    pub(super) fn settle(&self, key: &str, order: u64) -> Result<()> {
        if !self.has_left(key)? {
            return Ok(());
        }
        let _lock = self.lock()?;
        // Dropped by a sweep in between.
        if !self.has_left(key)? {
            return Ok(());
        }
        self.append(key, [Line::Settled(order)])
    }

    /// With the lock held, or a sweep could be removing the file.
    fn append(&self, key: &str, lines: impl IntoIterator<Item = Line>) -> Result<()> {
        let path = self.log(key);
        // Each line has its own end before it too: the last one may be cut short.
        let mut text = Vec::new();
        for line in lines {
            text.push(b'\n');
            serde_json::to_writer(&mut text, &line).context("serializing the order of a queued write")?;
            text.push(b'\n');
        }
        let is_new = !path.exists();
        owner_only()
            .append(true)
            .create(true)
            .open(&path)
            .and_then(|mut file| {
                file.write_all(&text)?;
                file.sync_data()
            })
            .with_context(|| format!("writing {}", path.display()))?;
        if is_new {
            durable_dir::sync_dir(&self.dir()).with_context(|| format!("syncing the name of {}", path.display()))?;
        }
        Ok(())
    }

    /// Removes the logs of keys with nothing queued. Only once there is no queue but
    /// `own`, this process's: what is in another's can't be told.
    pub(super) fn forget(&self, own: Option<(PathBuf, Arc<Database>)>, spool: impl Fn(&Path) -> bool) -> Result<()> {
        let logs = self.logs()?;
        if logs.is_empty() {
            return Ok(());
        }
        // Before the lock, in the order in which a write that is being queued takes them.
        // Until it ends no other can be queued here.
        let own_txn = own.as_ref().map(|(_, db)| db.begin_write()).transpose()?;
        let mut queued = HashSet::new();
        if let Some(txn) = &own_txn {
            let table = txn.open_table(TABLE).context("opening spool table")?;
            for entry in table.iter().context("scanning spool")? {
                let (_, write) = entry.context("reading spool entry")?;
                if let Ok(write) = crate::msgpack::from_slice::<PendingWrite>(write.value()) {
                    queued.insert(self.log_stem(&write.key));
                }
            }
        }
        let _lock = self.lock()?;
        let listing = || format!("listing {}", self.root.display());
        for entry in std::fs::read_dir(&self.root).with_context(listing)? {
            let path = entry.with_context(listing)?.path();
            if spool(&path) && own.as_ref().is_none_or(|(own, _)| *own != path) {
                return Ok(());
            }
        }
        for (stem, path) in logs {
            if !queued.contains(&stem) {
                std::fs::remove_file(&path).with_context(|| format!("removing {}", path.display()))?;
            }
        }
        if let Some(txn) = own_txn {
            txn.abort().context("ending a spool transaction")?;
        }
        Ok(())
    }

    /// The logs of this store, each with its name without the extension.
    fn logs(&self) -> Result<Vec<(String, PathBuf)>> {
        let dir = self.dir();
        let listing = || format!("listing {}", dir.display());
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e).with_context(listing),
        };
        let mut logs = Vec::new();
        for entry in entries {
            let path = entry.with_context(listing)?.path();
            let stem = path.file_stem().and_then(|stem| stem.to_str()).unwrap_or_default();
            let owner = stem.rsplit_once('-').map(|(owner, _)| owner);
            if path.extension().is_some_and(|extension| extension == EXTENSION) && owner == self.owner.as_deref() {
                logs.push((stem.to_string(), path));
            }
        }
        Ok(logs)
    }
}

/// What is here tells the keys apart by a hash that can be guessed.
fn owner_only() -> OpenOptions {
    #[allow(unused_mut)]
    let mut options = File::options();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
}

/// The open and locked counter.
struct Counter {
    file: File,
    path: PathBuf,
}

impl Counter {
    /// On disk before it returns: if a power cut could take it back, a write queued after
    /// it would get the number of an older one.
    fn next(&mut self, dir: &Path) -> Result<u64> {
        let context = || format!("numbering a write in {}", self.path.display());
        let mut slots = Vec::new();
        self.file.read_to_end(&mut slots).with_context(context)?;
        let last = slots.as_chunks().0.iter().filter_map(read_slot).max();
        if last.is_none() && slots.iter().any(|byte| *byte != 0) {
            bail!(
                "{} is damaged, so the order of the next write can't be told. Once recover_pending has nothing \
                 left to deliver for any process that uses this directory, delete the file",
                self.path.display()
            );
        }
        let next = last.unwrap_or(0) + 1;
        // Never over the last one, which counts if this is cut short.
        let slot = next % 2 * SLOT_LEN as u64;
        self.file
            .seek(SeekFrom::Start(slot))
            .and_then(|_| {
                self.file
                    .write_all(&[next.to_le_bytes(), (!next).to_le_bytes()].concat())
            })
            .and_then(|()| self.file.sync_data())
            .with_context(context)?;
        if last.is_none() {
            durable_dir::sync_dir(dir).with_context(context)?;
        }
        Ok(next)
    }
}

fn read_slot(slot: &[u8; SLOT_LEN]) -> Option<u64> {
    let (number, complement) = slot.split_at(SLOT_LEN / 2);
    let number = u64::from_le_bytes(number.try_into().ok()?);
    (u64::from_le_bytes(complement.try_into().ok()?) == !number).then_some(number)
}

impl WriteSpool {
    /// Runs `work` on the `order` directory where it may block.
    pub(super) async fn ordering<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Order) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let order = self.order.clone();
        tokio::task::spawn_blocking(move || work(&order))
            .await
            .context("ordering the writes of a spool panicked")?
    }

    /// Records that `key` is past every write queued before `order`. A failure is only
    /// logged: the store has done what was asked, and has to be reported so.
    pub(super) async fn settle(&self, key: &str, order: u64) {
        let owned = key.to_string();
        if let Err(e) = self.ordering(move |known| known.settle(&owned, order)).await {
            tracing::warn!(target: "s3db::spool", key = %crate::redact::key(key), cause = %crate::redact::cause(e.as_ref()), "couldn't record that a key has moved on, an older queued write may still be tried on it");
        }
    }
}

impl SpooledBackend {
    /// A number for a change of `key` that isn't queued, taken before it is sent: what is
    /// queued later isn't older than it. `None` if nothing is queued that it could be newer
    /// than. A failure is only logged, as such a change can't depend on this directory.
    pub(super) async fn number_unspooled(&self, key: &str) -> Option<u64> {
        let keys = [key.to_string()];
        let numbered = self.spool.ordering(move |order| order.next_if_left(&keys)).await;
        numbered.unwrap_or_else(|e| {
            tracing::warn!(target: "s3db::spool", key = %crate::redact::key(key), cause = %crate::redact::cause(e.as_ref()), "couldn't number a write, an older queued one may still be tried on its key");
            None
        })
    }

    /// Makes what any process has queued for `keys` too old to be delivered, for a delete
    /// that is about to be sent.
    pub(super) async fn outdate(&self, keys: Vec<String>) -> Result<()> {
        self.spool
            .ordering(move |order| {
                let Some(number) = order.next_if_left(&keys)? else {
                    return Ok(());
                };
                keys.iter().try_for_each(|key| order.settle(key, number))
            })
            .await
    }
}

/// Records a write as left in the queue when it goes, unless [`Self::disarm`]ed. A call
/// may also end by being cancelled, and then nobody is there to do it.
pub(super) struct LeftOnDrop {
    order: Order,
    left: Option<(String, Left)>,
}

impl LeftOnDrop {
    pub(super) fn new(spool: &WriteSpool, key: &str, left: Left) -> Self {
        LeftOnDrop {
            order: spool.order.clone(),
            left: Some((key.to_string(), left)),
        }
    }

    pub(super) fn disarm(&mut self) {
        self.left = None;
    }

    /// Does it now, so that it is there once the caller has the error.
    pub(super) async fn record(mut self) {
        if let Some(work) = self.work()
            && let Err(e) = tokio::task::spawn_blocking(work).await
        {
            tracing::warn!(target: "s3db::spool", error = %e, "recording the order of a queued write panicked");
        }
    }

    fn work(&mut self) -> Option<impl FnOnce() + Send + 'static> {
        let (key, left) = self.left.take()?;
        let order = self.order.clone();
        Some(move || {
            if let Err(e) = order.leave(&key, [left]) {
                tracing::warn!(target: "s3db::spool", key = %crate::redact::key(&key), cause = %crate::redact::cause(e.as_ref()), "couldn't record the order of a queued write, the next sweep of this process does");
            }
        })
    }
}

impl Drop for LeftOnDrop {
    fn drop(&mut self) {
        let Some(work) = self.work() else { return };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn_blocking(work)),
            Err(_) => work(),
        }
    }
}
