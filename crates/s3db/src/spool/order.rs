//! In which order the writes of a spool directory were queued, for every process that
//! shares it. See the notes of [`super`].
//!
//! Both things kept here are in its `order` directory, as no process can look into the
//! queue of another that is running:
//!
//! - `counter`: the last number given to a write, so no clock is needed to tell which of
//!   two came later. If it is lost, or below what the log of a key has, as an older copy of it
//!   is, the next number is above all those in the logs, or a write queued then would be dropped
//!   as older than what its key has been through.
//! - `<SHA-256 of a key>.log`, only for keys with queued writes: one line for
//!   each, with its key and what it takes to recognise its value in the store. It is compacted as it grows, see [`compacted`]: it
//!   can't wait for [`Order::forget`], which needs a directory that no other process has a queue in.
//! - `swept.log`, only if all there was under some prefix was removed while something was queued: one line for each
//!   prefix. A log of 0.8.x doesn't tell its key, so whether that was under it can't be told.

use super::{Claim, PendingWrite, SpooledBackend, TABLE, WriteSpool};
use crate::blocking;
use crate::durable_dir;
use anyhow::{Context, Result, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use redb::{Database, ReadableTable};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{BufRead, BufReader, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const ORDER_DIR: &str = "order";
const COUNTER: &str = "counter";
const EXTENSION: &str = "log";
/// Without the extension. No key has a log of this name, as theirs are hashes.
const SWEPT: &str = "swept";
/// Of the log that takes the place of one that is being compacted.
const COMPACTED_EXTENSION: &str = "compact";
/// A log is compacted when it reaches this length, and again each time it doubles, so that going over it costs no
/// more than writing it did, also if there is nothing to take out.
const COMPACTED_FROM: u64 = 16 * 1024;
/// A number and its complement, which tells one that was written whole.
const SLOT_LEN: usize = 16;
/// Where [`CHECKED`] is.
const CHECKED_AT: usize = 2 * SLOT_LEN;
/// Follows the two slots of a counter that isn't below any number recorded. One that 0.8.x
/// has started again doesn't have it. That version leaves it alone and goes on counting, as it
/// isn't a number with its complement.
const CHECKED: &[u8; SLOT_LEN] = b"s3db-order-floor";

/// How much of a counter is read, whatever became of the file.
const MAX_COUNTER_LEN: u64 = 4096;

/// A queued write, without its value.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct Left {
    op_id: String,
    /// The name of the log can't tell it. Empty in a line of 0.8.x.
    #[serde(skip_serializing_if = "String::is_empty")]
    key: String,
    /// See [`PendingWrite::order`].
    order: u64,
    expected_etag: Option<String>,
    /// SHA-256 of its body.
    pub(super) digest: String,
    /// The body of a creation of up to [`MAX_NOTED_LEN`], in base64, for a removal that depends on whose it is: nobody
    /// else can look into the queue of a process that is running. It is as sealed as it is there.
    #[serde(skip_serializing_if = "Option::is_none")]
    body: Option<String>,
    /// If it was sent to replace a write queued before it: the etag that one had, and
    /// its op id.
    over: Option<(String, String)>,
    /// Whether the key was there when it was sent, so that it can't be a creation that is
    /// still owed.
    has_met_another: bool,
    /// See [`PendingWrite::accepted`]. Only the number of one that was is known to be above
    /// those recorded before it.
    accepted: bool,
    /// Which line of the log was the first of this write.
    #[serde(skip)]
    at: usize,
}

impl Left {
    pub(super) fn of(op_id: &str, pending: &PendingWrite) -> Self {
        Left {
            op_id: op_id.to_string(),
            key: pending.key.clone(),
            order: pending.order,
            expected_etag: pending.expected_etag.clone(),
            digest: digest(&pending.body),
            body: (pending.expected_etag.is_none() && pending.body.len() <= MAX_NOTED_LEN)
                .then(|| BASE64.encode(&pending.body)),
            accepted: pending.accepted,
            ..Left::default()
        }
    }

    pub(super) fn over(mut self, etag: &str, op_id: &str) -> Self {
        self.over = Some((etag.to_string(), op_id.to_string()));
        self
    }

    /// Also `None` if it was damaged.
    fn noted_body(&self) -> Option<Vec<u8>> {
        BASE64
            .decode(self.body.as_ref()?)
            .ok()
            .filter(|body| digest(body) == self.digest)
    }

    pub(super) fn met_another(mut self) -> Self {
        self.has_met_another = true;
        self
    }
}

/// The largest body that a log has: far above what the claim of an index takes, and little enough to be read each time
/// that something is done to its key.
const MAX_NOTED_LEN: usize = 4096;

/// Which of the queued writes somebody asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Wanted {
    All,
    Creations,
}

impl Wanted {
    pub(super) fn has(self, expected_etag: Option<&str>) -> bool {
        self == Wanted::All || expected_etag.is_none()
    }
}

/// Far above what a line takes, which is a few hundred bytes.
const MAX_LINE_LEN: u64 = 1024 * 1024;

/// The lines of the log at `path`, one at a time, or none if it isn't there. One that a power cut left halfway says
/// nothing, like the empty ones between, and neither does one too long to be of this crate, which isn't taken to
/// memory.
fn for_each_line(path: &Path, mut each: impl FnMut(Line)) -> Result<()> {
    let reading = || format!("reading {}", path.display());
    let mut log = match File::open(path) {
        Ok(log) => BufReader::new(log),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e).with_context(reading),
    };
    let mut line = Vec::new();
    loop {
        line.clear();
        let mut part = (&mut log).take(MAX_LINE_LEN);
        part.read_until(b'\n', &mut line).with_context(reading)?;
        if line.is_empty() {
            return Ok(());
        }
        if line.len() as u64 == MAX_LINE_LEN && !line.ends_with(b"\n") {
            log.skip_until(b'\n').with_context(reading)?;
        } else if let Ok(line) = serde_json::from_slice(&line) {
            each(line);
        }
    }
}

#[derive(Serialize, Deserialize)]
enum Line {
    /// The last one of each op id counts.
    Left(Left),
    /// The key holds, or held, what a change with this number left there. It doesn't tell which:
    /// 0.8.x may have given the number twice, and one that wasn't queued has no other line.
    Settled(u64),
    /// The queued write with this op id was delivered. 0.8.x passes over the line, as over any it
    /// can't read, so its `Settled` goes with it.
    Landed(String),
    /// The queued write with this op id is out of its queue, for good: nobody is going to send it.
    Cleared(String),
    /// The queued write with this op id is not to be sent: somebody without access to its queue has removed what it would
    /// create. That of a whole key is a `Settled`. 0.8.x passes over the line, but can't read what this version queued.
    Dropped(String),
    /// A change with this number is to delete the version that the key has. A `Settled` follows if it was done, and a
    /// `NotRemoved` if the store said that it wasn't. With neither, nobody was told.
    Removing(u64),
    /// See [`Self::Removing`].
    NotRemoved(u64),
    /// Only in the log of [`SWEPT`]. 0.8.x passes over it, and may deliver what it queued itself.
    Swept(Swept),
}

/// The removal of all there was under `prefix`, which is as a [`Line::Settled`] with this number for each key there.
#[derive(Debug, Serialize, Deserialize)]
struct Swept {
    prefix: String,
    order: u64,
}

impl Swept {
    fn is_past(&self, key: &str, order: u64) -> bool {
        order < self.order && key.starts_with(&self.prefix)
    }
}

/// What is known of the writes to one key.
#[derive(Debug, Default)]
pub(super) struct Past {
    left: BTreeMap<String, Left>,
    /// The number of each [`Line::Settled`], and which line it is.
    settled: Vec<(usize, u64)>,
    landed: HashSet<String>,
    cleared: HashSet<String>,
    dropped: HashSet<String>,
    /// The number of each [`Line::Removing`] without a [`Line::NotRemoved`].
    removing: HashSet<u64>,
}

impl Past {
    fn add(&mut self, at: usize, line: Line) {
        match line {
            Line::Left(left) => {
                let first = self.left.get(&left.op_id).map_or(at, |known| known.at);
                self.left.insert(left.op_id.clone(), Left { at: first, ..left });
            }
            Line::Settled(order) => self.settled.push((at, order)),
            Line::Landed(op_id) => {
                self.landed.insert(op_id);
            }
            Line::Cleared(op_id) => {
                self.cleared.insert(op_id);
            }
            Line::Dropped(op_id) => {
                self.dropped.insert(op_id);
            }
            Line::Removing(order) => {
                self.removing.insert(order);
            }
            Line::NotRemoved(order) => {
                self.removing.remove(&order);
            }
            Line::Swept(_) => {}
        }
    }

    /// Before all the lines of the key: which of them were there by then isn't known. So one that 0.8.x queued, whose
    /// number says little, is set aside instead of dropped.
    fn add_swept(&mut self, key: &str, swept: &[Swept]) {
        let over_key = swept.iter().filter(|swept| key.starts_with(&swept.prefix));
        self.settled.extend(over_key.map(|swept| (0, swept.order)));
    }

    /// Whether `left`, a write of this key, is out of its queue, or no sweep is going to send it.
    fn is_over(&self, left: &Left) -> bool {
        self.landed.contains(&left.op_id)
            || self.cleared.contains(&left.op_id)
            || self.dropped.contains(&left.op_id)
            || self.settled.iter().any(|(_, order)| left.order < *order)
    }

    /// The writes that may still be in a queue, but for those that the key is past.
    fn owed(&self) -> impl Iterator<Item = &Left> {
        self.left.values().filter(|left| !self.is_over(left))
    }

    /// Whether the key has been through a state newer than `pending`, going by the numbers. For one
    /// that wasn't accepted, [`Self::is_overtaken`] tells whether they can be believed.
    pub(super) fn is_behind(&self, pending: &PendingWrite) -> bool {
        self.settled.iter().any(|(_, order)| pending.order < *order)
    }

    /// Whether the key is sure to have been through a state newer than `pending`, and not only to
    /// have a higher number recorded: 0.8.x may have started the counter again before queueing it.
    /// So the change has to come after it in the log too. The delivery of a queued write doesn't
    /// count, as that one may have been queued earlier.
    pub(super) fn is_overtaken(&self, op_id: &str, pending: &PendingWrite) -> bool {
        // This version never gives a number below one that the log of the key has.
        if pending.accepted {
            return self.is_behind(pending);
        }
        let Some(own) = self.left.get(op_id) else {
            return false;
        };
        self.settled.iter().any(|(at, order)| {
            *at > own.at && pending.order < *order && self.left.values().all(|left| left.order != *order)
        })
    }

    /// Whether the store has confirmed the write, or was seen to hold its value, and only its
    /// record is left in the queue. Only by its op id: a write taken for landed is dropped without
    /// a word, and its number may also be that of another, queued or not, if 0.8.x started
    /// the counter again. One that 0.8.x delivered isn't known here, and is sent or set aside.
    pub(super) fn has_landed(&self, op_id: &str) -> bool {
        self.landed.contains(op_id)
    }

    /// Whether whoever removed what it would create has said that it isn't to be sent.
    pub(super) fn was_dropped(&self, op_id: &str) -> bool {
        self.dropped.contains(op_id)
    }

    /// Whether a delete of the version that the key had was sent after `pending` was queued, and nobody was told what
    /// became of it. If the key has nothing now, it is as after that delete.
    pub(super) fn may_be_removed(&self, pending: &PendingWrite) -> bool {
        self.removing.iter().any(|order| pending.order < *order)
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
    ///
    /// So is that of one that 0.8.x queued, unless it was recorded first: its number may be lower
    /// only because that version started the counter again, and it would be the newer one.
    pub(super) fn under(&self, op_id: &str, pending: &PendingWrite, stored: &[u8]) -> Option<&str> {
        let digest = digest(stored);
        let own = self.left.get(op_id)?;
        let found = self
            .left
            .values()
            .find(|left| left.order < pending.order && (left.accepted || left.at < own.at) && left.digest == digest)?;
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
        self.log_at(&self.log_stem(key))
    }

    fn log_at(&self, stem: &str) -> PathBuf {
        self.dir().join(format!("{stem}.{EXTENSION}"))
    }

    /// Hashed, as a key may not fit in the name of a file. Stores that share the directory
    /// have the same keys.
    fn log_stem(&self, key: &str) -> String {
        self.owned(&hex(&Sha256::digest(key)))
    }

    fn owned(&self, name: &str) -> String {
        match &self.owner {
            Some(owner) => format!("{owner}-{name}"),
            None => name.to_string(),
        }
    }

    /// The prefixes that were emptied.
    fn swept(&self) -> Result<Vec<Swept>> {
        let mut all = Vec::new();
        for_each_line(&self.log_at(&self.owned(SWEPT)), |line| {
            if let Line::Swept(swept) = line {
                all.push(swept);
            }
        })?;
        Ok(all)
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

    /// A number for a change of `keys`, higher than any given before in this directory, by any
    /// process.
    pub(super) fn next(&self, keys: &[String]) -> Result<u64> {
        let mut counter = self.lock()?;
        // Only of these keys, as numbers are never compared between two, and all the logs
        // would be too much to read each time.
        let mut recorded = 0;
        for key in keys {
            recorded = recorded.max(highest_in(&self.log(key))?);
        }
        // Or a write queued now would count as removed with a prefix.
        let swept = self.swept()?.into_iter();
        let over_keys = swept.filter(|swept| keys.iter().any(|key| key.starts_with(&swept.prefix)));
        recorded = over_keys.map(|swept| swept.order).fold(recorded, u64::max);
        counter.next(&self.dir(), recorded)
    }

    /// [`Self::next`] if any write to one of `keys` was left queued: only then is there
    /// something to [settle](Self::settle).
    pub(super) fn next_if_left(&self, keys: &[String]) -> Result<Option<u64>> {
        for key in keys {
            if self.has_left(key)? {
                return self.next(keys).map(Some);
            }
        }
        Ok(None)
    }

    /// A number for the removal of all there is under a prefix, if any write may be queued that it could make too old:
    /// `has_own`, or one of another process, of which only the logs tell.
    pub(super) fn next_if_any_left(&self, has_own: bool) -> Result<Option<u64>> {
        if !has_own && !self.has_any_left()? {
            return Ok(None);
        }
        let mut counter = self.lock()?;
        // Which keys it is for can't be told, so above those of all of them.
        let recorded = highest_recorded(&self.dir())?;
        counter.next(&self.dir(), recorded).map(Some)
    }

    /// Whether any write is recorded that may still be in its queue.
    pub(super) fn has_any_left(&self) -> Result<bool> {
        for (_, log) in self.logs()? {
            let mut left = HashSet::new();
            for_each_line(&log, |line| match line {
                Line::Left(write) => {
                    left.insert(write.op_id);
                }
                // Always after the others of that write.
                Line::Cleared(op_id) => {
                    left.remove(&op_id);
                }
                Line::Settled(_)
                | Line::Landed(_)
                | Line::Dropped(_)
                | Line::Removing(_)
                | Line::NotRemoved(_)
                | Line::Swept(_) => {}
            })?;
            if !left.is_empty() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Records that nothing was left under `prefix`, and that the writes queued before `order` for keys there are older
    /// than that.
    pub(super) fn sweep(&self, prefix: &str, order: u64) -> Result<()> {
        let _lock = self.lock()?;
        let swept = Swept {
            prefix: prefix.to_string(),
            order,
        };
        self.append(&self.log_at(&self.owned(SWEPT)), [Line::Swept(swept)])
    }

    fn has_left(&self, key: &str) -> Result<bool> {
        let path = self.log(key);
        path.try_exists()
            .with_context(|| format!("looking for {}", path.display()))
    }

    pub(super) fn past(&self, key: &str) -> Result<Past> {
        let mut past = Past::default();
        let mut at = 0;
        for_each_line(&self.log(key), |line| {
            past.add(at, line);
            at += 1;
        })?;
        past.add_swept(key, &self.swept()?);
        Ok(past)
    }

    /// The keys under `prefix` with a write that may still be in a queue, whoever queued it, and that the key isn't past:
    /// with `Wanted::Creations` only those of a creation. Also says whether there is one that doesn't tell its key.
    pub(super) fn owed_under(&self, prefix: &str, wanted: Wanted) -> Result<(BTreeSet<String>, bool)> {
        let swept = self.swept()?;
        let (mut keys, mut has_unnamed) = (BTreeSet::new(), false);
        for (_, log) in self.logs()? {
            let (mut past, mut at) = (Past::default(), 0);
            for_each_line(&log, |line| {
                past.add(at, line);
                at += 1;
            })?;
            let named = past.left.values().find(|left| !left.key.is_empty());
            let key = named.map(|left| left.key.clone());
            if let Some(key) = &key {
                past.add_swept(key, &swept);
            }
            if !past.owed().any(|left| wanted.has(left.expected_etag.as_deref())) {
                continue;
            }
            match key {
                Some(key) if key.starts_with(prefix) => {
                    keys.insert(key);
                }
                Some(_) => {}
                None => has_unnamed = true,
            }
        }
        Ok((keys, has_unnamed))
    }

    /// Those keys of `queued`, found in a file of the queue, that aren't past all of their writes there.
    pub(super) fn still_owed(&self, queued: BTreeMap<String, Vec<Left>>) -> Result<BTreeSet<String>> {
        let mut keys = BTreeSet::new();
        for (key, left) in queued {
            let past = self.past(&key)?;
            if left.iter().any(|left| !past.is_over(left)) {
                keys.insert(key);
            }
        }
        Ok(keys)
    }

    /// The writes to `key` that may still be in a queue, whoever queued them, but for those that the key is past: the
    /// digest of each by its op id.
    pub(super) fn owed(&self, key: &str) -> Result<HashMap<String, String>> {
        // Which most keys don't have, and the prefixes needn't be read then.
        if !self.has_left(key)? {
            return Ok(HashMap::new());
        }
        let past = self.past(key)?;
        Ok(past
            .owed()
            .map(|left| (left.op_id.clone(), left.digest.clone()))
            .collect())
    }

    /// The bodies of those of [`Self::owed`] whose line has it.
    pub(super) fn noted_bodies(&self, key: &str) -> Result<Vec<(String, Vec<u8>)>> {
        let past = self.past(key)?;
        let bodies = past
            .owed()
            .filter_map(|left| Some((left.op_id.clone(), left.noted_body()?)));
        Ok(bodies.collect())
    }

    /// Records writes to `key` that stay queued.
    pub(super) fn leave(&self, key: &str, left: impl IntoIterator<Item = Left>) -> Result<()> {
        let _lock = self.lock()?;
        self.append(&self.log(key), left.into_iter().map(Line::Left))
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
        self.append_if_left(key, [Line::Settled(order)])
    }

    /// Records that `key` got the value of the queued write `op_id`, whose number is `order`.
    pub(super) fn land(&self, key: &str, op_id: &str, order: u64) -> Result<()> {
        self.append_if_left(key, [Line::Landed(op_id.to_string()), Line::Settled(order)])
    }

    /// Records that the queued write `op_id` of `key` is out of its queue.
    pub(super) fn cleared(&self, key: &str, op_id: &str) -> Result<()> {
        self.append_if_left(key, [Line::Cleared(op_id.to_string())])
    }

    /// Records that the writes `op_ids` of `key` aren't to be sent.
    pub(super) fn drop_queued(&self, key: &str, op_ids: Vec<String>) -> Result<()> {
        self.append_if_left(key, op_ids.into_iter().map(Line::Dropped))
    }

    /// Records that the delete of what `key` has with the number `order` is about to be sent, or that it deleted nothing.
    pub(super) fn note_removal(&self, key: &str, order: u64, has_failed: bool) -> Result<()> {
        let line = if has_failed {
            Line::NotRemoved(order)
        } else {
            Line::Removing(order)
        };
        self.append_if_left(key, [line])
    }

    fn append_if_left(&self, key: &str, lines: impl IntoIterator<Item = Line>) -> Result<()> {
        if !self.has_left(key)? {
            return Ok(());
        }
        let _lock = self.lock()?;
        // Dropped by a sweep in between.
        if !self.has_left(key)? {
            return Ok(());
        }
        self.append(&self.log(key), lines)
    }

    /// With the lock held, or a sweep could be removing the file.
    fn append(&self, path: &Path, lines: impl IntoIterator<Item = Line>) -> Result<()> {
        // Each line has its own end before it too: the last one may be cut short.
        let mut text = Vec::new();
        for line in lines {
            text.push(b'\n');
            serde_json::to_writer(&mut text, &line).context("serializing the order of a queued write")?;
            text.push(b'\n');
        }
        let is_new = !path.exists();
        let len = owner_only()
            .append(true)
            .create(true)
            .open(path)
            .and_then(|mut file| {
                file.write_all(&text)?;
                file.sync_data()?;
                Ok(file.metadata()?.len())
            })
            .with_context(|| format!("writing {}", path.display()))?;
        if is_new {
            durable_dir::sync_dir(&self.dir()).with_context(|| format!("syncing the name of {}", path.display()))?;
        }
        let doublings = |len: u64| (len / COMPACTED_FROM).checked_ilog2();
        // The lines are written: what fails here leaves the log longer than it has to be, and nothing else.
        if doublings(len) > doublings(len.saturating_sub(text.len() as u64))
            && let Err(e) = self.compact(path)
        {
            tracing::warn!(target: "s3db::spool", path = %path.display(), cause = %crate::redact::cause(e.as_ref()), "couldn't compact the order of queued writes");
        }
        Ok(())
    }

    /// Puts what [`compacted`] leaves of the log at `path` in its place, in one step. With the lock held.
    fn compact(&self, path: &Path) -> Result<()> {
        let context = || format!("compacting {}", path.display());
        let log = std::fs::read(path).with_context(context)?;
        let kept = compacted(&log);
        if kept.len() >= log.len() {
            return Ok(());
        }
        let new = path.with_extension(COMPACTED_EXTENSION);
        owner_only()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&new)
            .and_then(|mut file| {
                file.write_all(&kept)?;
                file.sync_data()
            })
            .with_context(context)?;
        std::fs::rename(&new, path).with_context(context)?;
        durable_dir::sync_dir(&self.dir()).with_context(context)
    }

    /// Removes the logs of keys with nothing queued, and that of the prefixes if it makes nothing queued too old. Only
    /// once there is no queue but `own`, this process's: what is in another's can't be told.
    pub(super) fn forget(&self, own: Option<(&Path, &Database)>, spool: impl Fn(&Path) -> bool) -> Result<()> {
        let logs = self.logs()?;
        if logs.is_empty() {
            return Ok(());
        }
        // Before the lock, in the order in which a write that is being queued takes them.
        // Until it ends no other can be queued here.
        let own_txn = own.map(|(_, db)| db.begin_write()).transpose()?;
        let mut queued = HashSet::new();
        let mut writes = Vec::new();
        if let Some(txn) = &own_txn {
            let table = txn.open_table(TABLE).context("opening spool table")?;
            for entry in table.iter().context("scanning spool")? {
                let (_, write) = entry.context("reading spool entry")?;
                if let Ok(write) = crate::msgpack::from_slice::<PendingWrite>(write.value()) {
                    queued.insert(self.log_stem(&write.key));
                    writes.push((write.key, write.order));
                }
            }
        }
        let _lock = self.lock()?;
        let listing = || format!("listing {}", self.root.display());
        for entry in std::fs::read_dir(&self.root).with_context(listing)? {
            let path = entry.with_context(listing)?.path();
            if spool(&path) && own.is_none_or(|(own, _)| own != path) {
                return Ok(());
            }
        }
        let swept = self.swept()?;
        if writes
            .iter()
            .any(|(key, order)| swept.iter().any(|swept| swept.is_past(key, *order)))
        {
            queued.insert(self.owned(SWEPT));
        }
        for (stem, path) in logs {
            if !queued.contains(&stem) {
                // What a process that died while compacting it left.
                match std::fs::remove_file(path.with_extension(COMPACTED_EXTENSION)) {
                    Err(e) if e.kind() != ErrorKind::NotFound => return Err(e).context("removing a compacted log"),
                    _ => {}
                }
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

/// `op_id` and what it was sent over, each over the next, down to where the last of the versions in `expected` that
/// can be found on the way is.
fn chain_down_to<'a>(
    lefts: &BTreeMap<&'a str, (&'a [u8], &'a Left)>,
    op_id: &'a str,
    expected: &HashSet<&str>,
) -> Vec<&'a str> {
    let mut chain = Vec::new();
    let mut unfound = expected.clone();
    let mut needed = 0;
    let mut next = lefts.get(op_id).map(|(_, left)| (op_id, *left));
    while let Some((op_id, left)) = next {
        chain.push(op_id);
        let over = left.over.as_ref();
        let here = [left.expected_etag.as_deref(), over.map(|(etag, _)| etag.as_str())];
        for etag in here.into_iter().flatten() {
            if unfound.remove(etag) {
                needed = chain.len() - 1;
            }
        }
        // Always an older one, so this ends even if the file was tampered with.
        next = over
            .and_then(|(_, below)| lefts.get(below.as_str()).map(|(_, under)| (below.as_str(), *under)))
            .filter(|(_, under)| under.order < left.order && !unfound.is_empty());
    }
    chain.truncate(needed + 1);
    chain
}

/// What is left of `log` without what no process can need any more, as whoever still queues a write can't be asked.
/// The lines that stay are as they were, in the order they had.
///
/// A write goes only if it is out of its queue, so nobody is going to send it, and a write queued after it was
/// delivered, so its value is no longer at the key and none has to go over it. Also kept: whatever has the highest
/// number settled, and of what a write that stays was sent over, as much as it takes to get to the versions that the
/// queued ones expect. One queued later that expects a version from further back is set aside, as it is once
/// [`Order::forget`] has removed the log.
///
/// Of the prefixes that were emptied, those go that are under another one, or the same, emptied later.
///
/// Of the numbers of changes that weren't queued only those count that no later one reaches. Numbers of queued writes
/// only count by the highest.
fn compacted(log: &[u8]) -> Vec<u8> {
    let lines: Vec<(&[u8], Option<Line>)> = log
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| (line, serde_json::from_slice(line).ok()))
        .collect();
    // Each write with its last line, which is the one that counts.
    let mut lefts: BTreeMap<&str, (&[u8], &Left)> = BTreeMap::new();
    let (mut landed, mut cleared) = (HashSet::new(), HashSet::new());
    let mut top_settled: Option<(u64, usize)> = None;
    let mut top_swept: HashMap<&str, u64> = HashMap::new();
    let (mut removing, mut not_removed) = (HashSet::new(), HashSet::new());
    for (at, (raw, line)) in lines.iter().enumerate() {
        match line {
            Some(Line::Left(left)) => {
                lefts.insert(&left.op_id, (raw, left));
            }
            Some(Line::Settled(order)) => top_settled = top_settled.max(Some((*order, at))),
            Some(Line::Landed(op_id)) => {
                landed.insert(op_id.as_str());
            }
            Some(Line::Cleared(op_id)) => {
                cleared.insert(op_id.as_str());
            }
            Some(Line::Swept(swept)) => {
                let top = top_swept.entry(&swept.prefix).or_default();
                *top = swept.order.max(*top);
            }
            Some(Line::NotRemoved(order)) => {
                not_removed.insert(*order);
            }
            Some(Line::Removing(order)) => {
                removing.insert(*order);
            }
            Some(Line::Dropped(_)) | None => {}
        }
    }
    let delivered = lefts.iter().filter(|(op_id, _)| landed.contains(*op_id));
    let top_landed = delivered.map(|(_, (_, left))| left.order).max();
    // The writes that may still be sent, or whose value may be at the key.
    let roots = lefts.iter().filter(|(op_id, (_, left))| {
        !cleared.contains(*op_id)
            || top_landed.is_none_or(|top| left.order >= top)
            || top_settled.is_some_and(|(top, _)| left.order == top)
    });
    // What the queued ones expect to replace, which is how far down the others are of use. See [`Past::under`].
    let expected: HashSet<&str> = lefts
        .iter()
        .filter(|(op_id, _)| !cleared.contains(*op_id))
        .filter_map(|(_, (_, left))| left.expected_etag.as_deref())
        .collect();
    let mut kept: HashSet<&str> = HashSet::new();
    for (&op_id, _) in roots {
        kept.extend(chain_down_to(&lefts, op_id, &expected));
    }

    let top_removing = removing
        .difference(&not_removed)
        .copied()
        .filter(|order| top_settled.is_none_or(|(top, _)| top < *order))
        .max();

    // From the end, to know what comes later.
    let orders: HashSet<u64> = lefts.values().map(|(_, left)| left.order).collect();
    let mut highest_later = None;
    let mut settled_kept = HashSet::new();
    for (at, (_, line)) in lines.iter().enumerate().rev() {
        if let Some(Line::Settled(order)) = line
            && !orders.contains(order)
            && highest_later < Some(*order)
        {
            highest_later = Some(*order);
            settled_kept.insert(at);
        }
    }
    settled_kept.extend(top_settled.map(|(_, at)| at));

    let mut told = HashSet::new();
    let mut out = Vec::new();
    for (at, (raw, line)) in lines.iter().enumerate() {
        let raw = match line {
            // Where its first line was, which says when it was queued.
            Some(Line::Left(left)) => lefts
                .get(left.op_id.as_str())
                .filter(|_| kept.contains(left.op_id.as_str()) && told.insert((0, left.op_id.as_str())))
                .map(|(last, _)| *last),
            Some(Line::Settled(_)) => settled_kept.contains(&at).then_some(*raw),
            Some(Line::Landed(op_id)) => {
                let op_id = op_id.as_str();
                let is_needed = kept.contains(op_id) || !lefts.contains_key(op_id) && !cleared.contains(op_id);
                (is_needed && told.insert((1, op_id))).then_some(*raw)
            }
            Some(Line::Cleared(op_id)) => {
                (kept.contains(op_id.as_str()) && told.insert((2, op_id.as_str()))).then_some(*raw)
            }
            Some(Line::Swept(swept)) => {
                let ends = swept
                    .prefix
                    .char_indices()
                    .map(|(at, _)| at)
                    .chain([swept.prefix.len()]);
                let mut above = ends.filter_map(|end| top_swept.get(&swept.prefix[..end]));
                let is_covered = above.any(|order| *order > swept.order);
                (!is_covered).then_some(*raw)
            }
            // Until it is out of its queue nobody may send it.
            Some(Line::Dropped(op_id)) => {
                let op_id = op_id.as_str();
                (!cleared.contains(op_id) && told.insert((3, op_id))).then_some(*raw)
            }
            // The highest counts for the others, and so does a settled one above it.
            Some(Line::Removing(order)) => (Some(*order) == top_removing).then_some(*raw),
            Some(Line::NotRemoved(_)) => None,
            // Cut short, or of a newer version.
            None => Some(*raw),
        };
        if let Some(raw) = raw {
            out.push(b'\n');
            out.extend_from_slice(raw);
            out.push(b'\n');
        }
    }
    out
}

/// What is here names the keys that something is queued for, as the files of the queue do.
fn owner_only() -> OpenOptions {
    let mut options = File::options();
    use std::os::unix::fs::OpenOptionsExt;
    options.mode(0o600);
    options
}

/// The open and locked counter.
struct Counter {
    file: File,
    path: PathBuf,
}

impl Counter {
    /// On disk before it returns: if a power cut could take it back, a write queued after
    /// it would get the number of an older one. `recorded` is the highest number that the keys it
    /// is for have in their logs.
    fn next(&mut self, dir: &Path, recorded: u64) -> Result<u64> {
        let context = || format!("numbering a write in {}", self.path.display());
        let mut slots = Vec::new();
        // No version writes even a part of that.
        let mut start = (&mut self.file).take(MAX_COUNTER_LEN);
        start.read_to_end(&mut slots).with_context(context)?;
        let last = slots.as_chunks().0.iter().filter_map(read_slot).max();
        if last.is_none() && slots.iter().any(|byte| *byte != 0) {
            bail!(
                "{} is damaged, so the order of the next write can't be told. Once recover_pending has nothing \
                 left to deliver for any process that uses this directory, delete the file",
                self.path.display()
            );
        }
        let is_checked = slots.get(CHECKED_AT..) == Some(CHECKED);
        // The number of a damaged slot may have been given, and then be the last one.
        let has_damage = slots
            .as_chunks()
            .0
            .iter()
            .take(2)
            .any(|slot| read_slot(slot).is_none() && slot.iter().any(|byte| *byte != 0));
        let floor = match last {
            // Below what is recorded, somebody has put back an older copy.
            Some(last) if is_checked && !has_damage && last >= recorded => last,
            _ => last.unwrap_or(0).max(highest_recorded(dir)?).max(micros_since_1970()),
        };
        // Never over the last one, which counts if this is cut short.
        let step = 1 + (floor - last.unwrap_or(0)) % 2;
        let next = floor
            .checked_add(step)
            .with_context(|| format!("no number is left above those recorded in {}", dir.display()))?;
        let slot = [next.to_le_bytes(), (!next).to_le_bytes()].concat();
        write_at(&mut self.file, next % 2 * SLOT_LEN as u64, &slot).with_context(context)?;
        // Only once the number is on disk, or a power cut could leave it beside a lower one.
        if !is_checked {
            write_at(&mut self.file, CHECKED_AT as u64, CHECKED).with_context(context)?;
        }
        if last.is_none() {
            durable_dir::sync_dir(dir).with_context(context)?;
        }
        Ok(next)
    }
}

fn write_at(file: &mut File, at: u64, bytes: &[u8]) -> std::io::Result<()> {
    file.seek(SeekFrom::Start(at))?;
    file.write_all(bytes)?;
    file.sync_data()
}

/// The highest number in the logs in `dir`, of any store, as they all share the counter.
fn highest_recorded(dir: &Path) -> Result<u64> {
    let listing = || format!("listing {}", dir.display());
    let mut highest = 0;
    for entry in std::fs::read_dir(dir).with_context(listing)? {
        let path = entry.with_context(listing)?.path();
        if path.extension().is_none_or(|extension| extension != EXTENSION) {
            continue;
        }
        highest = highest.max(highest_in(&path)?);
    }
    Ok(highest)
}

/// The highest number in a log, zero if there is none.
fn highest_in(path: &Path) -> Result<u64> {
    let mut highest = 0;
    for_each_line(path, |line| {
        let number = match line {
            Line::Left(left) => left.order,
            Line::Settled(order)
            | Line::Removing(order)
            | Line::NotRemoved(order)
            | Line::Swept(Swept { order, .. }) => order,
            Line::Landed(_) | Line::Cleared(_) | Line::Dropped(_) => 0,
        };
        highest = highest.max(number);
    })?;
    Ok(highest)
}

/// Where a counter goes on from if it has to start again, for the numbers that no log has: that
/// of a write on its way to the store, or of a queued one whose line couldn't be written.
/// Each number takes a sync, so they never catch up with the microseconds. If the clock is
/// wrong, what the logs have still counts.
fn micros_since_1970() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(since.as_micros()).unwrap_or(0)
}

fn read_slot(slot: &[u8; SLOT_LEN]) -> Option<u64> {
    let (number, complement) = slot.split_at(SLOT_LEN / 2);
    let number = u64::from_le_bytes(number.try_into().ok()?);
    (u64::from_le_bytes(complement.try_into().ok()?) == !number).then_some(number)
}

impl Order {
    /// Runs `work` where it may block.
    async fn run<T: Send + 'static>(&self, work: impl FnOnce(&Order) -> Result<T> + Send + 'static) -> Result<T> {
        let order = self.clone();
        blocking::run(move || work(&order))
            .await
            .context("ordering the writes of a spool panicked")?
    }

    /// [`Self::run`] for what is done under `claims`, which are kept until it ends.
    async fn run_under<'a, T: Send + 'static>(
        &self,
        claims: impl IntoIterator<Item = &'a Arc<Claim>>,
        work: impl FnOnce(&Order) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let claims: Vec<Arc<Claim>> = claims.into_iter().cloned().collect();
        self.run(move |order| {
            let done = work(order);
            drop(claims);
            done
        })
        .await
    }

    /// Records that `keys` are past every write queued before `order`, those of `claims`
    /// among them. A failure is only logged: the store has done what was asked, and has to be
    /// reported so.
    pub(super) async fn settle_all<'a>(
        &self,
        keys: &[String],
        order: u64,
        claims: impl IntoIterator<Item = &'a Arc<Claim>>,
    ) {
        let owned = keys.to_vec();
        let settled = self.run_under(claims, move |known| {
            owned.iter().try_for_each(|key| known.settle(key, order))
        });
        if let Err(e) = settled.await {
            tracing::warn!(target: "s3db::spool", cause = %crate::redact::cause(e.as_ref()), "couldn't record that a key has moved on, an older queued write may still be tried on it");
        }
    }
}

impl Order {
    /// [`Self::note_removal`] for each of `keys`. A failure is only logged: the delete can't depend on this directory.
    pub(super) async fn note_removals(&self, keys: &[String], order: u64, has_failed: bool) {
        let owned = keys.to_vec();
        let noted = self.run(move |known| {
            owned
                .iter()
                .try_for_each(|key| known.note_removal(key, order, has_failed))
        });
        if let Err(e) = noted.await {
            tracing::warn!(target: "s3db::spool", cause = %crate::redact::cause(e.as_ref()), "couldn't record the delete of a key that has writes queued");
        }
    }
}

impl WriteSpool {
    /// Runs `work` on the `order` directory where it may block.
    pub(super) async fn ordering<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Order) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.order.run(work).await
    }

    /// [`Self::ordering`] for what is done under `claims`, which are kept until it ends.
    pub(super) async fn ordering_under<'a, T: Send + 'static>(
        &self,
        claims: impl IntoIterator<Item = &'a Arc<Claim>>,
        work: impl FnOnce(&Order) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.order.run_under(claims, work).await
    }

    /// Records that the queued write of `claim` was delivered. A failure is only logged, as in
    /// [`Order::settle_all`].
    pub(super) async fn land(&self, claim: &Arc<Claim>, pending: &PendingWrite) {
        let (op_id, key, order) = (claim.op_id.clone(), pending.key.clone(), pending.order);
        let landed = self.ordering_under([claim], move |known| known.land(&key, &op_id, order));
        if let Err(e) = landed.await {
            tracing::warn!(target: "s3db::spool", key = %crate::redact::key(&pending.key), cause = %crate::redact::cause(e.as_ref()), "couldn't record that a queued write was delivered, it or an older one may still be tried on its key");
        }
    }
}

impl SpooledBackend {
    /// A number for a change of `keys` that isn't queued, taken before it is sent: what is
    /// queued later isn't older than it. `None` if nothing is queued that it could be newer
    /// than. A failure is only logged, as such a change can't depend on this directory.
    pub(super) async fn number(&self, keys: &[String]) -> Option<u64> {
        let owned = keys.to_vec();
        let numbered = self.spool.ordering(move |order| order.next_if_left(&owned)).await;
        numbered.unwrap_or_else(|e| {
            tracing::warn!(target: "s3db::spool", cause = %crate::redact::cause(e.as_ref()), "couldn't number a change, an older queued write may still be tried on its key");
            None
        })
    }
}
