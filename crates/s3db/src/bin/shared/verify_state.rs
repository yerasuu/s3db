//! `verify` of what a database of `s3db::db` needs besides its log: the objects with its rows, and two
//! checkpoints to open from once the log is trimmed (sections 4.5, 7.3 and 8.3 of `docs/s3db-commit-log.md`).
//!
//! No listing shows that one of these is gone. What names them is the newest checkpoint and the records after what it
//! has flushed.

use crate::PAGE;
use crate::forms;
use crate::msgpack;
use crate::verify_log::{self, Roots};
use anyhow::{Context, Result, bail};
use futures::StreamExt;
use s3db::{Backend, Cipher, ErrorKind};
use serde::Deserialize;
use serde::de::IgnoredAny;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ops::Range;
use std::pin::pin;

/// The newest format of a record and of a checkpoint that this reads.
const VERSION: u32 = 1;
/// What a record requires, and the format of `FORMAT`, in a database that is destroyed.
const DESTROYED: u32 = 2;
/// The format of `FORMAT` in a database that is being made out of a copy.
const ADOPTING: u32 = 3;
/// The newest format of `FORMAT` that this reads.
const NEWEST_FORMAT: u32 = ADOPTING;
/// How many records are read at once. Each has little more than 1 MiB.
const MAX_READS: usize = 16;
/// How many positions of checkpoints are held at once. Whoever writes to the bucket decides how many there are.
const CHECKPOINTS_AT_ONCE: usize = 1000;
/// How many names of objects with rows are held. A log that no flush takes any out of has no end of them, and at
/// 64 MiB for each SST these are far more than the rows that a database that is flushed has.
const MAX_NAMED: usize = 1 << 17;
/// How many times it starts again because others were doing the maintenance.
const MAX_TURNS: u32 = 8;

/// What is inside the seal of the object `stored` at `key`: a `FORMAT`, a record or a checkpoint.
pub(crate) fn open_whole(cipher: &Cipher, key: &str, stored: &[u8]) -> Result<Vec<u8>> {
    let plain = cipher.open(key, unaltered(stored)?)?;
    // Without encryption, nothing else tells one that was copied to another root.
    if let Some(root) = forms::root_of_format(key)
        && let Some(of) = forms::root_in_format(&plain).filter(|of| of != root)
    {
        bail!("it is of the database at {of:?}: it was copied from there");
    }
    Ok(plain)
}

/// What to say of the `FORMAT` of a database that nobody ended making.
pub(crate) const UNFINISHED: &str = "its database is being made out of a copy, and it isn't whole yet, so what it \
    lacks isn't reported: nothing of it was lost. Run `adopt-database` again to go on with it, or `destroy-database` to \
    give it up";

/// An error if `plain`, what is inside the seal of `key`, is the `FORMAT` of such a database.
pub(crate) fn is_made(key: &str, plain: &[u8]) -> Result<()> {
    if forms::root_of_format(key).is_some() && forms::format_number(plain).is_ok_and(|format| format == ADOPTING) {
        bail!(UNFINISHED);
    }
    Ok(())
}

/// The number of the format of `plain`, an open `FORMAT`, if it is one that only a newer version reads.
pub(crate) fn newer_format(plain: &[u8]) -> Option<u32> {
    forms::format_number(plain)
        .ok()
        .filter(|format| *format > NEWEST_FORMAT)
}

/// What `plain`, an open record or checkpoint, requires, if only a newer version reads it. Those from before the
/// last flush are only opened as objects, so without this they would pass for checked.
pub(crate) fn newer_requirement(key: &str, plain: &[u8]) -> Option<u32> {
    if forms::root_of_format(key).is_some() {
        return None;
    }
    let Header { requires } = msgpack::from_slice(plain).ok()?;
    // A record may require what destroying a database does, which this reads.
    let is_fence = verify_log::is_record(key) && requires == DESTROYED;
    (requires > VERSION && !is_fence).then_some(requires)
}

/// `stored` without the digest that every object of a database ends with, which has to be right.
pub(crate) fn unaltered(stored: &[u8]) -> Result<&[u8]> {
    forms::before_digest(stored).context("not what was stored: it is damaged")
}

/// To be reported.
pub(crate) enum Finding {
    /// An object with rows is gone.
    LostRows(String),
    /// There aren't two checkpoints to open from, as trimming always leaves.
    FewCheckpoints(String),
    /// A record that was trimmed although no flush had taken its rows out.
    Trimmed(String),
    /// Something wasn't looked at.
    Unchecked(String),
}

/// The databases that were looked into.
#[derive(Default)]
pub(crate) struct States {
    looked: Roots,
    /// The positions of each log whose records were read whole and decoded on the way, so that they aren't read
    /// again: without a checkpoint it is all of the log. Only of the databases that the listing hasn't left behind.
    read: BTreeMap<String, Range<u64>>,
    /// Whether each of them is still being made out of a copy.
    unfinished: BTreeMap<String, bool>,
}

impl States {
    /// What is wrong with the database that `key` is an object of, once for each. Also what the prefix that is being
    /// verified leaves out counts, as with the log.
    pub(crate) async fn of(&mut self, backend: &dyn Backend, cipher: &Cipher, key: &str) -> Result<Vec<Finding>> {
        self.read.retain(|root, _| !verify_log::is_behind(root, key));
        match forms::root_of_data(key) {
            Some(root) if self.looked.first_time(root, key) => {
                let mut read = 0..0;
                let found = look_into(backend, cipher, root, &mut read).await?;
                self.read.insert(root.to_string(), read);
                Ok(found)
            }
            _ => Ok(Vec::new()),
        }
    }

    /// The root of the database that `key` is an object of, if nobody ended making it, and whether this is the first
    /// time that it is told.
    pub(crate) async fn unfinished<'a>(
        &mut self,
        backend: &dyn Backend,
        cipher: &Cipher,
        key: &'a str,
    ) -> Result<Option<(&'a str, bool)>> {
        self.unfinished.retain(|root, _| !verify_log::is_behind(root, key));
        let Some(root) = forms::root_of_data(key) else {
            return Ok(None);
        };
        if let Some(is_unfinished) = self.unfinished.get(root) {
            return Ok(is_unfinished.then_some((root, false)));
        }
        let is_unfinished = format_of(backend, cipher, root).await? == Some(ADOPTING);
        self.unfinished.insert(root.to_string(), is_unfinished);
        Ok(is_unfinished.then_some((root, true)))
    }

    /// Whether `key` is a record that was found to be whole while its database was looked into.
    pub(crate) fn has_read(&self, key: &str) -> bool {
        verify_log::position(key).is_some_and(|(root, lsn)| self.read.get(root).is_some_and(|read| read.contains(&lsn)))
    }
}

async fn look_into(backend: &dyn Backend, cipher: &Cipher, root: &str, read: &mut Range<u64>) -> Result<Vec<Finding>> {
    let format = format_of(backend, cipher, root).await?;
    // What it needs, and how that is told, may be other than here: nothing can be said to be lost.
    if let Some(format) = format.filter(|format| *format > NEWEST_FORMAT) {
        return Ok(vec![Finding::Unchecked(format!(
            "{root}: the database has format {format}, so it isn't known which objects it needs: use a newer \
             s3db-inspect"
        ))]);
    }
    for _ in 0..MAX_TURNS {
        let checkpoints = checkpoints(backend, root, u64::MAX).await?;
        let found = State { backend, cipher, root }.look(&checkpoints, read).await?;
        // Asked again, as it may have been destroyed meanwhile: such a log is all remnants and has no checkpoint,
        // as it should.
        if found.as_ref().is_some_and(Vec::is_empty) || format_of(backend, cipher, root).await? == Some(DESTROYED) {
            return Ok(Vec::new());
        }
        // What was missing may have been trimmed or replaced meanwhile, and then there are other checkpoints.
        if let Some(found) = found
            && self::checkpoints(backend, root, u64::MAX).await? == checkpoints
        {
            return Ok(found);
        }
    }
    // The rest of the bucket is still to be looked at.
    Ok(vec![Finding::Unchecked(format!(
        "{root}: its checkpoints changed each time that they were looked at, so it isn't known whether it lacks \
         anything: run it again"
    ))])
}

/// The positions of the newest checkpoints below `before`, the newest one first: [`CHECKPOINTS_AT_ONCE`] at most,
/// and fewer only if there are no more. Listings go from the oldest, so those before these are asked for again.
async fn checkpoints(backend: &dyn Backend, root: &str, before: u64) -> Result<Vec<u64>> {
    let prefix = format!("{root}/ckpt/");
    let mut found = BTreeSet::new();
    let mut after: Option<String> = None;
    loop {
        let page = backend.list_page(&prefix, after.as_deref(), PAGE).await?;
        let listed = page.entries.iter().map(|(key, _)| key.as_str());
        let listed = listed.filter(|key| forms::root_of_data(key) == Some(root));
        let positions = listed.filter_map(|key| key[prefix.len()..].parse::<u64>().ok());
        for position in positions.filter(|position| *position < before) {
            found.insert(position);
            if found.len() > CHECKPOINTS_AT_ONCE {
                found.pop_first();
            }
        }
        after = page.next_after;
        if after.is_none() {
            break;
        }
    }
    Ok(found.into_iter().rev().collect())
}

/// The number of the format that the `FORMAT` of `root` says. `None` if it is missing or can't be read, which is
/// reported on its own.
async fn format_of(backend: &dyn Backend, cipher: &Cipher, root: &str) -> Result<Option<u32>> {
    let key = format!("{root}/FORMAT");
    let (stored, etag) = backend.get_uncached(&key).await?;
    let plain = etag.and_then(|_| open_whole(cipher, &key, &stored).ok());
    Ok(plain.and_then(|plain| forms::format_number(&plain).ok()))
}

#[derive(Clone, Copy)]
struct State<'a> {
    backend: &'a dyn Backend,
    cipher: &'a Cipher,
    root: &'a str,
}

/// The objects with rows as of some position.
#[derive(Default)]
struct Named {
    flushed: u64,
    ssts: HashSet<String>,
    /// Those of large transactions, with the position of each.
    data: Vec<(u64, String)>,
    /// How many there was no room for.
    omitted: u64,
}

/// How far the log could be read.
enum Followed {
    ToItsEnd,
    /// There is more, which may have removed objects that are named up to here.
    CutShort,
    /// What is left of a trimmed record is at this position.
    Trimmed(u64),
}

/// What is at a position of the log.
enum At {
    Nothing,
    Remnant,
    Record(Vec<u8>),
}

impl State<'_> {
    /// `None` if others trimmed the log meanwhile.
    async fn look(self, checkpoints: &[u64], read: &mut Range<u64>) -> Result<Option<Vec<Finding>>> {
        let is_trimmed = self.is_remnant(1).await?;
        let mut found = Vec::new();
        let mut usable = Vec::new();
        // One is enough for a log that is whole.
        let wanted = if is_trimmed { 2 } else { 1 };
        let mut batch = checkpoints.to_vec();
        loop {
            for &lsn in &batch {
                match self.checkpoint(lsn).await? {
                    Some(checkpoint) if checkpoint.requires > VERSION => {
                        found.push(self.newer(&self.key_of(lsn)));
                        return Ok(Some(found));
                    }
                    Some(checkpoint) => usable.push((lsn, checkpoint)),
                    None => {}
                }
                if usable.len() == wanted {
                    break;
                }
            }
            let oldest = batch.last().copied();
            match oldest.filter(|_| usable.len() < wanted && batch.len() == CHECKPOINTS_AT_ONCE) {
                Some(oldest) => batch = self::checkpoints(self.backend, self.root, oldest).await?,
                None => break,
            }
        }
        if is_trimmed && usable.len() < 2 {
            found.push(Finding::FewCheckpoints(self.few_checkpoints(&usable)));
        }
        let mut named = Named::default();
        match usable.into_iter().next() {
            Some((_, checkpoint)) => {
                named.flushed = checkpoint.flushed;
                for sst in checkpoint.sst {
                    named.add_sst(sst.name);
                }
            }
            // Nothing tells what the records said.
            None if is_trimmed => return Ok(Some(found)),
            None => {}
        }
        *read = named.flushed + 1..named.flushed + 1;
        let followed = self.follow(&mut named, read, &mut found).await?;
        let Some(mut followed) = self.unless_trimming(followed, checkpoints, &mut found).await? else {
            return Ok(None);
        };
        let mut missing = self.look_for(&named, &mut found).await?;
        // What isn't there may have been dropped by a commit and deleted since the log was read, so the rest of
        // it is read before anything is called lost.
        if !missing.is_empty() && matches!(followed, Followed::ToItsEnd) {
            let again = self.follow(&mut named, read, &mut found).await?;
            let Some(again) = self.unless_trimming(again, checkpoints, &mut found).await? else {
                return Ok(None);
            };
            followed = again;
            let still: HashSet<&str> = named.names().collect();
            missing.retain(|(_, name)| still.contains(name.as_str()));
        }
        if named.omitted > 0 {
            found.push(Finding::Unchecked(format!(
                "{}: more than {MAX_NAMED} objects with rows are named, and {} of the names weren't looked for",
                self.root, named.omitted
            )));
        }
        match followed {
            Followed::ToItsEnd => found.extend(missing.into_iter().map(|(key, _)| {
                Finding::LostRows(format!(
                    "{key}: missing, and the database has rows there: restore it from a backup"
                ))
            })),
            Followed::CutShort | Followed::Trimmed(_) => found.extend(missing.into_iter().map(|(key, _)| {
                Finding::Unchecked(format!(
                    "{key}: not there, and the log couldn't be read to its end, so it isn't known whether the \
                     database still has rows there"
                ))
            })),
        }
        Ok(Some(found))
    }

    /// `None` if `followed` stopped at what a trim that runs now left. A trim only takes records that a checkpoint
    /// has flushed, so without another checkpoint than `checkpoints` nobody is trimming them: it is damage, which
    /// is reported, and the log ends there for this.
    async fn unless_trimming(
        self,
        followed: Followed,
        checkpoints: &[u64],
        found: &mut Vec<Finding>,
    ) -> Result<Option<Followed>> {
        let Followed::Trimmed(lsn) = followed else {
            return Ok(Some(followed));
        };
        if self::checkpoints(self.backend, self.root, u64::MAX).await? != checkpoints {
            return Ok(None);
        }
        found.push(Finding::Trimmed(format!(
            "{}: trimmed, but no flush took its rows out, so they are lost with it and the database can't be read \
             past it: restore it from a backup",
            forms::log_key(self.root, lsn)
        )));
        Ok(Some(Followed::CutShort))
    }

    fn key_of(self, checkpoint: u64) -> String {
        format!("{}/ckpt/{checkpoint:020}", self.root)
    }

    fn newer(self, key: &str) -> Finding {
        Finding::Unchecked(format!(
            "{key}: of a newer format, so it isn't known which objects the database needs: use a newer s3db-inspect"
        ))
    }

    fn few_checkpoints(self, usable: &[(u64, Checkpoint)]) -> String {
        let root = self.root;
        match usable.first() {
            Some((lsn, _)) => format!(
                "{root}: the log is trimmed, and the database can only be opened from one checkpoint ({}) instead of \
                 two: if it is lost too, so is the database. Call `Database::checkpoint`",
                self.key_of(*lsn)
            ),
            None => format!(
                "{root}: the log is trimmed, and there is no checkpoint that the database can be opened from: restore \
                 one from a backup"
            ),
        }
    }

    /// By its first bytes alone, as the record there may be large.
    async fn is_remnant(self, lsn: u64) -> Result<bool> {
        let key = forms::log_key(self.root, lsn);
        let len = forms::REMNANT.len() as u64;
        match self.backend.get_range(&key, 0, len).await {
            Ok(start) => Ok(start == forms::REMNANT),
            // Nothing there, or less than that.
            Err(error) if matches!(ErrorKind::of(&error), ErrorKind::NotFound | ErrorKind::InvalidInput) => Ok(false),
            Err(error) => Err(error).with_context(|| format!("reading the start of {key}")),
        }
    }

    async fn at(self, lsn: u64) -> Result<At> {
        let (stored, etag) = self.backend.get_uncached(&forms::log_key(self.root, lsn)).await?;
        Ok(match etag {
            None => At::Nothing,
            Some(_) if stored.starts_with(forms::REMNANT) => At::Remnant,
            Some(_) => At::Record(stored),
        })
    }

    /// The checkpoint `lsn`, if the database can be opened from it. Verifying the object itself tells what is wrong
    /// with one that is damaged.
    async fn checkpoint(self, lsn: u64) -> Result<Option<Checkpoint>> {
        let key = self.key_of(lsn);
        let (stored, etag) = self.backend.get_uncached(&key).await?;
        if etag.is_none() {
            return Ok(None);
        }
        let Ok(plain) = open_whole(self.cipher, &key, &stored) else {
            return Ok(None);
        };
        // Before the rest, which a newer version may change.
        if let Ok(Header { requires }) = msgpack::from_slice(&plain)
            && requires > VERSION
        {
            return Ok(Some(Checkpoint {
                requires,
                applied: lsn,
                flushed: 0,
                sst: Vec::new(),
            }));
        }
        let Ok(checkpoint) = msgpack::from_slice::<Checkpoint>(&plain) else {
            return Ok(None);
        };
        if checkpoint.applied != lsn || checkpoint.flushed >= lsn {
            return Ok(None);
        }
        // The rows of the records after what it has flushed are nowhere else.
        let is_covered = !self.is_remnant(checkpoint.flushed + 1).await?;
        Ok(is_covered.then_some(checkpoint))
    }

    /// Takes `named` from the position where `read` ends to the end of the log, or as far as it can be read.
    async fn follow(self, named: &mut Named, read: &mut Range<u64>, found: &mut Vec<Finding>) -> Result<Followed> {
        let reads = futures::stream::iter(read.end..).map(|lsn| async move { (lsn, self.at(lsn).await) });
        let mut reads = pin!(reads.buffered(MAX_READS));
        while let Some((lsn, at)) = reads.next().await {
            let stored = match at? {
                At::Nothing => {
                    // With a record behind it it isn't the end.
                    if let Some((_, after)) = reads.next().await
                        && !matches!(after?, At::Nothing)
                    {
                        return Ok(Followed::CutShort);
                    }
                    break;
                }
                At::Remnant => return Ok(Followed::Trimmed(lsn)),
                At::Record(stored) => stored,
            };
            let key = forms::log_key(self.root, lsn);
            match self.record(&key, &stored) {
                Ok(Read::Record(record)) => {
                    named.apply(lsn, record);
                    read.end = lsn + 1;
                }
                Ok(Read::Fence) => break,
                Ok(Read::Newer) => {
                    found.push(self.newer(&key));
                    return Ok(Followed::CutShort);
                }
                Err(_) => {
                    found.push(Finding::Unchecked(format!(
                        "{key}: it can't be read, so the objects that it and the commits after it name weren't looked for"
                    )));
                    return Ok(Followed::CutShort);
                }
            }
        }
        Ok(Followed::ToItsEnd)
    }

    fn record(self, key: &str, stored: &[u8]) -> Result<Read> {
        let plain = open_whole(self.cipher, key, stored)?;
        let Header { requires } = msgpack::from_slice(&plain)?;
        Ok(match requires {
            DESTROYED => Read::Fence,
            requires if requires > VERSION => Read::Newer,
            _ => Read::Record(msgpack::from_slice(&plain)?),
        })
    }

    /// The objects of `named` that aren't there, each by its key and its name.
    async fn look_for(self, named: &Named, found: &mut Vec<Finding>) -> Result<Vec<(String, String)>> {
        let prefix = format!("{}/sst/", self.root);
        let mut unseen: HashSet<String> = named.names().map(|name| format!("{prefix}{name}")).collect();
        let mut from = Some(prefix.clone());
        while let Some(after) = from.filter(|_| !unseen.is_empty()) {
            let page = self.backend.list_page(&prefix, Some(&after), PAGE).await?;
            for (key, _) in &page.entries {
                unseen.remove(key);
            }
            from = page.next_after;
        }
        let mut unseen: Vec<String> = unseen.into_iter().collect();
        unseen.sort_unstable();
        let mut missing = Vec::new();
        for key in unseen {
            // Without encryption a name can be anything, and what isn't an SST of this database isn't asked for.
            if forms::root_of_data(&key) != Some(self.root) {
                found.push(Finding::LostRows(format!(
                    "{key}: the database has rows there, and no object of its own can be called so: a commit or a \
                     checkpoint is damaged"
                )));
                continue;
            }
            // By its name too, as some stores leave keys out of listings. Not whole: it may have 64 MiB.
            let asked = self.backend.get_range(&key, 0, 1).await;
            match asked {
                Err(error) if ErrorKind::of(&error) == ErrorKind::NotFound => {
                    let name = key[prefix.len()..].to_string();
                    missing.push((key, name));
                }
                // Shorter than that: it is there, and damaged.
                Err(error) if ErrorKind::of(&error) == ErrorKind::InvalidInput => {}
                asked => drop(asked.with_context(|| format!("looking for {key}"))?),
            }
        }
        Ok(missing)
    }
}

impl Named {
    fn has_room(&mut self) -> bool {
        let has_room = self.ssts.len() + self.data.len() < MAX_NAMED;
        self.omitted += u64::from(!has_room);
        has_room
    }

    fn add_sst(&mut self, name: String) {
        if self.has_room() {
            self.ssts.insert(name);
        }
    }

    fn names(&self) -> impl Iterator<Item = &str> {
        let data = self.data.iter().map(|(_, name)| name.as_str());
        self.ssts.iter().map(String::as_str).chain(data)
    }

    /// As section 4.4 of `docs/s3db-commit-log.md` says: the changes, and then the transactions.
    fn apply(&mut self, lsn: u64, record: Record) {
        for edit in record.edits {
            if let Edit::Tables { from, to, remove, add } = edit
                && from == self.flushed
            {
                self.flushed = to;
                // The SSTs have their rows now.
                self.data.retain(|(written, _)| *written > to);
                for name in &remove {
                    self.ssts.remove(name);
                }
                for sst in add {
                    self.add_sst(sst.name);
                }
            }
        }
        for data in record.txns.into_iter().filter_map(|txn| txn.data) {
            if self.has_room() {
                self.data.push((lsn, data.name));
            }
        }
    }
}

enum Read {
    Record(Record),
    /// What ends the log of a database that is being destroyed.
    Fence,
    Newer,
}

/// What the records and the checkpoints of every version have.
#[derive(Deserialize)]
struct Header {
    requires: u32,
}

/// Of these only what is needed here: whether the rest is well formed is for whoever opens the database.
#[derive(Deserialize)]
struct Checkpoint {
    requires: u32,
    applied: u64,
    flushed: u64,
    sst: Vec<Object>,
}

#[derive(Deserialize)]
struct Object {
    name: String,
}

#[derive(Deserialize)]
struct Record {
    txns: Vec<Txn>,
    edits: Vec<Edit>,
}

#[derive(Deserialize)]
struct Txn {
    data: Option<Object>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Edit {
    Tables {
        from: u64,
        to: u64,
        remove: Vec<String>,
        add: Vec<Object>,
    },
    Candidates(IgnoredAny),
    CreateTable(IgnoredAny),
    Options(IgnoredAny),
    Noop,
}
