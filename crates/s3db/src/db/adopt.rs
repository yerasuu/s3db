//! Making a database of its own out of a copy of another one, section 9.2 of `docs/s3db-commit-log.md`.
//!
//! The copy is only read, and what comes out of it is written at another root. So it is of no matter if what was given
//! as the copy is the original, and whoever still has that one open has no key in common with the new one.
//!
//! 1. `FORMAT` takes the new root. It has the new id, and says which state of which database this is, and that it isn't
//!    whole: nobody opens it.
//! 2. The objects with rows are sealed again, under names that only depend on the new id and on theirs.
//! 3. The log is made again: a remnant for each record whose rows are in those objects, and the others as they were.
//!    Every position up to the last one is taken, as versions and idempotency keys go by them.
//! 4. Two checkpoints, or the database couldn't be opened with one of them damaged.
//! 5. `FORMAT` says that it is whole.
//!
//! Everything is only created, never replaced. Whoever finds something there checks that it is what they were about to
//! write, and goes by it: with encryption the bytes are others each time.

use super::ahead::MAX_READS;
use super::bin::{Digest, Id};
use super::checkpoint::Checkpoint;
use super::format::{FIRST_LSN, Format, Origin, Place, Stored, seal, unseal};
use super::keys::Root;
use super::log::Log;
use super::patience::{MAX_TURNS, answered, gave_up, insist, is_definitive, pause};
use super::record::{Edit, Opened, Record, Sst, SstName, Txn, VERSION, destroyed, is_remnant};
use super::relocated::Relocated;
use super::sst::{Live, name_of_stored};
use super::state::{Shared, Tail};
use super::trim::missing;
use crate::backend::{Backend, Cas};
use crate::cipher::Cipher;
use crate::error::{ErrorKind, check, fail};
use anyhow::{Context, Result};
use futures::future::try_join_all;
use futures::{StreamExt, TryStreamExt};
use std::collections::HashMap;
use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;

/// How many remnants are stored at once. No later one is until all of these are, so whoever goes on from where another
/// one died finds what is missing within as many positions.
const REMNANTS_AT_ONCE: u64 = 32;
/// How many objects with rows are made at once, each of them whole in memory. Of some 64 MiB.
const OBJECTS_AT_ONCE: usize = 2;
/// How many footers are read at once.
const FOOTERS_AT_ONCE: usize = 16;
const PAGE_KEYS: usize = 1000;

pub(super) struct Adoption {
    root: Root,
    copy: Root,
    copied_from: Root,
}

/// How far the new database is.
enum Stage {
    Nothing,
    /// With the etag of its `FORMAT`.
    Begun(Format, String),
    Whole(Id),
}

impl Adoption {
    pub(super) fn new(root: &str, copy: &str, copied_from: &str) -> Result<Self> {
        check!(
            InvalidInput,
            root != copy && root != copied_from,
            "a database that is made out of a copy needs a root of its own, not that of the copy or the one that it was \
             copied from: a process that has the other one open could write to it"
        );
        Ok(Adoption {
            root: Root::new(root)?,
            copy: Root::new(copy)?,
            copied_from: Root::new(copied_from)?,
        })
    }

    /// Returns the id of the new database.
    pub(super) async fn run(self, backend: Arc<dyn Backend>, cipher: Arc<Cipher>) -> Result<Id> {
        let Adoption {
            root,
            copy,
            copied_from,
        } = self;
        let of_copy = format!("reading {:?}, a copy of {:?}", copy.as_str(), copied_from.as_str());
        let relocated = Relocated::new(Arc::clone(&backend), copy.as_str(), copied_from.as_str());
        let read = read_copy(Arc::new(relocated), Arc::clone(&cipher), copied_from).await;
        let (source, copied) = read.with_context(|| of_copy.clone())?;
        let Tail { applied, digest, .. } = source.state.tail();
        let origin = Origin {
            database: source.database,
            lsn: applied,
            digest,
        };

        let place = Place {
            backend: backend.as_ref(),
            cipher: &cipher,
            root: &root,
        };
        let format = match look(&place, origin).await? {
            Stage::Whole(id) => return Ok(id),
            Stage::Begun(format, _) => format,
            Stage::Nothing => {
                // Nothing is written for one that isn't whole.
                check_whole(&source).await.with_context(|| of_copy.clone())?;
                match reserve(&place, &copied, origin).await? {
                    Some(format) => format,
                    None => return finish(&place, origin).await,
                }
            }
        };
        let state = Shared::new(format.key_window, format.retention);
        let target = Log::new(
            (Arc::clone(&backend), Arc::clone(&cipher)),
            root,
            format.database,
            state,
            0,
        );
        let made = make(source, &target).await;
        if let Err(error) = made {
            // Another call may have ended it. The database may have gone on since, and what is there is something else.
            return match look(&target.place(), origin).await {
                Ok(Stage::Whole(id)) => Ok(id),
                _ => Err(error.context(format!(
                    "making the database at {:?} out of {:?}",
                    target.root.as_str(),
                    copy.as_str()
                ))),
            };
        }
        finish(&target.place(), origin).await
    }
}

/// The copy as if it were at `root`, with all of its log read, and its `FORMAT`.
async fn read_copy(backend: Arc<dyn Backend>, cipher: Arc<Cipher>, root: Root) -> Result<(Log, Format)> {
    let place = Place {
        backend: backend.as_ref(),
        cipher: &cipher,
        root: &root,
    };
    let (format, _) = place.load(None).await?;
    let state = Shared::new(format.key_window, format.retention);
    let log = Log::new((backend, cipher), root, format.database, state, 0);
    log.read_whole().await?;
    Ok((log, format))
}

/// An error unless everything that the copy needs is there, besides the records that were read already.
async fn check_whole(source: &Log) -> Result<()> {
    let end = source.state.tail().flushed;
    let records = source.root.records();
    let mut next = FIRST_LSN;
    let mut from = Some(records.clone());
    while let Some(after) = from.filter(|_| next <= end) {
        let page = insist(&records, || source.backend.list_page(&records, Some(&after), PAGE_KEYS)).await?;
        let listed = page.entries.iter().filter_map(|(key, _)| source.root.record_of(key));
        for lsn in listed.filter(|lsn| (FIRST_LSN..=end).contains(lsn)) {
            check_positions(source, next..lsn).await?;
            next = lsn + 1;
        }
        from = page.next_after;
    }
    check_positions(source, next..end + 1).await?;

    let lives = lives(source);
    for some in lives.chunks(FOOTERS_AT_ONCE) {
        try_join_all(some.iter().map(|live| async {
            let key = source.root.sst(&live.sst.name);
            let read = insist(&key, || live.read_footer(source)).await;
            read.map(drop).map_err(|error| of_object(error, &key))
        }))
        .await?;
    }
    Ok(())
}

/// By name, as some stores leave keys out of their listings.
async fn check_positions(source: &Log, mut positions: Range<u64>) -> Result<()> {
    loop {
        let some: Vec<u64> = positions.by_ref().take(MAX_READS).collect();
        if some.is_empty() {
            return Ok(());
        }
        try_join_all(some.into_iter().map(|lsn| async move {
            let key = source.root.log(lsn);
            let (_, etag) = insist(&key, || source.backend.get_uncached(&key)).await?;
            etag.map(drop).ok_or_else(|| missing(&key))
        }))
        .await?;
    }
}

/// The objects with rows, those of large transactions included.
fn lives(source: &Log) -> Vec<Arc<Live>> {
    let (_, objects) = source.state.objects();
    objects.ssts.iter().chain(objects.data.iter()).cloned().collect()
}

fn of_object(error: anyhow::Error, key: &str) -> anyhow::Error {
    match ErrorKind::of(&error) {
        ErrorKind::NotFound | ErrorKind::Corrupt => ErrorKind::Corrupt.context(
            error,
            format!("{key}, which has rows of the database, is missing or damaged: the copy isn't whole"),
        ),
        _ => error,
    }
}

/// How far the database at `place` is, which has to be the one that is made of `origin`.
async fn look(place: &Place<'_>, origin: Origin) -> Result<Stage> {
    let root = place.root.as_str();
    match place.stored().await? {
        None => Ok(Stage::Nothing),
        Some((Stored::Live(format), _)) if format.origin == Some(origin) => Ok(Stage::Whole(format.database)),
        Some((Stored::Adopting(format), etag)) if format.origin == Some(origin) => Ok(Stage::Begun(format, etag)),
        Some((Stored::Live(format), _)) => fail!(
            Refused,
            "there is a database at {root:?} already, {:?}, and it wasn't made of this copy as it is now",
            format.database
        ),
        Some((Stored::Adopting(format), _)) => fail!(
            Refused,
            "the database at {root:?}, {:?}, was begun out of another copy, or of this one before somebody wrote to it: \
             destroy it to start again",
            format.database
        ),
        Some((Stored::Destroyed(_), _)) => Err(destroyed(&place.root.format())),
    }
}

/// Takes the root for the new database. `None` if another call has ended by now.
async fn reserve(place: &Place<'_>, copied: &Format, origin: Origin) -> Result<Option<Format>> {
    let key = place.root.format();
    let mut turn = 0;
    loop {
        let free = insist(place.root.as_str(), || place.refuse_what_is_there()).await;
        // Another call may have begun since the last look, and a request without an answer may have arrived.
        match look(place, origin).await? {
            Stage::Whole(_) => return Ok(None),
            Stage::Begun(format, _) => return Ok(Some(format)),
            Stage::Nothing => free?,
        }
        let sealed = seal(&Format::adopting(place.root, copied, origin)?, &key, place.cipher)?;
        let len = sealed.len();
        let error = match answered(place.backend.put_cas(&key, sealed, None), len).await {
            Ok(Cas::Ok) => anyhow::anyhow!("the store says that it has {key}, and then doesn't"),
            Ok(Cas::Conflict) => anyhow::anyhow!("the store says that {key} exists, and then doesn't have it"),
            Err(error) if is_definitive(&error) => return Err(error),
            Err(error) => error,
        };
        // Whatever came of it, what is there tells.
        if let Stage::Begun(format, _) = look(place, origin).await? {
            return Ok(Some(format));
        }
        turn += 1;
        if turn == MAX_TURNS {
            return Err(gave_up(error, &key));
        }
        pause(turn - 1).await;
    }
}

/// Has `FORMAT` say that the database is whole.
async fn finish(place: &Place<'_>, origin: Origin) -> Result<Id> {
    let key = place.root.format();
    let mut turn = 0;
    loop {
        let (format, etag) = match look(place, origin).await? {
            Stage::Whole(id) => return Ok(id),
            Stage::Begun(format, etag) => (format, etag),
            Stage::Nothing => fail!(
                Refused,
                "{key} is gone: the database was destroyed while it was being made out of a copy"
            ),
        };
        let (id, sealed) = (format.database, seal(&format.adopted(), &key, place.cipher)?);
        let len = sealed.len();
        let error = match answered(place.backend.put_cas(&key, sealed, Some(&etag)), len).await {
            Ok(Cas::Ok) => return Ok(id),
            Ok(Cas::Conflict) => anyhow::anyhow!("the store says that {key} changed, and it is the same"),
            Err(error) if is_definitive(&error) => return Err(error),
            Err(error) => error,
        };
        turn += 1;
        if turn == MAX_TURNS {
            return Err(gave_up(error, &key));
        }
        pause(turn - 1).await;
    }
}

/// Writes all but `FORMAT` of the new database, and opens it from there.
async fn make(source: Log, target: &Log) -> Result<()> {
    let Tail { applied, flushed, .. } = source.state.tail();
    let objects = futures::stream::iter(lives(&source)).map(|live| copy_object(&source, target, live));
    let named: HashMap<SstName, Sst> = objects.buffer_unordered(OBJECTS_AT_ONCE).try_collect().await?;
    copy_remnants(&source, target, flushed).await?;
    let last = copy_records(&source, target, &named).await?;
    let mut end = applied;
    // Without anything flushed the log has it all.
    if flushed > 0 {
        let checkpoint_at = |applied, digest| checkpoint_of(&source, target, &named, applied, digest);
        store_checkpoint(target, checkpoint_at(applied, last)?).await?;
        end = applied + 1;
        // It says nothing, but there has to be a record for a second checkpoint.
        let next = Record {
            requires: VERSION,
            database: target.database,
            lsn: end,
            id: target.database,
            previous: last,
            txns: Vec::new(),
            edits: vec![Edit::Noop],
        };
        let digest = store_record(target, &next).await?;
        store_checkpoint(target, checkpoint_at(end, digest)?).await?;
    }
    // Its rows may take up as much memory as those that are read next.
    drop(source);
    target.read_all().await?;
    let found = target.state.applied();
    check!(
        Corrupt,
        found >= end,
        "the log at {:?} ends at {found}, and it was just written up to {end}",
        target.root.as_str()
    );
    Ok(())
}

/// Creates the object `key`, which `ours` stands for. If there is one already, what `there` says that it stands for.
async fn create<T, F: Future<Output = Result<Option<T>>>>(
    log: &Log,
    key: &str,
    object: Vec<u8>,
    ours: T,
    there: impl Fn() -> F,
) -> Result<T> {
    let mut turn = 0;
    loop {
        let error = match answered(log.backend.put_cas(key, object.clone(), None), object.len()).await {
            Ok(Cas::Ok) => return Ok(ours),
            Ok(Cas::Conflict) => anyhow::anyhow!("the store says that {key} exists, and then doesn't have it"),
            Err(error) if is_definitive(&error) => return Err(error),
            Err(error) => error,
        };
        if let Some(theirs) = there().await? {
            return Ok(theirs);
        }
        turn += 1;
        if turn == MAX_TURNS {
            return Err(gave_up(error, key));
        }
        pause(turn - 1).await;
    }
}

/// [`create`], of an object that is sealed whole with `plain` inside. Returns the digest of what is stored.
async fn create_whole(log: &Log, key: &str, plain: &[u8], object: Vec<u8>) -> Result<Digest> {
    let ours = Digest::of(&object);
    create(log, key, object, ours, || async {
        let (stored, etag) = insist(key, || log.backend.get_uncached(key)).await?;
        if etag.is_none() {
            return Ok(None);
        }
        check!(
            Corrupt,
            unseal(&log.cipher, key, &stored)? == plain,
            "{key} isn't what an earlier call left there: destroy the database to start again"
        );
        Ok(Some(Digest::of(&stored)))
    })
    .await
}

/// Makes the object `live` of the copy again. Returns the name that it had, and what names it now.
async fn copy_object(source: &Log, target: &Log, live: Arc<Live>) -> Result<(SstName, Sst)> {
    let old = live.sst.name.clone();
    let name = old.in_copy(target.database);
    let key = target.root.sst(&name);
    // It may have taken long, and whoever goes on has to get further each time.
    let page = insist(&key, || target.backend.list_page(&key, None, 1)).await?;
    if let Some((_, len)) = page.entries.into_iter().find(|(listed, _)| *listed == key) {
        return Ok((old, name_of_stored(target, name, len, &live.sst).await?));
    }
    let made = live.resealed(source, target, name.clone()).await;
    let (object, sst) = made.map_err(|error| of_object(error, &source.root.sst(&old)))?;
    let len = object.len() as u64;
    let there = || async {
        match name_of_stored(target, name.clone(), len, &live.sst).await {
            Ok(sst) => Ok(Some(sst)),
            Err(error) if ErrorKind::of(&error) == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    };
    let sst = create(target, &key, object, sst, there).await?;
    Ok((old, sst))
}

/// Leaves in the new log what trimming the records up to `end` would.
async fn copy_remnants(source: &Log, target: &Log, end: u64) -> Result<()> {
    let mut next = first_without_remnant(target, end).await?;
    while next <= end {
        let last = end.min(next.saturating_add(REMNANTS_AT_ONCE - 1));
        try_join_all((next..=last).map(|lsn| copy_remnant(source, target, lsn))).await?;
        next = last + 1;
    }
    Ok(())
}

/// The first position up to `end` that may be free in the new log, or the one after it.
async fn first_without_remnant(target: &Log, end: u64) -> Result<u64> {
    let (mut taken, mut free) = (0, end + 1);
    while free - taken > REMNANTS_AT_ONCE {
        let middle = taken + (free - taken) / 2;
        let key = target.root.log(middle);
        let (_, etag) = insist(&key, || target.backend.get_uncached(&key)).await?;
        match etag {
            Some(_) => taken = middle,
            None => free = middle,
        }
    }
    // Whoever died left the last ones in any order.
    Ok(taken.saturating_sub(REMNANTS_AT_ONCE) + 1)
}

async fn copy_remnant(source: &Log, target: &Log, lsn: u64) -> Result<()> {
    let Some((id, digest)) = source.name_at(lsn).await? else {
        return Err(missing(&source.root.log(lsn)));
    };
    let key = target.root.log(lsn);
    let object = target.remnant_of(&key, id, digest, lsn)?;
    create(target, &key, object, (), || async {
        let (stored, etag) = insist(&key, || target.backend.get_uncached(&key)).await?;
        if etag.is_none() {
            return Ok(None);
        }
        check!(
            Corrupt,
            target.name_in_remnant(&key, &stored, lsn)? == (id, digest),
            "{key} isn't what an earlier call left there: destroy the database to start again"
        );
        Ok(Some(()))
    })
    .await
}

/// Copies the records whose rows aren't in the objects of `named`, but for those of large transactions. Returns the
/// digest of the last one in the new log.
async fn copy_records(source: &Log, target: &Log, named: &HashMap<SstName, Sst>) -> Result<Digest> {
    let Tail {
        applied,
        flushed,
        digest,
        ..
    } = source.state.tail();
    let reads = futures::stream::iter(flushed + 1..=applied).map(|lsn| async move {
        let key = source.root.log(lsn);
        let read = insist(&key, || source.backend.get_uncached(&key)).await;
        read.map(|(stored, etag)| (lsn, key, stored, etag))
    });
    let mut reads = pin!(reads.buffered(MAX_READS));
    // Of the last record, in the copy and in the new log.
    let mut last: Option<(Digest, Digest)> = None;
    while let Some(read) = reads.next().await {
        let (lsn, key, stored, etag) = read?;
        if etag.is_none() {
            return Err(missing(&key));
        }
        if is_remnant(&stored) {
            return Err(changed());
        }
        let mut record = Opened::new(&key, &stored, &source.cipher)?.record(source.database, lsn)?;
        if let Some((old, new)) = last {
            if record.previous != old {
                return Err(changed());
            }
            record.previous = new;
        }
        // The first one keeps the digest of the one before it, if there was any: what is left of that one has it too.
        record.database = target.database;
        for txn in &mut record.txns {
            rename_data(txn, named, &key)?;
        }
        let edits = std::mem::take(&mut record.edits);
        record.edits = edits.into_iter().map(edit_in_copy).collect();
        last = Some((Digest::of(&stored), store_record(target, &record).await?));
    }
    match last {
        Some((old, new)) if old == digest => Ok(new),
        None if applied == 0 => Ok(Digest::NONE),
        _ => Err(changed()),
    }
}

fn changed() -> anyhow::Error {
    ErrorKind::Refused.tag(anyhow::anyhow!(
        "the copy changed while it was being read: destroy the new database, and start again with a copy that nobody \
         writes to"
    ))
}

fn rename_data(txn: &mut Txn, named: &HashMap<SstName, Sst>, key: &str) -> Result<()> {
    let Some(data) = &mut txn.data else {
        return Ok(());
    };
    let Some(sst) = named.get(&data.name) else {
        fail!(
            Corrupt,
            "{key} has rows in an object that the log didn't have a moment ago"
        );
    };
    data.name = sst.name.clone();
    (data.bytes, data.footer, data.digest) = (sst.bytes, sst.footer, sst.digest);
    Ok(())
}

/// What moved rows out of the log names objects of the copy, and nobody does it again: whoever opens the new database
/// starts from a checkpoint, which is of a later position.
fn edit_in_copy(edit: Edit) -> Edit {
    match edit {
        Edit::Tables { .. } | Edit::Candidates { .. } => Edit::Noop,
        Edit::CreateTable { .. } | Edit::Options { .. } | Edit::Noop => edit,
    }
}

async fn store_record(target: &Log, record: &Record) -> Result<Digest> {
    let key = target.root.log(record.lsn);
    let object = record.seal(&key, &target.cipher)?;
    let plain = unseal(&target.cipher, &key, &object)?;
    create_whole(target, &key, &plain, object).await
}

/// The state of the copy, as of the record `applied` of the new log.
fn checkpoint_of(
    source: &Log,
    target: &Log,
    named: &HashMap<SstName, Sst>,
    applied: u64,
    digest: Digest,
) -> Result<Checkpoint> {
    let Some(state) = source.state.checkpoint(target.database) else {
        return Err(changed());
    };
    let renamed = state.sst.iter().map(|sst| named.get(&sst.name).cloned());
    let Some(mut sst) = renamed.collect::<Option<Vec<Sst>>>() else {
        return Err(changed());
    };
    sst.sort_unstable_by(|a, b| (a.level, &a.name).cmp(&(b.level, &b.name)));
    Ok(Checkpoint {
        applied,
        digest,
        sst,
        // They weren't copied, and nobody is reading them.
        retired: Vec::new(),
        ..state
    })
}

async fn store_checkpoint(target: &Log, checkpoint: Checkpoint) -> Result<()> {
    let key = target.root.checkpoint(checkpoint.applied);
    let (plain, object) = checkpoint.sealed(&key, &target.cipher).await?;
    create_whole(target, &key, &plain, object).await.map(drop)
}
