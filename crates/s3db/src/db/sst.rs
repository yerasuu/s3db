//! An SST, section 4.7 of `docs/s3db-commit-log.md`: rows in order, in blocks that are read on
//! their own, and a footer that tells which block has a row.
//!
//! The record that names one has the digest of its footer, and the footer those of the blocks. So
//! whatever was done to the object shows, also without encryption.
//!
//! The rows of a large transaction are stored in the same format, as [`Data`].

use super::Version;
use super::batch::MAX_VALUE_LEN;
use super::bin::{Bin, Digest, Id};
use super::blocks::{ALLOCATION_BYTES, BlockId};
use super::format::decode;
use super::forms::{SST_TAIL_BYTES, before_digest};
use super::log::Log;
use super::patience::insist;
use super::record::{At, Data, Place, Sst, SstName, at};
use super::relay::Relay;
use super::rows::Gathered;
use super::thread::computed;
use crate::backend::Backend;
use crate::cipher::{Cipher, CompressionStrategy};
use crate::error::{ErrorKind, check, fail};
use crate::lsm::bloom::Bloom;
use anyhow::{Context, Result};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, MutexGuard, PoisonError, Weak};
use tokio::sync::Mutex;

const VERSION: u32 = 1;
/// The version of every row of a [`Data`].
pub(super) const NO_VERSION: Version = Version { lsn: 0, index: 0 };
/// A block is closed before it goes over this, unless it has a single row.
pub(super) const MAX_BLOCK_BYTES: usize = 64 * 1024;
const COMPRESSION: CompressionStrategy = CompressionStrategy::auto(4096);
/// What a row takes up besides its key and its value, at most. Without it, many small rows would
/// make a block, a footer or a whole object far larger than the limits say.
const ROW_OVERHEAD: usize = 32;
/// What a table of a [`Data`] takes up in memory besides its lowest and its highest key.
const RANGE_OVERHEAD: usize = 128;
/// What the index has of a block besides two keys: the names of the fields, the numbers and the digest.
const BLOCK_OVERHEAD: usize = 128;
/// The length of a block, before it.
const LENGTH_BYTES: u64 = 4;
/// The most that is read into memory at once. No writer gets near it, and without encryption the
/// lengths may be anybody's.
const MAX_FOOTER_BYTES: u32 = 256 * 1024 * 1024;
const MAX_SEALED_BLOCK_BYTES: u32 = 64 * 1024 * 1024;
/// How much of an SST is read at once to check it: enough that the requests are few, some 16 for a full one.
const MAX_CHECKED_BYTES: u64 = 4 * 1024 * 1024;
/// A footer that is larger than this, more or less, takes too long to seal for the thread of the caller: some
/// 10 ms for 4 MiB. It can't be done in parts, as it is sealed as a whole.
const SEALED_HERE: usize = 256 * 1024;

/// Stored as `[table, key, lsn, index, value]`, without a value for a deletion.
pub(super) struct Row {
    pub(super) table: u32,
    pub(super) key: Bin,
    pub(super) version: Version,
    pub(super) value: Option<Bin>,
}

impl Row {
    pub(super) fn at(&self) -> At<'_> {
        (self.table, &self.key.0)
    }

    pub(super) fn place(&self) -> Place {
        (self.table, self.key.clone())
    }

    /// How much it takes up, at most.
    pub(super) fn size(&self) -> usize {
        self.key.0.len() + self.value.as_ref().map_or(0, |value| value.0.len()) + ROW_OVERHEAD
    }

    fn written(&self) -> (u64, u32) {
        (self.version.lsn, self.version.index)
    }
}

impl Serialize for Row {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Version { lsn, index } = self.version;
        (self.table, &self.key, lsn, index, &self.value).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Row {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (table, key, lsn, index, value) = Deserialize::deserialize(deserializer)?;
        Ok(Row {
            table,
            key,
            version: Version { lsn, index },
            value,
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Index {
    format: u32,
    database: Id,
    rows: u64,
    blocks: Vec<Block>,
}

/// What the index of every version has, whatever else a newer one adds.
#[derive(Deserialize)]
struct Header {
    format: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Block {
    first: Place,
    last: Place,
    /// Of what is sealed, without its length.
    offset: u64,
    len: u32,
    digest: Digest,
}

impl Index {
    /// About how much it takes up once it is encoded.
    fn size(&self) -> usize {
        let blocks = self.blocks.iter();
        blocks
            .map(|block| block.first.1.0.len() + block.last.1.0.len() + BLOCK_OVERHEAD)
            .sum()
    }

    /// The footer with this and the filter `bloom`, sealed.
    fn seal(&self, bloom: &[u8], key: &str, cipher: &Cipher) -> Result<(Vec<u8>, Digest)> {
        let bloom_len = u32::try_from(bloom.len()).with_context(|| format!("the filter of {key} is too large"))?;
        let mut plain = bloom_len.to_le_bytes().to_vec();
        plain.extend_from_slice(bloom);
        plain.extend(rmp_serde::to_vec_named(self).with_context(|| format!("encoding {key}"))?);
        let sealed = cipher
            .seal(&footer_aad(key), &plain, COMPRESSION)
            .with_context(|| format!("sealing {key}"))?;
        let digest = Digest::of(&sealed);
        Ok((sealed, digest))
    }
}

/// The associated data of a block, and that of the footer. One can't pass for another.
fn block_aad(key: &str, block: usize) -> String {
    format!("{key}#block{block}")
}

fn footer_aad(key: &str) -> String {
    format!("{key}#footer")
}

/// What a filter knows a row by.
fn filtered((table, key): At<'_>) -> Vec<u8> {
    [&table.to_be_bytes(), key].concat()
}

/// The object with `rows`, to be stored at `key`, and how a record names it. They are in order,
/// each with one version, and there is one at least.
///
/// It takes long, so it lets others at the thread after each block. Not in a thread for what blocks: there
/// may be none left until this ends, if those who wait for it have them all. Nor in one of its own: a clock
/// that is paused would go on to the timeout of the caller, as nobody knows of that work. Only a large footer
/// goes there, as nothing else keeps the thread for long.
///
/// With `turns`, of all that share them only one builds a block at a time: those that go on at once would do one each
/// before anybody else.
pub(super) async fn build(
    rows: &[Row],
    name: SstName,
    key: &str,
    (database, cipher): (Id, &Arc<Cipher>),
    turns: Option<&Mutex<()>>,
) -> Result<(Vec<u8>, Sst)> {
    let (Some(first), Some(last)) = (rows.first(), rows.last()) else {
        anyhow::bail!("{key} would have no rows");
    };
    let mut object = Vec::with_capacity(rows.iter().map(Row::size).sum());
    let mut blocks = Vec::new();
    let mut bloom = Bloom::new(rows.len());
    let (mut oldest, mut newest) = (first.written(), first.written());
    let mut rest = rows;
    while let Some((first, more)) = rest.split_first() {
        let turn = match turns {
            Some(turns) => Some(turns.lock().await),
            None => None,
        };
        let mut bytes = first.size();
        let fit = more.iter().take_while(|row| {
            bytes += row.size();
            bytes <= MAX_BLOCK_BYTES
        });
        let (block, behind) = rest.split_at(1 + fit.count());
        rest = behind;
        for row in block {
            bloom.insert(&filtered(row.at()));
            oldest = oldest.min(row.written());
            newest = newest.max(row.written());
        }
        let plain = rmp_serde::to_vec(block).with_context(|| format!("encoding {key}"))?;
        let sealed = cipher
            .seal(&block_aad(key, blocks.len()), &plain, COMPRESSION)
            .with_context(|| format!("sealing {key}"))?;
        let ends = (first.place(), block.last().unwrap_or(first).place());
        blocks.push(push_block(&mut object, &sealed, ends)?);
        tokio::task::yield_now().await;
        // Not before others had the thread, or the next one would build its block ahead of them.
        drop(turn);
    }

    let index = Index {
        format: VERSION,
        database,
        rows: rows.len() as u64,
        blocks,
    };
    let (footer, digest) = close(&mut object, index, &bloom, key, cipher).await?;
    let sst = Sst {
        name,
        level: 0,
        bytes: object.len() as u64,
        footer,
        digest,
        rows: rows.len() as u64,
        min: first.place(),
        max: last.place(),
        oldest,
        newest,
    };
    Ok((object, sst))
}

/// Puts the block `sealed`, with the rows from `first` to `last`, behind the others of `object`.
fn push_block(object: &mut Vec<u8>, sealed: &[u8], (first, last): (Place, Place)) -> Result<Block> {
    let len = u32::try_from(sealed.len()).context("a block of an SST is too large")?;
    object.extend_from_slice(&len.to_le_bytes());
    let offset = object.len() as u64;
    object.extend_from_slice(sealed);
    Ok(Block {
        first,
        last,
        offset,
        len,
        digest: Digest::of(sealed),
    })
}

/// Puts the footer behind the blocks of `object`. Returns its length and its digest.
async fn close(
    object: &mut Vec<u8>,
    index: Index,
    bloom: &Bloom,
    key: &str,
    cipher: &Arc<Cipher>,
) -> Result<(u32, Digest)> {
    let bloom = bloom.to_bytes();
    let (sealed, digest) = if bloom.len() + index.size() > SEALED_HERE {
        let (key, cipher) = (key.to_string(), Arc::clone(cipher));
        let sealing = computed(move || index.seal(&bloom, &key, &cipher));
        sealing.await.context("sealing the footer")??
    } else {
        index.seal(&bloom, key, cipher)?
    };
    let footer = u32::try_from(sealed.len()).with_context(|| format!("the footer of {key} is too large"))?;
    // Whoever comes from a record needs neither of these. They are for checking an object on its own.
    let footer_start = object.len();
    object.extend_from_slice(&sealed);
    object.extend_from_slice(&u64::from(footer).to_le_bytes());
    let tail_digest = Digest::of(&object[footer_start..]);
    object.extend(tail_digest.bytes());
    Ok((footer, digest))
}

/// How a record names the object with `rows` that [`build`] made.
pub(super) fn as_data(sst: Sst, rows: &[Row]) -> Data {
    let tables = rows.chunk_by(|a, b| a.table == b.table).filter_map(|rows| {
        let (first, last) = (rows.first()?, rows.last()?);
        Some((first.table, first.key.clone(), last.key.clone(), rows.len() as u64))
    });
    Data {
        name: sst.name,
        bytes: sst.bytes,
        footer: sst.footer,
        digest: sst.digest,
        tables: tables.collect(),
    }
}

/// An SST, or a [`Data`], that has rows of the state.
pub(super) struct Live {
    pub(super) sst: Sst,
    /// The lowest and the highest key that it has: one pair for an SST, and one for each table of a
    /// [`Data`], in order.
    ranges: Vec<(Place, Place)>,
    /// Of all the rows of a [`Data`], which don't say it.
    written: Option<Version>,
    /// What its footer is [kept](super::blocks::Blocks) under. Not its name: a footer is checked against the rest of
    /// this too, and a checkpoint that breaks the rules could give the same object another one.
    number: u64,
    footer: std::sync::Mutex<Shared>,
    /// Whose turn it is to read it.
    reading: Relay,
}

/// The footer of a [`Live`] for those who need it at once. The handle may not have room to keep it, and each would
/// read it after the other.
#[derive(Default)]
struct Shared {
    /// While anybody has it.
    last: Weak<Footer>,
    /// Until all those have it who were waiting when it was read.
    read: Option<Arc<Footer>>,
    waiting: usize,
}

/// Somebody who needs the footer.
struct Waiting<'a>(&'a Live);

impl<'a> Waiting<'a> {
    fn new(live: &'a Live) -> Self {
        live.shared().waiting += 1;
        Waiting(live)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let mut shared = self.0.shared();
        shared.waiting -= 1;
        let read = match shared.waiting {
            0 => shared.read.take(),
            _ => None,
        };
        // It may be large, and nobody else may have it by now.
        drop(shared);
        drop(read);
    }
}

pub(super) struct Footer {
    bloom: Bloom,
    blocks: Vec<Block>,
    bytes: usize,
}

/// An SST or a [`Data`] that isn't in the store. What it means depends on the end of the log.
#[derive(Debug)]
pub(super) struct Missing(pub(super) SstName);

impl fmt::Display for Missing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the object {} is missing", self.0.as_str())
    }
}

impl std::error::Error for Missing {}

impl Sst {
    pub(super) fn covers(&self, row: At<'_>) -> bool {
        (at(&self.min)..=at(&self.max)).contains(&row)
    }

    /// Whether it may have this version of `row`.
    pub(super) fn may_have(&self, row: At<'_>, version: Version) -> bool {
        self.covers(row) && (self.oldest..=self.newest).contains(&(version.lsn, version.index))
    }
}

/// [`Live::bytes_apart`], of an object with rows of so many `tables`, whose lowest and highest `keys` take up as
/// much.
pub(super) fn bytes_apart(tables: usize, keys: usize, footer: usize) -> usize {
    (MAX_VALUE_LEN + RANGE_OVERHEAD * tables + keys).saturating_add(footer)
}

/// The longest footer there can be for so many `rows`, with so many `bytes` of keys and values, before the object is
/// built.
pub(super) fn max_footer_bytes(rows: usize, bytes: usize, longest_key: usize) -> usize {
    // The lengths, the marks, the fields that there are once, and the seal.
    const FOOTER_OVERHEAD: usize = 512;
    // Ten bits for each row, up to the next power of two.
    let bloom = rows * 20 / 8;
    // Two blocks in a row have more than one block at most, or they would be one.
    let blocks = 2 * (bytes + ROW_OVERHEAD * rows) / MAX_BLOCK_BYTES + 1;
    FOOTER_OVERHEAD + bloom + blocks * (2 * longest_key + BLOCK_OVERHEAD)
}

fn next_number() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

impl Live {
    pub(super) fn new(sst: Sst) -> Self {
        Live {
            ranges: vec![(sst.min.clone(), sst.max.clone())],
            sst,
            written: None,
            number: next_number(),
            footer: std::sync::Mutex::default(),
            reading: Relay::default(),
        }
    }

    /// What a transaction whose rows are apart takes up in memory until they are moved: what tells where they
    /// are, and the block of each that whoever moves them has to have. That one may be a single value of the
    /// greatest length, whatever it was compressed to.
    pub(super) fn bytes_apart(&self) -> usize {
        let keys = self.ranges.iter().map(|((_, min), (_, max))| min.0.len() + max.0.len());
        // Of a forged record the number may be any.
        let footer = usize::try_from(self.sst.footer).unwrap_or(usize::MAX);
        bytes_apart(self.ranges.len(), keys.sum(), footer)
    }

    /// The rows of the transaction `written`. `None` if `data` says that it has none.
    pub(super) fn of_txn(data: Data, written: Version) -> Option<Self> {
        let Data {
            name,
            bytes,
            footer,
            digest,
            tables,
        } = data;
        let rows = tables
            .iter()
            .try_fold(0_u64, |sum, (.., rows)| sum.checked_add(*rows))?;
        let ranges = tables
            .into_iter()
            .map(|(table, min, max, _)| ((table, min), (table, max)));
        let ranges: Vec<_> = ranges.collect();
        let version = (written.lsn, written.index);
        let sst = Sst {
            name,
            level: 0,
            bytes,
            footer,
            digest,
            rows,
            min: ranges.first()?.0.clone(),
            max: ranges.last()?.1.clone(),
            oldest: version,
            newest: version,
        };
        Some(Live {
            sst,
            ranges,
            written: Some(written),
            number: next_number(),
            footer: std::sync::Mutex::default(),
            reading: Relay::default(),
        })
    }

    /// Every row that it has is as new as this at most.
    pub(super) fn newest(&self) -> Version {
        let (lsn, index) = self.sst.newest;
        Version { lsn, index }
    }

    pub(super) fn ranges(&self) -> &[(Place, Place)] {
        &self.ranges
    }

    pub(super) fn covers(&self, row: At<'_>) -> bool {
        let place = self.ranges.partition_point(|(_, max)| at(max) < row);
        self.ranges.get(place).is_some_and(|(min, _)| at(min) <= row)
    }

    fn shared(&self) -> MutexGuard<'_, Shared> {
        self.footer.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn known_footer(&self, log: &Log) -> Option<Arc<Footer>> {
        log.blocks.footer(self.number).or_else(|| {
            let shared = self.shared();
            shared.read.clone().or_else(|| shared.last.upgrade())
        })
    }

    /// Asks once, unless the handle keeps it: whoever needs it insists.
    pub(super) async fn footer(&self, log: &Log) -> Result<Arc<Footer>> {
        let _waiting = Waiting::new(self);
        loop {
            if let Some(footer) = self.known_footer(log) {
                return Ok(footer);
            }
            let Some(_turn) = self.reading.turn().await? else {
                continue;
            };
            if let Some(footer) = self.known_footer(log) {
                return Ok(footer);
            }
            let footer = Arc::new(self.read_footer(log).await?);
            log.blocks.keep_footer(self.number, Arc::clone(&footer));
            let mut shared = self.shared();
            shared.last = Arc::downgrade(&footer);
            if shared.waiting > 1 {
                shared.read = Some(Arc::clone(&footer));
            }
            return Ok(footer);
        }
    }

    /// As it is in the store now, which [`Self::footer`] doesn't tell.
    pub(super) async fn read_footer(&self, log: &Log) -> Result<Footer> {
        let Sst {
            name, bytes, footer, ..
        } = &self.sst;
        let key = log.root.sst(name);
        let blocks_end = bytes
            .checked_sub(SST_TAIL_BYTES as u64 + u64::from(*footer))
            .filter(|_| *footer <= MAX_FOOTER_BYTES);
        let Some(blocks_end) = blocks_end else {
            fail!(Corrupt, "the log gives {key} a footer that it can't have");
        };
        let sealed = self.read(log, &key, blocks_end, u64::from(*footer)).await?;
        check_digest(&key, &sealed, self.sst.digest)?;
        let plain = open(log, &key, &footer_aad(&key), &sealed)?;
        let (bloom, index) = parts_of_footer(&key, &plain)?;
        let bloom_bytes = bloom.len();
        // Without a mark it could be of another hash, and rule out rows that are there.
        let Some(bloom) = Bloom::from_bytes(bloom).with_context(|| format!("reading {key}"))? else {
            fail!(Corrupt, "{key} has a filter of no known kind");
        };
        check!(
            Corrupt,
            index.format == VERSION && index.database == log.database && self.is_index(&index, blocks_end),
            "the footer of {key} isn't that of the object that the log names"
        );
        let keys = index.blocks.iter().map(|block| {
            let (first, last) = (&block.first.1.0, &block.last.1.0);
            size_of::<Block>() + first.capacity() + last.capacity() + 2 * ALLOCATION_BYTES
        });
        Ok(Footer {
            bytes: bloom_bytes + keys.sum::<usize>(),
            bloom,
            blocks: index.blocks,
        })
    }

    /// Whether `index` is of the rows that the log says, with one block right after another up to
    /// `end`.
    fn is_index(&self, index: &Index, end: u64) -> bool {
        let Index { rows, blocks, .. } = index;
        let mut position = 0_u64;
        let are_in_place = blocks.iter().all(|block| {
            let is_next = position.checked_add(LENGTH_BYTES) == Some(block.offset);
            let after = block.offset.checked_add(u64::from(block.len));
            position = after.unwrap_or(u64::MAX);
            is_next && after.is_some() && block.first <= block.last
        });
        are_in_place
            && position == end
            && *rows == self.sst.rows
            && blocks.first().is_some_and(|block| block.first == self.sst.min)
            && blocks.last().is_some_and(|block| block.last == self.sst.max)
            // The versions of a row may go on in the next block, and a transaction has one of each.
            && blocks.is_sorted_by(|a, b| a.last < b.first || (a.last == b.first && self.written.is_none()))
    }

    /// The rows of the block `number` of `footer`, which is that of this SST. It takes a request, unless
    /// the handle keeps it: then whether the object is still there isn't known.
    pub(super) async fn block(&self, log: &Log, footer: &Footer, number: usize) -> Result<Arc<[Row]>> {
        let id = BlockId {
            name: self.sst.name.clone(),
            footer: self.sst.digest,
            written: self.written,
            oldest: self.sst.oldest,
            newest: self.sst.newest,
            number,
        };
        if let Some(rows) = log.blocks.get(&id) {
            return Ok(rows);
        }
        let rows: Arc<[Row]> = self.blocks(log, footer, number..number + 1, None).await?.into();
        log.blocks.keep(id, Arc::clone(&rows));
        Ok(rows)
    }

    /// The rows of the blocks with these `numbers` of `footer`, which is that of this SST. It takes
    /// one request, always.
    ///
    /// With `turns` it lets others at the thread after each block, and of all that share them only one opens
    /// a block at a time: those that are waited for together would do one each before anybody else.
    pub(super) async fn blocks(
        &self,
        log: &Log,
        footer: &Footer,
        numbers: Range<usize>,
        turns: Option<&Mutex<()>>,
    ) -> Result<Vec<Row>> {
        let key = log.root.sst(&self.sst.name);
        let stored = self.read_blocks(log, &key, footer, numbers.clone()).await?;
        let mut found = Gathered::default();
        for (number, (block, sealed)) in numbers.zip(stored.each()) {
            let turn = match turns {
                Some(turns) => Some(turns.lock().await),
                None => None,
            };
            check_digest(&key, sealed, block.digest)?;
            let rows: Vec<Row> = decode(&key, &open(log, &key, &block_aad(&key, number), sealed)?)?;
            let ends = (rows.first().map(Row::at), rows.last().map(Row::at));
            check!(
                Corrupt,
                ends == (Some(at(&block.first)), Some(at(&block.last)))
                    && rows.is_sorted_by(|a, b| (a.at(), b.version) < (b.at(), a.version))
                    && rows.iter().all(|row| self.may_be_its_own(row)),
                "a block of {key} doesn't have the rows that its footer says"
            );
            found.0.extend(rows.into_iter().map(|row| Row {
                version: self.written.unwrap_or(row.version),
                ..row
            }));
            if turn.is_some() {
                tokio::task::yield_now().await;
            }
        }
        Ok(std::mem::take(&mut found.0))
    }

    /// An error unless all the blocks in the store are the ones that were stored, from a footer that was just
    /// read there. No more than [`MAX_CHECKED_BYTES`] of them are in memory at once, or a single block.
    ///
    /// It goes by their digests alone: whoever stored these bytes had the rows in memory, and what is inside
    /// can't have changed if they didn't.
    pub(super) async fn check_blocks(&self, log: &Log, footer: &Footer) -> Result<()> {
        let key = log.root.sst(&self.sst.name);
        let mut next = 0;
        while next < footer.blocks.len() {
            let numbers = footer.run(next, usize::MAX, MAX_CHECKED_BYTES);
            next = numbers.end;
            let stored = insist(&key, || self.read_blocks(log, &key, footer, numbers.clone())).await?;
            for (block, sealed) in stored.each() {
                check_digest(&key, sealed, block.digest)?;
                tokio::task::yield_now().await;
            }
        }
        Ok(())
    }

    /// The object as it is in another database, `to`, where its name is `name`: the same rows, sealed for that place.
    /// Also what names it there. Every byte that it has in `log` is checked.
    ///
    /// Some [`MAX_CHECKED_BYTES`] are read at once, but the new object is put together in memory.
    pub(super) async fn resealed(&self, log: &Log, to: &Log, name: SstName) -> Result<(Vec<u8>, Sst)> {
        let (key, new_key) = (log.root.sst(&self.sst.name), to.root.sst(&name));
        let footer = insist(&key, || self.read_footer(log)).await?;
        let mut object = Vec::new();
        let mut blocks = Vec::with_capacity(footer.blocks.len());
        let mut next = 0;
        while next < footer.blocks.len() {
            let numbers = footer.run(next, usize::MAX, MAX_CHECKED_BYTES);
            let first = std::mem::replace(&mut next, numbers.end);
            let stored = insist(&key, || self.read_blocks(log, &key, &footer, numbers.clone())).await?;
            for (number, (block, sealed)) in (first..).zip(stored.each()) {
                check_digest(&key, sealed, block.digest)?;
                let plain = open(log, &key, &block_aad(&key, number), sealed)?;
                let sealed = to
                    .cipher
                    .seal(&block_aad(&new_key, number), &plain, COMPRESSION)
                    .with_context(|| format!("sealing {new_key}"))?;
                blocks.push(push_block(
                    &mut object,
                    &sealed,
                    (block.first.clone(), block.last.clone()),
                )?);
                tokio::task::yield_now().await;
            }
        }
        let index = Index {
            format: VERSION,
            database: to.database,
            rows: self.sst.rows,
            blocks,
        };
        let (footer, digest) = close(&mut object, index, &footer.bloom, &new_key, &to.cipher).await?;
        let sst = Sst {
            name,
            bytes: object.len() as u64,
            footer,
            digest,
            ..self.sst.clone()
        };
        Ok((object, sst))
    }

    /// The blocks with these `numbers`, sealed and unchecked, in one request.
    async fn read_blocks<'a>(
        &self,
        log: &Log,
        key: &str,
        footer: &'a Footer,
        numbers: Range<usize>,
    ) -> Result<Sealed<'a>> {
        let blocks = footer.blocks.get(numbers.clone()).unwrap_or_default();
        let (Some(first), Some(last)) = (blocks.first(), blocks.last()) else {
            anyhow::bail!("{key} has no blocks {numbers:?}");
        };
        check!(
            Corrupt,
            blocks.iter().all(|block| block.len <= MAX_SEALED_BLOCK_BYTES),
            "{key} has a block that it can't have"
        );
        // One goes right after another, which was checked with the footer.
        let len = last.offset + u64::from(last.len) - first.offset;
        let stored = self.read(log, key, first.offset, len).await?;
        Ok(Sealed { blocks, stored })
    }

    fn may_be_its_own(&self, row: &Row) -> bool {
        match self.written {
            Some(_) => row.version == NO_VERSION && self.covers(row.at()),
            None => (self.sst.oldest..=self.sst.newest).contains(&row.written()),
        }
    }

    /// `len` bytes from `offset` on.
    async fn read(&self, log: &Log, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        let stored = log.backend.get_range(key, offset, len).await;
        stored.map_err(|error| match ErrorKind::of(&error) {
            ErrorKind::NotFound => ErrorKind::NotFound.tag(anyhow::Error::new(Missing(self.sst.name.clone()))),
            // The range is right for the object that the log names, so this is a shorter one.
            ErrorKind::InvalidInput => ErrorKind::Corrupt.context(error, format!("{key} is cut short")),
            _ => error,
        })
    }
}

/// The filter in the open footer `plain` of the SST at `key`, and its index.
fn parts_of_footer<'a>(key: &str, plain: &'a [u8]) -> Result<(&'a [u8], Index)> {
    let Some((bloom, index)) = plain.split_first_chunk::<4>().and_then(|(len, rest)| {
        let len = usize::try_from(u32::from_le_bytes(*len)).ok()?;
        rest.split_at_checked(len)
    }) else {
        fail!(Corrupt, "the footer of {key} is cut short");
    };
    // Before the strict decoding, which would take a field of a newer version for damage.
    let Header { format } = decode(key, index)?;
    check!(
        Config,
        format <= VERSION,
        "{key} has format {format}, and this version of s3db knows up to {VERSION}: use a newer one"
    );
    Ok((bloom, decode(key, index)?))
}

/// The database that the SST of `len` bytes at `key` says that it is of, for when nothing is left that names it. It
/// goes by the footer alone. Asks once for each part: whoever needs it insists.
pub(super) async fn database_of_sst(backend: &dyn Backend, cipher: &Cipher, key: &str, len: u64) -> Result<Id> {
    let sealed = sealed_footer(backend, key, len).await?;
    let plain = open_as(cipher, key, &footer_aad(key), &sealed)?;
    Ok(parts_of_footer(key, &plain)?.1.database)
}

/// The footer of the SST of `len` bytes at `key`, sealed, without anything that names it.
async fn sealed_footer(backend: &dyn Backend, key: &str, len: u64) -> Result<Vec<u8>> {
    let cut_short = || ErrorKind::Corrupt.tag(anyhow::anyhow!("{key} is cut short"));
    let tail = SST_TAIL_BYTES as u64;
    let footer_end = len.checked_sub(tail).ok_or_else(cut_short)?;
    let tail = backend.get_range(key, footer_end, tail).await?;
    let (footer_len, _) = tail.split_first_chunk::<8>().ok_or_else(cut_short)?;
    let footer_len = u64::from_le_bytes(*footer_len);
    let footer_start = footer_end
        .checked_sub(footer_len)
        .filter(|_| footer_len <= u64::from(MAX_FOOTER_BYTES))
        .ok_or_else(cut_short)?;
    let mut stored = backend.get_range(key, footer_start, len - footer_start).await?;
    let Some((sealed, _)) = before_digest(&stored).and_then(|footer| footer.split_last_chunk::<8>()) else {
        fail!(Corrupt, "{key} isn't what was stored there: it is damaged");
    };
    let len = sealed.len();
    stored.truncate(len);
    Ok(stored)
}

/// What names the object `name` of `len` bytes in `log`, which has the rows that `like` says. An error if it has
/// others.
pub(super) async fn name_of_stored(log: &Log, name: SstName, len: u64, like: &Sst) -> Result<Sst> {
    let key = log.root.sst(&name);
    let sealed = insist(&key, || sealed_footer(log.backend.as_ref(), &key, len)).await?;
    let sst = Sst {
        name,
        bytes: len,
        footer: u32::try_from(sealed.len()).with_context(|| format!("the footer of {key} is too large"))?,
        digest: Digest::of(&sealed),
        ..like.clone()
    };
    let live = Live::new(sst.clone());
    insist(&key, || live.read_footer(log)).await?;
    Ok(sst)
}

/// Some blocks one right after another, as they are stored.
struct Sealed<'a> {
    blocks: &'a [Block],
    stored: Vec<u8>,
}

impl Sealed<'_> {
    /// What is stored of each. Less than its length if the store gave less.
    fn each(&self) -> impl Iterator<Item = (&Block, &[u8])> {
        let mut rest = self.stored.as_slice();
        self.blocks.iter().map(move |block| {
            let (sealed, behind) = rest.split_at_checked(block.len as usize).unwrap_or_default();
            rest = behind.get(LENGTH_BYTES as usize..).unwrap_or_default();
            (block, sealed)
        })
    }
}

fn check_digest(key: &str, stored: &[u8], digest: Digest) -> Result<()> {
    check!(
        Corrupt,
        Digest::of(stored) == digest,
        "{key} isn't what was stored there: it is damaged, or it was replaced"
    );
    Ok(())
}

pub(super) fn open(log: &Log, key: &str, aad: &str, sealed: &[u8]) -> Result<Vec<u8>> {
    open_as(&log.cipher, key, aad, sealed)
}

/// [`open`] without a log.
pub(super) fn open_as(cipher: &Cipher, key: &str, aad: &str, sealed: &[u8]) -> Result<Vec<u8>> {
    cipher
        .open(aad, sealed)
        .with_context(|| format!("couldn't open {key}: it is damaged, or sealed under another key"))
        .map_err(|e| ErrorKind::Corrupt.tag(e))
}

impl Footer {
    /// What it takes up in memory.
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    /// The blocks from the number `first` on that are read at once: as many as `blocks`, while they
    /// take `bytes` at most, but one at least. Empty behind the last one.
    pub(super) fn run(&self, first: usize, blocks: usize, bytes: u64) -> Range<usize> {
        let mut taken = 0_u64;
        let rest = self.blocks.get(first..).unwrap_or_default();
        let fit = rest.iter().take(blocks).take_while(|block| {
            taken = taken.saturating_add(block.len.into());
            taken <= bytes
        });
        first..first + fit.count().max(1).min(rest.len())
    }

    /// The number of the block that has the last version of `row`, if any of them does.
    pub(super) fn block_of(&self, row: At<'_>) -> Option<usize> {
        if !self.bloom.contains(&filtered(row)) {
            return None;
        }
        let number = self.blocks.partition_point(|block| at(&block.last) < row);
        let block = self.blocks.get(number)?;
        (at(&block.first) <= row).then_some(number)
    }
}
