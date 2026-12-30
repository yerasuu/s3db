//! An SST, section 4.7 of `docs/s3db-commit-log.md`: rows in order, in blocks that are read on
//! their own, and a footer that tells which block has a row.
//!
//! The record that names one has the digest of its footer, and the footer those of the blocks. So
//! whatever was done to the object shows, also without encryption.

use super::Version;
use super::bin::{Bin, Digest, Id};
use super::format::decode;
use super::log::Log;
use super::record::{At, Place, Sst, SstName, at};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::error::{ErrorKind, check, fail};
use crate::lsm::bloom::Bloom;
use anyhow::{Context, Result};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use tokio::sync::OnceCell;

const VERSION: u32 = 1;
/// A block is closed before it goes over this, unless it has a single row.
const MAX_BLOCK_BYTES: usize = 64 * 1024;
const COMPRESSION: CompressionStrategy = CompressionStrategy::auto(4096);
/// What a row takes up besides its key and its value, at most. Without it, many small rows would
/// make a block, a footer or a whole object far larger than the limits say.
const ROW_OVERHEAD: usize = 32;
/// The length of a block, before it.
const LENGTH_BYTES: u64 = 4;
/// The length of the footer, at the end of the object.
const TAIL_BYTES: u64 = 8;
/// The most that is read into memory at once. No writer gets near it, and without encryption the
/// lengths may be anybody's.
const MAX_FOOTER_BYTES: u32 = 256 * 1024 * 1024;
const MAX_SEALED_BLOCK_BYTES: u32 = 64 * 1024 * 1024;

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
pub(super) fn build(rows: &[Row], name: SstName, key: &str, database: Id, cipher: &Cipher) -> Result<(Vec<u8>, Sst)> {
    let (Some(first), Some(last)) = (rows.first(), rows.last()) else {
        anyhow::bail!("{key} would have no rows");
    };
    let mut object = Vec::with_capacity(rows.iter().map(Row::size).sum());
    let mut blocks = Vec::new();
    let mut bloom = Bloom::new(rows.len());
    let (mut oldest, mut newest) = (first.written(), first.written());
    let mut rest = rows;
    while let Some((first, more)) = rest.split_first() {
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
        let len = u32::try_from(sealed.len()).with_context(|| format!("a block of {key} is too large"))?;
        object.extend_from_slice(&len.to_le_bytes());
        blocks.push(Block {
            first: first.place(),
            last: block.last().unwrap_or(first).place(),
            offset: object.len() as u64,
            len,
            digest: Digest::of(&sealed),
        });
        object.extend_from_slice(&sealed);
    }

    let index = Index {
        format: VERSION,
        database,
        rows: rows.len() as u64,
        blocks,
    };
    let bloom = bloom.to_bytes();
    let bloom_len = u32::try_from(bloom.len()).with_context(|| format!("the filter of {key} is too large"))?;
    let mut plain = bloom_len.to_le_bytes().to_vec();
    plain.extend_from_slice(&bloom);
    plain.extend(rmp_serde::to_vec_named(&index).with_context(|| format!("encoding {key}"))?);
    let sealed = cipher
        .seal(&footer_aad(key), &plain, COMPRESSION)
        .with_context(|| format!("sealing {key}"))?;
    let footer = u32::try_from(sealed.len()).with_context(|| format!("the footer of {key} is too large"))?;
    object.extend_from_slice(&sealed);
    object.extend_from_slice(&u64::from(footer).to_le_bytes());
    let sst = Sst {
        name,
        level: 0,
        bytes: object.len() as u64,
        footer,
        digest: Digest::of(&sealed),
        rows: rows.len() as u64,
        min: first.place(),
        max: last.place(),
        oldest,
        newest,
    };
    Ok((object, sst))
}

/// An SST that has rows of the state. Its footer is read once and stays in memory.
pub(super) struct Live {
    pub(super) sst: Sst,
    footer: OnceCell<Footer>,
}

pub(super) struct Footer {
    bloom: Bloom,
    blocks: Vec<Block>,
}

/// An SST that isn't in the store. What it means depends on the end of the log.
#[derive(Debug)]
pub(super) struct Missing(pub(super) SstName);

impl fmt::Display for Missing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the SST {} is missing", self.0.as_str())
    }
}

impl std::error::Error for Missing {}

impl Sst {
    pub(super) fn covers(&self, row: At<'_>) -> bool {
        (at(&self.min)..=at(&self.max)).contains(&row)
    }
}

impl Live {
    pub(super) fn new(sst: Sst) -> Self {
        Live {
            sst,
            footer: OnceCell::new(),
        }
    }

    /// Asks once: whoever needs it insists.
    pub(super) async fn footer(&self, log: &Log) -> Result<&Footer> {
        self.footer.get_or_try_init(|| self.read_footer(log)).await
    }

    async fn read_footer(&self, log: &Log) -> Result<Footer> {
        let Sst {
            name, bytes, footer, ..
        } = &self.sst;
        let key = log.root.sst(name);
        let blocks_end = bytes
            .checked_sub(TAIL_BYTES + u64::from(*footer))
            .filter(|_| *footer <= MAX_FOOTER_BYTES);
        let Some(blocks_end) = blocks_end else {
            fail!(Corrupt, "the log gives {key} a footer that it can't have");
        };
        let sealed = self.read(log, &key, blocks_end, *footer, self.sst.digest).await?;
        let plain = open(log, &key, &footer_aad(&key), &sealed)?;
        let Some((bloom, index)) = plain.split_first_chunk::<4>().and_then(|(len, rest)| {
            let len = usize::try_from(u32::from_le_bytes(*len)).ok()?;
            rest.split_at_checked(len)
        }) else {
            fail!(Corrupt, "the footer of {key} is cut short");
        };
        // Before the strict decoding, which would take a field of a newer version for damage.
        let Header { format } = decode(&key, index)?;
        check!(
            Config,
            format <= VERSION,
            "{key} has format {format}, and this version of s3db knows up to {VERSION}: use a newer one"
        );
        // Without a mark it could be of another hash, and rule out rows that are there.
        let Some(bloom) = Bloom::from_bytes(bloom).with_context(|| format!("reading {key}"))? else {
            fail!(Corrupt, "{key} has a filter of no known kind");
        };
        let index: Index = decode(&key, index)?;
        check!(
            Corrupt,
            index.format == VERSION && index.database == log.database && self.is_index(&index, blocks_end),
            "the footer of {key} isn't that of the SST that the log names"
        );
        Ok(Footer {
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
            // The versions of a row may go on in the next block.
            && blocks.is_sorted_by(|a, b| a.last <= b.first)
    }

    /// The rows of the block number `number` of `footer`, which is that of this SST.
    pub(super) async fn block(&self, log: &Log, footer: &Footer, number: usize) -> Result<Vec<Row>> {
        let key = log.root.sst(&self.sst.name);
        let block = footer
            .blocks
            .get(number)
            .filter(|block| block.len <= MAX_SEALED_BLOCK_BYTES);
        let Some(block) = block else {
            fail!(Corrupt, "{key} has a block that it can't have");
        };
        let sealed = self.read(log, &key, block.offset, block.len, block.digest).await?;
        let rows: Vec<Row> = decode(&key, &open(log, &key, &block_aad(&key, number), &sealed)?)?;
        let ends = (rows.first().map(Row::at), rows.last().map(Row::at));
        check!(
            Corrupt,
            ends == (Some(at(&block.first)), Some(at(&block.last)))
                && rows.is_sorted_by(|a, b| (a.at(), b.version) < (b.at(), a.version))
                && rows
                    .iter()
                    .all(|row| (self.sst.oldest..=self.sst.newest).contains(&row.written())),
            "a block of {key} doesn't have the rows that its footer says"
        );
        Ok(rows)
    }

    /// `len` bytes from `offset` on, which have this `digest`.
    async fn read(&self, log: &Log, key: &str, offset: u64, len: u32, digest: Digest) -> Result<Vec<u8>> {
        let stored = log.backend.get_range(key, offset, len.into()).await;
        let stored = stored.map_err(|error| match ErrorKind::of(&error) {
            ErrorKind::NotFound => ErrorKind::NotFound.tag(anyhow::Error::new(Missing(self.sst.name.clone()))),
            // The range is right for the object that the log names, so this is a shorter one.
            ErrorKind::InvalidInput => ErrorKind::Corrupt.context(error, format!("{key} is cut short")),
            _ => error,
        })?;
        check!(
            Corrupt,
            Digest::of(&stored) == digest,
            "{key} isn't what was stored there: it is damaged, or it was replaced"
        );
        Ok(stored)
    }
}

pub(super) fn open(log: &Log, key: &str, aad: &str, sealed: &[u8]) -> Result<Vec<u8>> {
    log.cipher
        .open(aad, sealed)
        .with_context(|| format!("couldn't open {key}: it is damaged, or sealed under another key"))
        .map_err(|e| ErrorKind::Corrupt.tag(e))
}

impl Footer {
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
