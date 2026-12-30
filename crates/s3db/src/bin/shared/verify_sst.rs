//! `verify` of the objects that are sealed in parts: the SSTables of `s3db::lsm` and the SSTs of
//! `s3db::db` (section 4.7 of `docs/s3db-commit-log.md`). Both are
//! `(length ‖ sealed block)… ‖ sealed footer ‖ footer length`, and differ in what the footer says. Behind that, those
//! of a database have the digest of the footer and its length.

use crate::forms::SST_TAIL_BYTES;
use crate::msgpack;
use crate::verify_state::unaltered;
use anyhow::{Context, Result, bail, ensure};
use s3db::Cipher;
use serde::de::{Error, IgnoredAny, Visitor};
use serde::{Deserialize, Deserializer};
use sha2::{Digest, Sha256};

/// The newest format of an SST of a database that this reads.
const FORMAT: u32 = 1;
/// The length of the footer of an SSTable of `s3db::lsm`.
const TABLE_TAIL_BYTES: usize = 8;

pub(crate) enum Checked {
    Whole,
    /// Only its footer was opened: what a newer version put in it can't be told from damage.
    NewerFormat(u32),
    /// The `FORMAT` of a database that only a newer version reads.
    NewerDatabase(u32),
    /// A record of a log or a checkpoint that only a newer version reads.
    NewerRecord(u32),
}

/// An SSTable of `s3db::lsm`.
pub(crate) fn table(cipher: &Cipher, key: &str, object: &[u8]) -> Result<Checked> {
    let (body, footer) = split(cipher, key, object, TABLE_TAIL_BYTES)?;
    let index: Vec<s3db::lsm::sstable::BlockIndexEntry> =
        msgpack::from_slice(index_of(&footer)?).context("parsing SSTable block index")?;
    let mut blocks = Blocks::new(body);
    for (number, block) in index.iter().enumerate() {
        let sealed = blocks.next(number, block.offset, block.len)?;
        cipher
            .open(&format!("{key}#block{number}"), sealed)
            .with_context(|| format!("opening block {number}"))?;
    }
    blocks.end()?;
    Ok(Checked::Whole)
}

/// An SST of a database. That it is the one that the log names isn't checked: the log isn't read here.
pub(crate) fn database(cipher: &Cipher, key: &str, object: &[u8]) -> Result<Checked> {
    let (body, footer) = split(cipher, key, object, SST_TAIL_BYTES)?;
    unaltered(&object[body.len()..]).context("the footer")?;
    let index = index_of(&footer)?;
    let Header { format } = msgpack::from_slice(index).context("parsing the SST's index")?;
    if format > FORMAT {
        return Ok(Checked::NewerFormat(format));
    }
    let index: Index = msgpack::from_slice(index).context("parsing the SST's index")?;
    ensure!(index.format == FORMAT, "the SST has format {}", index.format);

    let mut blocks = Blocks::new(body);
    let mut rows = 0u64;
    // The last row so far, as rows are ordered: by table and key, and then the newest first.
    let mut last: Option<(Place, Written)> = None;
    for (number, block) in index.blocks.iter().enumerate() {
        let sealed = blocks.next(number, block.offset, block.len)?;
        ensure!(
            Sha256::digest(sealed).as_slice() == block.digest.0,
            "block {number} isn't what the footer says: it is damaged, or it was replaced"
        );
        let plain = cipher
            .open(&format!("{key}#block{number}"), sealed)
            .with_context(|| format!("opening block {number}"))?;
        let stored: Vec<Row> = msgpack::from_slice(&plain).with_context(|| format!("parsing block {number}"))?;
        rows += stored.len() as u64;
        let ends = (stored.first().map(Row::place), stored.last().map(Row::place));
        ensure!(
            ends == (Some(block.first.clone()), Some(block.last.clone())),
            "block {number} doesn't begin and end where the footer says"
        );
        for row in stored {
            let next = (row.place(), (row.2, row.3));
            if let Some((place, written)) = &last {
                ensure!(
                    (place, next.1) < (&next.0, *written),
                    "the rows of block {number} are out of order"
                );
            }
            last = Some(next);
        }
    }
    blocks.end()?;
    ensure!(
        rows == index.rows && rows > 0,
        "the blocks have {rows} rows, and the footer says {}",
        index.rows
    );
    Ok(Checked::Whole)
}

/// What is before the footer, and the footer, opened. The last `tail` bytes begin with the length of the footer.
fn split<'a>(cipher: &Cipher, key: &str, object: &'a [u8], tail: usize) -> Result<(&'a [u8], Vec<u8>)> {
    let tail_start = object.len().checked_sub(tail).context("SSTable too short")?;
    let (body, tail) = object.split_at(tail_start);
    let (footer_len, _) = tail.split_first_chunk::<8>().context("SSTable too short")?;
    let footer_start = usize::try_from(u64::from_le_bytes(*footer_len))
        .ok()
        .and_then(|len| body.len().checked_sub(len))
        .context("SSTable footer length exceeds the object")?;
    let (blocks, footer) = body.split_at(footer_start);
    let footer = cipher
        .open(&format!("{key}#footer"), footer)
        .context("opening SSTable footer")?;
    Ok((blocks, footer))
}

/// What comes after the bloom filter of an open footer.
fn index_of(footer: &[u8]) -> Result<&[u8]> {
    let (bloom_len, rest) = footer.split_first_chunk::<4>().context("SSTable footer too short")?;
    rest.get(u32::from_le_bytes(*bloom_len) as usize..)
        .context("SSTable footer shorter than its bloom filter")
}

/// The blocks, which have to cover everything before the footer: a missing or extra stretch is a
/// failure too.
struct Blocks<'a> {
    body: &'a [u8],
    end: usize,
}

impl<'a> Blocks<'a> {
    fn new(body: &'a [u8]) -> Self {
        Blocks { body, end: 0 }
    }

    /// The block number `number`, which the index puts at `offset`.
    fn next(&mut self, number: usize, offset: u64, len: u32) -> Result<&'a [u8]> {
        // Each block sits right after the previous one, behind a 4-byte length.
        let start = self.end + 4;
        // The stored length alone can wrap a 32-bit `usize`; a sum that doesn't fit is past any object's end.
        self.end = start
            .checked_add(len as usize)
            .with_context(|| format!("block {number} is cut short"))?;
        if offset != start as u64 {
            bail!("block {number} is not where the index says");
        }
        let sealed = self
            .body
            .get(start..self.end)
            .with_context(|| format!("block {number} is cut short"))?;
        ensure!(
            self.body.get(start - 4..start) == Some(&len.to_le_bytes()[..]),
            "block {number} doesn't have the length that the index says"
        );
        Ok(sealed)
    }

    fn end(self) -> Result<()> {
        ensure!(
            self.end == self.body.len(),
            "the blocks don't add up to the object's size"
        );
        Ok(())
    }
}

/// What the index of every version has, whatever else a newer one adds.
#[derive(Deserialize)]
struct Header {
    format: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Index {
    format: u32,
    #[serde(rename = "database")]
    _database: IgnoredAny,
    rows: u64,
    blocks: Vec<Block>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Block {
    first: Place,
    last: Place,
    offset: u64,
    len: u32,
    digest: Bytes,
}

/// A table and a key in it.
type Place = (u32, Bytes);

/// The position in the log of what wrote a row, and its index there.
type Written = (u64, u32);

/// `[table, key, lsn, index, value]`.
#[derive(Deserialize)]
struct Row(u32, Bytes, u64, u32, IgnoredAny);

impl Row {
    fn place(&self) -> Place {
        (self.0, self.1.clone())
    }
}

/// A MessagePack `bin`, which serde doesn't read into a `Vec<u8>`.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Bytes(Vec<u8>);

impl<'de> Deserialize<'de> for Bytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Any;

        impl Visitor<'_> for Any {
            type Value = Bytes;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("bytes")
            }

            fn visit_bytes<E: Error>(self, bytes: &[u8]) -> Result<Bytes, E> {
                Ok(Bytes(bytes.to_vec()))
            }
        }

        deserializer.deserialize_bytes(Any)
    }
}
