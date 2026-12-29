//! The immutable, block-structured object one [`super::Table::flush`] call
//! produces — `docs/s3db-fulldb-roadmap.md`'s "one flush = one PUT," the
//! move that decouples request volume from row count.
//!
//! ```text
//! [sealed block 0][sealed block 1]...[sealed block N-1][sealed footer][footer_len: u64 LE, last 8 bytes]
//! ```
//! Each unit (`[sealed_len: u32 LE][sealed bytes]`) is sealed
//! *independently* with [`Cipher::seal`], not the object as a whole —
//! deliberately, because AEAD ciphertext can't be partially decrypted or
//! authenticated: verifying the tag needs the complete ciphertext, so a
//! single whole-object seal would make phase 2's whole reason for
//! existing (fetch one block via `get_range`, not the object) impossible.
//! Sealing each block and the footer on their own means each is a
//! self-contained, independently verifiable unit — a targeted `get_range`
//! fetches exactly the sealed bytes for one unit and opens them with
//! nothing else. Each unit's AAD binds it to this exact SSTable key *and*
//! its position (`{sstable_key}#block{idx}` / `{sstable_key}#footer`), so a
//! storage provider can't splice a block from one SSTable — or from a
//! different position in the same one — into another without `open`
//! failing.
//!
//! A block's plaintext payload is either `rmp_serde`-encoded `Vec<(LsmKey,
//! MemValue)>` (row-oriented, for a schema-less table) or a
//! `super::typed_block` columnar body (for a table with a declared
//! [`super::value::Schema`], `docs/s3db-fulldb-roadmap.md` phase 4) — every
//! function here that reads or writes a block takes `schema: Option<&Schema>`
//! and picks the matching format; a [`super::Table`]'s schema is fixed for
//! its lifetime, so a caller always knows which one to pass. The footer's
//! plaintext is `[bloom_len: u32 LE][bloom][block_index]`, written once at
//! the very end so a reader who knows this object's total size and the
//! footer's sealed length (both recorded in the manifest, phase 2) can
//! fetch exactly the sealed footer in one `get_range` call, then exactly
//! the one block it needs in a second — never the whole object.
//!
//! `build` is the only way to produce one of these (always from a full,
//! already-sorted memtable drain); `read_all`/`open_footer` are the two
//! read primitives everything above this module composes: a full linear
//! scan (used by the phase-3 compactor to merge whole tables) or a
//! footer-only open (for the bloom+block-index-driven partial reads phase 2
//! adds).

use super::LsmKey;
use super::bloom::Bloom;
use super::memtable::MemValue;
use super::typed_block::{self, ColumnStats};
use super::value::Schema;
use crate::cipher::{Cipher, CompressionStrategy};
use crate::error::ErrorKind;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Key and value bytes a block holds at most, unless a single row is bigger
/// than that: a read fetches and opens whole blocks, so a table of large rows
/// would otherwise pay hundreds of them for one. Counted before encoding, which
/// can double it. High enough that `rows_per_block` decides for small rows.
const MAX_BLOCK_BYTES: usize = 1024 * 1024;

/// `{root}/sst/{millis}-{random hex}.sst` -- monotonic-ish for readability
/// when listing a bucket by hand, unique via the random suffix without
/// needing a persistent counter that would itself need to survive restarts.
/// Returns the same `millis` it embedded in the key, so a caller's manifest
/// entry records exactly the time the key itself implies, not a second,
/// separately-taken timestamp that could disagree with it. Shared by
/// [`super::Table::flush`] and the phase-3 compactor -- both name a new
/// SSTable object the same way.
pub(crate) fn new_object_key(root: &str) -> Result<(String, u64)> {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .context("system clock before unix epoch")?
        .as_millis() as u64;
    let mut suffix = [0u8; 8];
    getrandom::fill(&mut suffix).context("generating SSTable key suffix")?;
    let suffix = suffix.iter().map(|b| format!("{b:02x}")).collect::<String>();
    Ok((format!("{}{millis}-{suffix}.sst", object_prefix(root)), millis))
}

/// What every key [`new_object_key`] makes for `root` starts with.
pub(crate) fn object_prefix(root: &str) -> String {
    format!("{root}/sst/")
}

/// The time in a key [`new_object_key`] made for `root`. `None` for any other
/// key, however similar: this decides what may be deleted as an orphan.
pub(crate) fn uploaded_at_ms(root: &str, key: &str) -> Option<u64> {
    let name = key.strip_prefix(&object_prefix(root))?.strip_suffix(".sst")?;
    let (millis, suffix) = name.split_once('-')?;
    if suffix.len() != 16 || !suffix.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    millis.parse().ok()
}

/// Whether `key` is one [`new_object_key`] could have made for `root`. Every
/// release has named them the same way.
pub(crate) fn is_object_key(root: &str, key: &str) -> bool {
    uploaded_at_ms(root, key).is_some()
}

/// A block's AAD -- binds a sealed block to this exact SSTable key and its
/// position among that key's blocks.
fn block_aad(sstable_key: &str, block_idx: usize) -> String {
    format!("{sstable_key}#block{block_idx}")
}

/// The footer's AAD -- same binding, for the one footer a table has.
fn footer_aad(sstable_key: &str) -> String {
    format!("{sstable_key}#footer")
}

/// `(min_key, max_key, offset, len)` for one block — `offset`/`len`
/// describe exactly the block's *sealed* bytes (after its own length
/// prefix), so a targeted `get_range(key, offset, len)` fetches exactly
/// what [`Cipher::open`] (with that block's AAD) needs, no further trimming
/// or extra bytes to discard.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct BlockIndexEntry {
    pub min_key: LsmKey,
    pub max_key: LsmKey,
    pub offset: u64,
    pub len: u32,
    /// One entry per [`Schema`] column, `None`'s min/max for a non-orderable
    /// kind or an all-tombstone block (see [`super::typed_block::ColumnStats`]).
    /// Empty for a schema-less table's blocks -- there's no schema to have
    /// stats per column of. `#[serde(default)]` so a block index encoded
    /// before this field existed still decodes (as empty, same as
    /// schema-less), though nothing has published one of those yet.
    #[serde(default)]
    pub column_stats: Vec<ColumnStats>,
}

/// What [`build`] hands back alongside the object bytes — everything a
/// caller needs to record in a manifest entry (phase 2) without re-parsing
/// the object it just wrote. `footer_len` is the footer's *sealed* byte
/// length, which a reader needs up front to compute the exact `get_range`
/// for it (`byte_len - 8 - footer_len .. byte_len - 8`) without a
/// preliminary fetch just to learn how big the footer is.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SSTableMeta {
    pub min_key: LsmKey,
    pub max_key: LsmKey,
    pub row_count: usize,
    pub byte_len: u64,
    pub footer_len: u64,
    pub block_index: Vec<BlockIndexEntry>,
}

/// Serializes `rows` (must be non-empty — a flush checks the memtable first)
/// into one SSTable object, sealing every `rows_per_block` entries, or fewer if they reach `MAX_BLOCK_BYTES`
/// before, into their own encrypted block under
/// `sstable_key` (the S3 key this object is about to be written to — bound
/// into every unit's AAD, so it must be decided before calling this, not
/// after). `schema` selects the block body format -- `Some` columnarizes
/// each block and fills in its [`BlockIndexEntry::column_stats`] (phase 4);
/// `None` keeps the row-oriented format phases 1-3 already use. Returns an
/// error for a `rows_per_block` of zero, and in the `Some` case when a row's
/// bytes don't decode as `Vec<Value>` matching `schema` (see
/// `typed_block::encode`) -- `panic`s instead for the invariants a caller
/// controls directly (a non-empty, already-sorted memtable drain).
pub(crate) fn build(
    cipher: &Cipher,
    sstable_key: &str,
    schema: Option<&Schema>,
    rows: &BTreeMap<LsmKey, MemValue>,
    rows_per_block: usize,
) -> Result<(Vec<u8>, SSTableMeta)> {
    assert!(
        !rows.is_empty(),
        "build() needs at least one row; caller checks this before flushing"
    );
    ensure!(
        rows_per_block > 0,
        "rows_per_block is 0: a block needs at least one row"
    );

    let mut object = Vec::new();
    let mut block_index = Vec::new();
    let mut bloom = Bloom::new(rows.len());
    let mut chunk: Vec<(LsmKey, MemValue)> = Vec::new();
    let mut chunk_bytes = 0;

    for (key, value) in rows {
        bloom.insert(key);
        let row_bytes = key.len() + value.approx_bytes();
        if chunk.len() >= rows_per_block || chunk_bytes + row_bytes > MAX_BLOCK_BYTES {
            write_block(
                cipher,
                sstable_key,
                schema,
                &mut object,
                &mut block_index,
                std::mem::take(&mut chunk), // empty before a first row over the budget: writes nothing
            )?;
            chunk_bytes = 0;
        }
        chunk.push((key.clone(), value.clone()));
        chunk_bytes += row_bytes;
    }
    write_block(cipher, sstable_key, schema, &mut object, &mut block_index, chunk)?; // the last block

    let bloom_bytes = bloom.to_bytes();
    anyhow::ensure!(
        bloom_bytes.len() <= u32::MAX as usize,
        "bloom filter is {} bytes, over the u32 length prefix's limit",
        bloom_bytes.len()
    );
    let block_index_bytes = rmp_serde::to_vec_named(&block_index).expect("serializing a block index never fails");
    let mut footer_plain = Vec::with_capacity(4 + bloom_bytes.len() + block_index_bytes.len());
    footer_plain.extend_from_slice(&(bloom_bytes.len() as u32).to_le_bytes());
    footer_plain.extend_from_slice(&bloom_bytes);
    footer_plain.extend_from_slice(&block_index_bytes);
    let sealed_footer = cipher.seal(&footer_aad(sstable_key), &footer_plain, CompressionStrategy::auto(4096))?;

    object.extend_from_slice(&sealed_footer);
    object.extend_from_slice(&(sealed_footer.len() as u64).to_le_bytes());

    let meta = SSTableMeta {
        min_key: rows.keys().next().expect("checked non-empty above").clone(),
        max_key: rows.keys().next_back().expect("checked non-empty above").clone(),
        row_count: rows.len(),
        byte_len: object.len() as u64,
        footer_len: sealed_footer.len() as u64,
        block_index,
    };
    Ok((object, meta))
}

fn write_block(
    cipher: &Cipher,
    sstable_key: &str,
    schema: Option<&Schema>,
    object: &mut Vec<u8>,
    block_index: &mut Vec<BlockIndexEntry>,
    chunk: Vec<(LsmKey, MemValue)>,
) -> Result<()> {
    if chunk.is_empty() {
        return Ok(());
    }
    let block_idx = block_index.len();
    let min_key = chunk.first().expect("checked non-empty above").0.clone();
    let max_key = chunk.last().expect("checked non-empty above").0.clone();
    let (plain, column_stats) = match schema {
        Some(schema) => typed_block::encode(schema, &chunk)?,
        None => (
            rmp_serde::to_vec_named(&chunk).expect("serializing a block never fails"),
            Vec::new(),
        ),
    };
    let sealed = cipher.seal(
        &block_aad(sstable_key, block_idx),
        &plain,
        CompressionStrategy::auto(4096),
    )?;
    anyhow::ensure!(
        sealed.len() <= u32::MAX as usize,
        "sealed block is {} bytes, over the u32 length prefix's limit -- reduce rows_per_block",
        sealed.len()
    );
    let offset = object.len() as u64 + 4; // past this block's own length prefix
    object.extend_from_slice(&(sealed.len() as u32).to_le_bytes());
    object.extend_from_slice(&sealed);
    block_index.push(BlockIndexEntry {
        min_key,
        max_key,
        offset,
        len: sealed.len() as u32,
        column_stats,
    });
    Ok(())
}

/// The footer's own parsed (and decrypted) form: the bloom filter and block
/// index, plus where the footer itself starts (== the byte length of
/// everything that came before it, i.e. all the sealed blocks).
///
/// `bloom` isn't read by [`read_all`], [`open_footer`]'s only non-test caller
/// -- a full linear scan has no use for it. This module's own tests do read
/// it, checking that a full-object open agrees with [`open_footer_bytes`]'s
/// ranged-fetch equivalent -- kept here rather than duplicated onto a
/// test-only type.
#[allow(dead_code)]
pub(crate) struct Footer {
    pub(crate) bloom: Option<Bloom>,
    pub(crate) block_index: Vec<BlockIndexEntry>,
    pub(crate) blocks_end: u64,
}

/// Decrypts `[bloom_len][bloom][block_index]` from a footer's already-opened
/// plaintext -- the parsing logic shared by [`open_footer`] (fed a complete
/// object) and phase 2's ranged footer fetch (fed just the footer's own
/// bytes), so the two paths can never disagree about what a footer means.
fn parse_footer_plaintext(plain: &[u8]) -> Result<(Option<Bloom>, Vec<BlockIndexEntry>)> {
    let Some((bloom_len, rest)) = plain.split_first_chunk::<4>() else {
        crate::error::fail!(Corrupt, "SSTable footer too short to contain a bloom length");
    };
    // Split, not `4 + bloom_len`: the stored length can wrap a 32-bit `usize`.
    let Some((bloom, block_index)) = rest.split_at_checked(u32::from_le_bytes(*bloom_len) as usize) else {
        crate::error::fail!(Corrupt, "SSTable footer shorter than its declared bloom filter");
    };
    let bloom = Bloom::from_bytes(bloom).context("parsing SSTable bloom filter")?;
    let block_index: Vec<BlockIndexEntry> = crate::msgpack::from_slice(block_index)
        .map_err(|e| ErrorKind::Corrupt.context(e, "parsing SSTable block index"))?;
    Ok((bloom, block_index))
}

/// Opens and parses the footer out of a *complete* SSTable object already in
/// memory (used by [`read_all`]). Phase 2's manifest-driven open instead
/// fetches only the footer's sealed byte range via `get_range` and calls
/// [`open_footer_bytes`] directly on that — this function's job is purely
/// locating the footer within a full object and figuring out `blocks_end`,
/// which only makes sense when the whole object is in hand.
///
/// `open` takes an AAD and the sealed bytes, like [`Cipher::open`].
pub(crate) fn open_footer(
    open: impl Fn(&str, &[u8]) -> Result<Vec<u8>>,
    sstable_key: &str,
    object: &[u8],
) -> Result<Footer> {
    crate::error::check!(
        Corrupt,
        object.len() >= 8,
        "SSTable object too short to contain a footer length"
    );
    let (body, footer_len_bytes) = object.split_at(object.len() - 8);
    let footer_len = u64::from_le_bytes(footer_len_bytes.try_into().unwrap());
    // Not `as usize`: on 32 bits that drops the high half, and the length left over can pass the check.
    let Some(footer_len) = usize::try_from(footer_len).ok().filter(|len| *len <= body.len()) else {
        crate::error::fail!(
            Corrupt,
            "SSTable footer_len {footer_len} exceeds the {} bytes before it",
            body.len()
        );
    };
    let blocks_end = (body.len() - footer_len) as u64;
    let sealed_footer = &body[body.len() - footer_len..];
    let plain = open(&footer_aad(sstable_key), sealed_footer)
        .map_err(|e| ErrorKind::Corrupt.context(e, "opening SSTable footer"))?;
    let (bloom, block_index) = parse_footer_plaintext(&plain)?;
    Ok(Footer {
        bloom,
        block_index,
        blocks_end,
    })
}

/// Opens and parses a footer from *just its own sealed bytes* — exactly
/// what a `get_range(key, byte_len - 8 - footer_len, footer_len)` fetches,
/// per a manifest entry's `byte_len`/`footer_len` (phase 2). No `blocks_end`
/// here: that field only means something relative to a complete object,
/// which this path never has. No filter either for an SSTable written before
/// filters carried a format marker (see [`super::bloom`]).
pub(crate) fn open_footer_bytes(
    cipher: &Cipher,
    sstable_key: &str,
    sealed_footer: &[u8],
) -> Result<(Option<Bloom>, Vec<BlockIndexEntry>)> {
    let plain = cipher
        .open(&footer_aad(sstable_key), sealed_footer)
        .map_err(|e| ErrorKind::Corrupt.context(e, "opening SSTable footer"))?;
    parse_footer_plaintext(&plain)
}

/// Opens and decodes one block's rows from its raw *sealed* bytes and
/// index — exactly what a [`BlockIndexEntry`]'s `(offset, len)` locates,
/// whether those bytes came from a full in-memory object ([`read_all`]) or
/// a single targeted `get_range` (phase 2's point lookup). `schema` picks
/// the plaintext format the same way [`build`] did when it wrote this block
/// -- must match, or decoding fails (usually as a clear "wrong shape"
/// error rather than silently wrong data, since a schema mismatch almost
/// always also mismatches column count/type).
pub(crate) fn decode_block(
    cipher: &Cipher,
    sstable_key: &str,
    schema: Option<&Schema>,
    block_idx: usize,
    sealed: &[u8],
) -> Result<Vec<(LsmKey, MemValue)>> {
    decode_block_with(
        |aad, sealed| cipher.open(aad, sealed),
        sstable_key,
        schema,
        block_idx,
        sealed,
    )
}

fn decode_block_with(
    open: impl Fn(&str, &[u8]) -> Result<Vec<u8>>,
    sstable_key: &str,
    schema: Option<&Schema>,
    block_idx: usize,
    sealed: &[u8],
) -> Result<Vec<(LsmKey, MemValue)>> {
    let plain = open(&block_aad(sstable_key, block_idx), sealed)
        .map_err(|e| ErrorKind::Corrupt.context(e, format!("opening block {block_idx} of {sstable_key}")))?;
    match schema {
        Some(schema) => typed_block::decode(schema, &plain),
        None => crate::msgpack::from_slice(&plain).map_err(|e| ErrorKind::Corrupt.context(e, "decoding SSTable block")),
    }
}

/// Every row in a complete SSTable object, in ascending key order — a full
/// linear scan, no bloom/block-index pruning. `Table::get` (phase 2) always
/// prunes via the bloom filter and block index instead of reading a whole
/// object; this path is what the phase-3 compactor uses to merge whole
/// tables, where every row has to be read anyway.
///
/// Fails unless the blocks are exactly the ones the footer lists. Each block and
/// the footer authenticate on their own, so an object with its last blocks cut
/// out opens fine, and the compactor would drop their rows for good.
pub(crate) fn read_all(
    cipher: &Cipher,
    sstable_key: &str,
    schema: Option<&Schema>,
    object: &[u8],
) -> Result<Vec<(LsmKey, MemValue)>> {
    read_all_with(|aad, sealed| cipher.open(aad, sealed), sstable_key, schema, object)
}

/// [`read_all`] for an SSTable with blocks, or a footer, that [`Cipher::open`]
/// refuses for their size: each may expand to `max_unit_bytes`.
pub(crate) fn read_all_oversized(
    cipher: &Cipher,
    sstable_key: &str,
    schema: Option<&Schema>,
    object: &[u8],
    max_unit_bytes: usize,
) -> Result<Vec<(LsmKey, MemValue)>> {
    let open = |aad: &str, sealed: &[u8]| cipher.open_oversized(aad, sealed, max_unit_bytes);
    read_all_with(open, sstable_key, schema, object)
}

fn read_all_with(
    open: impl Fn(&str, &[u8]) -> Result<Vec<u8>>,
    sstable_key: &str,
    schema: Option<&Schema>,
    object: &[u8],
) -> Result<Vec<(LsmKey, MemValue)>> {
    let footer = open_footer(&open, sstable_key, object)?;
    let mut out = Vec::new();
    let mut pos = 0usize;
    let mut block_idx = 0usize;
    while (pos as u64) < footer.blocks_end {
        let Some((sealed_len, rest)) = object[pos..].split_first_chunk::<4>() else {
            crate::error::fail!(Corrupt, "SSTable truncated mid block-length-prefix");
        };
        let sealed_len = u32::from_le_bytes(*sealed_len) as usize;
        let sealed_start = pos + 4;
        // Split, not `sealed_start + sealed_len`: the stored length can wrap a 32-bit `usize`.
        let Some(sealed) = rest.get(..sealed_len) else {
            crate::error::fail!(Corrupt, "SSTable truncated mid block payload");
        };
        crate::error::check!(
            Corrupt,
            footer
                .block_index
                .get(block_idx)
                .is_some_and(|block| block.offset == sealed_start as u64 && block.len as usize == sealed_len),
            "block {block_idx} of {sstable_key} is not where its footer says"
        );
        out.extend(decode_block_with(&open, sstable_key, schema, block_idx, sealed)?);
        pos = sealed_start + sealed_len;
        block_idx += 1;
    }
    crate::error::check!(
        Corrupt,
        block_idx == footer.block_index.len(),
        "{sstable_key} holds {block_idx} blocks but its footer lists {}",
        footer.block_index.len()
    );
    Ok(out)
}

#[cfg(test)]
#[path = "../../tests/unit/lsm/sstable.rs"]
mod tests;
