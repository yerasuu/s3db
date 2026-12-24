//! A minimal bloom filter, hand-rolled rather than pulling in a dependency
//! for something this small: a bit array plus double hashing
//! (`h_i(x) = h1(x) + i * h2(x)`, Kirsch–Mitzenmacher), which needs only two real hashes no
//! matter how many `k` ends up being. [`SSTable`](super::sstable::SSTable)
//! keeps one of these per flush so a point lookup can discard a whole
//! immutable object without opening it — see that module's doc and
//! `docs/s3db-fulldb-roadmap.md`'s phase 2 for why that matters.
//!
//! False positives are possible (say a key might be present when it isn't);
//! false negatives are not (if a key is actually in the filter, `contains`
//! always says so) — the one direction a bloom filter is allowed to be
//! wrong in, and the only direction that keeps "skip this SSTable" safe.
//!
//! A filter outlives the process that wrote it, so its bits only mean
//! something to a reader that hashes keys exactly the same way. Filters
//! written before [`MARKER`] existed used the standard library's default
//! hasher, which may change with any Rust release and differs between 32-
//! and 64-bit targets: a mismatch there reads as "not in this SSTable" for a
//! row that is. They can't be told apart from good ones, so none is trusted
//! -- a lookup reads the candidate block instead, until a compaction rewrites
//! the SSTable.

/// Starts every filter whose bits [`hashes`] sets, and is part of what they
/// mean: changing the hash takes a new marker. A version from before markers
/// reads these bytes as a bit count no filter has and refuses the SSTable,
/// rather than looking keys up with the wrong hash.
const MARKER: [u8; 8] = *b"s3dbblm1";

/// No filter gets more accurate anywhere near this many hashes, so a higher
/// count is damage, and would make every lookup pay for it.
const MAX_HASHES: u32 = 32;

#[derive(Debug, Clone)]
pub(crate) struct Bloom {
    bits: Vec<u64>,
    num_bits: u64,
    k: u32,
}

/// The two hashes a key's bit positions derive from. Written out here because
/// they are part of the stored format (see the module doc): any change needs a
/// new [`MARKER`].
fn hashes(key: &[u8]) -> (u64, u64) {
    // FNV-1a, 64-bit. Its low bits never depend on the high ones, and a
    // power-of-two filter uses only the low ones -- hence the mixing below.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in key {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3);
    }
    let h1 = mix(hash);
    // Odd, so that `h1 + i * h2` never lands on the same bit for every `i`.
    let h2 = mix(hash.wrapping_add(0x9e37_79b9_7f4a_7c15)) | 1;
    (h1, h2)
}

/// SplitMix64's output function: every input bit affects every output bit.
fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

impl Bloom {
    /// Sized for `expected_items` at roughly 10 bits/item (~1% false
    /// positive rate at the standard `k = bits_per_item * ln(2)`) — a fixed,
    /// reasonable default rather than a tunable knob nothing here has asked
    /// for yet.
    pub(crate) fn new(expected_items: usize) -> Self {
        const BITS_PER_ITEM: u64 = 10;
        let expected_items = expected_items.max(1) as u64;
        let num_bits = (expected_items * BITS_PER_ITEM).next_power_of_two().max(64);
        let k = ((BITS_PER_ITEM as f64) * std::f64::consts::LN_2).round().max(1.0) as u32;
        Bloom {
            bits: vec![0u64; (num_bits / 64) as usize],
            num_bits,
            k,
        }
    }

    fn bit_positions(&self, key: &[u8]) -> impl Iterator<Item = u64> + '_ {
        let (h1, h2) = hashes(key);
        (0..self.k as u64).map(move |i| h1.wrapping_add(i.wrapping_mul(h2)) % self.num_bits)
    }

    pub(crate) fn insert(&mut self, key: &[u8]) {
        for pos in self.bit_positions(key).collect::<Vec<_>>() {
            self.bits[(pos / 64) as usize] |= 1u64 << (pos % 64);
        }
    }

    /// `false` is a definitive "not in this SSTable"; `true` means "maybe"
    /// (could be a false positive) — see the module doc.
    pub(crate) fn contains(&self, key: &[u8]) -> bool {
        self.bit_positions(key)
            .all(|pos| self.bits[(pos / 64) as usize] & (1u64 << (pos % 64)) != 0)
    }

    /// `[MARKER][num_bits: u64 LE][k: u32 LE][bits...]` -- fixed header, then
    /// the raw bit array. No length prefix on the bits themselves: `num_bits`
    /// already determines `bits.len()` (`num_bits.div_ceil(64)` words), and
    /// [`Self::from_bytes`] takes the rest of its input as exactly that.
    pub(crate) fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(MARKER.len() + 12 + self.bits.len() * 8);
        out.extend_from_slice(&MARKER);
        out.extend_from_slice(&self.num_bits.to_le_bytes());
        out.extend_from_slice(&self.k.to_le_bytes());
        for word in &self.bits {
            out.extend_from_slice(&word.to_le_bytes());
        }
        out
    }

    /// `None` for a filter that doesn't start with [`MARKER`]: which hash set
    /// its bits is unknown, so it can't rule any key out (see the module doc).
    pub(crate) fn from_bytes(bytes: &[u8]) -> anyhow::Result<Option<Self>> {
        let Some(bytes) = bytes.strip_prefix(&MARKER) else {
            return Ok(None);
        };
        crate::error::check!(Corrupt, bytes.len() >= 12, "bloom filter bytes too short for header");
        let num_bits = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
        let k = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        // [`Self::new`] can never produce either of these, so only corrupt
        // or hostile bytes reach here -- but `num_bits == 0` would make
        // [`Self::bit_positions`]'s `% self.num_bits` a divide-by-zero
        // panic on the very first `contains`, and the 12-byte header that
        // encodes it passes the body-length check below (`0 * 8 == 0`)
        // without this. `k == 0` is milder (`contains` would trivially
        // return `true` for everything, a filter that prunes nothing) but
        // is equally never something this crate wrote.
        crate::error::check!(Corrupt, num_bits > 0, "bloom filter declares zero bits");
        crate::error::check!(
            Corrupt,
            (1..=MAX_HASHES).contains(&k),
            "bloom filter declares {k} hash functions, expected 1 to {MAX_HASHES}"
        );
        let body = &bytes[12..];
        let expected_len = num_bits.div_ceil(64) * 8;
        crate::error::check!(
            Corrupt,
            body.len() as u64 == expected_len,
            "bloom filter body length {} doesn't match expected {expected_len} bytes for {num_bits} bits",
            body.len()
        );
        let bits = body.as_chunks::<8>().0.iter().map(|c| u64::from_le_bytes(*c)).collect();
        Ok(Some(Bloom { bits, num_bits, k }))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/lsm/bloom.rs"]
mod tests;
