use s3db::cipher::Cipher;
use s3db::lsm::LsmKey;
use s3db::lsm::MemValue;
use s3db::lsm::sstable::*;
use std::collections::BTreeMap;

const KEY: &str = "audit_log/sst/test.sst";

fn rows(pairs: &[(&str, &str)]) -> BTreeMap<LsmKey, MemValue> {
    pairs
        .iter()
        .map(|(k, v)| (k.as_bytes().to_vec(), MemValue::Put(v.as_bytes().to_vec())))
        .collect()
}

fn test_cipher() -> Cipher {
    Cipher::derive("test passphrase", &[5u8; s3db::cipher::SALT_LEN]).unwrap()
}

#[test]
fn no_plaintext_row_content_appears_in_the_built_object() {
    let cipher = test_cipher();
    let rows = rows(&[("a", "a very identifiable secret")]);
    let (object, _) = build(&cipher, KEY, None, &rows, 10).unwrap();
    let needle = b"a very identifiable secret";
    assert!(!object.windows(needle.len()).any(|w| w == needle));
}

#[test]
fn block_index_has_one_entry_per_block_with_correct_bounds() {
    let cipher = test_cipher();
    // 5 rows, 2 per block -> blocks of size 2, 2, 1.
    let rows = rows(&[("a", "1"), ("b", "2"), ("c", "3"), ("d", "4"), ("e", "5")]);
    let (_, meta) = build(&cipher, KEY, None, &rows, 2).unwrap();
    assert_eq!(meta.block_index.len(), 3);
    assert_eq!(
        (&meta.block_index[0].min_key, &meta.block_index[0].max_key),
        (&b"a".to_vec(), &b"b".to_vec())
    );
    assert_eq!(
        (&meta.block_index[1].min_key, &meta.block_index[1].max_key),
        (&b"c".to_vec(), &b"d".to_vec())
    );
    assert_eq!(
        (&meta.block_index[2].min_key, &meta.block_index[2].max_key),
        (&b"e".to_vec(), &b"e".to_vec())
    );
}

#[test]
#[should_panic(expected = "at least one row")]
fn build_panics_on_an_empty_memtable_drain() {
    let cipher = test_cipher();
    let rows: BTreeMap<LsmKey, MemValue> = BTreeMap::new();
    build(&cipher, KEY, None, &rows, 10).unwrap();
}

/// A block boundary that lands exactly on the last row must not produce a
/// stray empty trailing block.
#[test]
fn a_row_count_that_divides_evenly_into_blocks_has_no_empty_trailing_block() {
    let cipher = test_cipher();
    let rows = rows(&[("a", "1"), ("b", "2"), ("c", "3"), ("d", "4")]);
    let (_, meta) = build(&cipher, KEY, None, &rows, 2).unwrap();
    assert_eq!(meta.block_index.len(), 2);
}
