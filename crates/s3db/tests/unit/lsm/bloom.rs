use super::*;
use crate::ErrorKind;

#[test]
fn never_false_negative_for_inserted_keys() {
    let mut bloom = Bloom::new(1000);
    let keys: Vec<Vec<u8>> = (0..1000).map(|i| format!("key-{i}").into_bytes()).collect();
    for key in &keys {
        bloom.insert(key);
    }
    for key in &keys {
        assert!(bloom.contains(key), "{key:?} was inserted but reported absent");
    }
}

#[test]
fn empty_filter_reports_nothing_present() {
    let bloom = Bloom::new(100);
    assert!(!bloom.contains(b"anything"));
}

#[test]
fn false_positive_rate_is_reasonably_low_at_the_sized_capacity() {
    let mut bloom = Bloom::new(1000);
    for i in 0..1000 {
        bloom.insert(format!("present-{i}").as_bytes());
    }
    let false_positives = (0..1000)
        .filter(|i| bloom.contains(format!("absent-{i}").as_bytes()))
        .count();
    // Sized for ~1% -- generous slack (10%) so this isn't flaky, just a
    // sanity check that the filter isn't degenerate (e.g. always "maybe").
    assert!(
        false_positives < 100,
        "{false_positives} false positives out of 1000 probes"
    );
}

#[test]
fn to_bytes_and_from_bytes_round_trip() {
    let mut bloom = Bloom::new(50);
    for i in 0..50 {
        bloom.insert(format!("k{i}").as_bytes());
    }
    let bytes = bloom.to_bytes();
    let restored = Bloom::from_bytes(&bytes).unwrap().unwrap();
    for i in 0..50 {
        assert!(restored.contains(format!("k{i}").as_bytes()));
    }
    assert_eq!(restored.num_bits, bloom.num_bits);
    assert_eq!(restored.k, bloom.k);
}

#[test]
fn from_bytes_rejects_a_truncated_header() {
    let mut bytes = Bloom::new(10).to_bytes();
    bytes.truncate(MARKER.len() + 3);
    assert_eq!(
        ErrorKind::of(&Bloom::from_bytes(&bytes).err().unwrap()),
        ErrorKind::Corrupt
    );
}

#[test]
fn from_bytes_rejects_a_body_length_mismatch() {
    let bloom = Bloom::new(10);
    let mut bytes = bloom.to_bytes();
    bytes.truncate(bytes.len() - 4); // chop off part of the last word
    assert_eq!(
        ErrorKind::of(&Bloom::from_bytes(&bytes).err().unwrap()),
        ErrorKind::Corrupt
    );
}

/// A 12-byte header declaring zero bits passes the body-length check on its
/// own (`0 * 8 == 0` bytes of body), so without an explicit guard it builds
/// a `Bloom` whose every `contains` divides by zero.
#[test]
fn from_bytes_rejects_a_zero_bit_filter() {
    let mut bytes = MARKER.to_vec();
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&7u32.to_le_bytes());
    assert_eq!(
        ErrorKind::of(&Bloom::from_bytes(&bytes).err().unwrap()),
        ErrorKind::Corrupt
    );
}

#[test]
fn from_bytes_rejects_a_hash_count_no_filter_has() {
    for k in [0, MAX_HASHES + 1, u32::MAX] {
        let mut bytes = MARKER.to_vec();
        bytes.extend_from_slice(&64u64.to_le_bytes());
        bytes.extend_from_slice(&k.to_le_bytes());
        bytes.extend_from_slice(&0u64.to_le_bytes());
        assert_eq!(
            ErrorKind::of(&Bloom::from_bytes(&bytes).err().unwrap()),
            ErrorKind::Corrupt
        );
    }
}

/// Filters already in a bucket are read back with whatever this crate hashes
/// with today. If this fails, that changed: it takes a new `MARKER`, not just a
/// new expectation here.
#[test]
fn the_stored_bytes_never_change() {
    let mut bloom = Bloom::new(6);
    for key in [&b""[..], b"a", b"key-1", b"key-2", &[0, 255, 128]] {
        bloom.insert(key);
    }
    let hex: String = bloom.to_bytes().iter().map(|byte| format!("{byte:02x}")).collect();
    assert_eq!(hex, "73336462626c6d3140000000000000000700000056551189ec7003b9");
}

#[test]
fn a_filter_without_the_marker_is_ignored() {
    let mut unmarked = 64u64.to_le_bytes().to_vec();
    unmarked.extend_from_slice(&7u32.to_le_bytes());
    unmarked.extend_from_slice(&0u64.to_le_bytes());
    assert!(Bloom::from_bytes(&unmarked).unwrap().is_none());
}
