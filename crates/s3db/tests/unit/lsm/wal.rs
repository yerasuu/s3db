use super::*;

/// One cipher and one AAD for every test here — the frames are sealed now
/// (see the module doc), so a test that wants to read a WAL back has to
/// hold the same key the writer used.
fn test_cipher() -> Cipher {
    Cipher::derive("wal test passphrase", &[7u8; crate::cipher::SALT_LEN]).unwrap()
}

const TEST_AAD: &str = "tables/widgets\0lsm-wal";

/// Simulates a crash mid-append: the file ends with a record that declares
/// more bytes than actually follow. Replay must recover everything before
/// it and stop cleanly, not error the whole log.
#[tokio::test]
async fn replay_recovers_everything_before_a_truncated_trailing_record() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("table.wal");
    {
        let mut wal = Wal::open(path.clone(), test_cipher(), TEST_AAD.to_string())
            .await
            .unwrap();
        wal.append_put(b"a", b"1").await.unwrap();
    }
    // Append a record whose declared value_len runs past what's written --
    // exactly what a crash mid-write_all would leave behind.
    let mut partial = Vec::new();
    partial.push(TAG_PUT);
    partial.extend_from_slice(&4u32.to_le_bytes()); // key_len = 4
    partial.extend_from_slice(b"key1");
    partial.extend_from_slice(&1000u32.to_le_bytes()); // value_len claims 1000 bytes
    partial.extend_from_slice(b"only a few"); // far fewer than declared
    tokio::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .await
        .unwrap()
        .write_all(&partial)
        .await
        .unwrap();

    let replayed = Wal::replay(&path, &test_cipher(), TEST_AAD).await.unwrap();
    assert_eq!(
        replayed.len(),
        1,
        "the complete record before the truncated one must survive"
    );
    assert_eq!(replayed.get(b"a".as_slice()), Some(&MemValue::Put(b"1".to_vec())));
}

/// Simulates a crash between `rotate()` and the flush that triggered it
/// either finishing or cleaning the rotated file up: a `.rotating` file is
/// left on disk next to a `path` that already has its own (newer) records.
/// Healing must fold both together, rotating's older records first, so a
/// later write to the same key in `path` still wins.
#[tokio::test]
async fn heal_rotating_wal_folds_the_leftover_file_back_in_oldest_first_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("table.wal");
    let mut wal = Wal::open(path.clone(), test_cipher(), TEST_AAD.to_string())
        .await
        .unwrap();
    wal.append_put(b"a", b"1").await.unwrap();
    wal.append_put(b"b", b"old").await.unwrap();
    let _rotating = wal.rotate().await.unwrap(); // leaves table.wal.rotating on disk, never cleaned up
    wal.append_put(b"b", b"new").await.unwrap(); // a write that landed in the new generation
    drop(wal);

    heal_rotating_wal(&path, &test_cipher(), TEST_AAD).await.unwrap();

    assert!(
        !dir.path().join("table.wal.rotating").exists(),
        "healing must clean up the rotated file it just folded in"
    );
    let replayed = Wal::replay(&path, &test_cipher(), TEST_AAD).await.unwrap();
    assert_eq!(replayed.get(b"a".as_slice()), Some(&MemValue::Put(b"1".to_vec())));
    assert_eq!(
        replayed.get(b"b".as_slice()),
        Some(&MemValue::Put(b"new".to_vec())),
        "the newer generation's record for a shared key must win"
    );
}

/// The rotated file's torn tail stops being at the end of the log once the
/// newer generation is folded in behind it.
#[tokio::test]
async fn heal_rotating_wal_drops_a_torn_tail_instead_of_burying_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("table.wal");
    let mut wal = Wal::open(path.clone(), test_cipher(), TEST_AAD.to_string())
        .await
        .unwrap();
    wal.append_put(b"a", b"1").await.unwrap();
    wal.append_put(b"torn", b"never acknowledged").await.unwrap();
    let rotating = wal.rotate().await.unwrap();
    wal.append_put(b"b", b"2").await.unwrap();
    drop(wal);
    let raw = std::fs::read(&rotating).unwrap();
    std::fs::write(&rotating, &raw[..raw.len() - 3]).unwrap();

    heal_rotating_wal(&path, &test_cipher(), TEST_AAD).await.unwrap();

    let replayed = Wal::replay(&path, &test_cipher(), TEST_AAD).await.unwrap();
    assert_eq!(replayed.get(b"a".as_slice()), Some(&MemValue::Put(b"1".to_vec())));
    assert_eq!(replayed.get(b"b".as_slice()), Some(&MemValue::Put(b"2".to_vec())));
    assert_eq!(replayed.len(), 2);
}

#[tokio::test]
async fn heal_rotating_wal_is_a_no_op_when_nothing_was_rotated() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("table.wal");
    let mut wal = Wal::open(path.clone(), test_cipher(), TEST_AAD.to_string())
        .await
        .unwrap();
    wal.append_put(b"a", b"1").await.unwrap();
    drop(wal);

    heal_rotating_wal(&path, &test_cipher(), TEST_AAD).await.unwrap();

    let replayed = Wal::replay(&path, &test_cipher(), TEST_AAD).await.unwrap();
    assert_eq!(replayed.get(b"a".as_slice()), Some(&MemValue::Put(b"1".to_vec())));
}
