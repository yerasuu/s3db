//! A `SecondaryLsmIndex` reaches the bucket, and the processes that read it.

use s3db::ErrorKind;
use s3db::lsm::{Acknowledge, WriterAccess, WriterLease, tick};
use s3db::{
    Backend, Cas, Cipher, LocalBackend, LocalEngine, LocalParams, LsmMaintenanceConfig, MemValue, SecondaryLsmIndex,
    Table, TableConfig,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn cipher() -> Cipher {
    Cipher::derive("lsm index passphrase", &[3u8; 16]).unwrap()
}

#[allow(deprecated)]
fn bucket(dir: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        dir.join("bucket").to_string_lossy().into_owned(),
        LocalEngine::Files,
    )))
}

fn config(dir: &Path, wal: &str) -> TableConfig {
    TableConfig::new(bucket(dir), cipher(), "rows/by_status", dir.join(wal))
}

#[tokio::test]
async fn an_index_is_published_and_read_from_another_handle() {
    let dir = tempfile::tempdir().unwrap();
    let writer = SecondaryLsmIndex::open(
        config(dir.path(), "writer.wal"),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    let reader = SecondaryLsmIndex::open_read_only(config(dir.path(), "reader.wal"))
        .await
        .unwrap();
    let publish = {
        let mut built = LsmMaintenanceConfig::default();
        built.flush_even_if_small = true;
        built
    };

    writer.put(b"open", b"row0").await.unwrap();
    assert!(reader.lookup(b"open").await.unwrap().is_empty());
    let report = tick(writer.table(), &publish).await.unwrap();
    assert_eq!(report.flushed.unwrap().row_count, 1);
    assert_eq!(reader.lookup(b"open").await.unwrap(), [b"row0".to_vec()]);

    writer.delete(b"open", b"row0").await.unwrap();
    writer.put(b"closed", b"row0").await.unwrap();
    writer.table().flush().await.unwrap().unwrap();
    let report = writer.table().compact().await.unwrap();
    assert_eq!((report.sstables_before, report.sstables_after), (2, 1));
    assert_eq!(
        reader.scan(None, None).await.unwrap(),
        [(b"closed".to_vec(), b"row0".to_vec())]
    );

    // What was flushed is in the bucket, so the next start has nothing to
    // replay.
    drop(writer);
    let writer = SecondaryLsmIndex::open(
        config(dir.path(), "writer.wal"),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    assert!(writer.table().is_empty().await);
    assert_eq!(writer.lookup(b"closed").await.unwrap(), [b"row0".to_vec()]);
}

#[tokio::test]
async fn a_read_only_index_refuses_writes_and_creates_no_log() {
    let dir = tempfile::tempdir().unwrap();
    let reader = SecondaryLsmIndex::open_read_only(config(dir.path(), "reader.wal"))
        .await
        .unwrap();
    let error = reader.put(b"open", b"row0").await.err().unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
    let error = reader.delete(b"open", b"row0").await.err().unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
    assert!(!dir.path().join("reader.wal").exists());
}

#[tokio::test]
async fn an_index_can_renew_and_release_its_writer_lease() {
    let dir = tempfile::tempdir().unwrap();
    let ttl = Duration::from_secs(60);
    let lease = WriterLease::acquire(bucket(dir.path()).as_ref(), &cipher(), "rows/by_status", "me", ttl)
        .await
        .unwrap();
    let index = SecondaryLsmIndex::open(
        config(dir.path(), "writer.wal"),
        WriterAccess::Leased(lease),
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    index.table().renew_lease().await.unwrap();
    index.put(b"open", b"row0").await.unwrap();
    assert_eq!(index.table().lease_holder().await.unwrap().as_deref(), Some("me"));

    index.table().release_lease().await;
    assert_eq!(index.table().lease_holder().await.unwrap(), None);
    let error = index.put(b"open", b"row1").await.err().unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{:#}", error);
}

/// Every key of up to `len` bytes made of those that the stored form treats
/// apart, the ones next to them and the highest.
fn keys_up_to(len: usize) -> Vec<Vec<u8>> {
    let mut keys = vec![vec![]];
    let mut last = keys.clone();
    for _ in 0..len {
        last = last
            .iter()
            .flat_map(|key| [0x00, 0x01, 0x02, 0x03, 0xFF].map(|byte| [key.as_slice(), &[byte]].concat()))
            .collect();
        keys.extend(last.iter().cloned());
    }
    keys
}

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

async fn assert_holds(index: &SecondaryLsmIndex, expected: &Pairs, keys: &[Vec<u8>]) {
    assert_eq!(&index.scan(None, None).await.unwrap(), expected);
    for key in keys {
        let primaries: Vec<_> = expected
            .iter()
            .filter(|(s, _)| s == key)
            .map(|(_, p)| p.clone())
            .collect();
        assert_eq!(index.lookup(key).await.unwrap(), primaries, "lookup {key:?}");
        for end in keys.iter().map(Some).chain([None]) {
            let within: Pairs = expected
                .iter()
                .filter(|(s, _)| s >= key && end.is_none_or(|end| s < end))
                .cloned()
                .collect();
            let found = index.scan(Some(key), end.map(Vec::as_slice)).await.unwrap();
            assert_eq!(found, within, "scan {key:?}..{end:?}");
        }
    }
}

#[tokio::test]
async fn any_bytes_can_be_a_secondary_and_a_primary_key() {
    let dir = tempfile::tempdir().unwrap();
    let index = SecondaryLsmIndex::open(
        config(dir.path(), "writer.wal"),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    let keys = keys_up_to(2);
    let mut expected = Pairs::new();
    // Out of order, and half of them left in the log.
    for (i, secondary) in keys.iter().rev().enumerate() {
        for primary in [&b""[..], b"\0", b"\x01\x01", b"\x01\x02\0p", b"\xFF"] {
            index.put(secondary, primary).await.unwrap();
            expected.push((secondary.clone(), primary.to_vec()));
        }
        if i == keys.len() / 2 {
            index.table().flush().await.unwrap().unwrap();
        }
    }
    expected.sort();
    assert_holds(&index, &expected, &keys).await;

    for (secondary, primary) in expected.iter().step_by(3) {
        index.delete(secondary, primary).await.unwrap();
    }
    let mut position = 0;
    expected.retain(|_| {
        position += 1;
        (position - 1) % 3 != 0
    });
    drop(index);
    let index = SecondaryLsmIndex::open(
        config(dir.path(), "writer.wal"),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    assert_holds(&index, &expected, &keys).await;
    index.table().flush().await.unwrap().unwrap();
    index.table().compact().await.unwrap();
    let reader = SecondaryLsmIndex::open_read_only(config(dir.path(), "reader.wal"))
        .await
        .unwrap();
    assert_holds(&reader, &expected, &keys).await;
}

#[tokio::test]
async fn a_window_of_big_endian_integers_reads_nothing_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let index = SecondaryLsmIndex::open(
        config(dir.path(), "writer.wal"),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    let numbers = [0u64, 1, 2, 255, 256, 257, 65_535, 65_536, 1 << 32, u64::MAX];
    for n in numbers.iter().rev() {
        index.put(&n.to_be_bytes(), n.to_string().as_bytes()).await.unwrap();
    }
    // A key no entry has fails every scan that reads it. This one sorts right
    // after the entry of zero.
    let foreign = [[1, 2].repeat(8), vec![b'x']].concat();
    index.table().put(foreign, Vec::new()).await.unwrap();

    let window = index
        .scan(Some(&2u64.to_be_bytes()), Some(&65_536u64.to_be_bytes()))
        .await
        .unwrap();
    let found: Vec<_> = window
        .iter()
        .map(|(n, _)| u64::from_be_bytes(n.as_slice().try_into().unwrap()))
        .collect();
    assert_eq!(found, [2, 255, 256, 257, 65_535]);
    assert_eq!(index.lookup(&256u64.to_be_bytes()).await.unwrap(), [b"256".to_vec()]);
    assert!(index.scan(None, None).await.is_err());
}

#[tokio::test]
async fn a_stored_key_the_index_never_writes_fails_the_scan() {
    let foreign: [&[u8]; 6] = [
        b"plain",
        // Cut after the escape, an unknown code, and no end of the secondary key.
        b"\x01\x02\x01",
        b"\x01\x02\x01\x01\x01\x04",
        b"\x01\x02p",
        // Two ends, and a secondary key that needs no escaping.
        b"\x01\x02\x01\x01p\x01\x01",
        b"open\x01\x01row0",
    ];
    for key in foreign {
        let dir = tempfile::tempdir().unwrap();
        let index = SecondaryLsmIndex::open(
            config(dir.path(), "writer.wal"),
            WriterAccess::SingleProcess,
            Acknowledge::InLocalLog,
        )
        .await
        .unwrap();
        index.table().put(key.to_vec(), Vec::new()).await.unwrap();
        assert!(index.scan(None, None).await.is_err(), "{key:?}");
    }
}

#[tokio::test]
async fn escaped_bytes_count_for_the_key_limit() {
    let dir = tempfile::tempdir().unwrap();
    let index = SecondaryLsmIndex::open(
        config(dir.path(), "writer.wal"),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    let longest = vec![0; 2047];
    index.put(&longest, b"").await.unwrap();
    assert_eq!(index.lookup(&longest).await.unwrap(), [b"".to_vec()]);
    let refused = index.put(&longest, b"p").await.unwrap_err();
    assert_eq!(s3db::ErrorKind::of(&refused), s3db::ErrorKind::InvalidInput);
}

/// The log of an index gives back entries of both forms.
#[tokio::test]
async fn the_rows_of_a_log_go_back_through_the_table() {
    let dir = tempfile::tempdir().unwrap();
    let writer = SecondaryLsmIndex::open(
        config(dir.path(), "writer.wal"),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    writer.put(b"a", b"\0p").await.unwrap();
    writer.put(b"a\0", b"\0p").await.unwrap();
    drop(writer);

    let log = Table::read_log(&config(dir.path(), "writer.wal")).await.unwrap();
    let other = SecondaryLsmIndex::open(
        config(dir.path(), "other.wal"),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    for (key, value) in log.rows {
        let MemValue::Put(value) = value else {
            panic!("nothing was deleted");
        };
        other.table().put(key, value).await.unwrap();
    }
    assert_eq!(
        other.scan(None, None).await.unwrap(),
        [(b"a".to_vec(), b"\0p".to_vec()), (b"a\0".to_vec(), b"\0p".to_vec())]
    );
}

/// An index of v0.7.1, whose entries were `secondary || 0x00 || primary`: one
/// SSTable, and a log with rows it hadn't flushed. Some of its keys hold the
/// bytes that now mean something in an escaped one.
#[tokio::test]
async fn an_index_of_v0_7_1_is_read_and_goes_on_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let stored = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/secondary_index_v0.7.1");
    let backend = bucket(dir.path());
    for file in std::fs::read_dir(stored).unwrap() {
        let file = file.unwrap();
        let name = file.file_name().into_string().unwrap();
        let body = std::fs::read(file.path()).unwrap();
        if name == "index.wal" {
            std::fs::write(dir.path().join(name), body).unwrap();
            continue;
        }
        let key = if name == "MANIFEST.json" {
            format!("idx/{name}")
        } else {
            format!("idx/sst/{name}")
        };
        assert_eq!(backend.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
    }
    let cipher = Cipher::derive("secondary index passphrase", &[5u8; 16]).unwrap();
    let config = TableConfig::new(backend, cipher, "idx", dir.path().join("index.wal"));
    let index = SecondaryLsmIndex::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();

    let pair = |secondary: &[u8], primary: &[u8]| (secondary.to_vec(), primary.to_vec());
    let mut expected = vec![
        pair(b"", b"empty"),
        pair(b"a", b""),
        pair(b"a", b"\0\x01\xFF"),
        pair(b"a", b"b\0c"),
        pair(b"a\x01", b"logged"),
        pair(b"a\x01\x02b", b"\x01\x01p"),
        pair(b"a\x01\x02b\x01\x01p", b"q"),
        pair(b"\xFF\xFF", b"\xFF"),
    ];
    let keys: Vec<Vec<u8>> = [
        &b""[..],
        b"a",
        b"a\0",
        b"a\0b",
        b"a\x01",
        b"a\x01\x02b",
        b"a\x01\x02b\x01\x01p",
        b"b",
        b"\xFF\xFF",
    ]
    .map(<[u8]>::to_vec)
    .to_vec();
    assert_holds(&index, &expected, &keys).await;

    // The old key of ("a", "b\0c") is what an unescaped one of ("a\0b", "c") would be.
    index.put(b"a\0b", b"c").await.unwrap();
    index.put(b"a\0b", b"p").await.unwrap();
    index.delete(b"a", b"b\0c").await.unwrap();
    index.put(b"a", b"").await.unwrap();
    expected.retain(|entry| *entry != pair(b"a", b"b\0c"));
    expected.extend([pair(b"a\0b", b"c"), pair(b"a\0b", b"p")]);
    expected.sort();
    assert_holds(&index, &expected, &keys).await;
    index.table().flush().await.unwrap().unwrap();
    index.table().compact().await.unwrap();
    assert_holds(&index, &expected, &keys).await;
}
