//! SSTables v0.6.3 wrote and couldn't read back, because a block of theirs
//! compressed better than opening one allows for.

use s3db::{
    Acknowledge, Backend, Cas, Cipher, ColumnDef, CompactionReport, LocalBackend, LocalEngine, LocalParams, Schema,
    Table, TableConfig, Value, ValueKind, WriterAccess,
};
use std::path::Path;
use std::sync::Arc;

const MIB: usize = 1024 * 1024;

/// A bucket holding `root` as the v0.6.3 release flushed it, with 30 rows per
/// block and the key [`config`] uses.
///
/// - `untyped`: `row00` to `row39`, each 100,000 zeros, whose first block is
///   over the limit and whose second isn't. Then a flush with a new `row05` and
///   without `row06`.
/// - `typed`: a single SSTable of `row00` to `row19`, as [`typed_row`].
async fn bucket_of(root: &str, dir: &Path) -> Arc<dyn Backend> {
    let bucket = LocalBackend::new(&LocalParams::new(
        dir.join("bucket").to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ));
    let stored = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/oversized_blocks")
        .join(root);
    for file in std::fs::read_dir(stored).unwrap() {
        let file = file.unwrap();
        let name = file.file_name().into_string().unwrap();
        let key = if name == "MANIFEST.json" {
            format!("{root}/{name}")
        } else {
            format!("{root}/sst/{name}")
        };
        let body = std::fs::read(file.path()).unwrap();
        assert_eq!(bucket.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
    }
    Arc::new(bucket)
}

fn config(backend: &Arc<dyn Backend>, root: &str, dir: &Path) -> TableConfig {
    let cipher = Cipher::from_key(&[7; 32], Default::default());
    TableConfig::new(backend.clone(), cipher, root, dir.join("t.wal"))
}

fn typed_row(n: i64) -> Vec<Value> {
    vec![Value::Int64(n), Value::Text("x".repeat(100_000))]
}

async fn stored(backend: &dyn Backend) -> Vec<(String, Vec<u8>)> {
    let mut objects = Vec::new();
    for (key, _size) in backend.list_prefix("").await.unwrap() {
        let (body, _) = backend.get(&key).await.unwrap();
        objects.push((key, body));
    }
    objects
}

#[tokio::test]
async fn a_table_v0_6_3_could_not_read_back_is_recovered() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket_of("untyped", dir.path()).await;
    let table = Table::open(
        config(&backend, "untyped", dir.path()),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    let error = format!("{:#}", table.get(b"row00").await.unwrap_err());
    assert!(error.contains("decompression limit"), "{error}");
    assert!(table.compact().await.is_err());
    // Not flushed: recovering has nothing to do with it.
    table.put(b"row07".to_vec(), b"unflushed".to_vec()).await.unwrap();

    let before = stored(backend.as_ref()).await;
    let error = format!("{:#}", table.recover_oversized(MIB).await.unwrap_err());
    assert!(error.contains(&format!("{MIB}-byte")), "{error}");
    assert!(
        stored(backend.as_ref()).await == before,
        "a failed recovery changed something"
    );

    let report = table.recover_oversized(4 * MIB).await.unwrap();
    let expected = {
        let mut built = CompactionReport::default();
        built.sstables_before = 2;
        built.sstables_after = 1;
        built.rows_read = 42;
        built.rows_after = 39;
        built
    };
    assert_eq!(report, expected);
    for i in 0..40 {
        let found = table.get(format!("row{i:02}").as_bytes()).await.unwrap();
        let expected = match i {
            5 => Some(b"newer".to_vec()),
            6 => None,
            7 => Some(b"unflushed".to_vec()),
            _ => Some(vec![0; 100_000]),
        };
        assert!(found == expected, "row{i:02}");
    }
    table.flush().await.unwrap().unwrap();
    table.compact().await.unwrap();
    assert_eq!(table.scan(None, None).await.unwrap().len(), 39);
}

/// Compacting leaves a single SSTable alone; recovering must not.
#[tokio::test]
async fn a_table_of_one_unreadable_sstable_is_recovered_once() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket_of("typed", dir.path()).await;
    let column = |name: &str, kind| ColumnDef::new(name, kind);
    let schema = Schema::new(vec![column("n", ValueKind::Int64), column("note", ValueKind::Text)]);
    let config = config(&backend, "typed", dir.path()).with_schema(schema);
    let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    assert!(table.get_typed(b"row05").await.is_err());

    let report = table.recover_oversized(4 * MIB).await.unwrap();
    assert_eq!(
        (report.sstables_before, report.sstables_after, report.rows_after),
        (1, 1, 20)
    );
    let rows = table.scan_typed(None, None).await.unwrap();
    assert_eq!(rows.len(), 20);
    for (n, (key, row)) in rows.into_iter().enumerate() {
        assert_eq!(key, format!("row{n:02}").into_bytes());
        assert!(row == typed_row(n as i64), "row{n:02}");
    }

    // Now that everything reads, it writes nothing.
    let before = stored(backend.as_ref()).await;
    let report = table.recover_oversized(4 * MIB).await.unwrap();
    assert_eq!((report.sstables_before, report.sstables_after), (1, 1));
    assert!(stored(backend.as_ref()).await == before);
}

/// Raising the limit is no way around the checks a compaction makes.
#[tokio::test]
async fn a_damaged_sstable_is_not_recovered() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket_of("untyped", dir.path()).await;
    let table = Table::open(
        config(&backend, "untyped", dir.path()),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    let (key, _size) = backend.list_prefix("untyped/sst/").await.unwrap().remove(0);
    let (mut body, etag) = backend.get(&key).await.unwrap();
    body[100] ^= 1;
    assert_eq!(backend.put_cas(&key, body, etag.as_deref()).await.unwrap(), Cas::Ok);
    let before = stored(backend.as_ref()).await;
    assert!(table.recover_oversized(usize::MAX).await.is_err());
    assert!(stored(backend.as_ref()).await == before);
}
