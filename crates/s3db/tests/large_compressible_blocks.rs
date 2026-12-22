//! SSTable blocks whose rows compress extremely well have to read back after
//! `flush` and `compact`, which drop the WAL and the source SSTables on the
//! strength of having written them.

use s3db::{Backend, Cipher, LocalBackend, LocalEngine, LocalParams, Table, TableConfig};
use std::path::Path;
use std::sync::Arc;

async fn open_table(root: &Path) -> Table {
    let backend: Arc<dyn Backend> = Arc::new(LocalBackend::new(&LocalParams {
        bucket: root.join("bucket").to_string_lossy().into_owned(),
        engine: LocalEngine::Redb,
    }));
    let cipher = Cipher::from_key(&[7; 32], Default::default());
    Table::open(TableConfig::new(backend, cipher, "t", root.join("wal/t.wal")))
        .await
        .unwrap()
}

#[tokio::test]
async fn a_large_compressible_block_reads_back_after_a_flush() {
    let dir = tempfile::tempdir().unwrap();
    let row = |i: u32| {
        format!("{{\"row\":{i},\"note\":\"the quick brown fox\"}},")
            .repeat(1000)
            .into_bytes()
    };
    {
        let table = open_table(dir.path()).await;
        // One block: `rows_per_block` counts rows, whatever they weigh.
        for i in 0..500 {
            table.put(format!("row{i:04}").into_bytes(), row(i)).await.unwrap();
        }
        table.flush().await.unwrap().unwrap();
        assert_eq!(table.get(b"row0001").await.unwrap(), Some(row(1)));
    }
    // The flush discarded the WAL, so a restart has only the SSTable.
    let table = open_table(dir.path()).await;
    assert_eq!(table.get(b"row0499").await.unwrap(), Some(row(499)));
    assert_eq!(table.scan(None, None).await.unwrap().len(), 500);
}

#[tokio::test]
async fn compaction_into_a_large_compressible_block_keeps_every_row() {
    let dir = tempfile::tempdir().unwrap();
    let table = open_table(dir.path()).await;
    // Each flush stays under 1 MiB; only the merged block is over it.
    for flush in 0..3 {
        for i in 0..10 {
            let key = format!("row{:04}", flush * 10 + i);
            table.put(key.into_bytes(), vec![b'x'; 100_000]).await.unwrap();
        }
        table.flush().await.unwrap().unwrap();
    }
    table.compact().await.unwrap();

    let rows = table.scan(None, None).await.unwrap();
    assert_eq!(rows.len(), 30);
    assert_eq!(table.get(b"row0029").await.unwrap(), Some(vec![b'x'; 100_000]));
}
