//! An SSTable's stored bloom filter never hides a row, whichever version of
//! this crate, or of Rust, wrote it.

use s3db::{
    Acknowledge, Backend, Cas, Cipher, LocalBackend, LocalEngine, LocalParams, Table, TableConfig, WriterAccess,
};
use std::path::Path;
use std::sync::Arc;

/// Tables of 20 rows flushed by the version before filters carried a format
/// marker: once as released, and once with that version's hash replaced, as a
/// Rust release that changes the standard library's hasher would.
const FIXTURES: [&str; 2] = ["this_hash", "another_hash"];

#[allow(deprecated)]
async fn bucket_from(fixture: &str, dir: &Path) -> Arc<dyn Backend> {
    let bucket = LocalBackend::new(&LocalParams::new(
        dir.join("bucket").to_string_lossy().into_owned(),
        LocalEngine::Files,
    ));
    let stored = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/unmarked_bloom")
        .join(fixture);
    for file in std::fs::read_dir(stored).unwrap() {
        let file = file.unwrap();
        let name = file.file_name().into_string().unwrap();
        let key = if name == "MANIFEST.json" {
            format!("t/{name}")
        } else {
            format!("t/sst/{name}")
        };
        let written = bucket
            .put_cas(&key, std::fs::read(file.path()).unwrap(), None)
            .await
            .unwrap();
        assert_eq!(written, Cas::Ok);
    }
    Arc::new(bucket)
}

#[tokio::test]
async fn rows_under_a_filter_from_an_older_version_are_all_found() {
    for fixture in FIXTURES {
        let dir = tempfile::tempdir().unwrap();
        let cipher = Cipher::derive("unmarked bloom passphrase", &[9u8; 16]).unwrap();
        let config = TableConfig::new(
            bucket_from(fixture, dir.path()).await,
            cipher,
            "t",
            dir.path().join("t.wal"),
        );
        let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .unwrap();
        for i in 0..20 {
            let found = table.get(format!("key{i:02}").as_bytes()).await.unwrap();
            assert_eq!(found, Some(format!("value {i}").into_bytes()), "{fixture}: key{i:02}");
        }
        assert_eq!(table.get(b"key07x").await.unwrap(), None, "{fixture}");

        // Rewritten together with new rows, under a filter of today's format.
        table.put(b"key20".to_vec(), b"value 20".to_vec()).await.unwrap();
        table.flush().await.unwrap();
        table.compact().await.unwrap();
        for i in 0..21 {
            let found = table.get(format!("key{i:02}").as_bytes()).await.unwrap();
            assert_eq!(found, Some(format!("value {i}").into_bytes()), "{fixture}: key{i:02}");
        }
    }
}
