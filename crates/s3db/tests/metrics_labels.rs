//! A label value must not be able to end its own quotes or its sample line.
#![allow(deprecated)]

use s3db::cipher::SALT_LEN;
use s3db::{Cipher, InMemoryMetrics, LocalBackend, LocalEngine, LocalParams, Segment, ShardedIndex};

#[tokio::test]
async fn occupancy_escapes_the_kind_label() {
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams {
        bucket: dir.path().to_string_lossy().into_owned(),
        engine: LocalEngine::Files,
    });
    let cipher = Cipher::derive("test passphrase", &[7u8; SALT_LEN]).unwrap();
    let metrics = InMemoryMetrics::default();

    ShardedIndex::new("index", "a\"b\nc", Segment::Raw)
        .occupancy(&backend, &cipher, &metrics)
        .await
        .unwrap();

    let names: Vec<String> = metrics.gauges().into_iter().map(|(name, _)| name).collect();
    assert_eq!(names, [r#"s3db_shard_occupancy{kind="a\"b\nc",shard="0"}"#]);
}
