//! A label value must not be able to end its own quotes or its sample line.
#![allow(deprecated)]

use s3db::cipher::SALT_LEN;
use s3db::{Cipher, InMemoryMetrics, LocalBackend, LocalEngine, LocalParams, MetricsRecorder, Segment, ShardedIndex};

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

/// `# TYPE` names the metric, not one labelled series of it, and every sample of
/// a metric has to sit under that one line.
#[test]
fn type_lines_name_each_metric_once() {
    let metrics = InMemoryMetrics::default();
    metrics.gauge(r#"occupancy{shard="0"}"#, 1.0);
    metrics.gauge(r#"occupancy{shard="1"}"#, 2.0);
    // Sorts between `occupancy` and `occupancy{`, so sorting whole names would
    // split the metric above in two.
    metrics.gauge("occupancy_max", 3.0);
    metrics.gauge("occupancy", 4.0);
    metrics.counter(r#"gets_total{kind="a{b"}"#, 5);

    assert_eq!(
        metrics.render_prometheus(),
        r#"# TYPE gets_total counter
gets_total{kind="a{b"} 5
# TYPE occupancy gauge
occupancy 4
occupancy{shard="0"} 1
occupancy{shard="1"} 2
# TYPE occupancy_max gauge
occupancy_max 3
"#
    );
}
