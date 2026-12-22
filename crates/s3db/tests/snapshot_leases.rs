//! Leases nobody closed must not pile up for ever.
#![allow(deprecated)]

use s3db::cipher::SALT_LEN;
use s3db::gc::sweep;
use s3db::{Backend, Cipher, Collection, GcConfig, LocalBackend, LocalEngine, LocalParams, ReadSnapshot};
use std::time::Duration;

#[tokio::test]
async fn sweep_deletes_expired_leases_and_keeps_live_ones() {
    let dir = tempfile::tempdir().unwrap();
    let backend = LocalBackend::new(&LocalParams {
        bucket: dir.path().to_string_lossy().into_owned(),
        engine: LocalEngine::Files,
    });
    let cipher = Cipher::derive("test passphrase", &[11u8; SALT_LEN]).unwrap();
    ReadSnapshot::open(&backend, &cipher, Duration::ZERO).await.unwrap();
    let live = ReadSnapshot::open(&backend, &cipher, Duration::from_secs(300))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;

    sweep(&backend, &cipher, &Collection::new("widgets"), &GcConfig::default())
        .await
        .unwrap();

    let left: Vec<String> = backend
        .list_prefix(".conf/snapshots/")
        .await
        .unwrap()
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    assert_eq!(left, [format!(".conf/snapshots/{}.json", live.snapshot_id())]);
}
