//! How large an object the `local` engines take into memory.
#![allow(deprecated)] // the `files` engine

use s3db::backend::is_permanent;
use s3db::{
    Backend, BackendConfig, Cas, Cipher, ErrorKind, FilesBackend, LocalEngine, LocalParams, RedbBackend,
    SecondaryIndex, Segment, build_backend,
};
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

/// The lowest one that can be configured.
const LIMIT: usize = 32 * 1024 * 1024;
const ENGINES: [LocalEngine; 2] = [LocalEngine::Files, LocalEngine::Redb];

fn params(root: &Path, engine: LocalEngine, limit: usize) -> LocalParams {
    let mut params = LocalParams::new(root.to_str().unwrap(), engine);
    params.max_get_bytes = limit as u64;
    params
}

fn open(root: &Path, engine: LocalEngine, limit: usize) -> Arc<dyn Backend> {
    build_backend(&BackendConfig::Local(params(root, engine, limit))).unwrap()
}

#[track_caller]
fn assert_over_the_limit<T>(result: anyhow::Result<T>) {
    // Without the value, which would be printed whole.
    let error = &result.map(drop).unwrap_err();
    assert_eq!(ErrorKind::of(error), ErrorKind::Refused, "{error:#}");
    assert!(is_permanent(error), "{error:#}");
    assert!(format!("{error:#}").contains("max_get_bytes"), "{error:#}");
}

#[tokio::test]
async fn an_object_over_the_limit_is_an_error() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let local = open(dir.path(), engine, LIMIT);
        assert_eq!(local.put_cas("within", vec![7; LIMIT], None).await.unwrap(), Cas::Ok);
        assert_eq!(local.put_cas("over", vec![7; LIMIT + 1], None).await.unwrap(), Cas::Ok);
        assert_eq!(local.get("within").await.unwrap().0.len(), LIMIT);
        assert_over_the_limit(local.get("over").await);
        assert_eq!(local.get_range("over", LIMIT as u64, 1).await.unwrap(), [7]);
        if let Some(range) = local.as_range() {
            assert_over_the_limit(range.range("a", "z").await);
        }
        drop(local);
        let raised = open(dir.path(), engine, LIMIT + 1);
        assert_eq!(raised.get("over").await.unwrap().0.len(), LIMIT + 1);
    }
}

/// Each of these is far from the limit, so it is only all of them that are too much.
#[tokio::test]
async fn a_range_over_the_limit_in_all_is_an_error() {
    const OBJECT: usize = LIMIT / 4;
    let dir = tempfile::tempdir().unwrap();
    let redb = open(dir.path(), LocalEngine::Redb, LIMIT);
    for key in ["a", "b", "c", "d"] {
        assert_eq!(redb.put_cas(key, vec![7; OBJECT], None).await.unwrap(), Cas::Ok);
    }
    let range = redb.as_range().unwrap();
    assert_eq!(range.range("a", "d").await.unwrap().len(), 3);
    // The bodies alone would fit.
    assert_over_the_limit(range.range("a", "e").await);
    drop(redb);
    let raised = open(dir.path(), LocalEngine::Redb, 2 * LIMIT);
    let all = raised.as_range().unwrap().range("a", "e").await.unwrap();
    assert!(all.iter().all(|(_, body)| body.len() == OBJECT));
    assert_eq!(all.len(), 4);
}

/// `resolve_range` reads one by one the entries whose values the end of the range begins with, where the scan doesn't
/// get to them.
#[tokio::test]
async fn an_index_range_counts_the_entries_that_the_scan_misses() {
    const INDEX: SecondaryIndex = SecondaryIndex::new("idx", "name", Segment::Raw);
    let dir = tempfile::tempdir().unwrap();
    let cipher = Cipher::derive("a passphrase", &[5; 16]).unwrap();
    let redb = open(dir.path(), LocalEngine::Redb, LIMIT);
    let value = "v".repeat(250 * 1024);
    // `!` sorts before the `.` of `.json`, so `a!.json` comes after `a!!`.
    let end = format!("a{}", "!".repeat(140));
    for len in 1..end.len() {
        let claimed = INDEX.claim_once(redb.as_ref(), &cipher, &end[..len], &value).await;
        assert!(claimed.unwrap());
    }
    let some = &end[..20];
    let found: Vec<(String, String)> = INDEX.resolve_range(redb.as_ref(), &cipher, "a", some).await.unwrap();
    assert_eq!(found.len(), 19);
    assert_over_the_limit(INDEX.resolve_range::<String>(redb.as_ref(), &cipher, "a", &end).await);
    drop(redb);
    let raised = open(dir.path(), LocalEngine::Redb, 2 * LIMIT);
    let found: Vec<(String, String)> = INDEX.resolve_range(raised.as_ref(), &cipher, "a", &end).await.unwrap();
    assert_eq!(found.len(), 140);
    assert!(found.iter().all(|(_, stored)| *stored == value));
}

/// As `get` returns it.
#[tokio::test]
async fn a_range_of_one_object_as_large_as_the_limit_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let redb = open(dir.path(), LocalEngine::Redb, LIMIT);
    assert_eq!(redb.put_cas("a", vec![7; LIMIT], None).await.unwrap(), Cas::Ok);
    assert_eq!(
        redb.as_range().unwrap().range("a", "b").await.unwrap()[0].1.len(),
        LIMIT
    );
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn only_the_engine_that_holds_a_streamed_object_in_memory_limits_it() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let local = open(&dir.path().join("bucket"), engine, LIMIT);
        let (source, dest) = (dir.path().join("source"), dir.path().join("dest"));
        std::fs::write(&source, vec![7; LIMIT]).unwrap();
        local.put_stream("within", &source).await.unwrap();
        local.get_stream("within", &dest).await.unwrap();
        assert_eq!(std::fs::metadata(&dest).unwrap().len(), LIMIT as u64);

        assert_eq!(local.put_cas("over", vec![7; LIMIT + 1], None).await.unwrap(), Cas::Ok);
        std::fs::write(&source, vec![7; LIMIT + 1]).unwrap();
        let put = local.put_stream("streamed", &source).await;
        let got = local.get_stream("over", &dest).await;
        let mut passed_on = Vec::new();
        let got_to = local.get_stream_to("over", &mut passed_on).await;
        if engine == LocalEngine::Files {
            put.and(got).and(got_to).unwrap();
            assert_eq!(passed_on.len(), LIMIT + 1);
            continue;
        }
        for result in [put, got, got_to] {
            assert_over_the_limit(result);
        }
        assert_eq!(local.get("streamed").await.unwrap().1, None);
    }
}

/// Its etag is the digest of its body, which has to be the same however it is read.
#[tokio::test]
async fn an_object_over_the_limit_without_a_counter_can_be_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let files = open(dir.path(), LocalEngine::Files, LIMIT);
    assert_eq!(files.put_cas("k", vec![7; LIMIT + 1], None).await.unwrap(), Cas::Ok);
    std::fs::remove_file(dir.path().join("k.s3dbrev")).unwrap();
    let raised = open(dir.path(), LocalEngine::Files, LIMIT + 1);
    let etag = raised.get("k").await.unwrap().1.unwrap();
    assert_eq!(
        files.put_cas("k", vec![1], Some("unnumbered-0")).await.unwrap(),
        Cas::Conflict
    );
    assert_eq!(files.put_cas("k", vec![1], Some(&etag)).await.unwrap(), Cas::Ok);
    assert_eq!(files.get("k").await.unwrap().0, [1]);
}

#[tokio::test]
async fn a_version_counter_too_long_for_a_number_is_damage() {
    let dir = tempfile::tempdir().unwrap();
    let files = open(dir.path(), LocalEngine::Files, LIMIT);
    assert_eq!(files.put_cas("k", vec![1], None).await.unwrap(), Cas::Ok);
    // As a number with all of it, though not one that can be read into memory.
    let counter = File::create(dir.path().join("k.s3dbrev")).unwrap();
    counter.set_len(1 << 40).unwrap();
    let error = files.get("k").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    let engine = FilesBackend::new(&params(dir.path(), LocalEngine::Files, LIMIT));
    assert_eq!(engine.repair_counters().await.unwrap().damaged, ["k"]);
    assert_eq!(files.get("k").await.unwrap().0, [1]);
}

/// Leaving it out would lose it.
#[tokio::test]
async fn a_migration_takes_objects_over_the_limit() {
    let dir = tempfile::tempdir().unwrap();
    let files = open(dir.path(), LocalEngine::Files, LIMIT);
    assert_eq!(files.put_cas("k", vec![7; LIMIT + 1], None).await.unwrap(), Cas::Ok);
    let redb = RedbBackend::new(&params(dir.path(), LocalEngine::Redb, LIMIT));
    assert_eq!(redb.migrate_files(vec!["k".to_string()]).await.unwrap(), 1);
    assert_over_the_limit(redb.get("k").await);
}

#[tokio::test]
async fn a_limit_too_low_for_the_objects_of_this_crate_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    for engine in ENGINES {
        let low = params(dir.path(), engine, LIMIT - 1);
        let error = build_backend(&BackendConfig::Local(low.clone())).unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
    }
    // This one can't fail, so it takes the lowest there can be.
    let redb = RedbBackend::new(&params(dir.path(), LocalEngine::Redb, 0));
    assert_eq!(redb.put_cas("k", vec![7; LIMIT], None).await.unwrap(), Cas::Ok);
    assert_eq!(redb.get("k").await.unwrap().0.len(), LIMIT);
}

#[test]
fn a_config_without_the_limit_has_the_default_one() {
    let read = |text: &str| toml::from_str::<LocalParams>(text).unwrap().max_get_bytes;
    assert_eq!(read("bucket = 'b'"), 256 * 1024 * 1024);
    assert_eq!(read("bucket = 'b'\nmax_get_bytes = 33554432"), LIMIT as u64);
    assert_eq!(
        LocalParams::new("b", LocalEngine::Redb).max_get_bytes,
        256 * 1024 * 1024
    );
}
