//! How much memory the keys that the `local` engines list may take: whoever can store objects can make up as many of them
//! as there is disk for.
#![allow(deprecated)] // the `files` engine

use s3db::backend::is_permanent;
use s3db::{
    Backend, BackendConfig, ErrorKind, FilesBackend, LocalEngine, LocalParams, MultiIndex, RedbBackend, Segment,
    build_backend,
};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

/// The lowest one that can be configured.
const LIMIT: usize = 32 * 1024 * 1024;
const ENGINES: [LocalEngine; 2] = [LocalEngine::Files, LocalEngine::Redb];
/// Each has a key of some 3500 bytes, as long as a path can well be, so that few take much.
const KEYS: usize = 10_000;
const TAGS: MultiIndex = MultiIndex::new("idx", "tag", Segment::Raw);
/// Tells the child process what to measure in.
const ROOT_VAR: &str = "S3DB_TEST_LIST_ROOT";

fn open(root: &Path, engine: LocalEngine, limit: usize) -> Arc<dyn Backend> {
    let mut params = LocalParams::new(root.to_str().unwrap(), engine);
    params.max_list_bytes = limit as u64;
    build_backend(&BackendConfig::Local(params)).unwrap()
}

/// A directory of an index whose path is as long as it can be with room for a name.
fn long_directory() -> String {
    format!("idx/tag/x/{}", format!("{}/", "d".repeat(240)).repeat(14))
}

async fn fill(root: &Path, engine: LocalEngine) -> Vec<(String, u64)> {
    let directory = long_directory();
    let keys: Vec<String> = (0..KEYS).map(|at| format!("{directory}{at:05}.json")).collect();
    if engine == LocalEngine::Files {
        std::fs::create_dir_all(root.join(&directory)).unwrap();
        for key in &keys {
            std::fs::write(root.join(key), b"1").unwrap();
        }
    } else {
        let redb = RedbBackend::new(&LocalParams::new(root.to_str().unwrap(), engine));
        let entries = keys.iter().map(|key| (key.clone(), b"1".to_vec())).collect();
        assert_eq!(redb.bulk_load_fresh(entries).await.unwrap(), KEYS);
    }
    keys.into_iter().map(|key| (key, 1)).collect()
}

#[track_caller]
fn assert_refused<T>(result: anyhow::Result<T>) {
    // Without the value, which would be printed whole.
    let error = result.map(drop).unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(is_permanent(&error), "{error:#}");
    assert!(format!("{error:#}").contains("max_list_bytes"), "{error:#}");
}

#[tokio::test]
async fn a_listing_over_the_limit_is_an_error() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let stored = fill(dir.path(), engine).await;
        let taken: usize = stored.iter().map(|(key, _)| 32 + key.len()).sum();
        let local = open(dir.path(), engine, LIMIT);
        assert_refused(local.list_prefix("").await);
        // Gathered from pages, which each are far from it.
        assert_refused(TAGS.members_unverified(local.as_ref(), "x").await);
        let page = local.list_page("", Some(&stored[41].0), 2).await.unwrap();
        assert_eq!(page.entries, stored[42..44]);
        let within = format!("{}00", long_directory());
        assert!(local.list_prefix(&within).await.unwrap() == stored[..1000]);
        drop(local);
        // As for `s3`, to the byte.
        assert_refused(open(dir.path(), engine, taken - 1).list_prefix("").await);
        assert!(open(dir.path(), engine, taken).list_prefix("").await.unwrap() == stored);
    }
}

/// As in a directory that was copied without them. What needs a number has to be known before the first one is given.
#[tokio::test]
async fn a_repair_of_more_counters_than_can_be_listed_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    fill(dir.path(), LocalEngine::Files).await;
    let engine = |limit: usize| {
        let mut params = LocalParams::new(dir.path().to_str().unwrap(), LocalEngine::Files);
        params.max_list_bytes = limit as u64;
        FilesBackend::new(&params)
    };
    assert_refused(engine(LIMIT).check_counters().await);
    assert_refused(engine(LIMIT).repair_counters().await);
    let found = engine(2 * LIMIT).check_counters().await.unwrap();
    assert_eq!(found.missing.total(), KEYS as u64);
}

/// They have no keys and still take memory, so they are gone over a part at a time.
#[tokio::test]
async fn directories_without_objects_do_not_end_a_listing_or_a_page() {
    let dir = tempfile::tempdir().unwrap();
    let above = long_directory();
    // Some 10 MiB of names.
    for at in 0..3000 {
        std::fs::create_dir_all(dir.path().join(format!("{above}{at:04}"))).unwrap();
    }
    let keys = [
        format!("{above}1500/1"),
        format!("{above}1500a"),
        format!("{above}2999/1"),
    ];
    for key in &keys {
        std::fs::write(dir.path().join(key), b"1").unwrap();
    }
    let stored = keys.map(|key| (key, 1));
    let files = open(dir.path(), LocalEngine::Files, LIMIT);
    assert_eq!(files.list_prefix("").await.unwrap(), stored);
    assert_eq!(files.list_page("", None, 5).await.unwrap().entries, stored);
    let page = files.list_page("", None, 2).await.unwrap();
    assert_eq!(page.entries, stored[..2]);
    assert_eq!(
        files
            .list_page("", page.next_after.as_deref(), 2)
            .await
            .unwrap()
            .entries,
        stored[2..]
    );
}

/// In a process of its own, as what is measured is the memory of the whole process.
#[tokio::test]
async fn a_page_does_not_hold_the_names_of_its_directory() {
    let dir = tempfile::tempdir().unwrap();
    fill(dir.path(), LocalEngine::Files).await;
    let ran = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child", "--ignored", "--nocapture"])
        .env(ROOT_VAR, dir.path())
        .output()
        .unwrap();
    let out = String::from_utf8_lossy(&ran.stdout);
    assert!(ran.status.success(), "{out}\n{}", String::from_utf8_lossy(&ran.stderr));
    let grown = out.lines().find_map(|line| line.split_once("grown: ")).unwrap().1;
    // The names alone are over 32 MiB.
    assert!(grown.trim().parse::<usize>().unwrap() < 16 * 1024, "{grown} KiB");
}

/// The most memory that this process has had, in KiB.
fn peak_memory() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find_map(|line| line.strip_prefix("VmHWM:")).unwrap();
    line.trim().trim_end_matches(" kB").parse().unwrap()
}

#[tokio::test]
#[ignore = "run by the other one"]
async fn child() {
    let Ok(root) = std::env::var(ROOT_VAR) else { return };
    let files = open(Path::new(&root), LocalEngine::Files, LIMIT);
    files.list_page("none/", None, 1).await.unwrap();
    let before = peak_memory();
    assert_eq!(files.list_page("", None, 10).await.unwrap().entries.len(), 10);
    println!("\ngrown: {}", peak_memory() - before);
}

#[tokio::test]
async fn a_limit_too_low_for_what_this_crate_lists_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    for engine in ENGINES {
        let mut low = LocalParams::new(dir.path().to_str().unwrap(), engine);
        low.max_list_bytes = LIMIT as u64 - 1;
        let error = build_backend(&BackendConfig::Local(low)).unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
    }
    let mut none = LocalParams::new(dir.path().to_str().unwrap(), LocalEngine::Redb);
    none.max_list_bytes = 0;
    // This one can't fail, so it takes the lowest there can be.
    assert_eq!(RedbBackend::new(&none).max_list_bytes(), LIMIT as u64);
}

#[test]
fn a_config_without_the_limit_has_the_default_one() {
    let read = |text: &str| toml::from_str::<LocalParams>(text).unwrap().max_list_bytes;
    assert_eq!(read("bucket = 'b'"), 1024 * 1024 * 1024);
    assert_eq!(read("bucket = 'b'\nmax_list_bytes = 33554432"), LIMIT as u64);
}
