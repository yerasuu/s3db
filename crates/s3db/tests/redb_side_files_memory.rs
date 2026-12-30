//! How much memory the write queue and a cache in a `redb` file keep their pages in: little, however
//! much they hold.
//!
//! Each case runs in a process of its own, as what is measured is the memory of the whole process.

use s3db::{
    Backend, CacheBacking, CacheConfig, CachedBackend, Cas, LocalBackend, LocalEngine, LocalParams, SpooledBackend,
};
use std::num::NonZeroU64;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

const DIR_VAR: &str = "S3DB_TEST_SIDE_FILES_DIR";
const OBJECTS: usize = 40;
const MIB: usize = 1 << 20;

/// How much more memory, in MiB, a process has after the test `case`.
fn growth(case: &str) -> usize {
    let dir = tempfile::tempdir().unwrap();
    let ran = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", case, "--ignored", "--nocapture"])
        .env(DIR_VAR, dir.path())
        // Memory that was freed goes back, instead of being kept by each thread.
        .env("MALLOC_ARENA_MAX", "1")
        .env("MALLOC_MMAP_THRESHOLD_", "65536")
        .output()
        .unwrap();
    let out = String::from_utf8_lossy(&ran.stdout);
    let err = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success(), "{out}\n{err}");
    let grown = out.lines().find_map(|line| line.split_once("grown: ")).unwrap().1;
    grown.trim().parse().unwrap()
}

fn private_memory() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find_map(|line| line.strip_prefix("RssAnon:")).unwrap();
    line.trim().trim_end_matches(" kB").parse::<usize>().unwrap() * 1024
}

fn store(dir: &Path) -> Arc<dyn Backend> {
    let mut params = LocalParams::new(dir.join("store").to_string_lossy().into_owned(), LocalEngine::Redb);
    params.redb_cache_bytes = Some(0);
    Arc::new(LocalBackend::new(&params))
}

#[tokio::test]
#[ignore = "run by the_queue_keeps_little_in_memory"]
async fn queue_child() {
    let Some(dir) = std::env::var_os(DIR_VAR) else { return };
    let dir = Path::new(&dir);
    let limit = NonZeroU64::new(1 << 40).unwrap();
    let spool = SpooledBackend::new(store(dir), dir.join("spool")).with_max_queued_bytes(limit);
    let before = private_memory();
    for i in 0..OBJECTS {
        spool.enqueue(&format!("{i:04}"), vec![200; MIB], None).await.unwrap();
    }
    println!("\ngrown: {}", private_memory().saturating_sub(before) / MIB);
}

#[tokio::test]
#[ignore = "run by a_cache_keeps_little_in_memory"]
async fn cache_child() {
    let Some(dir) = std::env::var_os(DIR_VAR) else { return };
    let dir = Path::new(&dir);
    let config = CacheConfig::default()
        .with_max_bytes(None)
        .with_backing(CacheBacking::redb(dir.join("cache")));
    let cached = CachedBackend::new(store(dir), config);
    let before = private_memory();
    for i in 0..OBJECTS {
        let put = cached.put_cas(&format!("{i:04}"), vec![i as u8; MIB], None).await;
        assert_eq!(put.unwrap(), Cas::Ok);
    }
    for i in 0..OBJECTS {
        assert_eq!(cached.get(&format!("{i:04}")).await.unwrap().0, vec![i as u8; MIB]);
    }
    println!("\ngrown: {}", private_memory().saturating_sub(before) / MIB);
}

/// The most memory the process has had since this was asked to start again.
fn peak() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find_map(|line| line.strip_prefix("VmHWM:")).unwrap();
    line.trim().trim_end_matches(" kB").parse::<usize>().unwrap() * 1024
}

#[tokio::test]
#[ignore = "run by a_sweep_and_a_delete_take_one_write_at_a_time"]
async fn sweep_child() {
    let Some(dir) = std::env::var_os(DIR_VAR) else { return };
    let dir = Path::new(&dir);
    let limit = NonZeroU64::new(1 << 40).unwrap();
    let store = store(dir);
    let spooled = || SpooledBackend::new(store.clone(), dir.join("spool")).with_max_queued_bytes(limit);
    let (dead, live) = (spooled(), spooled());
    for i in 0..OBJECTS {
        dead.enqueue(&format!("dead/{i:04}"), vec![200; MIB], None)
            .await
            .unwrap();
    }
    drop(dead);
    for file in std::fs::read_dir(dir.join("spool")).unwrap() {
        let file = std::fs::File::open(file.unwrap().path()).unwrap();
        file.set_modified(SystemTime::now() - Duration::from_secs(120)).unwrap();
    }
    for i in 0..OBJECTS {
        live.enqueue(&format!("live/{i:04}"), vec![200; MIB], None)
            .await
            .unwrap();
    }

    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    let before = peak();
    live.delete("dead/none").await.unwrap().ensure_complete().unwrap();
    let after_delete = peak();
    let report = live.recover_pending().await.unwrap();
    assert_eq!((report.resolved, report.still_pending), (2 * OBJECTS, 0));
    println!("\ndelete: {} MiB", (after_delete - before) / MIB);
    println!("grown: {}", (peak() - before) / MIB);
}

#[test]
fn a_sweep_and_a_delete_take_one_write_at_a_time() {
    let grown = growth("sweep_child");
    assert!(grown < 32, "{grown} MiB");
}

#[test]
fn the_queue_keeps_little_in_memory() {
    let grown = growth("queue_child");
    assert!(grown < 48, "{grown} MiB");
}

#[test]
fn a_cache_keeps_little_in_memory() {
    let grown = growth("cache_child");
    assert!(grown < 48, "{grown} MiB");
}
