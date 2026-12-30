//! Going over all the files of a `files` bucket, as a check of its version counters does, holds no list of the
//! directories that it has yet to get to: whoever writes to the bucket decides how many there are.
//!
//! Alone in its binary: it measures the memory of the process.

#![allow(deprecated)] // the `files` engine

use s3db::{FilesBackend, LocalEngine, LocalParams};

const DIRS: usize = 30_000;
/// Every this many have an object.
const EVERY: usize = 100;

/// In KiB.
fn memory(field: &str) -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find_map(|line| line.strip_prefix(field)).unwrap();
    line.trim_start_matches(':')
        .trim()
        .trim_end_matches(" kB")
        .parse()
        .unwrap()
}

#[tokio::test]
async fn a_walk_over_many_directories_takes_no_memory_for_them_and_skips_none() {
    let dir = tempfile::tempdir().unwrap();
    // Their paths alone are some 9 MiB.
    let long = "d".repeat(200);
    for at in 0..DIRS {
        let below = dir.path().join(format!("{long}{at:05}"));
        std::fs::create_dir(&below).unwrap();
        if at % EVERY == 0 {
            std::fs::write(below.join("k"), "v").unwrap();
        }
    }
    let files = FilesBackend::new(&LocalParams::new(dir.path().to_str().unwrap(), LocalEngine::Files));

    // Sets the peak back to what is taken now.
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    let before = memory("VmRSS");
    let found = files.check_counters().await.unwrap();
    let taken = memory("VmHWM").saturating_sub(before);

    assert_eq!(found.missing.total(), (DIRS / EVERY) as u64);
    assert!(taken < 4 * 1024, "{taken} KiB");
}
