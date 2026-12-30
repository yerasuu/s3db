//! How much memory a `redb` bucket keeps its pages in: a bounded amount unless the config says
//! otherwise, however big the bucket is.
//!
//! Each case runs in a process of its own, as what is measured is the memory of the whole process.

use s3db::{Backend, Cas, LocalEngine, LocalParams, RedbBackend};
use std::process::Command;

const CASE_VAR: &str = "S3DB_TEST_REDB_CACHE";
const OBJECTS: usize = 200;
const MIB: usize = 1 << 20;

/// How much more memory, in MiB, a process has after it writes and reads [`OBJECTS`] of 1 MiB.
fn growth(cache_bytes: Option<usize>) -> usize {
    let ran = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child", "--ignored", "--nocapture"])
        .env(CASE_VAR, cache_bytes.map_or(String::new(), |bytes| bytes.to_string()))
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

#[tokio::test]
#[ignore = "run by the others"]
async fn child() {
    let Ok(case) = std::env::var(CASE_VAR) else { return };
    let dir = tempfile::tempdir().unwrap();
    let mut params = LocalParams::new(dir.path().to_string_lossy().into_owned(), LocalEngine::Redb);
    params.redb_cache_bytes = case.parse().ok();
    let db = RedbBackend::new(&params);
    let before = private_memory();
    for i in 0..OBJECTS {
        let put = db.put_cas(&format!("{i:04}"), vec![i as u8; MIB], None).await;
        assert_eq!(put.unwrap(), Cas::Ok);
    }
    for i in 0..OBJECTS {
        assert_eq!(db.get(&format!("{i:04}")).await.unwrap().0, vec![i as u8; MIB]);
    }
    println!("\ngrown: {}", private_memory().saturating_sub(before) / MIB);
}

#[test]
fn it_is_bounded_by_default() {
    let grown = growth(None);
    assert!(grown < 110, "{grown} MiB");
}

#[test]
fn the_config_sets_it() {
    let (none, little, much) = (growth(Some(0)), growth(Some(8 * MIB)), growth(Some(1024 * MIB)));
    assert!(none < 40 && little < 48, "{none} and {little} MiB");
    assert!(much > 150, "{much} MiB");
}

#[test]
fn a_config_file_can_have_it_and_need_not() {
    let read = |text: &str| toml::from_str::<LocalParams>(text).unwrap();
    let without = read("bucket = \"b\"\nengine = \"redb\"");
    assert_eq!(without.redb_cache_bytes, None);
    // Nor is it written then, as an older version would refuse the file.
    assert!(!toml::to_string(&without).unwrap().contains("cache"));
    let with = read("bucket = \"b\"\nengine = \"redb\"\nredb_cache_bytes = 1048576");
    assert_eq!(with.redb_cache_bytes, Some(MIB));
    assert_eq!(read(&toml::to_string(&with).unwrap()).redb_cache_bytes, Some(MIB));
}
