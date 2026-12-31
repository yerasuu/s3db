//! A `redb` bucket tells how long an object is without taking it into memory, nor does it do so to read another.
//!
//! One test, as what is measured is the memory of the whole process.

use s3db::{Backend, Cas, ErrorKind, LocalEngine, LocalParams, RangeBackend, RedbBackend};
use std::path::Path;

const MIB: usize = 1 << 20;
const LIMIT: usize = 32 * MIB;
const LARGE: usize = 80 * MIB;

fn open(root: &Path) -> RedbBackend {
    let mut params = LocalParams::new(root.to_str().unwrap(), LocalEngine::Redb);
    params.max_get_bytes = LIMIT as u64;
    params.redb_cache_bytes = Some(MIB);
    RedbBackend::new(&params)
}

fn memory(field: &str) -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find_map(|line| line.strip_prefix(field)).unwrap();
    line.trim().trim_end_matches(" kB").parse::<usize>().unwrap() * 1024
}

/// Runs `call`, which mustn't take more memory at any time than a small part of an object.
async fn cheaply<T>(what: &str, call: impl Future<Output = T>) -> T {
    // The highest there has been starts again from what there is.
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    let before = memory("VmRSS:");
    let done = call.await;
    let grown = memory("VmHWM:").saturating_sub(before) / MIB;
    assert!(grown < LARGE / MIB / 4, "{what} took {grown} MiB");
    done
}

#[tokio::test]
async fn an_object_is_not_read_to_know_how_long_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = open(dir.path());
    let small = ["0", "a0", "a1", "b0", "c0", "d"];
    for key in small {
        assert_eq!(bucket.put_cas(key, vec![1], None).await.unwrap(), Cas::Ok);
    }
    for key in ["a", "b", "c"] {
        assert_eq!(bucket.put_cas(key, vec![7; LARGE], None).await.unwrap(), Cas::Ok);
    }
    let later = ["a00", "a2", "b1"];
    for key in later {
        assert_eq!(bucket.put_cas(key, vec![1], None).await.unwrap(), Cas::Ok);
    }
    drop(bucket);
    let bucket = open(dir.path());
    // Opens the database, for which `redb` goes over all of its pages if it was built with debug assertions.
    assert_eq!(bucket.get("").await.unwrap().1, None);
    let refused = cheaply("get", bucket.get("b")).await.map(drop).unwrap_err();
    assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
    let refused = cheaply("range", bucket.range("a", "d")).await.map(drop).unwrap_err();
    assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");

    let listed = cheaply("list_prefix", bucket.list_prefix("")).await.unwrap();
    let large: Vec<_> = listed.iter().filter(|(_, length)| *length == LARGE as u64).collect();
    assert_eq!((listed.len(), large.len()), (12, 3));
    let page = cheaply("list_page", bucket.list_page("", Some("a2"), 1)).await.unwrap();
    assert_eq!(page.entries, [("b".to_string(), LARGE as u64)]);
    assert_eq!(page.next_after.as_deref(), Some("b"));

    assert_eq!(cheaply("get of nothing", bucket.get("b2")).await.unwrap().1, None);
    for key in small.into_iter().chain(later) {
        assert_eq!(cheaply(key, bucket.get(key)).await.unwrap().0, [1]);
    }
    let created = cheaply("a refused create", bucket.put_cas("b", Vec::new(), None)).await;
    assert_eq!(created.unwrap(), Cas::Conflict);
    let past = cheaply("get_range", bucket.get_range("b", LARGE as u64, 1)).await;
    assert_eq!(ErrorKind::of(&past.unwrap_err()), ErrorKind::InvalidInput);
}
