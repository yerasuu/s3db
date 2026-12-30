//! Files of a spool directory that are far larger than this crate makes them, which must not decide how much memory
//! a process takes. They are holes: nothing of them is on the disk. In one test, as what is measured is of the
//! whole process.

use s3db::key_rotation::{KeyRing, SkipReason, forget_key, get_or_create_keyring, reencrypt, rotate, scan_key_usage};
use s3db::{Backend, Cas, Cipher, CompressionStrategy, LocalBackend, LocalEngine, LocalParams, SpooledBackend};
use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const KEY: &str = "notes/a.json";
const HUGE: u64 = 400 << 20;

/// The most memory the process has had since this was asked to start again, in MiB.
fn peak() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find_map(|line| line.strip_prefix("VmHWM:")).unwrap();
    line.trim().trim_end_matches(" kB").parse::<usize>().unwrap() / 1024
}

/// Runs `work`, which must take little memory.
async fn frugal<T>(what: &str, work: impl Future<Output = T>) -> T {
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    let before = peak();
    let done = work.await;
    let taken = peak().saturating_sub(before);
    assert!(taken < 128, "{what}: {taken} MiB");
    done
}

fn grow(file: &Path) {
    let file = std::fs::File::options().write(true).open(file).unwrap();
    file.set_len(HUGE).unwrap();
}

async fn rotated(store: &dyn Backend) -> (KeyRing, String, Cipher) {
    let mut ring = get_or_create_keyring(store, "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    let old_cipher = ring.active_only().clone();
    rotate(store, &mut ring, "p2").await.unwrap();
    (ring, old, old_cipher)
}

fn only_file(dir: &Path, extension: &str) -> PathBuf {
    let paths = std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().path());
    let mut found = paths.filter(|path| path.extension().is_some_and(|found| found == extension));
    let file = found.next().unwrap();
    assert_eq!(found.next(), None);
    file
}

#[tokio::test]
async fn files_of_any_size_take_little_memory() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let params = LocalParams::new(
        dir.path().join("data").to_string_lossy().into_owned(),
        LocalEngine::Redb,
    );
    let store: Arc<dyn Backend> = Arc::new(LocalBackend::new(&params));
    let (ring, old, old_cipher) = rotated(store.as_ref()).await;
    let backend = SpooledBackend::new(store.clone(), &root);

    // A write under the old key that is set aside, and then grew.
    assert_eq!(store.put_cas(KEY, b"theirs".to_vec(), None).await.unwrap(), Cas::Ok);
    let body = old_cipher.seal(KEY, b"v", CompressionStrategy::None).unwrap();
    backend.enqueue(KEY, body, None).await.unwrap();
    assert_eq!(backend.recover_pending().await.unwrap().set_aside, 1);
    store.delete(KEY).await.unwrap().ensure_complete().unwrap();
    let rejected = root.join("rejected");
    let written = only_file(&rejected, "json");
    let whole = std::fs::read(&written).unwrap();
    // Neither the name nor the start tell what this one is, but there is a field far into it.
    let renamed = rejected.join("renamed");
    let mut file = std::fs::File::create(&renamed).unwrap();
    file.write_all(b"{ ").unwrap();
    file.set_len(HUGE).unwrap();
    std::os::unix::fs::FileExt::write_all_at(&file, b"\"body\":", HUGE - 65539).unwrap();
    grow(&written);
    let large = [written.clone(), renamed.clone()];

    let usage = frugal("scan", scan_key_usage(&backend, &ring, &old, "")).await.unwrap();
    assert_eq!(usage.set_aside_unreadable, large);
    let report = frugal("reencrypt", reencrypt(&backend, &ring, u64::MAX)).await.unwrap();
    let skipped = large.map(|path| (path, SkipReason::TooLarge));
    assert_eq!(report.set_aside_skipped, skipped);
    let refused = frugal("forget", forget_key(&backend, &ring, &old)).await.unwrap_err();
    assert!(
        format!("{refused:#}").contains(&*written.to_string_lossy()),
        "{refused:#}"
    );
    // Nothing was done to them. What is no write at all doesn't keep the key.
    assert_eq!(std::fs::metadata(&written).unwrap().len(), HUGE);
    std::fs::write(&written, whole).unwrap();
    std::fs::File::create(&renamed).unwrap().set_len(HUGE).unwrap();
    assert_eq!(
        reencrypt(&backend, &ring, u64::MAX).await.unwrap().set_aside_rewritten,
        1
    );
    frugal("forget", forget_key(&backend, &ring, &old)).await.unwrap();

    // The order of the writes.
    backend.enqueue("b", b"1".to_vec(), None).await.unwrap();
    let order = root.join("order");
    grow(&only_file(&order, "log"));
    grow(&order.join("counter"));
    frugal("enqueue", backend.enqueue("b", b"2".to_vec(), Some("etag")))
        .await
        .unwrap();
    let swept = frugal("sweep", backend.recover_pending()).await.unwrap();
    // The second one never had the version that it was to replace.
    assert_eq!((swept.resolved, swept.set_aside), (1, 1), "{swept:?}");
    assert_eq!(swept.still_pending, 0, "{swept:?}");
}
