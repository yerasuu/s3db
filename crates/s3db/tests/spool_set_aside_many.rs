//! Going over the writes set aside takes the same for each however many there are. In a file of its own, as it
//! measures time.

use s3db::key_rotation::{get_or_create_keyring, rotate, scan_key_usage};
use s3db::{LocalBackend, LocalEngine, LocalParams, SpooledBackend};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Adds files that a person keeps there, up to `count`: they are listed and looked at like any other, and cost
/// little besides, so that what the listing costs shows.
fn fill(rejected: &Path, from: usize, count: usize) {
    for n in from..count {
        std::fs::write(rejected.join(format!("note-{n:06}")), b"x").unwrap();
    }
}

#[tokio::test]
async fn going_over_the_writes_set_aside_does_not_grow_with_their_square() {
    const FEW: usize = 2_000;
    const MANY: usize = 64_000;
    let dir = tempfile::tempdir().unwrap();
    let rejected = dir.path().join("spool/rejected");
    std::fs::create_dir_all(&rejected).unwrap();
    let bucket = dir.path().join("bucket").to_string_lossy().to_string();
    let local = Arc::new(LocalBackend::new(&LocalParams::new(bucket, LocalEngine::Redb)));
    let spool = SpooledBackend::new(local, dir.path().join("spool"));
    let mut ring = get_or_create_keyring(&spool, "old", &HashMap::new()).await.unwrap();
    // Only a retired key is asked about.
    let old = ring.active_key_id().to_string();
    rotate(&spool, &mut ring, "new").await.unwrap();

    let quickest = async || {
        let mut quickest = Duration::MAX;
        for _ in 0..3 {
            let started = Instant::now();
            let usage = scan_key_usage(&spool, &ring, &old, "").await.unwrap();
            assert!(usage.set_aside_unreadable.is_empty());
            quickest = quickest.min(started.elapsed());
        }
        quickest
    };
    fill(&rejected, 0, FEW);
    let few = quickest().await;
    fill(&rejected, FEW, MANY);
    let many = quickest().await;

    // 32 times the files. A look at the whole directory for each thousand of them took over 100 times as long.
    let per_file = many.as_secs_f64() / few.as_secs_f64() / (MANY / FEW) as f64;
    assert!(per_file < 3.0, "{few:?} for {FEW} files, {many:?} for {MANY}");
}
