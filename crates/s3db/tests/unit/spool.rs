use super::*;
use crate::Cas;
use std::sync::Arc;

fn local(root: &std::path::Path) -> Arc<dyn Backend> {
    Arc::new(crate::local::test_support::files_backend(root))
}

async fn own_pending(spooled: &SpooledBackend) -> usize {
    match spooled.spool.own.get() {
        Some(own) => scan(own, |_| true).await.unwrap().op_ids.len(),
        None => 0,
    }
}

fn spool_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    match std::fs::read_dir(root) {
        Ok(entries) => entries
            .map(|e| e.unwrap().path())
            .filter(|path| path.is_file())
            .collect(),
        Err(_) => Vec::new(),
    }
}

/// Backdates `path` past `MIN_ORPHAN_AGE`, as if its owner had died a while ago.
fn age(path: &std::path::Path) {
    let old = std::time::SystemTime::now() - MIN_ORPHAN_AGE - Duration::from_secs(1);
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(old)
        .unwrap();
}

#[tokio::test]
async fn a_pending_entry_with_no_matching_write_is_completed_by_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(&dir.path().join("data"));
    let spooled = SpooledBackend::new(inner, dir.path().join("spool"));

    spooled.enqueue("k", b"value".to_vec(), None).await.unwrap();
    assert_eq!(own_pending(&spooled).await, 1);

    let report = spooled.recover_pending().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            resolved: 1,
            still_pending: 0,
            ..RecoveryReport::default()
        }
    );
    assert_eq!(own_pending(&spooled).await, 0);

    let (bytes, etag) = spooled.inner.get("k").await.unwrap();
    assert_eq!(bytes, b"value");
    assert!(
        etag.is_some(),
        "recovery must actually land the write, not just clear the record"
    );
}

#[tokio::test]
async fn a_write_that_already_landed_resolves_via_conflict_without_touching_data() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(&dir.path().join("data"));
    let spooled = SpooledBackend::new(inner, dir.path().join("spool"));

    // Simulates a crash right after a sweep delivered the write but before
    // its record was cleared.
    assert_eq!(
        spooled
            .inner
            .put_cas("k", b"already there".to_vec(), None)
            .await
            .unwrap(),
        Cas::Ok
    );
    spooled.enqueue("k", b"already there".to_vec(), None).await.unwrap();

    let report = spooled.recover_pending().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            resolved: 1,
            still_pending: 0,
            ..RecoveryReport::default()
        },
        "a Conflict on replay means this write is already resolved, not a failure"
    );
    assert_eq!(own_pending(&spooled).await, 0);

    let (bytes, _etag) = spooled.inner.get("k").await.unwrap();
    assert_eq!(
        bytes, b"already there",
        "recovery must never overwrite what's already there"
    );
}

#[tokio::test]
async fn a_normal_successful_write_leaves_no_pending_entry_behind() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(&dir.path().join("data"));
    let spooled = SpooledBackend::new(inner, dir.path().join("spool"));

    let cas = spooled.put_cas("k", b"value".to_vec(), None).await.unwrap();
    assert_eq!(cas, Cas::Ok);
    assert_eq!(own_pending(&spooled).await, 0);
}

#[tokio::test]
async fn an_orphaned_spool_file_is_replayed_and_removed() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let inner = local(&dir.path().join("data"));

    // A process that queued a write and died before any sweep.
    let crashed = SpooledBackend::new(Arc::clone(&inner), &root);
    crashed.enqueue("k", b"value".to_vec(), None).await.unwrap();
    drop(crashed);
    let files = spool_files(&root);
    assert_eq!(files.len(), 1, "a file with a pending write must outlive its owner");
    age(&files[0]);

    let survivor = SpooledBackend::new(inner, &root);
    let report = survivor.recover_pending().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            resolved: 1,
            still_pending: 0,
            ..RecoveryReport::default()
        }
    );
    assert_eq!(survivor.inner.get("k").await.unwrap().0, b"value");
    assert!(spool_files(&root).is_empty(), "a drained orphan must be deleted");
}

#[tokio::test]
async fn a_spool_file_still_held_open_is_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    let inner = local(&dir.path().join("data"));

    let live = SpooledBackend::new(Arc::clone(&inner), &root);
    live.enqueue("k", b"value".to_vec(), None).await.unwrap();
    age(&spool_files(&root)[0]);

    let other = SpooledBackend::new(inner, &root);
    let report = other.recover_pending().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            skipped_files: 1,
            ..RecoveryReport::default()
        }
    );
    assert_eq!(
        own_pending(&live).await,
        1,
        "another instance's live file is not an orphan"
    );
}

/// Here, as nothing public makes those 31 minutes pass.
#[tokio::test]
async fn a_change_that_was_cut_off_long_ago_keeps_nobody_from_its_keys() {
    let dir = tempfile::tempdir().unwrap();
    let spooled = SpooledBackend::new(local(&dir.path().join("data")), dir.path().join("spool"));
    let minutes_ago = |minutes: u64| {
        std::time::Instant::now()
            .checked_sub(Duration::from_secs(minutes * 60))
            .unwrap()
    };
    let note = |key: &str, at| {
        let mut cut_offs = spooled.spool.claims.cut_off.lock().unwrap();
        cut_offs.note(&[key.to_string()], Kind::Unconditional, at);
    };
    note("old", minutes_ago(32));
    assert!(spooled.spool.ensure_none_cut_off().is_ok());
    note("new", minutes_ago(30));
    assert!(spooled.spool.ensure_none_cut_off().is_err());
    assert_eq!(spooled.put_cas("old", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    let refused = spooled.put_cas("new", b"v".to_vec(), None).await.unwrap_err();
    assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{refused:#}");
}
