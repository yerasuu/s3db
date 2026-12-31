//! What a dropped future leaves on the `redb` engine. See `files_cancel.rs` for the other one.

#![allow(deprecated)]

mod dropped_calls;

use dropped_calls::{Call, Engine, KEY, MAX_STEPS, drop_at, runtimes, steps_losing_v2};
use s3db::{AtomicBackend, Backend, BatchOp, Cas, FilesBackend, RedbBackend};
use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::Duration;

#[track_caller]
fn assert_v2_stays(call: impl Fn(Arc<RedbBackend>, String) -> Call) {
    let lost = steps_losing_v2::<RedbBackend>(call);
    assert!(lost.is_empty(), "an acknowledged v2 was gone after a drop at {lost:?}");
}

#[test]
fn a_dropped_delete_never_deletes_a_later_version() {
    assert_v2_stays(|db, _| {
        Box::pin(async move {
            let _ = db.delete(KEY).await.unwrap();
        })
    });
}

#[test]
fn a_dropped_delete_many_never_deletes_a_later_version() {
    assert_v2_stays(|db, _| {
        Box::pin(async move {
            let _ = db.delete_many(&["n/a".into(), KEY.into()]).await.unwrap();
        })
    });
}

#[test]
fn a_dropped_delete_cas_never_deletes_a_later_version() {
    assert_v2_stays(|db, etag| {
        Box::pin(async move {
            let _ = db.delete_cas(KEY, &etag).await.unwrap();
        })
    });
}

#[test]
fn a_dropped_put_never_replaces_a_later_version() {
    assert_v2_stays(|db, etag| {
        Box::pin(async move {
            let _ = db.put_cas(KEY, b"dropped".to_vec(), Some(&etag)).await.unwrap();
        })
    });
}

#[test]
fn a_dropped_batch_never_deletes_a_later_version() {
    assert_v2_stays(|db, _| {
        Box::pin(async move {
            let ops = vec![
                BatchOp::put("n/a".into(), b"dropped".to_vec(), None),
                BatchOp::delete(KEY.into()),
            ];
            let _ = db.commit_batch(ops).await.unwrap();
        })
    });
}

#[cfg(feature = "streaming")]
#[test]
fn a_dropped_put_stream_never_replaces_a_later_version() {
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), b"dropped").unwrap();
    assert_v2_stays(|db, _| {
        let source = source.path().to_path_buf();
        Box::pin(async move { db.put_stream(KEY, &source).await.unwrap() })
    });
}

/// Whoever drops a `put_stream` may go on to change its file: that mustn't get stored.
#[cfg(feature = "streaming")]
#[test]
fn a_dropped_put_stream_never_stores_what_its_file_became() {
    for step in 0..MAX_STEPS {
        let dir = tempfile::tempdir().unwrap();
        let (slow, other) = runtimes();
        let source = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(source.path(), b"dropped").unwrap();
        let (db, path) = (RedbBackend::open(dir.path()), source.path().to_path_buf());
        let call = Box::pin(async move { db.put_stream(KEY, &path).await.unwrap() });
        if !drop_at(&slow, call, step, |abandoned| {
            std::fs::write(source.path(), b"changed").unwrap();
            abandoned.let_it_run();
        }) {
            assert!(step > 0, "the call wasn't cut anywhere");
            return;
        }
        let (body, _) = other.block_on(RedbBackend::open(dir.path()).get(KEY)).unwrap();
        assert_ne!(body, b"changed", "after a drop at {step}");
    }
    panic!("the call never ended");
}

/// Drops `call`, which creates [`KEY`], at every step, and has another client delete that before the step runs.
#[track_caller]
fn assert_stays_deleted(call: impl Fn(Arc<RedbBackend>) -> Call) {
    let mut back = Vec::new();
    for step in 0..MAX_STEPS {
        let dir = tempfile::tempdir().unwrap();
        let (slow, other) = runtimes();
        if !drop_at(&slow, call(RedbBackend::open(dir.path())), step, |abandoned| {
            let deleted = other.block_on(RedbBackend::open(dir.path()).delete(KEY)).unwrap();
            assert_eq!(deleted.confirmed, 1);
            abandoned.let_it_run();
        }) {
            assert!(step > 0, "the call wasn't cut anywhere");
            assert!(back.is_empty(), "a deleted key was back after a drop at {back:?}");
            return;
        }
        if other
            .block_on(RedbBackend::open(dir.path()).get(KEY))
            .unwrap()
            .1
            .is_some()
        {
            back.push(step);
        }
    }
    panic!("the call never ended");
}

#[test]
fn a_dropped_creation_never_lands_after_a_delete() {
    assert_stays_deleted(|db| {
        Box::pin(async move {
            let _ = db.put_cas(KEY, b"dropped".to_vec(), None).await.unwrap();
        })
    });
}

#[test]
fn a_creation_of_a_dropped_batch_never_lands_after_a_delete() {
    assert_stays_deleted(|db| {
        Box::pin(async move {
            let _ = db
                .commit_batch(vec![BatchOp::put(KEY.into(), b"dropped".to_vec(), None)])
                .await
                .unwrap();
        })
    });
}

#[test]
fn a_dropped_bulk_load_never_lands_after_a_delete() {
    assert_stays_deleted(|db| {
        Box::pin(async move {
            db.bulk_load_fresh(vec![(KEY.into(), b"dropped".to_vec())])
                .await
                .unwrap();
        })
    });
}

/// Also if it has the write lock already: then the delete waits for it.
#[test]
fn a_creation_dropped_while_it_is_written_is_deleted_by_a_later_delete() {
    const BODY: usize = 8 << 20;
    for delay in (0..40).step_by(2).map(Duration::from_millis) {
        let dir = tempfile::tempdir().unwrap();
        let (_, first) = runtimes();
        let (_, other) = runtimes();
        let db = RedbBackend::open(dir.path());
        // Has it open, for the write to be all there is to do.
        assert!(first.block_on(db.get(KEY)).unwrap().1.is_none());
        {
            let _in_runtime = first.enter();
            let mut call = db.put_cas(KEY, vec![7; BODY], None);
            let polled = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
            assert!(polled.is_pending());
            std::thread::sleep(delay);
        }
        let later = RedbBackend::open(dir.path());
        assert_eq!(other.block_on(later.delete(KEY)).unwrap().confirmed, 1);
        // Waits for the jobs that have begun.
        drop(first);
        let (_, etag) = other.block_on(later.get(KEY)).unwrap();
        assert!(etag.is_none(), "back after a drop at {delay:?}");
    }
}

/// Whoever gave up on it may go on with the `files` engine, whose objects the late database would hide.
#[test]
fn a_dropped_migration_stores_nothing_that_it_was_still_reading() {
    let dir = tempfile::tempdir().unwrap();
    let (_, runtime) = runtimes();
    let keys = ["a", "b"].map(String::from);
    runtime.block_on(async {
        let files = FilesBackend::open(dir.path());
        for key in &keys {
            assert_eq!(files.put_cas(key, b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
        }
    });
    // Has the migration wait halfway, with its transaction open.
    let lock = std::fs::File::options()
        .write(true)
        .open(dir.path().join("b.s3dblock"))
        .unwrap();
    lock.lock().unwrap();
    let redb = RedbBackend::open(dir.path());
    runtime.block_on(async {
        let migration = tokio::time::timeout(Duration::from_secs(2), redb.migrate_files(keys.to_vec()));
        assert!(migration.await.is_err(), "it didn't wait for the lock");
        assert!(dir.path().join("s3db.redb").exists(), "it was dropped before it began");
        lock.unlock().unwrap();
        // Takes its turn after the migration, which is over by then.
        assert_eq!(redb.put_cas("c", b"new".to_vec(), None).await.unwrap(), Cas::Ok);
        let listed = redb.list_prefix("").await.unwrap();
        assert_eq!(listed, [("c".to_string(), 3)]);
    });
}
