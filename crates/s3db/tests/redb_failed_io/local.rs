//! A bucket of the `redb` engine: what was confirmed is still there, what failed is told as it is,
//! and the next call works.

use crate::shim::{EIO, ENOSPC, FOREVER, failing_root, mend, run_failing};
use s3db::{
    AtomicBackend, Backend, BatchOp, BatchOutcome, Cas, DeleteOutcome, ErrorKind, LocalBackend, LocalEngine,
    LocalParams, RedbBackend,
};
use std::collections::BTreeMap;
use std::fs::{File, TryLockError};
use std::path::Path;
use std::sync::Arc;

/// See [`crate::shim::fail`].
fn fail(kind: &str, code: i32, from: u64, to: u64) {
    crate::shim::fail("/s3db.redb", kind, code, from, to);
}

fn params(root: &Path) -> LocalParams {
    LocalParams::new(root.to_string_lossy().into_owned(), LocalEngine::Redb)
}

fn redb(root: &Path) -> RedbBackend {
    RedbBackend::new(&params(root))
}

async fn put(db: &dyn Backend, key: &str, body: Vec<u8>) {
    assert_eq!(db.put_cas(key, body, None).await.unwrap(), Cas::Ok);
}

/// What a write that failed left at its key.
#[track_caller]
fn assert_told_truly(error: &anyhow::Error, landed: bool, case: &str) {
    if ErrorKind::of(error) != ErrorKind::Unconfirmed {
        assert!(!landed, "{case}: it is stored, and the error denies it: {error:#}");
    }
}

/// One write of each kind, to a key of its own. `None` if it was done.
async fn write(db: &RedbBackend, how: usize, key: &str, body: &[u8]) -> Option<anyhow::Error> {
    if how == 0 {
        let put = db.put_cas(key, body.to_vec(), None).await;
        put.map(|cas| assert_eq!(cas, Cas::Ok)).err()
    } else {
        let ops = ["", "/twin"].map(|end| BatchOp::put(format!("{key}{end}"), body.to_vec(), None));
        let batch = db.commit_batch(ops.to_vec()).await;
        batch.map(|outcome| assert_eq!(outcome, BatchOutcome::Applied)).err()
    }
}

#[test]
fn every_call_that_can_fail_is_recovered_from() {
    run_failing("local::every_call_child");
}

#[tokio::test]
#[ignore = "run by every_call_that_can_fail_is_recovered_from"]
async fn every_call_child() {
    let Some(root) = failing_root() else { return };
    let db = redb(&root);
    // With the file open too, as another process would.
    let other = redb(&root);
    let body = vec![7; 300_000];
    let mut stored = BTreeMap::new();
    put(&db, "first", b"1".to_vec()).await;
    stored.insert("first".to_string(), b"1".to_vec());
    let (mut failures, mut landed_anyway) = (0, 0);

    for (kind, code) in [("write", ENOSPC), ("write", EIO), ("sync", EIO), ("resize", ENOSPC)] {
        for lasts in [1, FOREVER] {
            for how in [0, 1] {
                for from in 0..60 {
                    let case = format!("{kind} {code} from {from} for {lasts}, write {how}");
                    let key = format!("k/{kind}{code}/{lasts}/{how}/{from:02}");
                    fail(kind, code, from, from.saturating_add(lasts));
                    let error = write(&db, how, &key, &body).await;
                    if lasts == FOREVER {
                        // Whatever they find, they don't wait nor make up an answer.
                        if let Ok((read, etag)) = db.get("first").await {
                            assert!(etag.is_some() && read == b"1", "{case}");
                        }
                        mend();
                    }
                    let (read, etag) = db.get(&key).await.unwrap_or_else(|e| panic!("{case}: {e:#}"));
                    let landed = etag.is_some();
                    assert!(!landed || read == body, "{case}");
                    let seen_by_other = other.get(&key).await.unwrap().1;
                    assert_eq!(seen_by_other, etag, "{case}");
                    if how == 1 {
                        let twin = db.get(&format!("{key}/twin")).await.unwrap().1;
                        assert_eq!(twin.is_some(), landed, "{case}: half a batch");
                    }
                    let Some(error) = error else {
                        assert!(landed, "{case}: confirmed and lost");
                        stored.insert(key.clone(), body.clone());
                        break;
                    };
                    failures += 1;
                    landed_anyway += usize::from(landed);
                    assert_told_truly(&error, landed, &case);
                    if landed {
                        assert_eq!(db.delete(&key).await.unwrap().confirmed, 1, "{case}");
                    }
                    if how == 1 {
                        assert_eq!(db.delete(&format!("{key}/twin")).await.unwrap().confirmed, 1, "{case}");
                    }
                }
                mend();
            }
        }
    }
    assert!(failures > 20 && landed_anyway > 0, "{failures}, {landed_anyway}");
    for reader in [&db, &other, &redb(&root)] {
        for (key, body) in &stored {
            assert!(reader.get(key).await.unwrap().0 == *body, "{key}");
        }
    }
}

#[test]
fn a_failed_read_is_recovered_from() {
    run_failing("local::a_failed_read_child");
}

#[tokio::test]
#[ignore = "run by a_failed_read_is_recovered_from"]
async fn a_failed_read_child() {
    let Some(root) = failing_root() else { return };
    let body = vec![3; 100_000];
    put(&redb(&root), "k", body.clone()).await;
    // With nothing cached.
    let db = redb(&root);
    assert!(db.get("none").await.unwrap().1.is_none());
    fail("read", EIO, 0, FOREVER);
    db.get("k").await.unwrap_err();
    db.list_prefix("").await.unwrap_err();
    assert_eq!(db.delete("k").await.map_or(0, |deleted| deleted.confirmed), 0);
    mend();
    assert_eq!(db.get("k").await.unwrap().0, body);
    assert_eq!(db.list_prefix("").await.unwrap(), [("k".to_string(), 100_000)]);
    assert_eq!(db.delete("k").await.unwrap(), DeleteOutcome::new(1, 1));
}

#[test]
fn a_full_disk_is_read_and_written_once_there_is_room() {
    run_failing("local::a_full_disk_child");
}

#[tokio::test]
#[ignore = "run by a_full_disk_is_read_and_written_once_there_is_room"]
async fn a_full_disk_child() {
    let Some(root) = failing_root() else { return };
    let db = LocalBackend::new(&params(&root));
    for i in 0..20 {
        put(&db, &format!("k{i:02}"), vec![i; 10_000]).await;
    }
    fail("full", ENOSPC, 0, FOREVER);
    for _ in 0..3 {
        let error = db.put_cas("big", vec![9; 8 << 20], None).await.unwrap_err();
        assert!(format!("{error:#}").contains("No space left"), "{error:#}");
        assert!(db.get("big").await.unwrap().1.is_none());
        for i in 0..20 {
            assert_eq!(db.get(&format!("k{i:02}")).await.unwrap().0, vec![i; 10_000]);
        }
    }
    mend();
    put(&db, "big", vec![9; 8 << 20]).await;
    assert_eq!(db.list_prefix("").await.unwrap().len(), 21);
}

#[test]
fn many_calls_at_once_lose_nothing_and_open_it_once() {
    run_failing("local::many_calls_child");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run by many_calls_at_once_lose_nothing_and_open_it_once"]
async fn many_calls_child() {
    let Some(root) = failing_root() else { return };
    let db = Arc::new(redb(&root));
    put(&*db, "first", b"1".to_vec()).await;
    for round in 0..12 {
        fail(["sync", "write"][round % 2], EIO, 3 + round as u64, 4 + round as u64);
        let writes = (0..24).map(|i| {
            let db = Arc::clone(&db);
            let key = format!("{round}/{i}");
            tokio::spawn(async move {
                let done = db.put_cas(&key, vec![i; 20_000], None).await;
                // The locks of one of ours would refuse another.
                if let Err(error) = &done {
                    assert!(!format!("{error:#}").contains("another process"), "{error:#}");
                }
                (key, i, done)
            })
        });
        let mut writes: Vec<_> = writes.collect();
        // Nor may a call that nobody waits for any more leave the file open twice.
        writes.remove(5).abort();
        // A call that is under way when another one fails can fail as well, so all end first.
        let mut ended = Vec::new();
        for write in writes {
            ended.push(write.await.unwrap());
        }
        mend();
        // The one given up may still be under way, and fail once more.
        for _ in 0..100 {
            if db.put_cas(&format!("{round}/settled"), Vec::new(), None).await.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        for (key, i, done) in ended {
            let (read, etag) = db.get(&key).await.unwrap();
            match done {
                Ok(cas) => {
                    assert_eq!(cas, Cas::Ok);
                    assert_eq!(read, vec![i; 20_000], "{key}: confirmed and lost");
                }
                Err(error) => assert_told_truly(&error, etag.is_some(), &key),
            }
        }
    }
    // An older version, which wants the file for itself, is still kept out until the end.
    let file = File::open(root.join("s3db.redb")).unwrap();
    assert!(matches!(file.try_lock(), Err(TryLockError::WouldBlock)));
    drop(db);
    file.try_lock().unwrap();
}

#[test]
fn another_file_in_its_place_is_refused() {
    run_failing("local::another_file_child");
}

/// As when the disk went away, and the empty directory that it was mounted on is there.
#[tokio::test]
#[ignore = "run by another_file_in_its_place_is_refused"]
async fn another_file_child() {
    let Some(root) = failing_root() else { return };
    let (file, moved) = (root.join("s3db.redb"), root.join("moved"));
    let db = redb(&root);
    put(&db, "k", b"v".to_vec()).await;
    fail("sync", EIO, 0, FOREVER);
    db.put_cas("n", b"v".to_vec(), None).await.unwrap_err();
    mend();

    std::fs::rename(&file, &moved).unwrap();
    for _ in 0..2 {
        let error = db.get("k").await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
        db.put_cas("n", b"v".to_vec(), None).await.unwrap_err();
        assert!(!file.exists());
    }
    std::fs::copy(&moved, &file).unwrap();
    let error = db.get("k").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");

    std::fs::rename(&moved, &file).unwrap();
    assert_eq!(db.get("k").await.unwrap().0, b"v");
    let etag = db.get("n").await.unwrap().1;
    assert_eq!(db.put_cas("n", b"w".to_vec(), etag.as_deref()).await.unwrap(), Cas::Ok);
}

#[test]
fn a_commit_that_never_got_to_disk_is_not_taken_for_one() {
    run_failing("local::never_got_to_disk_child");
}

/// Where the directory takes no new file, `redb` would write a commit and what names it with a
/// single sync. The system may forget what that failed to write, and still show it: opened again,
/// the file would go on from a commit that isn't on disk.
#[tokio::test]
#[ignore = "run by a_commit_that_never_got_to_disk_is_not_taken_for_one"]
async fn never_got_to_disk_child() {
    use std::os::unix::fs::PermissionsExt;
    let Some(root) = failing_root() else { return };
    put(&redb(&root), "k", b"v".to_vec()).await;
    let set_mode = |mode| std::fs::set_permissions(&root, std::fs::Permissions::from_mode(mode)).unwrap();
    set_mode(0o500);
    // The superuser creates files there all the same.
    if File::create(root.join("new")).is_err() {
        let db = redb(&root);
        assert_eq!(db.get("k").await.unwrap().0, b"v");
        fail("sync", EIO, 0, 1);
        let error = db.put_cas("n", b"v".to_vec(), None).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
        assert!(db.get("n").await.unwrap().1.is_none());
        assert_eq!(db.get("k").await.unwrap().0, b"v");
        put(&db, "n", b"v".to_vec()).await;
    }
    set_mode(0o700);
}
