//! An etag from a local engine names one generation of one key, for good: a
//! delete, a reopen, a bucket written by an older library version or a
//! migration between engines never makes the driver issue it again.
#![allow(deprecated)]

use s3db::cipher::SALT_LEN;
use s3db::{Backend, BatchOp, Cas, Cipher, Collection, LocalBackend, LocalEngine, LocalParams, RedbBackend};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const ENGINES: [LocalEngine; 2] = [LocalEngine::Files, LocalEngine::Redb];

fn open(root: &Path, engine: LocalEngine) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(root.to_string_lossy().into_owned(), engine))
}

/// Writes `key` exactly as releases up to 0.6.3 left it on disk.
fn write_old_format(root: &Path, engine: LocalEngine, key: &str, body: &[u8], version: u64) {
    match engine {
        LocalEngine::Files => {
            std::fs::write(root.join(key), body).unwrap();
            std::fs::write(root.join(format!("{key}.s3dbrev")), version.to_string()).unwrap();
            std::fs::write(root.join(format!("{key}.s3dblock")), b"").unwrap();
        }
        LocalEngine::Redb => {
            let table: redb::TableDefinition<&str, (u64, &[u8])> = redb::TableDefinition::new("s3db");
            let db = redb::Database::create(root.join("s3db.redb")).unwrap();
            let txn = db.begin_write().unwrap();
            txn.open_table(table).unwrap().insert(key, (version, body)).unwrap();
            txn.commit().unwrap();
        }
        other => panic!("{other:?}: an engine this test doesn't know"),
    }
}

/// Removes `key` the way those releases did: no trace of its version stays.
fn delete_old_format(root: &Path, engine: LocalEngine, key: &str) {
    match engine {
        LocalEngine::Files => {
            std::fs::remove_file(root.join(key)).unwrap();
            std::fs::remove_file(root.join(format!("{key}.s3dbrev"))).unwrap();
        }
        LocalEngine::Redb => {
            let table: redb::TableDefinition<&str, (u64, &[u8])> = redb::TableDefinition::new("s3db");
            let db = redb::Database::create(root.join("s3db.redb")).unwrap();
            let txn = db.begin_write().unwrap();
            txn.open_table(table).unwrap().remove(key).unwrap();
            txn.commit().unwrap();
        }
        other => panic!("{other:?}: an engine this test doesn't know"),
    }
}

async fn etag(backend: &dyn Backend, key: &str) -> String {
    backend.get(key).await.unwrap().1.unwrap()
}

/// Neither conditional operation accepts `stale`, and `body` survives both.
async fn assert_refused(backend: &dyn Backend, key: &str, stale: &str, body: &[u8], case: &str) {
    assert_eq!(
        backend
            .put_cas(key, b"from a stale writer".to_vec(), Some(stale))
            .await
            .unwrap(),
        Cas::Conflict,
        "{case}: put_cas"
    );
    assert_eq!(
        backend.delete_cas(key, stale).await.unwrap(),
        Cas::Conflict,
        "{case}: delete_cas"
    );
    assert_eq!(backend.get(key).await.unwrap().0, body, "{case}");
}

#[tokio::test]
async fn an_etag_of_a_deleted_generation_never_matches_a_later_one() {
    for engine in ENGINES {
        for how in ["delete", "delete_many", "delete_cas"] {
            let case = format!("{engine:?}/{how}");
            let dir = tempfile::tempdir().unwrap();
            let backend = open(dir.path(), engine);
            assert_eq!(backend.put_cas("k", b"first".to_vec(), None).await.unwrap(), Cas::Ok);
            let stale = etag(&backend, "k").await;
            match how {
                "delete" => assert_eq!(backend.delete("k").await.unwrap().confirmed, 1),
                "delete_many" => assert_eq!(backend.delete_many(&["k".to_string()]).await.unwrap().confirmed, 1),
                _ => assert_eq!(backend.delete_cas("k", &stale).await.unwrap(), Cas::Ok),
            }
            assert_eq!(
                backend.put_cas("k", b"second".to_vec(), None).await.unwrap(),
                Cas::Ok,
                "{case}"
            );
            assert_refused(&backend, "k", &stale, b"second", &case).await;
        }
    }
}

/// A version ahead of anything the clock would give is what a clock set back
/// after the write looks like; only what the delete recorded can help then,
/// and it has to be on disk to survive a reopen.
#[tokio::test]
async fn a_deleted_version_ahead_of_the_clock_is_not_reissued_after_a_reopen() {
    const AHEAD: u64 = 1 << 60;
    for engine in ENGINES {
        for how in ["delete", "delete_many", "delete_cas"] {
            let case = format!("{engine:?}/{how}");
            let dir = tempfile::tempdir().unwrap();
            write_old_format(dir.path(), engine, "k", b"first", AHEAD);
            {
                let backend = open(dir.path(), engine);
                match how {
                    "delete" => assert_eq!(backend.delete("k").await.unwrap().confirmed, 1),
                    "delete_many" => {
                        assert_eq!(backend.delete_many(&["k".to_string()]).await.unwrap().confirmed, 1)
                    }
                    _ => assert_eq!(backend.delete_cas("k", &AHEAD.to_string()).await.unwrap(), Cas::Ok),
                }
            }
            let backend = open(dir.path(), engine);
            assert_eq!(backend.put_cas("k", b"second".to_vec(), None).await.unwrap(), Cas::Ok);
            let recreated: u64 = etag(&backend, "k").await.parse().unwrap();
            assert!(recreated > AHEAD, "{case}: {recreated}");
            assert!(
                backend.list_prefix("").await.unwrap() == vec![("k".to_string(), 6)],
                "{case}: the driver's own record must not be listed as a key"
            );
        }
    }
}

#[tokio::test]
async fn an_atomic_batch_never_reissues_a_deleted_version() {
    let dir = tempfile::tempdir().unwrap();
    let backend = open(dir.path(), LocalEngine::Redb);
    assert_eq!(backend.put_cas("k", b"first".to_vec(), None).await.unwrap(), Cas::Ok);
    let stale = etag(&backend, "k").await;
    let atomic = backend.as_atomic().unwrap();
    let delete = BatchOp::delete("k".to_string());
    atomic.commit_batch(vec![delete]).await.unwrap();
    let create = BatchOp::put("k".to_string(), b"second".to_vec(), None);
    atomic.commit_batch(vec![create]).await.unwrap();
    assert_refused(&backend, "k", &stale, b"second", "commit_batch").await;
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_streamed_write_never_reissues_a_deleted_version() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let source = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(source.path(), b"second").unwrap();
        let backend = open(dir.path(), engine);
        assert_eq!(backend.put_cas("k", b"first".to_vec(), None).await.unwrap(), Cas::Ok);
        let stale = etag(&backend, "k").await;
        backend.delete("k").await.unwrap().ensure_complete().unwrap();
        backend.put_stream("k", source.path()).await.unwrap();
        assert_refused(&backend, "k", &stale, b"second", &format!("{engine:?}")).await;
    }
}

/// Data written before this format change keeps its bytes and its etag, and
/// that etag still works for the next conditional write and delete.
#[tokio::test]
async fn old_format_data_reads_back_and_its_etags_stay_valid() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        write_old_format(dir.path(), engine, "updated", b"old", 7);
        write_old_format(dir.path(), engine, "deleted", b"old", 3);
        let backend = open(dir.path(), engine);
        assert_eq!(
            backend.get("updated").await.unwrap(),
            (b"old".to_vec(), Some("7".to_string())),
            "{engine:?}"
        );
        assert_eq!(
            backend.put_cas("updated", b"new".to_vec(), Some("7")).await.unwrap(),
            Cas::Ok,
            "{engine:?}"
        );
        assert_refused(&backend, "updated", "7", b"new", &format!("{engine:?}")).await;
        assert_eq!(backend.delete_cas("deleted", "3").await.unwrap(), Cas::Ok, "{engine:?}");
    }
}

/// An older version deletes without recording what it deleted, so its etags
/// (and the history keys built from them) must be out of reach anyway.
#[tokio::test]
async fn a_key_deleted_by_an_older_version_does_not_get_its_etags_back() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        write_old_format(dir.path(), engine, "k", b"first", 1);
        delete_old_format(dir.path(), engine, "k");
        let backend = open(dir.path(), engine);
        assert_eq!(backend.put_cas("k", b"second".to_vec(), None).await.unwrap(), Cas::Ok);
        assert_refused(&backend, "k", "1", b"second", &format!("{engine:?}")).await;
    }
}

/// An older version may already have recreated the key, at a version the
/// deleted generation went through too. Counting on from there would walk
/// over that generation's etags and archived history one by one.
#[tokio::test]
async fn updating_a_key_an_older_version_recreated_skips_its_previous_etags() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        write_old_format(dir.path(), engine, "k", b"first", 3);
        delete_old_format(dir.path(), engine, "k");
        write_old_format(dir.path(), engine, "k", b"second", 2);
        let backend = open(dir.path(), engine);
        assert_eq!(
            backend.put_cas("k", b"updated".to_vec(), Some("2")).await.unwrap(),
            Cas::Ok
        );
        assert_refused(&backend, "k", "3", b"updated", &format!("{engine:?}")).await;
    }
}

#[tokio::test]
async fn restore_brings_back_the_generation_deleted_last() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path(), engine);
        let cipher = Cipher::derive("test passphrase", &[23u8; SALT_LEN]).unwrap();
        let users = Collection::new("users");
        for generation in [1u32, 2] {
            assert_eq!(
                users.put(&backend, &cipher, "a", &generation, None).await.unwrap(),
                Cas::Ok
            );
            users.delete(&backend, &cipher, "a").await.unwrap();
        }
        users.restore::<u32>(&backend, &cipher, "a").await.unwrap();
        let (restored, _) = users.get::<u32>(&backend, &cipher, "a").await.unwrap();
        assert_eq!(restored, Some(2), "{engine:?}");
    }
}

#[tokio::test]
async fn a_bulk_load_does_not_reissue_versions_deleted_from_that_database() {
    let dir = tempfile::tempdir().unwrap();
    let backend = RedbBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ));
    assert_eq!(backend.put_cas("k", b"first".to_vec(), None).await.unwrap(), Cas::Ok);
    let stale = etag(&backend, "k").await;
    backend.delete("k").await.unwrap().ensure_complete().unwrap();
    backend
        .bulk_load_fresh(vec![("k".to_string(), b"loaded".to_vec())])
        .await
        .unwrap();
    // Also covers version 1, which every bulk load used to stamp.
    assert_refused(&backend, "k", &stale, b"loaded", "stale").await;
    assert_refused(&backend, "k", "1", b"loaded", "first version").await;
}

fn counter(root: &Path, key: &str) -> PathBuf {
    root.join(format!("{key}.s3dbrev"))
}

fn set_modified(path: &Path, at: SystemTime) {
    let file = std::fs::File::options().write(true).open(path).unwrap();
    file.set_modified(at).unwrap();
}

/// The time that a clock an hour ahead of this one gives, and the version it stamps.
fn before_the_clock_was_set_back() -> (SystemTime, u64) {
    let then = SystemTime::now() + Duration::from_secs(3600);
    let version = then.duration_since(UNIX_EPOCH).unwrap().as_micros();
    (then, version.try_into().unwrap())
}

const FLOOR: &str = ".s3db-etag-floor";

/// It is one file for the whole bucket, so nothing could be created or deleted there.
#[tokio::test]
async fn a_damaged_floor_stops_neither_creates_nor_deletes() {
    for damage in ["", "garbage"] {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path(), LocalEngine::Files);
        for key in ["k", "other"] {
            assert_eq!(backend.put_cas(key, b"first".to_vec(), None).await.unwrap(), Cas::Ok);
        }
        let stale = etag(&backend, "k").await;
        assert_eq!(backend.delete_cas("k", &stale).await.unwrap(), Cas::Ok);
        std::fs::write(counter(dir.path(), FLOOR), damage).unwrap();

        assert_eq!(backend.delete("other").await.unwrap().confirmed, 1, "{damage:?}");
        std::fs::write(counter(dir.path(), FLOOR), damage).unwrap();
        assert_eq!(
            backend.put_cas("k", b"second".to_vec(), None).await.unwrap(),
            Cas::Ok,
            "{damage:?}"
        );
        assert_refused(&backend, "k", &stale, b"second", damage).await;
        // Made again, not worked out by every create from then on.
        let floor = std::fs::read_to_string(counter(dir.path(), FLOOR)).unwrap();
        assert!(floor.parse::<u64>().unwrap() >= stale.parse().unwrap(), "{floor}");
    }
}

/// What it was is gone, but not all that tells how high it can have been.
#[tokio::test]
async fn a_damaged_floor_is_made_again_above_the_versions_ahead_of_the_clock() {
    const AHEAD: u64 = 1 << 60;
    let (then, version) = before_the_clock_was_set_back();
    for (at_least, is_told_by_file) in [(AHEAD, false), (version, true)] {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path(), LocalEngine::Files);
        std::fs::write(counter(dir.path(), FLOOR), "garbage").unwrap();
        if is_told_by_file {
            set_modified(&counter(dir.path(), FLOOR), then);
        } else {
            std::fs::create_dir(dir.path().join("d")).unwrap();
            write_old_format(dir.path(), LocalEngine::Files, "d/k", b"there", AHEAD);
        }
        assert_eq!(backend.put_cas("k", b"new".to_vec(), None).await.unwrap(), Cas::Ok);
        let created: u64 = etag(&backend, "k").await.parse().unwrap();
        assert!(created > at_least, "{created}");
    }
}

/// Replaces what is at `k`, whose counter is lost or damaged, in one of the ways there are.
async fn replace_uncounted(backend: &LocalBackend, how: &str) {
    #[cfg(feature = "streaming")]
    if how == "put_stream" {
        let source = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(source.path(), b"new").unwrap();
        return backend.put_stream("k", source.path()).await.unwrap();
    }
    let current = backend.get("k").await.map(|(_, etag)| etag).unwrap_or_default();
    let expected = match how {
        "put_cas" => current,
        "delete_cas" => {
            let deleted = backend.delete_cas("k", &current.unwrap()).await.unwrap();
            assert_eq!(deleted, Cas::Ok);
            None
        }
        _ => {
            assert_eq!(backend.delete("k").await.unwrap().confirmed, 1);
            None
        }
    };
    let put = backend.put_cas("k", b"new".to_vec(), expected.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

/// Each with whether the counter is damaged, instead of lost.
fn ways_to_replace() -> Vec<(&'static str, bool)> {
    let mut ways = vec![
        ("put_cas", false),
        ("delete_cas", false),
        ("delete", false),
        ("delete", true),
    ];
    if cfg!(feature = "streaming") {
        ways.push(("put_stream", false));
    }
    ways
}

/// With the clock behind, versions are counted from the floor, which has to go up with
/// them: those of a key whose counter is lost would otherwise be counted again.
#[tokio::test]
async fn versions_counted_ahead_of_the_clock_are_not_counted_again() {
    const AHEAD: u64 = 1 << 60;
    for (how, is_damaged) in ways_to_replace() {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path(), LocalEngine::Files);
        write_old_format(dir.path(), LocalEngine::Files, "other", b"old", AHEAD);
        assert_eq!(backend.delete("other").await.unwrap().confirmed, 1);
        assert_eq!(backend.put_cas("k", b"first".to_vec(), None).await.unwrap(), Cas::Ok);
        let first = etag(&backend, "k").await;
        let put = backend.put_cas("k", b"second".to_vec(), Some(&first)).await;
        assert_eq!(put.unwrap(), Cas::Ok);
        let last: u64 = etag(&backend, "k").await.parse().unwrap();
        assert!(last > AHEAD);
        if is_damaged {
            std::fs::write(counter(dir.path(), "k"), "garbage").unwrap();
        } else {
            std::fs::remove_file(counter(dir.path(), "k")).unwrap();
        }
        replace_uncounted(&backend, how).await;
        let new: u64 = etag(&backend, "k").await.parse().unwrap();
        assert!(new > last, "{how}, damaged {is_damaged}: {new} after {last}");
    }
}

/// The time its body was written is as good as the version the clock gave it then.
#[tokio::test]
async fn a_lost_version_from_before_the_clock_was_set_back_is_not_reissued() {
    for (how, is_damaged) in ways_to_replace() {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path(), LocalEngine::Files);
        let (then, version) = before_the_clock_was_set_back();
        write_old_format(dir.path(), LocalEngine::Files, "k", b"first", version);
        set_modified(&dir.path().join("k"), then);
        if is_damaged {
            std::fs::write(counter(dir.path(), "k"), "garbage").unwrap();
        } else {
            std::fs::remove_file(counter(dir.path(), "k")).unwrap();
        }
        replace_uncounted(&backend, how).await;
        let new: u64 = etag(&backend, "k").await.parse().unwrap();
        assert!(new > version, "{how}, damaged {is_damaged}: {new} after {version}");
    }
}

/// What `If-Match` takes for any version, or for several, is to these engines an etag that
/// nothing has.
#[tokio::test]
async fn a_wildcard_matches_no_version() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path(), engine);
        assert_eq!(backend.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
        let current = etag(&backend, "k").await;
        for wildcard in ["*", "\"*\"", "", &format!("{current}, *"), &format!("{current},0")] {
            assert_refused(&backend, "k", wildcard, b"v", &format!("{engine:?}/{wildcard}")).await;
            assert_eq!(
                backend.put_cas("absent", b"v".to_vec(), Some(wildcard)).await.unwrap(),
                Cas::Conflict
            );
        }
    }
}
