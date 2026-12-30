//! How the `files` engine maps keys to paths: what may be a key, what is only
//! its own bookkeeping, and that a listing means the same as on the engines
//! that have a flat namespace. Old data is written straight to disk, the way
//! releases that accepted every name left it.
#![allow(deprecated)]

use s3db::{Backend, Cas, ErrorKind, LocalBackend, LocalEngine, LocalParams, RetryBackend};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn open(root: &Path, engine: LocalEngine) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(root.to_string_lossy().into_owned(), engine))
}

fn files(root: &Path) -> LocalBackend {
    open(root, LocalEngine::Files)
}

async fn create(backend: &dyn Backend, key: &str, body: &[u8]) {
    let created = backend.put_cas(key, body.to_vec(), None).await.unwrap();
    assert_eq!(created, Cas::Ok, "{key}");
}

async fn keys(backend: &dyn Backend, prefix: &str) -> Vec<String> {
    let listed = backend.list_prefix(prefix).await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

/// `key` as any release leaves it on disk: a body and its counter.
fn write_raw(root: &Path, key: &str, body: &[u8], version: &str) {
    let path = root.join(key);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, body).unwrap();
    std::fs::write(root.join(format!("{key}.s3dbrev")), version).unwrap();
}

fn entries_on_disk(dir: &Path) -> usize {
    let entries = std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().path());
    entries
        .map(|path| 1 + if path.is_dir() { entries_on_disk(&path) } else { 0 })
        .sum()
}

#[tokio::test]
async fn a_key_cannot_take_the_place_of_the_engines_own_files() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    create(&backend, "repos/foo", b"data").await;
    // Leaves a floor behind, so that its name is taken as well.
    create(&backend, "gone", b"data").await;
    backend.delete("gone").await.unwrap().ensure_complete().unwrap();
    let before = backend.get("repos/foo").await.unwrap();

    for key in [
        "repos/foo.s3dbrev",
        "repos/foo.s3dblock",
        "repos/bar.s3dbrev/nested",
        "repos/.s3db-tmp-abc",
        ".s3db-etag-floor",
        ".s3db-etag-floor.s3dbrev",
        "",
    ] {
        assert!(backend.put_cas(key, b"9".to_vec(), None).await.is_err(), "{key}");
    }
    // Deleting a name that is no key is as harmless as deleting a missing one.
    backend
        .delete("repos/foo.s3dbrev")
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    backend
        .delete(".s3db-etag-floor")
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();

    assert_eq!(backend.get("repos/foo").await.unwrap(), before);
    assert_eq!(backend.get("repos/foo.s3dbrev").await.unwrap(), (Vec::new(), None));
    assert!(backend.get_range("repos/foo.s3dbrev", 0, 1).await.is_err());
    assert!(dir.path().join(".s3db-etag-floor.s3dbrev").exists());
    assert_eq!(keys(&backend, "").await, ["repos/foo"]);
}

#[tokio::test]
async fn two_spellings_of_one_path_are_not_two_keys() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    create(&backend, "a/b", b"data").await;
    let before = backend.get("a/b").await.unwrap();

    for key in ["a//b", "a/./b", "./a/b", "a/b/"] {
        assert!(backend.put_cas(key, b"other".to_vec(), None).await.is_err(), "{key}");
        assert!(backend.delete(key).await.is_err(), "{key}");
        assert_eq!(backend.get("a/b").await.unwrap(), before, "{key}");
    }
    assert!(backend.put_cas("new//key", b"other".to_vec(), None).await.is_err());
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_streamed_write_follows_the_same_key_rules() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    create(&backend, "a/b", b"data").await;
    let before = backend.get("a/b").await.unwrap();
    let source = tempfile::NamedTempFile::new().unwrap();
    let dest = tempfile::NamedTempFile::new().unwrap();

    for key in ["a//b", "a/b.s3dbrev", "a/b.s3dblock"] {
        assert!(backend.put_stream(key, source.path()).await.is_err(), "{key}");
    }
    assert!(backend.get_stream("a/b.s3dbrev", dest.path()).await.is_err());
    assert_eq!(backend.get("a/b").await.unwrap(), before);
}

/// Keys only an older release would have accepted: the data has to stay
/// readable, updatable and visible to `s3db-local-migrate`, which lists it.
#[tokio::test]
async fn data_already_stored_under_a_refused_key_stays_reachable() {
    let dir = tempfile::tempdir().unwrap();
    write_raw(dir.path(), "x/odd.s3dblock", b"one", "7");
    write_raw(dir.path(), "x/.s3db-tmp-mine", b"two", "8");
    write_raw(dir.path(), "x/plain", b"three", "9");
    let backend = files(dir.path());

    let stored = [
        ("x/odd.s3dblock", "one", "7"),
        ("x/.s3db-tmp-mine", "two", "8"),
        ("x//plain", "three", "9"),
        ("x/./plain", "three", "9"),
    ];
    for (key, body, etag) in stored {
        let read = backend.get(key).await.unwrap();
        assert_eq!(read, (body.into(), Some(etag.to_string())), "{key}");
        assert_eq!(backend.get_range(key, 0, 2).await.unwrap(), &body.as_bytes()[..2]);
    }
    assert_eq!(
        keys(&backend, "x/").await,
        ["x/.s3db-tmp-mine", "x/odd.s3dblock", "x/plain"]
    );

    let updated = backend
        .put_cas("x/odd.s3dblock", b"new".to_vec(), Some("7"))
        .await
        .unwrap();
    assert_eq!(updated, Cas::Ok);
    assert_eq!(backend.get("x/odd.s3dblock").await.unwrap().0, b"new");
    backend
        .delete("x/odd.s3dblock")
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    assert_eq!(keys(&backend, "x/").await, ["x/.s3db-tmp-mine", "x/plain"]);
}

#[tokio::test]
async fn a_temp_file_left_by_a_crash_is_not_a_key() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    create(&backend, "users/a", b"x").await;
    std::fs::write(dir.path().join("users/.s3db-tmp-AbC123"), b"half").unwrap();

    assert_eq!(keys(&backend, "users/").await, ["users/a"]);
    assert_eq!(keys(&backend, "users/.s3db-tmp-AbC123").await, [""; 0]);
}

/// A crash inside a delete removes the body and leaves the counter.
#[tokio::test]
async fn a_counter_without_a_body_does_not_block_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    // Ahead of the clock, so only the counter itself can keep it from being
    // issued again.
    const AHEAD: u64 = 1 << 60;
    write_raw(dir.path(), "k", b"old", &AHEAD.to_string());
    std::fs::remove_file(dir.path().join("k")).unwrap();
    assert_eq!(backend.get("k").await.unwrap(), (Vec::new(), None));

    let stale = AHEAD.to_string();
    let updated = backend.put_cas("k", b"x".to_vec(), Some(&stale)).await.unwrap();
    assert_eq!(updated, Cas::Conflict, "there is nothing at that version any more");
    create(&backend, "k", b"new").await;

    let (body, etag) = backend.get("k").await.unwrap();
    assert_eq!(body, b"new");
    assert!(etag.unwrap().parse::<u64>().unwrap() > AHEAD);
}

#[tokio::test]
async fn probing_for_missing_keys_leaves_nothing_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    for i in 0..5 {
        let key = format!("probe/{i}/x.json");
        assert_eq!(backend.get(&key).await.unwrap(), (Vec::new(), None));
        assert!(backend.get_range(&key, 0, 1).await.is_err());
        assert_eq!(backend.delete(&key).await.unwrap().confirmed, 1);
        assert_eq!(backend.delete_cas(&key, "1").await.unwrap(), Cas::Conflict);
    }
    assert_eq!(entries_on_disk(dir.path()), 0);
}

/// A bucket copied without its lock files.
#[tokio::test]
async fn a_body_without_a_lock_file_still_reads() {
    let dir = tempfile::tempdir().unwrap();
    write_raw(dir.path(), "a/b", b"data", "3");
    let backend = files(dir.path());
    assert_eq!(
        backend.get("a/b").await.unwrap(),
        (b"data".to_vec(), Some("3".to_string()))
    );
    assert_eq!(backend.delete_cas("a/b", "3").await.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn a_prefix_selects_the_same_keys_in_the_same_order_on_both_engines() {
    let stored = ["work/10/a", "work/1/b", "work/1/a", "work-1", "x/.dot/a", "x/a"];
    let (files_dir, redb_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let files = files(files_dir.path());
    let redb = open(redb_dir.path(), LocalEngine::Redb);
    for key in stored {
        create(&files, key, b"x").await;
        create(&redb, key, b"x").await;
    }
    for prefix in [
        "",
        "w",
        "work",
        "work/",
        "work/1",
        "work/1/",
        "work/1/a",
        "work/1/a/",
        "x/.",
        "x/.d",
        "x//",
        "nope",
        "nope/a",
    ] {
        assert_eq!(keys(&files, prefix).await, keys(&redb, prefix).await, "{prefix:?}");
    }
    assert_eq!(keys(&files, "work/1").await, ["work/1/a", "work/1/b", "work/10/a"]);
}

/// Joined onto the root, `dir/./b` is the file of `dir/b`: a listing under such a
/// prefix gave that file back under a key nobody had stored.
#[tokio::test]
async fn a_listing_gives_no_key_that_is_only_another_spelling_of_a_stored_one() {
    let (files_dir, redb_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let files = files(files_dir.path());
    let redb = open(redb_dir.path(), LocalEngine::Redb);
    for key in ["dir/b", "dir/sub/c"] {
        create(&files, key, b"x").await;
        create(&redb, key, b"x").await;
    }
    for prefix in [
        "./",
        "./dir/",
        "./dir/b",
        "dir/./",
        "dir/./b",
        "dir/./sub/",
        "dir/sub/./c",
        "dir//",
        "dir//b",
        "dir/sub//c",
        "dir/b/",
        "dir/b/.",
        "dir/.",
    ] {
        for limit in [1, usize::MAX] {
            assert_eq!(
                files.list_page(prefix, None, limit).await.unwrap(),
                redb.list_page(prefix, None, limit).await.unwrap(),
                "{prefix:?}, limit {limit}"
            );
        }
        assert_eq!(keys(&files, prefix).await, keys(&redb, prefix).await, "{prefix:?}");
        assert!(!s3db::object_exists(&files, prefix).await.unwrap(), "{prefix:?}");
    }
}

/// Before the bound this aborted the whole process instead of failing.
#[tokio::test]
async fn a_range_past_the_end_fails_before_allocating_it() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    create(&backend, "k", b"short").await;
    assert!(backend.get_range("k", 0, 1 << 60).await.is_err());
    assert!(backend.get_range("k", 1, u64::MAX).await.is_err());
    assert_eq!(backend.get_range("k", 5, 0).await.unwrap(), b"");
}

/// The body can't be removed, so the key is still there and says so.
#[tokio::test]
async fn a_delete_that_fails_is_not_confirmed() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    create(&backend, "d/k", b"data").await;
    // A directory in the body's place fails `remove_file` even for root.
    std::fs::remove_file(dir.path().join("d/k")).unwrap();
    std::fs::create_dir(dir.path().join("d/k")).unwrap();

    let outcome = backend.delete("d/k").await.unwrap();
    assert_eq!((outcome.attempted, outcome.confirmed), (1, 0));
}

/// No retry can make a key valid, so the resilience stack must see these
/// errors as the caller's mistake and not as a sign that storage is failing.
#[tokio::test]
async fn a_refused_key_is_not_retried() {
    let dir = tempfile::tempdir().unwrap();
    // A backoff no test could sit through: any retry runs into the timeout.
    let hour = Duration::from_secs(3600);
    let backend = RetryBackend::new(Arc::new(files(dir.path())), 8, hour);
    let refused = async {
        for key in ["../out", "/abs", "a//b", "a.s3dbrev"] {
            assert!(backend.put_cas(key, b"x".to_vec(), None).await.is_err(), "{key}");
        }
        assert!(backend.get("../out").await.is_err());
        assert!(backend.delete("a//b").await.is_err());
        assert!(backend.list_prefix("../").await.is_err());
    };
    tokio::time::timeout(Duration::from_secs(30), refused)
        .await
        .expect("a refused key was retried");
}

/// Directory order isn't key order (`a.json` sorts before what is in `a/`), so
/// a page has to be the same slice the flat namespaces cut, wherever it starts.
#[tokio::test]
async fn a_page_is_the_same_on_both_engines() {
    let stored = [
        "a.json",
        "a/x",
        "a/y/z",
        "a/y0",
        "a0",
        "b/1",
        "work-1",
        "work/1/a",
        "work/10/a",
    ];
    let (files_dir, redb_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let files = files(files_dir.path());
    let redb = open(redb_dir.path(), LocalEngine::Redb);
    for key in stored {
        create(&files, key, b"xy").await;
        create(&redb, key, b"xy").await;
    }
    // Data of an older release under a reserved name, and a deleted key, whose
    // lock file and directory stay behind.
    write_raw(files_dir.path(), "a/y/old.s3dblock", b"xy", "7");
    create(&redb, "a/y/old.s3dblock", b"xy").await;
    create(&files, "a/gone/k", b"xy").await;
    files.delete("a/gone/k").await.unwrap().ensure_complete().unwrap();

    let cursors = [
        "",
        "0",
        "a",
        "a.json",
        "a/",
        "a/x",
        "a/y",
        "a/y/",
        "a/y/z",
        "a/y0",
        "a/zz",
        "a0",
        "work/1",
        "work/1/a",
        "work/10/a",
        "zz",
    ];
    for prefix in ["", "a", "a/", "a/y", "a/y/", "work/1", "work/1/", "nope/"] {
        for after in std::iter::once(None).chain(cursors.map(Some)) {
            for limit in [0, 1, 2, 3, 100, usize::MAX] {
                assert_eq!(
                    files.list_page(prefix, after, limit).await.unwrap(),
                    redb.list_page(prefix, after, limit).await.unwrap(),
                    "prefix {prefix:?}, after {after:?}, limit {limit}"
                );
            }
        }
    }
}

/// A directory nobody may read shows whether a page went into it.
#[tokio::test]
async fn a_page_reads_neither_what_its_cursor_passed_nor_what_follows_it() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    for key in ["a/1", "b/1", "b/2", "b/3", "c/1"] {
        create(&backend, key, b"x").await;
    }
    let set_mode = |name: &str, mode: u32| {
        std::fs::set_permissions(dir.path().join(name), std::fs::Permissions::from_mode(mode)).unwrap();
    };
    set_mode("a", 0o000);
    set_mode("c", 0o000);
    // Root reads it anyway, and then nothing here can be observed.
    let enforced = std::fs::read_dir(dir.path().join("a")).is_err();
    let page = backend.list_page("", Some("a0"), 1).await;
    set_mode("a", 0o700);
    set_mode("c", 0o700);

    if enforced {
        let page = page.unwrap();
        assert_eq!(page.entries, [("b/1".to_string(), 1)]);
        assert_eq!(page.next_after.as_deref(), Some("b/1"));
    }
}

/// A backslash is part of a name and no separator,
/// and rewriting it listed a key that doesn't exist, out of order.
#[tokio::test]
async fn a_backslash_in_a_key_is_listed_as_written() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    create(&backend, r"a\b", b"x").await;
    assert_eq!(keys(&backend, "").await, [r"a\b"]);
}

/// Asked again, it would never go through: nothing removes the directory.
#[tokio::test]
async fn a_write_where_other_keys_have_their_directory_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    create(&backend, "repos/foo/config", b"data").await;

    let error = backend.put_cas("repos/foo", b"9".to_vec(), None).await.unwrap_err();

    assert!(s3db::backend::is_permanent(&error), "{error:#}");
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused);
    assert_eq!(backend.get("repos/foo").await.unwrap(), (Vec::new(), None));
    assert_eq!(backend.get("repos/foo/config").await.unwrap().0, b"data");
    assert_eq!(keys(&backend, "").await, ["repos/foo/config"]);
}

/// Nor would this one while the file is there, so it is no failure of the store.
#[tokio::test]
async fn a_write_below_another_key_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    create(&backend, "repos/foo", b"data").await;

    for key in ["repos/foo/config", "repos/foo/deep/config"] {
        let error = backend.put_cas(key, b"9".to_vec(), None).await.unwrap_err();

        assert!(s3db::backend::is_permanent(&error), "{error:#}");
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused);
        assert_eq!(backend.get(key).await.unwrap(), (Vec::new(), None));
    }
    assert_eq!(keys(&backend, "").await, ["repos/foo"]);
    assert_eq!(backend.delete("repos/foo").await.unwrap().confirmed, 1);
    create(&backend, "repos/foo/config", b"9").await;
}

/// Shown under the name of another key, what was done by the listing was done to that one, or to none.
#[tokio::test]
async fn a_file_whose_name_is_not_utf_8_ends_a_listing() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let dir = tempfile::tempdir().unwrap();
    let path = |name: &[u8]| dir.path().join(OsStr::from_bytes(name));
    let backend = files(dir.path());
    // The first one is what `b\xff.json` would be shown as.
    for key in ["b\u{fffd}.json", "a/1.json", "c/1.json"] {
        create(&backend, key, b"kept").await;
    }
    std::fs::create_dir(path(b"d\xff")).unwrap();
    // What the engine keeps for itself is no object under any name.
    for name in [&b"e\xff.s3dbrev"[..], b"e\xff.s3dblock", b".s3db-tmp-\xff"] {
        std::fs::write(path(name), b"1").unwrap();
    }
    let real = ["a/1.json", "b\u{fffd}.json", "c/1.json"];
    assert_eq!(keys(&backend, "").await, real);

    for stray in [&b"b\xff.json"[..], b"d\xff/1.json"] {
        std::fs::write(path(stray), b"stray").unwrap();
        for prefix in ["", &real[1][..1], "d"] {
            if stray[0] == b'd' && prefix == "b" || stray[0] == b'b' && prefix == "d" {
                assert!(keys(&backend, prefix).await.len() < 2);
                continue;
            }
            let error = backend.list_prefix(prefix).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
            assert!(s3db::backend::is_permanent(&error), "{error:#}");
            assert!(format!("{error:#}").contains(r"\xFF"), "{error:#}");
            s3db::delete_prefix(&backend, prefix).await.unwrap_err();
        }
        // It isn't under these, or comes after the page.
        assert_eq!(keys(&backend, "a/").await, real[..1]);
        assert_eq!(keys(&backend, "b\u{fffd}").await, real[1..2]);
        assert_eq!(backend.list_page("", None, 1).await.unwrap().entries.len(), 1);
        assert_eq!(backend.get(real[1]).await.unwrap().0, b"kept");
        std::fs::remove_file(path(stray)).unwrap();
    }
    assert_eq!(keys(&backend, "").await, real);
}
