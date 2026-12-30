//! Drives the `s3db-local-migrate` binary the way an operator would: as a
//! process, against a real `Files`-format directory on disk.
#![allow(deprecated)]

use s3db::{Backend, Cas, ErrorKind, FilesBackend, LocalEngine, LocalParams, RedbBackend};
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn files_backend(root: &std::path::Path) -> FilesBackend {
    FilesBackend::new(&LocalParams::new(
        root.to_string_lossy().to_string(),
        LocalEngine::Files,
    ))
}

fn redb_backend(root: &std::path::Path) -> RedbBackend {
    RedbBackend::new(&LocalParams::new(root.to_string_lossy().to_string(), LocalEngine::Redb))
}

struct Output {
    stdout: String,
    stderr: String,
    success: bool,
}

fn run(root: &std::path::Path, args: &[&str]) -> Output {
    let out = Command::new(env!("CARGO_BIN_EXE_s3db-local-migrate"))
        .arg(root)
        .args(args)
        .output()
        .expect("running s3db-local-migrate");
    Output {
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        success: out.status.success(),
    }
}

#[tokio::test]
async fn migrate_moves_every_key_and_reads_back_identical_on_redb() {
    let dir = tempfile::tempdir().unwrap();
    let files = files_backend(dir.path());
    assert_eq!(files.put_cas("a", b"one".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!(files.put_cas("nested/b", b"two".to_vec(), None).await.unwrap(), Cas::Ok);

    let out = run(dir.path(), &[]);

    assert!(out.success, "{}", out.stdout);
    assert!(out.stdout.contains("migrated and verified 2 key(s)"), "{}", out.stdout);

    let redb = redb_backend(dir.path());
    assert_eq!(redb.get("a").await.unwrap().0, b"one");
    assert_eq!(redb.get("nested/b").await.unwrap().0, b"two");

    // The old per-key files are left in place, not deleted by the tool, but
    // reading them as the bucket would now miss whatever `redb` writes.
    assert_eq!(std::fs::read(dir.path().join("a")).unwrap(), b"one");
    files.get("a").await.unwrap_err();
}

/// Tombstones, archived history and update records all store etags, so a
/// migrated key has to keep the one it had, and one deleted before the
/// migration must not become valid again after it.
#[tokio::test]
async fn migrate_keeps_etags_and_never_reissues_a_deleted_one() {
    // Ahead of the clock, so only the floor carried over from `files` can
    // keep the deleted version from coming back.
    const AHEAD: u64 = 1 << 60;
    let dir = tempfile::tempdir().unwrap();
    let files = files_backend(dir.path());
    assert_eq!(files.put_cas("kept", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
    let first = files.get("kept").await.unwrap().1.unwrap();
    assert_eq!(
        files.put_cas("kept", b"v2".to_vec(), Some(&first)).await.unwrap(),
        Cas::Ok
    );
    let current = files.get("kept").await.unwrap().1.unwrap();
    std::fs::write(dir.path().join("gone"), b"old").unwrap();
    std::fs::write(dir.path().join("gone.s3dbrev"), AHEAD.to_string()).unwrap();
    files.delete("gone").await.unwrap().ensure_complete().unwrap();

    let out = run(dir.path(), &[]);

    assert!(out.success, "{}", out.stdout);
    let redb = redb_backend(dir.path());
    assert_eq!(redb.get("kept").await.unwrap(), (b"v2".to_vec(), Some(current.clone())));
    assert_eq!(
        redb.put_cas("kept", b"v3".to_vec(), Some(&current)).await.unwrap(),
        Cas::Ok
    );
    assert_eq!(redb.put_cas("gone", b"new".to_vec(), None).await.unwrap(), Cas::Ok);
    let recreated: u64 = redb.get("gone").await.unwrap().1.unwrap().parse().unwrap();
    assert!(recreated > AHEAD, "{recreated}");
}

/// It has a version, but not one that `redb` could go on from.
#[tokio::test]
async fn migrate_numbers_an_object_that_lost_its_counter() {
    let dir = tempfile::tempdir().unwrap();
    let files = files_backend(dir.path());
    assert_eq!(files.put_cas("a", b"one".to_vec(), None).await.unwrap(), Cas::Ok);
    std::fs::remove_file(dir.path().join("a.s3dbrev")).unwrap();
    assert_eq!(files.put_cas("b", b"two".to_vec(), None).await.unwrap(), Cas::Ok);

    let out = run(dir.path(), &[]);

    assert!(out.success, "{}", out.stdout);
    let (body, etag) = redb_backend(dir.path()).get("a").await.unwrap();
    assert_eq!(body, b"one");
    etag.unwrap().parse::<u64>().unwrap();
}

#[tokio::test]
async fn dry_run_reports_the_count_but_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let files = files_backend(dir.path());
    assert_eq!(files.put_cas("a", b"one".to_vec(), None).await.unwrap(), Cas::Ok);

    let out = run(dir.path(), &["--dry-run"]);

    assert!(out.success, "{}", out.stdout);
    assert!(out.stdout.contains("dry run"), "{}", out.stdout);
    assert!(
        !dir.path().join("s3db.redb").exists(),
        "a dry run must never create s3db.redb"
    );
}

#[tokio::test]
async fn an_empty_bucket_has_nothing_to_migrate() {
    let dir = tempfile::tempdir().unwrap();

    let out = run(dir.path(), &[]);

    assert!(out.success, "{}", out.stdout);
    assert!(out.stdout.contains("nothing to migrate"), "{}", out.stdout);
    assert!(!dir.path().join("s3db.redb").exists());
}

/// A `files` directory can hold things that were never keys: the temporary
/// file of a write that crashed, or an `s3db.redb` opened there once.
#[tokio::test]
async fn migrate_loads_only_keys() {
    let dir = tempfile::tempdir().unwrap();
    let files = files_backend(dir.path());
    assert_eq!(files.put_cas("nested/a", b"one".to_vec(), None).await.unwrap(), Cas::Ok);
    std::fs::write(dir.path().join(".s3db-tmp-Ab12Cd"), b"half a write").unwrap();
    std::fs::write(dir.path().join("nested/.s3db-tmp-Ef34Gh"), b"another").unwrap();
    std::fs::write(dir.path().join("s3db.redb"), b"").unwrap();

    let dry = run(dir.path(), &["--dry-run"]);
    assert!(dry.stdout.contains("would migrate 1 key(s)"), "{}", dry.stdout);
    let out = run(dir.path(), &[]);
    assert!(out.success, "{}", out.stdout);

    let keys: Vec<String> = redb_backend(dir.path())
        .list_prefix("")
        .await
        .unwrap()
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    assert_eq!(keys, ["nested/a"]);
}

/// Whoever can write to the directory chooses the names, and a terminal would
/// obey what they spell, on either stream.
#[tokio::test]
async fn migrate_prints_names_escaped() {
    let dir = tempfile::tempdir().unwrap();
    let hostile = "x\u{1b}[2J\u{9b}31m\u{202e}\nINJECTED";
    // Listed, and so reported as left out, only when it carries a counter.
    std::fs::write(dir.path().join(format!(".s3db-tmp-{hostile}")), b"half").unwrap();
    std::fs::write(dir.path().join(format!(".s3db-tmp-{hostile}.s3dbrev")), b"1").unwrap();
    let files = files_backend(dir.path());
    assert_eq!(files.put_cas("a", b"one".to_vec(), None).await.unwrap(), Cas::Ok);
    let raw = |c: char| (c.is_control() && c != '\n') || c == '\u{202e}';
    let forged = |text: &str| text.lines().any(|line| line.starts_with("INJECTED"));

    let out = run(dir.path(), &["--dry-run"]);
    assert!(out.success, "{}", out.stderr);
    assert!(!out.stdout.contains(raw) && !forged(&out.stdout), "{:?}", out.stdout);
    assert!(out.stdout.contains("\\u{202e}"), "{:?}", out.stdout);

    // A key that can't be read ends the run with its name in the error.
    assert_eq!(files.put_cas(hostile, b"two".to_vec(), None).await.unwrap(), Cas::Ok);
    std::fs::write(dir.path().join(format!("{hostile}.s3dbrev")), b"garbage").unwrap();
    let out = run(dir.path(), &[]);
    assert!(!out.success, "{}", out.stdout);
    assert!(!out.stderr.contains(raw) && !forged(&out.stderr), "{:?}", out.stderr);
    assert!(out.stderr.contains("\\u{202e}"), "{:?}", out.stderr);
}

/// It said that all was well, and the migration then stopped at the first of them.
#[tokio::test]
async fn both_runs_name_every_key_that_cannot_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let files = files_backend(dir.path());
    for key in ["a", "nested/b", "nested/c"] {
        assert_eq!(files.put_cas(key, b"one".to_vec(), None).await.unwrap(), Cas::Ok);
    }
    for key in ["a", "nested/c"] {
        std::fs::write(dir.path().join(format!("{key}.s3dbrev")), b"garbage").unwrap();
    }
    for args in [&["--dry-run"][..], &[]] {
        let out = run(dir.path(), args);
        assert!(!out.success, "{args:?}: {}", out.stdout);
        for key in ["reading a:", "reading nested/c:", "2 of 3 key(s)"] {
            assert!(out.stderr.contains(key), "{args:?}: {key}: {}", out.stderr);
        }
        assert!(!out.stderr.contains("nested/b"), "{args:?}: {}", out.stderr);
        assert!(!dir.path().join("s3db.redb").exists());
    }
}

/// Neither is known any more, and the clock may have been set back since.
#[tokio::test]
async fn migrate_goes_on_above_the_versions_that_were_lost() {
    let dir = tempfile::tempdir().unwrap();
    let files = files_backend(dir.path());
    assert_eq!(files.put_cas("a", b"one".to_vec(), None).await.unwrap(), Cas::Ok);
    std::fs::remove_file(dir.path().join("a.s3dbrev")).unwrap();
    assert_eq!(files.put_cas("b", b"two".to_vec(), None).await.unwrap(), Cas::Ok);
    files.delete("b").await.unwrap().ensure_complete().unwrap();
    let hour = Duration::from_secs(3600);
    let floor = dir.path().join(".s3db-etag-floor.s3dbrev");
    std::fs::write(&floor, b"garbage").unwrap();
    for (path, then) in [(dir.path().join("a"), hour), (floor, hour * 2)] {
        let file = std::fs::File::options().write(true).open(path).unwrap();
        file.set_modified(SystemTime::now() + then).unwrap();
    }

    let dry = run(dir.path(), &["--dry-run"]);
    assert!(dry.success, "{}", dry.stderr);
    let out = run(dir.path(), &[]);
    assert!(out.success, "{}", out.stderr);

    let redb = redb_backend(dir.path());
    assert_eq!(redb.put_cas("b", b"new".to_vec(), None).await.unwrap(), Cas::Ok);
    for (key, then) in [("a", hour), ("b", hour * 2)] {
        let version: u64 = redb.get(key).await.unwrap().1.unwrap().parse().unwrap();
        let ahead = SystemTime::now() + then - Duration::from_secs(60);
        let ahead = ahead.duration_since(UNIX_EPOCH).unwrap().as_micros();
        assert!(u128::from(version) > ahead, "{key}: {version}");
    }
}

/// It held two copies of the bucket, and is the only way off the `files` engine for a
/// bucket of any size. The limit is on the memory the process may allocate, well above
/// what one object and the database's cache take, and well below two copies.
#[tokio::test]
async fn migrate_takes_less_memory_than_the_bucket() {
    const OBJECTS: usize = 80;
    // Just under a power of two, the size of page `redb` gives a value.
    const SIZE: usize = 4 * 1024 * 1024 - 4096;
    const LIMIT_KIB: usize = 256 * 1024;
    // Under the build directory: `/tmp` is memory on some machines.
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let files = files_backend(dir.path());
    for index in 0..OBJECTS {
        let body = vec![index as u8; SIZE];
        assert_eq!(files.put_cas(&format!("k/{index}"), body, None).await.unwrap(), Cas::Ok);
    }

    let out = Command::new("sh")
        .arg("-c")
        .arg(format!("ulimit -d {LIMIT_KIB} && exec \"$0\" \"$1\""))
        .arg(env!("CARGO_BIN_EXE_s3db-local-migrate"))
        .arg(dir.path())
        // Both grow with the machine's cores.
        .env("TOKIO_WORKER_THREADS", "2")
        .env("MALLOC_ARENA_MAX", "2")
        .output()
        .expect("running s3db-local-migrate");

    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{:?}: {stderr}", out.status);
    let redb = redb_backend(dir.path());
    assert_eq!(redb.list_prefix("").await.unwrap().len(), OBJECTS);
    let last = redb.get(&format!("k/{}", OBJECTS - 1)).await.unwrap().0;
    assert!(last == vec![(OBJECTS - 1) as u8; SIZE]);
}

/// An object that can't be read once others are already in the transaction, as an
/// interrupted run leaves it: nothing is committed, and the next run starts over.
#[tokio::test]
async fn a_migration_that_stops_halfway_commits_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let files = files_backend(dir.path());
    for key in ["a", "b"] {
        assert_eq!(files.put_cas(key, b"one".to_vec(), None).await.unwrap(), Cas::Ok);
    }
    let counter = std::fs::read(dir.path().join("b.s3dbrev")).unwrap();
    std::fs::write(dir.path().join("b.s3dbrev"), b"garbage").unwrap();
    let keys = || vec!["a".to_string(), "b".to_string()];

    redb_backend(dir.path()).migrate_files(keys()).await.unwrap_err();

    assert_eq!(files.get("a").await.unwrap().0, b"one");
    redb_backend(dir.path()).get("a").await.unwrap_err();
    std::fs::write(dir.path().join("b.s3dbrev"), counter).unwrap();
    assert_eq!(redb_backend(dir.path()).migrate_files(keys()).await.unwrap(), 2);
    let error = redb_backend(dir.path()).migrate_files(keys()).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
}

/// The listing has names that no object can be read under: a link to nothing, a link to
/// a directory. Each was stored as an empty object and reported as verified, with what was
/// behind it left out. So was a name that isn't UTF-8, listed under another spelling.
#[tokio::test]
async fn a_listed_name_with_no_object_stops_the_migration() {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::symlink;

    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("inner"), b"kept elsewhere").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let files = files_backend(dir.path());
    assert_eq!(files.put_cas("a", b"one".to_vec(), None).await.unwrap(), Cas::Ok);
    symlink("nowhere", dir.path().join("dangling")).unwrap();
    symlink(outside.path(), dir.path().join("linked")).unwrap();
    let latin = dir.path().join(std::ffi::OsStr::from_bytes(b"latin-\xe9"));
    std::fs::write(&latin, b"two").unwrap();

    for args in [&["--dry-run"][..], &[]] {
        let out = run(dir.path(), args);
        assert!(!out.success, "{args:?}: {}", out.stdout);
        assert!(out.stderr.contains(r"latin-\xE9"), "{args:?}: {}", out.stderr);
        assert!(!dir.path().join("s3db.redb").exists());
    }
    std::fs::remove_file(latin).unwrap();
    for args in [&["--dry-run"][..], &[]] {
        let out = run(dir.path(), args);
        assert!(!out.success, "{args:?}: {}", out.stdout);
        for key in ["reading dangling:", "reading linked:", "2 of 3 key(s)"] {
            assert!(out.stderr.contains(key), "{args:?}: {key}: {}", out.stderr);
        }
        assert!(!dir.path().join("s3db.redb").exists());
    }
    let keys = vec!["a".to_string(), "dangling".to_string()];
    redb_backend(dir.path()).migrate_files(keys).await.unwrap_err();
    redb_backend(dir.path()).get("a").await.unwrap_err();
}
