//! Several processes on one `redb` bucket: a git hook beside the server that
//! started it. Each peer is this same test binary, run again as
//! [`peer_process`].

use s3db::{Backend, Cas, LocalBackend, LocalEngine, LocalParams};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::Duration;

const ROOT_VAR: &str = "S3DB_TEST_PEER_ROOT";
const ROLE_VAR: &str = "S3DB_TEST_PEER_ROLE";
const INCREMENTS: u64 = 40;

fn bucket(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

async fn increment(backend: &LocalBackend) {
    loop {
        let (body, etag) = backend.get("counter").await.unwrap();
        let current: u64 = String::from_utf8(body).unwrap().parse().unwrap_or(0);
        let next = (current + 1).to_string().into_bytes();
        if backend.put_cas("counter", next, etag.as_deref()).await.unwrap() == Cas::Ok {
            return;
        }
    }
}

async fn counter(backend: &LocalBackend) -> String {
    String::from_utf8(backend.get("counter").await.unwrap().0).unwrap()
}

#[tokio::test]
#[ignore = "the other process of the tests below, not a test"]
async fn peer_process() {
    let Ok(root) = std::env::var(ROOT_VAR) else { return };
    let backend = bucket(Path::new(&root));
    match std::env::var(ROLE_VAR).unwrap().as_str() {
        "increment" => {
            for _ in 0..INCREMENTS {
                increment(&backend).await;
            }
        }
        "hold" => {
            increment(&backend).await;
            println!("\nholding");
            std::io::stdout().flush().unwrap();
            std::io::stdin().read_line(&mut String::new()).unwrap();
        }
        "write until killed" => {
            println!("\nholding");
            std::io::stdout().flush().unwrap();
            loop {
                increment(&backend).await;
            }
        }
        role => panic!("unknown role {role}"),
    }
}

fn peer(root: &Path, role: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "peer_process", "--ignored", "--nocapture"])
        .env(ROOT_VAR, root)
        .env(ROLE_VAR, role)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    command
}

struct Peer {
    child: Child,
    stdin: ChildStdin,
    /// Kept open: the test harness in the peer fails if it can't print.
    _stdout: BufReader<ChildStdout>,
}

/// A peer that has written to the bucket and keeps it open until its stdin
/// is written to or it is killed.
fn holding_peer(root: &Path) -> Peer {
    running_peer(root, "hold")
}

fn running_peer(root: &Path, role: &str) -> Peer {
    let mut child = peer(root, role).spawn().unwrap();
    let stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    assert!(
        stdout.by_ref().lines().any(|line| line.unwrap() == "holding"),
        "the peer couldn't open the bucket"
    );
    Peer {
        child,
        stdin,
        _stdout: stdout,
    }
}

#[tokio::test]
async fn another_process_reads_and_writes_a_bucket_this_one_holds_open() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    increment(&backend).await;

    let mut peer = holding_peer(dir.path());
    assert_eq!(counter(&backend).await, "2", "the peer's write is visible here");
    increment(&backend).await;
    peer.stdin.write_all(b"\n").unwrap();
    assert!(peer.child.wait().unwrap().success());
    increment(&backend).await;
    assert_eq!(counter(&backend).await, "4");
}

#[tokio::test]
async fn concurrent_processes_lose_no_write() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    let peers: Vec<Child> = (0..3).map(|_| peer(dir.path(), "increment").spawn().unwrap()).collect();
    for _ in 0..INCREMENTS {
        increment(&backend).await;
    }
    for child in peers {
        assert!(child.wait_with_output().unwrap().status.success());
    }
    assert_eq!(counter(&backend).await, (4 * INCREMENTS).to_string());
}

/// Wherever in a transaction the kill lands, the process that stays has to go
/// on without reopening the bucket. A commit the kill cut short may come up
/// with the next write, hence the two values.
#[tokio::test]
async fn a_process_killed_while_writing_does_not_stop_the_others() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    increment(&backend).await;
    for round in 0..15 {
        let mut peer = running_peer(dir.path(), "write until killed");
        tokio::time::sleep(Duration::from_millis(5 + round * 3)).await;
        peer.child.kill().unwrap();
        peer.child.wait().unwrap();

        let before: u64 = counter(&backend).await.parse().unwrap();
        increment(&backend).await;
        let after: u64 = counter(&backend).await.parse().unwrap();
        assert!((before + 1..=before + 2).contains(&after), "{before} -> {after}");
    }
    assert_eq!(counter(&bucket(dir.path())).await, counter(&backend).await);
}

/// The locks belong to each open file, not to the process: closing one
/// backend must not release those of another on the same bucket.
#[tokio::test]
async fn two_backends_in_one_process_share_a_bucket() {
    let dir = tempfile::tempdir().unwrap();
    let (first, second) = (bucket(dir.path()), bucket(dir.path()));
    for _ in 0..INCREMENTS {
        tokio::join!(increment(&first), increment(&second));
    }
    assert_eq!(counter(&first).await, (2 * INCREMENTS).to_string());

    drop(first);
    assert!(matches!(
        redb::Database::open(dir.path().join("s3db.redb")),
        Err(redb::DatabaseError::DatabaseAlreadyOpen)
    ));
    increment(&second).await;
}

/// A `files` backend still running after a migration looks into the database
/// before each operation, and nobody can open it for writing while it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(deprecated)]
async fn opening_waits_for_a_files_backend_checking_the_directory() {
    let dir = tempfile::tempdir().unwrap();
    increment(&bucket(dir.path())).await;
    let stale = std::sync::Arc::new(LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().into_owned(),
        LocalEngine::Files,
    )));
    let checks = tokio::spawn({
        let stale = stale.clone();
        async move {
            loop {
                stale.get("counter").await.unwrap_err();
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    });
    for opened in 1..=200 {
        let backend = bucket(dir.path());
        if let Err(e) = backend.get("counter").await {
            panic!("open number {opened} failed: {e:#}");
        }
    }
    checks.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn a_bucket_in_a_directory_that_is_not_writable_still_opens() {
    use std::os::unix::fs::PermissionsExt;
    let set_mode = |path: &Path, mode| std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    let dir = tempfile::tempdir().unwrap();
    increment(&bucket(dir.path())).await;
    set_mode(dir.path(), 0o500);
    if std::fs::File::create(dir.path().join("probe")).is_ok() {
        return; // root ignores the mode
    }

    let backend = bucket(dir.path());
    increment(&backend).await;
    let count = counter(&backend).await;
    set_mode(dir.path(), 0o700);
    assert_eq!(count, "2");
}

/// The file that tells how locks behave must not pass for an object if a
/// crash leaves it behind: `files` still reads a directory whose migration
/// died before committing.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn opening_creates_no_file_that_could_pass_for_an_object() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let done = std::sync::Arc::new(AtomicBool::new(false));
    let watcher = std::thread::spawn({
        let (root, done) = (dir.path().to_path_buf(), done.clone());
        move || {
            let mut seen = std::collections::BTreeSet::new();
            while !done.load(Ordering::Relaxed) {
                let names = std::fs::read_dir(&root).unwrap();
                seen.extend(names.map(|entry| entry.unwrap().file_name().into_string().unwrap()));
            }
            seen
        }
    });
    for _ in 0..100 {
        increment(&bucket(dir.path())).await;
    }
    done.store(true, Ordering::Relaxed);
    let seen = watcher.join().unwrap();
    let strays: Vec<_> = seen
        .iter()
        .filter(|name| *name != "s3db.redb" && !name.starts_with(".s3db-tmp-"))
        .collect();
    assert!(strays.is_empty(), "{strays:?}");
}

/// redb 4.2 and earlier, in s3db up to 0.5.0, lock the file with an exclusive
/// `flock` and nothing else, which redb 5's shared mode doesn't look at.
#[cfg(target_os = "linux")]
mod older_versions {
    use super::*;
    use std::fs::{File, TryLockError};

    fn database_file(root: &Path) -> File {
        File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("s3db.redb"))
            .unwrap()
    }

    #[tokio::test]
    async fn a_bucket_an_older_version_has_open_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        increment(&bucket(dir.path())).await;
        let older = database_file(dir.path());
        older.try_lock().unwrap();

        let error = bucket(dir.path()).get("counter").await.unwrap_err();
        assert_eq!(s3db::ErrorKind::of(&error), s3db::ErrorKind::Conflict, "{error:#}");
        let error = format!("{error:#}");
        assert!(error.contains("older version"), "{error}");

        drop(older);
        assert_eq!(counter(&bucket(dir.path())).await, "1");
    }

    #[tokio::test]
    async fn an_older_version_is_refused_until_every_process_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let backend = bucket(dir.path());
        increment(&backend).await;
        let mut peer = holding_peer(dir.path());
        let older = database_file(dir.path());

        assert!(matches!(older.try_lock(), Err(TryLockError::WouldBlock)));
        drop(backend);
        assert!(matches!(older.try_lock(), Err(TryLockError::WouldBlock)));
        // SIGKILL: no destructor runs, so only the kernel can release it.
        peer.child.kill().unwrap();
        peer.child.wait().unwrap();
        // Not at once: a peer another test is spawning may hold a copy of
        // this process's descriptors until it `exec`s.
        let released = (0..100).any(|_| {
            std::thread::sleep(Duration::from_millis(10));
            older.try_lock().is_ok()
        });
        assert!(released, "a dead process still locks the file");
        drop(older);
        assert_eq!(counter(&bucket(dir.path())).await, "2");
    }
}
