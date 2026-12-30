//! `Backend::get_stream` of the `local` driver writes nothing inside its bucket, where any file is an object, its
//! counter, a lock or the database, whatever name leads there.
#![cfg(feature = "streaming")]
#![allow(deprecated)]

use s3db::{Backend, ErrorKind, FilesBackend, LocalEngine, LocalParams, RedbBackend};
use std::collections::BTreeMap;
use std::os::fd::AsRawFd;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::Command;

const MOUNTED_VAR: &str = "S3DB_TEST_BUCKET_MOUNTED";

fn params(root: &Path, engine: LocalEngine) -> LocalParams {
    LocalParams::new(root.to_string_lossy().into_owned(), engine)
}

/// Every file below `dir`, with what is in it.
fn files_below(dir: &Path, found: &mut BTreeMap<PathBuf, Vec<u8>>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            files_below(&entry.path(), found);
        } else {
            let body = if entry.file_type().unwrap().is_file() {
                std::fs::read(entry.path()).unwrap()
            } else {
                Vec::new()
            };
            found.insert(entry.path(), body);
        }
    }
}

fn snapshot(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    files_below(dir, &mut found);
    found
}

async fn refused(backend: &dyn Backend, root: &Path, dest: &Path) {
    let before = snapshot(root);
    let result = backend.get_stream("k", dest).await;
    let error = result.expect_err(&format!("{} was written", dest.display()));
    assert_eq!(
        ErrorKind::of(&error),
        ErrorKind::InvalidInput,
        "{}: {error:#}",
        dest.display()
    );
    // The database says by itself that it was closed properly, so it isn't compared.
    let (mut before, mut after) = (before, snapshot(root));
    before.remove(&root.join("s3db.redb"));
    after.remove(&root.join("s3db.redb"));
    assert_eq!(before, after, "{}", dest.display());
    assert_eq!(backend.get("k").await.unwrap().0, b"object");
    assert_eq!(backend.get("dir/other").await.unwrap().0, b"other object");
}

async fn check(backend: &dyn Backend, outer: &Path) {
    let root = outer.join("root");
    let _ = backend.put_cas("k", b"object".to_vec(), None).await.unwrap();
    let _ = backend
        .put_cas("dir/other", b"other object".to_vec(), None)
        .await
        .unwrap();
    std::fs::create_dir_all(root.join("dir")).unwrap();

    // What is there, objects, counters and locks or the database, and what isn't yet.
    let mut inside: Vec<PathBuf> = snapshot(&root).into_keys().collect();
    inside.extend(["new", "dir/new", "k.s3dbrev", "k.lock", "s3db.redb"].map(|name| root.join(name)));
    for dest in &inside {
        refused(backend, &root, dest).await;
    }

    let to_dir = outer.join("to_dir");
    symlink(root.join("dir"), &to_dir).unwrap();
    let to_new = outer.join("to_new");
    symlink(root.join("new"), &to_new).unwrap();
    let to_object = outer.join("to_object");
    symlink(root.join("dir/other"), &to_object).unwrap();
    let chain = outer.join("chain");
    symlink("to_object", &chain).unwrap();
    // `..` after a link leads up from where the link leads, not from where it is.
    let up = to_dir.join("../new");
    let around = outer.join("root/dir/../../root/new");
    for dest in [
        to_dir.join("new"),
        to_dir.join("other"),
        to_new,
        to_object,
        chain,
        up,
        around,
    ] {
        refused(backend, &root, &dest).await;
    }

    // Named through the bucket, though a link there leads out: objects may be behind it.
    let out = outer.join("out");
    std::fs::create_dir_all(&out).unwrap();
    symlink(&out, root.join("leads_out")).unwrap();
    refused(backend, &root, &root.join("leads_out/new")).await;
    assert_eq!(std::fs::read_dir(&out).unwrap().count(), 0);
    std::fs::remove_file(root.join("leads_out")).unwrap();

    // By an open descriptor, of a file or of a directory.
    let object = std::fs::File::open(to_dir.join("other")).or_else(|_| std::fs::File::open(root.join("s3db.redb")));
    let object = object.unwrap();
    let dir = std::fs::File::open(root.join("dir")).unwrap();
    for dest in [
        format!("/proc/self/fd/{}", object.as_raw_fd()),
        format!("/proc/self/fd/{}/new", dir.as_raw_fd()),
    ] {
        refused(backend, &root, Path::new(&dest)).await;
    }

    // A second name outside: written in place, there is no telling what else it names.
    let hard_link = outer.join("hard_link");
    let linked = snapshot(&root)
        .into_keys()
        .find(|path| path.ends_with("dir/other") || path.ends_with("s3db.redb"))
        .unwrap();
    std::fs::hard_link(linked, &hard_link).unwrap();
    let held = std::fs::File::open(&hard_link).unwrap();
    refused(
        backend,
        &root,
        Path::new(&format!("/proc/self/fd/{}", held.as_raw_fd())),
    )
    .await;

    // And what is outside is still written, also next to the bucket and with a name like its own.
    std::fs::create_dir_all(outer.join("rootless")).unwrap();
    for dest in [outer.join("rootless/new"), outer.join("new"), root.join("../new2")] {
        backend.get_stream("k", &dest).await.unwrap();
        assert_eq!(std::fs::read(dest).unwrap(), b"object");
    }
}

#[tokio::test]
async fn files_writes_no_download_into_its_bucket() {
    let dir = tempfile::tempdir().unwrap();
    let backend = FilesBackend::new(&params(&dir.path().join("root"), LocalEngine::Files));
    check(&backend, dir.path()).await;
}

#[tokio::test]
async fn redb_writes_no_download_into_its_bucket() {
    let dir = tempfile::tempdir().unwrap();
    let backend = RedbBackend::new(&params(&dir.path().join("root"), LocalEngine::Redb));
    check(&backend, dir.path()).await;
}

/// A bucket that is itself reached through a link is still the same directory.
#[tokio::test]
async fn a_bucket_named_by_a_link_is_kept_out_by_its_real_name_too() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("real")).unwrap();
    symlink(dir.path().join("real"), dir.path().join("root")).unwrap();
    let backend = FilesBackend::new(&params(&dir.path().join("root"), LocalEngine::Files));
    let _ = backend.put_cas("k", b"object".to_vec(), None).await.unwrap();
    for dest in [dir.path().join("real/new"), dir.path().join("root/new")] {
        let error = backend.get_stream("k", &dest).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
        assert!(!dest.exists());
    }
}

/// Bind mounts show none of the directories above what they show.
#[tokio::test]
#[ignore = "run by the test below, where it may mount"]
async fn with_mounts() {
    let Some(outer) = std::env::var_os(MOUNTED_VAR).map(PathBuf::from) else {
        return;
    };
    let root = outer.join("root");
    let backend = FilesBackend::new(&params(&root, LocalEngine::Files));
    let _ = backend.put_cas("k", b"object".to_vec(), None).await.unwrap();
    let _ = backend
        .put_cas("dir/other", b"other object".to_vec(), None)
        .await
        .unwrap();
    let mount = |from: &Path, to: &Path| {
        let mounted = Command::new("mount").arg("--bind").args([from, to]).status().unwrap();
        assert!(mounted.success());
    };
    for name in ["all of it", "part", "disk"] {
        std::fs::create_dir(outer.join(name)).unwrap();
    }
    std::fs::write(outer.join("file"), "").unwrap();
    mount(&root, &outer.join("all of it"));
    mount(&root.join("dir"), &outer.join("part"));
    mount(&root.join("dir/other"), &outer.join("file"));
    // A disk of its own for some keys, also reached from outside.
    std::fs::create_dir(root.join("big")).unwrap();
    mount(&outer.join("disk"), &root.join("big"));
    for dest in [
        outer.join("all of it/new"),
        outer.join("all of it/dir/other"),
        outer.join("part/other"),
        outer.join("part/new"),
        outer.join("file"),
        outer.join("disk/new"),
    ] {
        refused(&backend, &root, &dest).await;
    }
}

#[test]
fn a_bind_mount_is_no_way_into_the_bucket() {
    let can_mount = Command::new("unshare")
        .args(["-rm", "true"])
        .status()
        .is_ok_and(|status| status.success());
    if !can_mount {
        eprintln!("not run: this system lets no user make a mount namespace");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let ran = Command::new("unshare")
        .arg("-rm")
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", "with_mounts", "--ignored", "--nocapture"])
        .env(MOUNTED_VAR, dir.path())
        .output()
        .unwrap();
    let out = String::from_utf8_lossy(&ran.stdout);
    let err = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success() && out.contains("1 passed"), "{out}\n{err}");
}
