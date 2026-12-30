//! What `get_stream`, `seal_stream` and `open_stream` sync before they say that their destination is written.
//!
//! No test can cut the power, so this one runs itself again under a library that tells what is synced, what was at
//! the destination by then, and has a sync fail on command.
#![cfg(feature = "streaming")]
#![allow(deprecated)]

use s3db::{Backend, Cipher, ErrorKind, FilesBackend, LocalEngine, LocalParams, RedbBackend};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Command;

const DIR_VAR: &str = "S3DB_TEST_SYNC_DIR";
const FAULT_VAR: &str = "S3DB_TEST_SYNC_FAULT";
const LOG_VAR: &str = "S3DB_TEST_SYNC_LOG";
/// Of the files and the directory in [`DIR_VAR`]: logs each `fsync` with the size that `dest` has then, and fails
/// the one that the fault file names, by kind and by how many of that kind it lets through first.
const SHIM: &str = r#"
#define _GNU_SOURCE
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

int fsync(int fd) {
    const char *dir = getenv("S3DB_TEST_SYNC_DIR");
    char link[64], name[4096], dest[4200];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t len = readlink(link, name, sizeof name - 1);
    if (dir && len > 0 && (name[len] = 0, strncmp(name, dir, strlen(dir)) == 0)) {
        struct stat found, old;
        fstat(fd, &found);
        const char *kind = S_ISDIR(found.st_mode) ? "dir" : "file";
        snprintf(dest, sizeof dest, "%s/dest", dir);
        long size = stat(dest, &old) == 0 ? (long)old.st_size : -1;
        FILE *log = fopen(getenv("S3DB_TEST_SYNC_LOG"), "a");
        fprintf(log, "%s %ld\n", kind, size);
        fclose(log);
        FILE *fault = fopen(getenv("S3DB_TEST_SYNC_FAULT"), "r");
        if (fault) {
            char failing[8];
            int skip = 0, code = 0, fails = 0;
            if (fscanf(fault, "%7s %d %d", failing, &skip, &code) == 3 && strcmp(failing, kind) == 0) {
                fails = skip == 0;
                FILE *left = fopen(getenv("S3DB_TEST_SYNC_FAULT"), "w");
                if (!fails) fprintf(left, "%s %d %d\n", failing, skip - 1, code);
                fclose(left);
            }
            fclose(fault);
            if (fails) {
                errno = code;
                return -1;
            }
        }
    }
    return (int)syscall(SYS_fsync, fd);
}
"#;
const EIO: i32 = 5;
const EINVAL: i32 = 22;
const OLD: &[u8] = b"old";
const NEW: &[u8] = b"the new content";

#[derive(Clone, Copy, Debug)]
enum Call {
    Files,
    Redb,
    Seal,
    Open,
}

struct Setup {
    call: Call,
    files: FilesBackend,
    redb: RedbBackend,
    cipher: Cipher,
    source: PathBuf,
    dest: PathBuf,
}

impl Setup {
    async fn run(&self) -> anyhow::Result<()> {
        match self.call {
            Call::Files => self.files.get_stream("k", &self.dest).await,
            Call::Redb => self.redb.get_stream("k", &self.dest).await,
            Call::Seal => self.cipher.seal_stream("k", &self.source, &self.dest).await,
            Call::Open => self.cipher.open_stream("k", &self.source, &self.dest).await,
        }
    }

    /// Whether `dest` holds what a whole call writes.
    async fn is_new(&self) -> bool {
        let found = std::fs::read(&self.dest).unwrap();
        match self.call {
            Call::Seal => {
                let opened = self.dest.with_extension("opened");
                let is_whole = self.cipher.open_stream("k", &self.dest, &opened).await.is_ok();
                let same = is_whole && std::fs::read(&opened).unwrap() == NEW;
                std::fs::remove_file(opened).ok();
                same
            }
            _ => found == NEW,
        }
    }
}

fn log() -> Vec<(String, i64)> {
    let path = std::env::var_os(LOG_VAR).unwrap();
    let lines = std::fs::read_to_string(&path).unwrap_or_default();
    std::fs::remove_file(path).ok();
    lines
        .lines()
        .map(|line| {
            let (kind, size) = line.split_once(' ').unwrap();
            (kind.to_string(), size.parse().unwrap())
        })
        .collect()
}

fn fail(kind: &str, skip: u32, code: i32) {
    std::fs::write(std::env::var_os(FAULT_VAR).unwrap(), format!("{kind} {skip} {code}")).unwrap();
}

fn names_in(dir: &Path) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[tokio::test]
#[ignore = "run by the test below, under the library"]
async fn under_the_library() {
    let Some(dir) = std::env::var_os(DIR_VAR).map(PathBuf::from) else {
        return;
    };
    let elsewhere = tempfile::tempdir().unwrap();
    let params =
        |name: &str, engine| LocalParams::new(elsewhere.path().join(name).to_string_lossy().into_owned(), engine);
    let mut setup = Setup {
        call: Call::Files,
        files: FilesBackend::new(&params("files", LocalEngine::Files)),
        redb: RedbBackend::new(&params("redb", LocalEngine::Redb)),
        cipher: Cipher::from_key(&[1; 32], Default::default()),
        source: elsewhere.path().join("source"),
        dest: dir.join("dest"),
    };
    for backend in [&setup.files as &dyn Backend, &setup.redb] {
        let _ = backend.put_cas("k", NEW.to_vec(), None).await.unwrap();
    }
    let plain = elsewhere.path().join("plain");
    std::fs::write(&plain, NEW).unwrap();

    for call in [Call::Files, Call::Redb, Call::Seal, Call::Open] {
        setup.call = call;
        match call {
            Call::Open => setup.cipher.seal_stream("k", &plain, &setup.source).await.unwrap(),
            _ => std::fs::write(&setup.source, NEW).unwrap(),
        }
        let reset = || {
            std::fs::write(&setup.dest, OLD).unwrap();
            log();
        };
        let old = OLD.len() as i64;

        reset();
        setup.run().await.unwrap();
        let written = std::fs::metadata(&setup.dest).unwrap().len() as i64;
        // The directory can be synced; then the body, before its name; then the name.
        let expected = [("dir", old), ("file", old), ("dir", written)].map(|(kind, size)| (kind.to_string(), size));
        assert_eq!(log(), expected, "{call:?}");

        for (kind, skip, code) in [("dir", 0, EIO), ("dir", 0, EINVAL), ("file", 0, EIO)] {
            reset();
            fail(kind, skip, code);
            let error = setup.run().await.expect_err("a sync failed");
            assert_eq!(std::fs::read(&setup.dest).unwrap(), OLD, "{call:?} {kind}: {error:#}");
            assert_eq!(names_in(&dir), ["dest"], "{call:?} {kind}");
            if code == EINVAL && matches!(call, Call::Files | Call::Redb) {
                assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
            }
        }

        // Too late to leave the old one, but not to say so.
        reset();
        fail("dir", 1, EIO);
        let error = setup.run().await.expect_err("a sync failed");
        assert!(format!("{error:#}").contains("power cut"), "{call:?}: {error:#}");
        assert!(setup.is_new().await, "{call:?}");
        assert_eq!(names_in(&dir), ["dest"], "{call:?}");

        // Written in place, where there is no old one to keep.
        if matches!(call, Call::Files | Call::Redb) {
            reset();
            let held = std::fs::File::open(&setup.dest).unwrap();
            setup.dest = PathBuf::from(format!("/proc/self/fd/{}", held.as_raw_fd()));
            fail("file", 0, EIO);
            setup.run().await.expect_err("a sync failed");
            setup.dest = dir.join("dest");
        }
    }
}

#[test]
fn a_destination_is_synced_before_and_after_it_takes_its_name() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().canonicalize().unwrap().join(name);
    std::fs::write(path("shim.c"), SHIM).unwrap();
    std::fs::create_dir(path("out")).unwrap();
    // The one that Rust links with, so it is there.
    let built = Command::new("cc")
        .args(["-shared", "-fPIC", "-o"])
        .args([path("shim.so"), path("shim.c")])
        .status()
        .unwrap();
    assert!(built.success());
    let ran = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "under_the_library", "--ignored", "--nocapture"])
        .env("LD_PRELOAD", path("shim.so"))
        .env(DIR_VAR, path("out"))
        .env(FAULT_VAR, path("fault"))
        .env(LOG_VAR, path("log"))
        .output()
        .unwrap();
    let out = String::from_utf8_lossy(&ran.stdout);
    let err = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success() && out.contains("1 passed"), "{out}\n{err}");
}
