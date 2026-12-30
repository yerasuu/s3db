//! No disk can be made to fail from a test, so each one runs itself again under a library that has
//! the calls on a database fail on command.

use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

const ROOT_VAR: &str = "S3DB_TEST_FAILED_IO_ROOT";
const FAULT_VAR: &str = "S3DB_TEST_FAILED_IO_FAULT";
/// Fails the calls numbered `from` to `to` of one kind on the `redb` files with a given text in their
/// path, counted since the fault was set. `full` is a write that needs a new block, which is what a full disk refuses.
const SHIM: &str = r#"
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static long current = -1, count = 0;

static int fails(const char *call, int fd) {
    char link[64], name[4096], text[512], kind[16], part[256];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t len = readlink(link, name, sizeof name - 1);
    if (len < 5 || strncmp(name + len - 5, ".redb", 5) != 0) return 0;
    name[len] = 0;
    const char *path = getenv("S3DB_TEST_FAILED_IO_FAULT");
    int file = path ? open(path, O_RDONLY | O_CLOEXEC) : -1;
    if (file < 0) return 0;
    len = read(file, text, sizeof text - 1);
    close(file);
    if (len <= 0) return 0;
    text[len] = 0;
    long id, from, to;
    int code, failed = 0;
    if (sscanf(text, "%ld %15s %d %ld %ld %255s", &id, kind, &code, &from, &to, part) != 6) return 0;
    if (strcmp(kind, call) != 0 || !strstr(name, part)) return 0;
    pthread_mutex_lock(&lock);
    if (id != current) { current = id; count = 0; }
    failed = count >= from && count < to;
    count++;
    pthread_mutex_unlock(&lock);
    if (failed) errno = code;
    return failed;
}

static int needs_a_block(int fd, off_t at, size_t len) {
    off_t hole = lseek(fd, at, SEEK_HOLE);
    return hole < 0 || hole < at + (off_t)len;
}

ssize_t pwrite64(int fd, const void *from, size_t len, off_t at) {
    if (fails("write", fd) || (needs_a_block(fd, at, len) && fails("full", fd))) return -1;
    return syscall(SYS_pwrite64, fd, from, len, at);
}
ssize_t pwrite(int fd, const void *from, size_t len, off_t at) { return pwrite64(fd, from, len, at); }
ssize_t pread64(int fd, void *to, size_t len, off_t at) {
    return fails("read", fd) ? -1 : syscall(SYS_pread64, fd, to, len, at);
}
ssize_t pread(int fd, void *to, size_t len, off_t at) { return pread64(fd, to, len, at); }
int ftruncate64(int fd, off_t len) { return fails("resize", fd) ? -1 : (int)syscall(SYS_ftruncate, fd, len); }
int ftruncate(int fd, off_t len) { return ftruncate64(fd, len); }
int fdatasync(int fd) { return fails("sync", fd) ? -1 : (int)syscall(SYS_fdatasync, fd); }
"#;

pub const EIO: i32 = 5;
pub const ENOSPC: i32 = 28;
pub const FOREVER: u64 = 1 << 40;

/// Runs the ignored test `name` of this binary over an empty directory, with the library.
pub fn run_failing(name: &str) {
    let scratch = tempfile::tempdir().unwrap();
    let path = |name: &str| scratch.path().join(name);
    std::fs::write(path("shim.c"), SHIM).unwrap();
    std::fs::create_dir(path("bucket")).unwrap();
    // The one that Rust links with, so it is there.
    let built = Command::new("cc")
        .args(["-shared", "-fPIC", "-o"])
        .args([path("shim.so"), path("shim.c")])
        .status()
        .unwrap();
    assert!(built.success());
    let ran = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--ignored", "--nocapture"])
        .env("LD_PRELOAD", path("shim.so"))
        .env(ROOT_VAR, path("bucket"))
        .env(FAULT_VAR, path("fault"))
        .output()
        .unwrap();
    let out = String::from_utf8_lossy(&ran.stdout);
    let err = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success() && out.contains("1 passed"), "{out}\n{err}");
}

/// The directory given by [`run_failing`], `None` if somebody runs the ignored tests by hand.
pub fn failing_root() -> Option<PathBuf> {
    Some(PathBuf::from(std::env::var_os(ROOT_VAR)?))
}

/// Fails the calls of a `kind` on the files with `part` in their path, see [`SHIM`].
pub fn fail(part: &str, kind: &str, code: i32, from: u64, to: u64) {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let path = PathBuf::from(std::env::var_os(FAULT_VAR).unwrap());
    // Renamed, so that no call reads half of it.
    std::fs::write(
        path.with_extension("new"),
        format!("{id} {kind} {code} {from} {to} {part}"),
    )
    .unwrap();
    std::fs::rename(path.with_extension("new"), path).unwrap();
}

pub fn mend() {
    fail("-", "none", 0, 0, 0);
}
