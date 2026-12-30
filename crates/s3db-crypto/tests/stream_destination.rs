//! What `Cipher::seal_stream` and `open_stream` do with their destination: it is replaced once the whole result is
//! there, and left as it was otherwise.

use s3db_crypto::Cipher;
use std::fs::OpenOptions;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const PATIENCE: Duration = Duration::from_secs(20);

fn cipher() -> Arc<Cipher> {
    Arc::new(Cipher::from_key(&[1; 32], Default::default()))
}

fn mkfifo(path: &Path) {
    let made = std::process::Command::new("mkfifo").arg(path).status().unwrap();
    assert!(made.success());
}

fn names_in(dir: &Path) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// A file that was there keeps its content through a call that fails, and no other file is left.
#[tokio::test]
async fn a_failed_call_leaves_the_destination_as_it_was() {
    let dir = tempfile::tempdir().unwrap();
    let (sealed, dest) = (dir.path().join("sealed"), dir.path().join("dest"));
    std::fs::write(&sealed, b"not a stream").unwrap();
    std::fs::write(&dest, b"kept").unwrap();
    cipher().open_stream("k", &sealed, &dest).await.unwrap_err();
    assert_eq!(std::fs::read(&dest).unwrap(), b"kept");
    // A source that says it is empty and isn't.
    let proc = Path::new("/proc/self/status");
    cipher().seal_stream("k", proc, &dest).await.unwrap_err();
    assert_eq!(std::fs::read(&dest).unwrap(), b"kept");
    assert_eq!(names_in(dir.path()), ["dest", "sealed"]);
}

#[tokio::test]
async fn a_replaced_destination_keeps_its_mode_and_a_link_stays() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let (plain, sealed, target, link) = (
        dir.path().join("plain"),
        dir.path().join("sealed"),
        dir.path().join("target"),
        dir.path().join("link"),
    );
    std::fs::write(&plain, b"new").unwrap();
    std::fs::write(&target, b"old content, longer").unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o640)).unwrap();
    std::os::unix::fs::symlink(&target, &link).unwrap();
    cipher().seal_stream("k", &plain, &sealed).await.unwrap();
    cipher().open_stream("k", &sealed, &link).await.unwrap();
    assert_eq!(std::fs::read(&target).unwrap(), b"new");
    assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
    assert_eq!(std::fs::metadata(&target).unwrap().permissions().mode() & 0o777, 0o640);
}

/// What can't be replaced as a whole would get a result in part from a call that fails.
#[tokio::test(flavor = "multi_thread")]
async fn a_destination_that_is_not_a_regular_file_is_refused_with_nothing_written() {
    let dir = tempfile::tempdir().unwrap();
    let (plain, sealed, pipe) = (
        dir.path().join("plain"),
        dir.path().join("sealed"),
        dir.path().join("pipe"),
    );
    std::fs::write(&plain, b"text").unwrap();
    cipher().seal_stream("k", &plain, &sealed).await.unwrap();
    mkfifo(&pipe);
    // Both ends, so that nobody waits, and nothing may come out.
    let mut reader = OpenOptions::new().read(true).write(true).open(&pipe).unwrap();
    for seals in [true, false] {
        for dest in [pipe.clone(), PathBuf::from("/dev/null"), dir.path().to_path_buf()] {
            let cipher = cipher();
            let (from, to) = (if seals { plain.clone() } else { sealed.clone() }, dest.clone());
            let call = async move {
                if seals {
                    cipher.seal_stream("k", &from, &to).await
                } else {
                    cipher.open_stream("k", &from, &to).await
                }
            };
            let result = tokio::time::timeout(PATIENCE, call).await.expect("waits for a reader");
            let error = format!("{:#}", result.unwrap_err());
            assert!(error.contains("can't be replaced"), "{}: {error}", dest.display());
        }
    }
    use std::io::Write;
    reader.write_all(b"!").unwrap();
    let mut first = [0; 1];
    reader.read_exact(&mut first).unwrap();
    assert_eq!(&first, b"!", "something was written into the pipe");
}
