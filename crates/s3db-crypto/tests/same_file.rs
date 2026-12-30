//! `Cipher::seal_stream` and `open_stream` read one path and write another. Both can name the same file, also through a
//! link, and writing it would then destroy what is being read.

use s3db_crypto::Cipher;
use std::path::{Path, PathBuf};

const PLAIN: &[u8] = b"the only copy";

fn cipher() -> Cipher {
    Cipher::from_key(&[1; 32], Default::default())
}

/// `source` itself and every other way to name it here.
fn names_of(source: &Path, dir: &Path) -> Vec<PathBuf> {
    let (symlink, hard_link, alias) = (dir.join("symlink"), dir.join("hard_link"), dir.join("alias"));
    std::os::unix::fs::symlink(source, &symlink).unwrap();
    std::fs::hard_link(source, &hard_link).unwrap();
    std::os::unix::fs::symlink(dir, &alias).unwrap();
    let through_dir = alias.join(source.file_name().unwrap());
    vec![source.to_path_buf(), symlink, hard_link, through_dir]
}

#[tokio::test]
async fn sealing_a_file_into_itself_is_refused_and_keeps_it() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    std::fs::write(&source, PLAIN).unwrap();
    for dest in names_of(&source, dir.path()) {
        let result = cipher().seal_stream("k", &source, &dest).await;
        assert_eq!(std::fs::read(&source).unwrap(), PLAIN, "{}", dest.display());
        let error = format!("{:#}", result.unwrap_err());
        assert!(error.contains("the file being read"), "{error}");
    }
    // Also with a link for the source.
    let link = dir.path().join("symlink");
    cipher().seal_stream("k", &link, &source).await.unwrap_err();
    assert_eq!(std::fs::read(&source).unwrap(), PLAIN);
}

#[tokio::test]
async fn opening_a_stream_into_itself_is_refused_and_keeps_it() {
    let dir = tempfile::tempdir().unwrap();
    let (plain, source) = (dir.path().join("plain"), dir.path().join("source"));
    std::fs::write(&plain, PLAIN).unwrap();
    cipher().seal_stream("k", &plain, &source).await.unwrap();
    let sealed = std::fs::read(&source).unwrap();
    for dest in names_of(&source, dir.path()) {
        let result = cipher().open_stream("k", &source, &dest).await;
        assert_eq!(std::fs::read(&source).unwrap(), sealed, "{}", dest.display());
        let error = format!("{:#}", result.unwrap_err());
        assert!(error.contains("the file being read"), "{error}");
    }
}

/// An open file by name is written in place, so it can't be a destination at all.
#[tokio::test]
async fn a_source_named_by_its_descriptor_is_kept() {
    use std::os::fd::AsRawFd;
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    std::fs::write(&source, PLAIN).unwrap();
    let held = std::fs::File::open(&source).unwrap();
    let dest = PathBuf::from(format!("/proc/self/fd/{}", held.as_raw_fd()));
    cipher().seal_stream("k", &source, &dest).await.unwrap_err();
    assert_eq!(std::fs::read(&source).unwrap(), PLAIN);
}
