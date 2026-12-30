//! What `Cipher::seal_stream` and `Cipher::open_stream` take as a source: a regular file that has the length it says.
//! A sealed stream of anything else would open as whole, and be empty or cut short.

use s3db_crypto::Cipher;
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// Far more than a call takes that doesn't wait for anybody.
const PATIENCE: Duration = Duration::from_secs(20);
/// Three chunks, so that the last one can't have been read while the first is still on its way.
const LARGE: u64 = 12 << 20;

fn cipher() -> Arc<Cipher> {
    Arc::new(Cipher::from_key(&[1; 32], Default::default()))
}

fn mkfifo(path: &Path) {
    let made = std::process::Command::new("mkfifo").arg(path).status().unwrap();
    assert!(made.success());
}

/// The result of sealing or opening `source` into `dest`, which must come without waiting for anybody.
async fn stream(seals: bool, source: &Path, dest: &Path) -> anyhow::Result<()> {
    let (cipher, from, to) = (cipher(), source.to_path_buf(), dest.to_path_buf());
    let call = tokio::spawn(async move {
        if seals {
            cipher.seal_stream("k", &from, &to).await
        } else {
            cipher.open_stream("k", &from, &to).await
        }
    });
    let Ok(ended) = tokio::time::timeout(PATIENCE, call).await else {
        // Lets whoever waits for a writer go, or the test would never end.
        drop(OpenOptions::new().read(true).write(true).open(source));
        panic!("waits for {}", source.display());
    };
    ended.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_source_that_is_not_a_regular_file_is_refused_and_nothing_is_written() {
    let dir = tempfile::tempdir().unwrap();
    let (pipe, dest) = (dir.path().join("pipe"), dir.path().join("dest"));
    mkfifo(&pipe);
    for seals in [true, false] {
        for source in [&pipe, Path::new("/dev/null"), dir.path()] {
            let error = stream(seals, source, &dest).await.unwrap_err();
            assert!(format!("{error:#}").contains("not a regular file"), "{error:#}");
            assert!(!dest.exists(), "{}", source.display());
        }
    }
}

/// `/proc` has regular files that say they are empty.
#[tokio::test]
async fn a_file_that_is_longer_than_it_says_is_not_sealed() {
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("dest");
    stream(true, Path::new("/proc/self/status"), &dest).await.unwrap_err();
    assert!(!dest.exists());
}

/// Seals a file, and has `change` change it once the stream has started. The call must fail and leave no stream.
async fn seal_a_changing_file(change: impl FnOnce(&File)) {
    let dir = tempfile::tempdir().unwrap();
    let (source, dest) = (dir.path().join("source"), dir.path().join("dest"));
    File::create(&source).unwrap().set_len(LARGE).unwrap();
    let file = OpenOptions::new().write(true).open(&source).unwrap();
    let cipher = cipher();
    let mut call = std::pin::pin!(cipher.seal_stream("k", &source, &dest));
    let mut change = Some(change);
    // The runtime has one thread, so the call only gets on between the looks, a part of 256 KiB at most each time.
    let result = loop {
        tokio::select! {
            biased;
            result = &mut call => break result,
            _ = tokio::task::yield_now() => {
                if is_writing(dir.path()) && let Some(change) = change.take() {
                    change(&file);
                }
            }
        }
    };
    assert!(change.is_none(), "the file wasn't changed in time");
    let error = result.unwrap_err();
    assert!(!format!("{error:#}").contains("incomplete write"), "{error:#}");
    assert!(!dest.exists());
}

/// Whether there is a file in `dir` with part of a result in it.
fn is_writing(dir: &Path) -> bool {
    std::fs::read_dir(dir).unwrap().any(|entry| {
        let entry = entry.unwrap();
        entry.file_name().to_string_lossy().starts_with(".s3db-download-")
            && entry.metadata().is_ok_and(|found| found.len() > 0)
    })
}

#[tokio::test]
async fn a_file_that_grows_while_it_is_sealed_makes_no_stream_that_opens() {
    seal_a_changing_file(|file| file.set_len(LARGE + 1).unwrap()).await;
}

#[tokio::test]
async fn a_file_that_shrinks_while_it_is_sealed_makes_no_stream_that_opens() {
    seal_a_changing_file(|file| file.set_len(LARGE / 2).unwrap()).await;
}
