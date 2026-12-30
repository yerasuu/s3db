//! What `Cipher::seal_stream` and `Cipher::open_stream` take as a source: a regular file that has the length it says.
//! A sealed stream of anything else would open as whole, and be empty or cut short.

use s3db_crypto::Cipher;
use std::fs::{File, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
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

/// Seals a file into a pipe, and has `change` change it once the stream has started. What comes out of the pipe must not
/// open.
async fn seal_a_changing_file(change: impl FnOnce(&File) + Send + 'static) {
    let dir = tempfile::tempdir().unwrap();
    let (source, pipe): (PathBuf, PathBuf) = (dir.path().join("source"), dir.path().join("pipe"));
    File::create(&source).unwrap().set_len(LARGE).unwrap();
    mkfifo(&pipe);
    let (file, out) = (OpenOptions::new().write(true).open(&source).unwrap(), pipe.clone());
    let reader = std::thread::spawn(move || {
        let mut out = File::open(out).unwrap();
        let mut sealed = vec![0; 1];
        out.read_exact(&mut sealed).unwrap();
        change(&file);
        out.read_to_end(&mut sealed).unwrap();
        sealed
    });
    let result = stream(true, &source, &pipe).await;
    let sealed = reader.join().unwrap();
    let error = result.unwrap_err();
    assert!(!format!("{error:#}").contains("incomplete sealing"), "{error:#}");
    let opened = cipher()
        .open_stream_to("k", &mut sealed.as_slice(), &mut Vec::new())
        .await;
    assert!(opened.is_err(), "a stream of {} bytes opens", sealed.len());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_grows_while_it_is_sealed_makes_no_stream_that_opens() {
    seal_a_changing_file(|file| file.set_len(LARGE + 1).unwrap()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_shrinks_while_it_is_sealed_makes_no_stream_that_opens() {
    seal_a_changing_file(|file| file.set_len(LARGE / 2).unwrap()).await;
}
