//! A caller tells what went wrong from `ErrorKind::of`, never from the text of
//! the error, and `is_permanent` is the same answer the retry layers go by.

use s3db::backend::{is_permanent, permanent};
use s3db::backup::delete_backup;
use s3db::bootstrap::{get_or_create_cipher, open_cipher};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, CompressionStrategy, ErrorKind, LocalBackend, LocalEngine,
    LocalParams, WriterLease, get_json,
};
use serde_json::Value;
use std::path::Path;
use std::time::Duration;

const NOTES: Collection = Collection::new("notes");

fn backend(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7u8; 32], CipherAlgorithm::default())
}

#[test]
fn an_error_nobody_classified_is_other() {
    let error = anyhow::anyhow!("disk on fire");
    assert_eq!(ErrorKind::of(&error), ErrorKind::Other);
    assert!(!is_permanent(&error));
}

#[test]
fn a_class_shows_through_context_and_not_in_the_text() {
    let plain = format!("{:#}", anyhow::anyhow!("taken").context("claiming"));
    let error = ErrorKind::Conflict.tag(anyhow::anyhow!("taken")).context("claiming");
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict);
    assert_eq!(format!("{error:#}"), plain);
    assert_eq!(
        format!("{error:?}"),
        format!("{:?}", anyhow::anyhow!("taken").context("claiming"))
    );
}

#[test]
fn the_outermost_class_wins() {
    let below = ErrorKind::NotFound.tag(anyhow::anyhow!("no such row"));
    let error = ErrorKind::Corrupt.tag(below.context("the index points at it"));
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt);
}

#[test]
fn a_permanent_error_is_refused_unless_classified() {
    let error = permanent(anyhow::anyhow!("403 forbidden")).context("writing notes/a");
    assert!(is_permanent(&error));
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused);
    assert_eq!(format!("{error:#}"), "writing notes/a: 403 forbidden");

    // Either order: a class given under or over the mark keeps both.
    let under = permanent(ErrorKind::NotFound.tag(anyhow::anyhow!("404")).context("reading"));
    assert!(is_permanent(&under));
    assert_eq!(ErrorKind::of(&under), ErrorKind::NotFound);
    let over = ErrorKind::InvalidInput.tag(permanent(anyhow::anyhow!("400")).context("reading"));
    assert!(is_permanent(&over), "a class on top must not make the error retryable");
    assert_eq!(ErrorKind::of(&over), ErrorKind::InvalidInput);
}

#[tokio::test]
async fn a_bad_name_is_invalid_input() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let error = NOTES
        .put(&backend, &cipher(), "../escape", &1u32, None)
        .await
        .unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
}

#[tokio::test]
async fn a_missing_backup_is_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let error = delete_backup(&backend(dir.path()), "nightly").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::NotFound, "{error:#}");
}

#[tokio::test]
async fn a_held_writer_lease_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (backend(dir.path()), cipher());
    let ttl = Duration::from_secs(60);
    let _held = WriterLease::acquire(&backend, &cipher, "events", "first", ttl)
        .await
        .unwrap();
    let error = WriterLease::acquire(&backend, &cipher, "events", "second", ttl)
        .await
        .unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
}

#[tokio::test]
async fn a_lost_writer_lease_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (backend(dir.path()), cipher());
    let mut first = WriterLease::acquire(&backend, &cipher, "events", "first", Duration::from_millis(1))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let _second = WriterLease::acquire(&backend, &cipher, "events", "second", Duration::from_secs(60))
        .await
        .unwrap();
    let error = first.renew(&backend, &cipher).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
}

#[tokio::test]
async fn stored_data_that_does_not_open_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (backend(dir.path()), cipher());
    let written = backend.put_cas("notes/a", b"not a sealed object".to_vec(), None).await;
    assert_eq!(written.unwrap(), Cas::Ok);
    let error = get_json::<u32>(&backend, "notes/a", &cipher).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");

    // Sealed properly, and not the type asked for.
    assert_eq!(NOTES.put(&backend, &cipher, "b", &"text", None).await.unwrap(), Cas::Ok);
    let error = NOTES.get::<Vec<u64>>(&backend, &cipher, "b").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
}

#[tokio::test]
async fn a_bucket_opened_the_wrong_way_is_a_configuration_error() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let error = open_cipher(&backend, "correct horse").await.unwrap_err();
    assert_eq!(
        ErrorKind::of(&error),
        ErrorKind::Config,
        "never bootstrapped: {error:#}"
    );

    get_or_create_cipher(&backend, "correct horse").await.unwrap();
    let error = open_cipher(&backend, "battery staple").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "wrong passphrase: {error:#}");
}

#[track_caller]
fn assert_kind(error: &anyhow::Error, kind: ErrorKind) {
    assert_eq!(ErrorKind::of(error), kind, "{error:#}");
}

fn nested(levels: usize) -> Value {
    (0..levels).fold(Value::Null, |inner, _| Value::Array(vec![inner]))
}

#[tokio::test]
async fn a_value_nested_too_deep_is_refused_on_write_and_corrupt_on_read() {
    let dir = tempfile::tempdir().unwrap();
    let backend = backend(dir.path());
    let error = NOTES
        .put(&backend, &cipher(), "deep", &nested(300), None)
        .await
        .unwrap_err();
    assert_kind(&error, ErrorKind::InvalidInput);

    // As a version before the limit stored it.
    let plain = rmp_serde::to_vec_named(&nested(300)).unwrap();
    let sealed = cipher()
        .seal("notes/deep.json", &plain, CompressionStrategy::None)
        .unwrap();
    let written = backend.put_cas("notes/deep.json", sealed, None).await;
    assert_eq!(written.unwrap(), Cas::Ok);
    let error = NOTES.get::<Value>(&backend, &cipher(), "deep").await.unwrap_err();
    assert_kind(&error, ErrorKind::Corrupt);
}
