//! What a process does after requests of others that got no answer: of those that share its spool directory, and of
//! those that ended before it began.

use super::*;
use s3db::SpooledBackend;
use std::path::{Path, PathBuf};

const HOUR_MS: u64 = 60 * 60 * 1000;

async fn start() -> (Arc<Store>, SocketAddr) {
    start_with(Endpoint::default()).await
}

async fn start_with(endpoint: Endpoint) -> (Arc<Store>, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    (Store::serve(endpoint, listener), address)
}

/// As one process would open the store.
fn process(address: SocketAddr, dir: &Path) -> SpooledBackend {
    SpooledBackend::new(Arc::new(connect(address)), dir.join("spool"))
}

/// The files with the notes.
fn notes(dir: &Path) -> Vec<PathBuf> {
    match std::fs::read_dir(dir.join("spool/unanswered")) {
        Ok(entries) => entries.map(|entry| entry.unwrap().path()).collect(),
        Err(_) => Vec::new(),
    }
}

fn is_there(dir: &Path) -> bool {
    dir.join("spool/unanswered").exists()
}

/// Changes each note of the only file there is.
fn rewrite(dir: &Path, change: impl Fn(&mut serde_json::Map<String, serde_json::Value>)) -> PathBuf {
    let [file] = notes(dir).try_into().unwrap();
    let mut text = String::new();
    for line in std::fs::read_to_string(&file).unwrap().lines() {
        let mut note = serde_json::from_str(line).unwrap();
        change(&mut note);
        text.push_str(&format!("{}\n", serde_json::to_string(&note).unwrap()));
    }
    std::fs::write(&file, text).unwrap();
    file
}

/// Moves both clocks of a note.
fn age(note: &mut serde_json::Map<String, serde_json::Value>, by_ms: u64) {
    let at = note["at"].as_u64().unwrap() - by_ms;
    note.insert("at".into(), at.into());
    // This machine may have been started less than that ago: then it was before.
    note.remove("up");
}

/// Up to a minute longer than for the process that sent it.
fn assert_refused_here(error: &anyhow::Error, key: &str) {
    assert_eq!(ErrorKind::of(error), ErrorKind::Conflict, "{error:#}");
    let text = format!("{error:#}");
    assert!(text.contains(&format!("{key}: nothing was")), "{text}");
    let seconds: u64 = between(&text, "any more in ", " seconds")[0].parse().unwrap();
    assert!((1700..=1921).contains(&seconds), "{text}");
}

async fn delete_unanswered(store: &Store, backend: &dyn Backend, key: &str) {
    store.next(&format!("DELETE {key}"), Mishap::Late);
    // The attempt after it succeeds.
    assert_eq!(backend.delete(key).await.unwrap(), DeleteOutcome::new(1, 1));
}

#[tokio::test]
async fn a_late_delete_of_another_process_does_not_take_what_is_written_here() {
    for is_gone in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (store, address) = start().await;
        let running = process(address, dir.path());
        let other = process(address, dir.path());
        assert_eq!(running.put_cas("before", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
        delete_unanswered(&store, &other, "k").await;
        if is_gone {
            drop(other);
        }

        for backend in [running, process(address, dir.path())] {
            let error = backend.put_cas("k", b"new".to_vec(), None).await.unwrap_err();
            assert_refused_here(&error, "k");
            // Everything else goes on.
            backend.delete("k").await.unwrap().ensure_complete().unwrap();
            assert_eq!(backend.get("k").await.unwrap(), (Vec::new(), None));
            let written = backend.put_cas("other", b"v".to_vec(), None).await.unwrap();
            assert_eq!(written, Cas::Ok);
            backend.delete("other").await.unwrap().ensure_complete().unwrap();
        }
    }
}

/// Also in the whole stack, where the driver is under several decorators.
#[tokio::test]
async fn a_restarted_stack_knows_of_what_was_not_answered() {
    let dir = tempfile::tempdir().unwrap();
    let (store, address) = start().await;
    let stack = || {
        let config = s3db::ResilienceConfig::default().with_local_dir(dir.path().to_path_buf());
        s3db::build_resilient_backend(Arc::new(connect(address)), config, Arc::new(s3db::NoopMetrics)).backend
    };
    delete_unanswered(&store, stack().as_ref(), "k").await;
    let error = stack().put_cas("k", b"new".to_vec(), None).await.unwrap_err();
    assert_refused_here(&error, "k");
}

#[tokio::test]
async fn a_late_creation_of_another_process_does_not_bring_back_what_is_deleted_here() {
    for by_prefix in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (store, address) = start().await;
        store.next("PUT docs/a", Mishap::Late);
        let created = process(address, dir.path())
            .put_cas("docs/a", b"v".to_vec(), None)
            .await;
        assert!(created.is_err());

        let backend = process(address, dir.path());
        match by_prefix {
            true => assert!(delete_prefix(&backend, "docs/").await.unwrap().is_complete()),
            false => backend.delete("docs/a").await.unwrap().ensure_complete().unwrap(),
        }
        store.land();
        assert_eq!(store.stored("docs/a").unwrap(), MARKER);
        assert_eq!(backend.get("docs/a").await.unwrap(), (Vec::new(), None));
    }
}

/// Nobody looks at the old layout again after it.
#[tokio::test]
async fn an_old_index_entry_of_another_process_does_not_land_after_the_index_is_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let (store, address) = start().await;
    let (cipher, backend) = (cipher(), process(address, dir.path()));
    let segment = Segment::Hashed(IndexHasher::get_or_create(&backend, &cipher).await.unwrap());
    let hashed = SecondaryIndex::new("idx", "email", segment);
    assert!(hashed.claim_once(&backend, &cipher, "ana", &1u32).await.unwrap());
    assert!(BY_EMAIL.claim_once(&backend, &cipher, "ana", &1u32).await.unwrap());
    store.next("PUT idx/email/eve.json", Mishap::Late);
    let other = process(address, dir.path());
    assert!(BY_EMAIL.claim_once(&other, &cipher, "eve", &1u32).await.is_err());

    let report = hashed.clear_unhashed_untyped(&backend, &cipher, "ana").await.unwrap();
    assert!(report.is_complete(), "{report:?}");
    store.land();
    assert_eq!(store.stored("idx/email/eve.json").unwrap(), MARKER);
}

#[tokio::test]
async fn a_key_is_not_forgotten_while_a_write_of_another_process_may_need_it() {
    let dir = tempfile::tempdir().unwrap();
    let (store, address) = start().await;
    let backend = process(address, dir.path());
    let mut ring = get_or_create_keyring(&backend, "p1", &HashMap::new()).await.unwrap();
    let old = ring.active_key_id().to_string();
    let before = ring.cipher().unwrap();
    let docs = Collection::new("docs");
    assert_eq!(docs.put(&backend, &before, "a", &1u32, None).await.unwrap(), Cas::Ok);
    let (_, etag) = docs.get::<u32>(&backend, &before, "a").await.unwrap();
    // One that replaces a version, which matters for nothing else.
    store.next("PUT docs/a.json", Mishap::Late);
    let other = process(address, dir.path());
    let replaced = docs.put(&other, &before, "a", &2u32, etag.as_deref()).await;
    assert!(replaced.is_err());

    rotate(&backend, &mut ring, "p2").await.unwrap();
    assert!(reencrypt(&backend, &ring, u64::MAX).await.unwrap().is_complete());
    let error = forget_key(&backend, &ring, &old).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
    assert!(format!("{error:#}").contains("never answered"), "{error:#}");
}

#[tokio::test]
async fn nothing_is_written_while_requests_get_their_answers() {
    let dir = tempfile::tempdir().unwrap();
    let (store, address) = start().await;
    let backend = process(address, dir.path());
    assert_eq!(backend.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    backend.delete("k").await.unwrap().ensure_complete().unwrap();
    store.next("DELETE k", Mishap::Fails(503));
    let _ = backend.delete("k").await.unwrap();
    assert!(!dir.path().join("spool").exists());
}

#[tokio::test]
async fn notes_of_what_can_not_land_any_more_keep_nobody_and_are_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let (store, address) = start().await;
    delete_unanswered(&store, &process(address, dir.path()), "k").await;
    rewrite(dir.path(), |note| age(note, HOUR_MS));

    let backend = process(address, dir.path());
    assert_eq!(backend.put_cas("k", b"new".to_vec(), None).await.unwrap(), Cas::Ok);
    assert!(!is_there(dir.path()));
    // And others can be noted again.
    delete_unanswered(&store, &backend, "k").await;
    assert_eq!(notes(dir.path()).len(), 1);
}

/// Neither clock is believed alone if it says that a request can't land any more.
#[tokio::test]
async fn a_clock_that_was_set_forward_does_not_end_the_wait() {
    let dir = tempfile::tempdir().unwrap();
    let (store, address) = start().await;
    delete_unanswered(&store, &process(address, dir.path()), "k").await;
    rewrite(dir.path(), |note| {
        assert!(note.contains_key("up") && note.contains_key("boot"));
        let at = note["at"].as_u64().unwrap() - HOUR_MS;
        note.insert("at".into(), at.into());
    });
    let error = process(address, dir.path())
        .put_cas("k", b"new".to_vec(), None)
        .await
        .unwrap_err();
    assert_refused_here(&error, "k");
}

/// The time of the note comes much later by then, and nobody is to be kept waiting until it does.
#[tokio::test]
async fn a_clock_that_was_set_back_with_a_restart_does_not_make_the_wait_longer() {
    let dir = tempfile::tempdir().unwrap();
    let (store, address) = start().await;
    delete_unanswered(&store, &process(address, dir.path()), "k").await;
    let old = rewrite(dir.path(), |note| {
        let at = note["at"].as_u64().unwrap() + 24 * HOUR_MS;
        note.insert("at".into(), at.into());
        note.insert("boot".into(), "another".into());
    });
    let backend = process(address, dir.path());
    let refused = async |backend: &SpooledBackend| {
        let error = backend.put_cas("k", b"new".to_vec(), None).await.unwrap_err();
        assert_refused_here(&error, "k");
    };
    refused(&backend).await;
    assert!(!old.exists());
    drop(backend);
    // It counts from then on, for those that come later too.
    refused(&process(address, dir.path())).await;
    rewrite(dir.path(), |note| age(note, HOUR_MS));
    let written = process(address, dir.path()).put_cas("k", b"new".to_vec(), None).await;
    assert_eq!(written.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn a_driver_that_was_used_before_brings_what_it_knows() {
    let dir = tempfile::tempdir().unwrap();
    let (store, address) = start().await;
    let s3 = Arc::new(connect(address));
    delete_unanswered(&store, s3.as_ref(), "k").await;
    let _spooled = SpooledBackend::new(s3, dir.path().join("spool"));
    let error = process(address, dir.path())
        .put_cas("k", b"new".to_vec(), None)
        .await
        .unwrap_err();
    assert_refused_here(&error, "k");
}

#[tokio::test]
async fn the_notes_of_another_store_in_the_same_directory_keep_nobody() {
    let dir = tempfile::tempdir().unwrap();
    let (store, address) = start().await;
    let (_, elsewhere) = start().await;
    delete_unanswered(&store, &process(address, dir.path()), "k").await;
    let backend = process(elsewhere, dir.path());
    assert_eq!(backend.put_cas("k", b"new".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!(notes(dir.path()).len(), 1);
}

/// They name keys.
#[tokio::test]
async fn only_their_owner_can_read_the_notes() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let (store, address) = start().await;
    delete_unanswered(&store, &process(address, dir.path()), "k").await;
    let [file] = notes(dir.path()).try_into().unwrap();
    assert_eq!(std::fs::metadata(file).unwrap().permissions().mode() & 0o777, 0o600);
}

/// A loop over a key while the network is down.
#[tokio::test]
async fn repeating_a_request_does_not_fill_the_disk() {
    let dir = tempfile::tempdir().unwrap();
    let (store, address) = start().await;
    let backend = process(address, dir.path());
    for _ in 0..20 {
        delete_unanswered(&store, &backend, "k").await;
    }
    let [file] = notes(dir.path()).try_into().unwrap();
    assert_eq!(std::fs::read_to_string(file).unwrap().lines().count(), 1);
}

#[tokio::test]
async fn damaged_notes_stop_nothing_and_hide_no_other() {
    let dir = tempfile::tempdir().unwrap();
    let (store, address) = start().await;
    delete_unanswered(&store, &process(address, dir.path()), "k").await;
    let [file] = notes(dir.path()).try_into().unwrap();
    let whole = std::fs::read(&file).unwrap();
    let long = vec![b'x'; 3 * 1024 * 1024];
    let damaged = [b"\0\xff\n{}\n".as_slice(), &long, b"\n", &whole, br#"{"key":"other","#].concat();
    std::fs::write(&file, damaged).unwrap();

    let backend = process(address, dir.path());
    let error = backend.put_cas("k", b"new".to_vec(), None).await.unwrap_err();
    assert_refused_here(&error, "k");
    assert_eq!(backend.put_cas("other", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
}

/// Only this backend knows then.
#[tokio::test]
async fn a_directory_that_can_not_be_used_stops_nothing() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("spool")).unwrap();
    std::fs::write(dir.path().join("spool/unanswered"), "in the way").unwrap();
    let (store, address) = start().await;
    let backend = process(address, dir.path());
    delete_unanswered(&store, &backend, "k").await;
    assert_refused(&backend.put_cas("k", b"new".to_vec(), None).await.unwrap_err(), "k");
    let other = process(address, dir.path());
    assert_eq!(other.put_cas("k", b"new".to_vec(), None).await.unwrap(), Cas::Ok);
}

/// Deleted by hand while the process that writes there is running.
#[tokio::test]
async fn notes_go_on_after_their_directory_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let (store, address) = start().await;
    let backend = process(address, dir.path());
    delete_unanswered(&store, &backend, "first").await;
    std::fs::remove_dir_all(dir.path().join("spool/unanswered")).unwrap();
    delete_unanswered(&store, &backend, "second").await;
    let error = process(address, dir.path())
        .put_cas("second", b"new".to_vec(), None)
        .await
        .unwrap_err();
    assert_refused_here(&error, "second");
}
