use super::*;
use crate::Cas;
use crate::config::{LocalEngine, LocalParams};
use crate::local::LocalBackend;
use crate::payload::{get_json, list_all_keys, put_json};

fn backend_and_cipher(root: &std::path::Path, engine: LocalEngine) -> (LocalBackend, Cipher) {
    let backend = LocalBackend::new(&LocalParams::new(root.to_string_lossy().to_string(), engine));
    let cipher = Cipher::derive("test passphrase", &[23u8; crate::cipher::SALT_LEN]).unwrap();
    (backend, cipher)
}

async fn value_at(backend: &LocalBackend, cipher: &Cipher, key: &str) -> Option<i64> {
    let (value, etag) = get_json::<serde_json::Value>(backend, key, cipher).await.unwrap();
    etag.is_some().then(|| value.as_i64().unwrap_or_default())
}

async fn etag_of(backend: &LocalBackend, key: &str) -> Option<String> {
    backend.get(key).await.unwrap().1
}

async fn locks(backend: &LocalBackend) -> Vec<String> {
    list_all_keys(backend, ".conf/txn-update/.locks/").await.unwrap()
}

/// The lock `txn_id` takes on `key` in phase 2.
async fn hold_lock(backend: &LocalBackend, cipher: &Cipher, key: &str, txn_id: &str) {
    let lock = LockRecord {
        format: crate::RecordFormat::CURRENT,
        txn_id: txn_id.into(),
        acquired_at_ms: 1,
    };
    assert_eq!(
        put_json(backend, &lock_key(key).unwrap(), &lock, None, cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
}

async fn records(backend: &LocalBackend) -> Vec<String> {
    list_all_keys(backend, ".conf/txn-update/")
        .await
        .unwrap()
        .into_iter()
        .filter(|key| !key.contains("/.locks/"))
        .collect()
}

/// The core mutual-exclusion claim: an overlapping transaction can't slip in.
#[tokio::test]
async fn a_key_locked_by_another_transaction_blocks_the_batch() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = backend_and_cipher(dir.path(), LocalEngine::Files);
    assert_eq!(put_json(&backend, "a", &1i64, None, &cipher).await.unwrap(), Cas::Ok);
    let etag = etag_of(&backend, "a").await.unwrap();
    // Simulate another transaction holding "a".
    assert_eq!(
        put_json(&backend, &lock_key("a").unwrap(), &LockRecord::default(), None, &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );

    let report = run_update(
        &backend,
        &cipher,
        vec![UpdateOp::update("a".into(), &2i64, &etag).unwrap()],
    )
    .await
    .unwrap();

    assert!(!report.is_committed(), "{report:?}");
    assert_eq!(value_at(&backend, &cipher, "a").await, Some(1));
    assert_eq!(
        locks(&backend).await.len(),
        1,
        "the other transaction's lock must be left alone, not stolen"
    );
    assert!(
        records(&backend).await.is_empty(),
        "the aborted attempt's record must be gone"
    );
}

/// A `Preparing` record means the commit point was never reached, so nothing
/// was applied and recovery's job is to let go of the locks.
#[tokio::test]
async fn recovery_rolls_back_a_stale_preparing_record() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = backend_and_cipher(dir.path(), LocalEngine::Files);
    assert_eq!(put_json(&backend, "a", &1i64, None, &cipher).await.unwrap(), Cas::Ok);
    let record = UpdateRecord {
        format: crate::RecordFormat::CURRENT,
        txn_id: "dead".into(),
        status: UpdateStatus::Preparing,
        started_at_ms: 1,
        ops: vec![UpdateOp::update("a".into(), &2i64, "whatever").unwrap()],
    };
    assert_eq!(
        put_json(&backend, &record_key("dead"), &record, None, &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    hold_lock(&backend, &cipher, "a", "dead").await;

    let recovered = recover_stale_updates(&backend, &cipher, Duration::from_millis(1))
        .await
        .unwrap();

    assert_eq!(recovered.recovered, 1);
    assert_eq!(
        value_at(&backend, &cipher, "a").await,
        Some(1),
        "a preparing transaction had applied nothing, so nothing changes"
    );
    assert!(locks(&backend).await.is_empty(), "its locks must be released");
    assert!(records(&backend).await.is_empty());
}

/// A `Committed` record already happened; recovery must finish it, not undo it.
#[tokio::test]
async fn recovery_rolls_a_stale_committed_record_forward() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = backend_and_cipher(dir.path(), LocalEngine::Files);
    assert_eq!(put_json(&backend, "a", &1i64, None, &cipher).await.unwrap(), Cas::Ok);
    assert_eq!(put_json(&backend, "b", &1i64, None, &cipher).await.unwrap(), Cas::Ok);
    let a_etag = etag_of(&backend, "a").await.unwrap();
    let b_etag = etag_of(&backend, "b").await.unwrap();
    // "a" already applied before the crash, "b" did not.
    assert_eq!(
        put_json(&backend, "a", &2i64, Some(&a_etag), &cipher).await.unwrap(),
        Cas::Ok
    );
    let record = UpdateRecord {
        format: crate::RecordFormat::CURRENT,
        txn_id: "half".into(),
        status: UpdateStatus::Committed,
        started_at_ms: 1,
        ops: vec![
            UpdateOp::update("a".into(), &2i64, &a_etag).unwrap(),
            UpdateOp::update("b".into(), &2i64, &b_etag).unwrap(),
        ],
    };
    assert_eq!(
        put_json(&backend, &record_key("half"), &record, None, &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    for key in ["a", "b"] {
        hold_lock(&backend, &cipher, key, "half").await;
    }

    let recovered = recover_stale_updates(&backend, &cipher, Duration::from_millis(1))
        .await
        .unwrap();

    assert_eq!(recovered.recovered, 1);
    assert_eq!(
        value_at(&backend, &cipher, "a").await,
        Some(2),
        "already applied, stays"
    );
    assert_eq!(
        value_at(&backend, &cipher, "b").await,
        Some(2),
        "the missing half of a committed transaction must be completed"
    );
    assert!(locks(&backend).await.is_empty());
    assert!(records(&backend).await.is_empty());
}

/// Regression test for a real bug, not just an efficiency gap: comparing
/// re-sealed *ciphertext* to decide "did our own earlier attempt already
/// write this?" can never work, since `Cipher::seal` issues a fresh random
/// nonce every call -- two seals of identical plaintext are never
/// byte-equal. `apply` must compare what the bytes decrypt to instead, or
/// every retry falls through to a redundant re-write and gets misreported
/// in `overwrote_unlocked` as if an unlocked writer had touched the key.
#[tokio::test]
async fn apply_recognizes_an_op_already_applied_by_a_prior_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = backend_and_cipher(dir.path(), LocalEngine::Files);
    assert_eq!(put_json(&backend, "a", &1i64, None, &cipher).await.unwrap(), Cas::Ok);
    let original_etag = etag_of(&backend, "a").await.unwrap();
    // A prior (crashed) attempt already applied this exact op.
    assert_eq!(
        put_json(&backend, "a", &2i64, Some(&original_etag), &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );

    let record = UpdateRecord {
        format: crate::RecordFormat::CURRENT,
        txn_id: "retry".into(),
        status: UpdateStatus::Committed,
        started_at_ms: 1,
        ops: vec![UpdateOp::update("a".into(), &2i64, &original_etag).unwrap()],
    };
    hold_lock(&backend, &cipher, "a", "retry").await;

    let mut overwrote = Overwritten::default();
    let _ = apply(&backend, &cipher, &record, &mut overwrote).await.unwrap();
    let overwrote = overwrote.keys;

    assert!(
        overwrote.is_empty(),
        "a value that already matches this op's own target must be recognized as ours, not \
         reported as an unlocked overwrite: {overwrote:?}"
    );
    assert_eq!(value_at(&backend, &cipher, "a").await, Some(2));
}

#[tokio::test]
async fn recovery_leaves_a_young_transaction_alone() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = backend_and_cipher(dir.path(), LocalEngine::Files);
    let record = UpdateRecord {
        format: crate::RecordFormat::CURRENT,
        txn_id: "live".into(),
        status: UpdateStatus::Preparing,
        started_at_ms: crate::txn_update::now_ms(),
        ops: vec![UpdateOp::create("a".into(), &1i64).unwrap()],
    };
    assert_eq!(
        put_json(&backend, &record_key("live"), &record, None, &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    hold_lock(&backend, &cipher, "a", "live").await;

    let recovered = recover_stale_updates(&backend, &cipher, Duration::from_secs(60))
        .await
        .unwrap();

    assert_eq!(
        recovered.recovered, 0,
        "a transaction still in flight must not be dismantled"
    );
    assert_eq!(locks(&backend).await.len(), 1);
    assert_eq!(records(&backend).await.len(), 1);
}

/// A plain write doesn't take locks, so it can land mid-transaction. The
/// transaction wins — and says which keys that happened to.
#[tokio::test]
async fn an_unlocked_write_is_overwritten_and_reported() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = backend_and_cipher(dir.path(), LocalEngine::Files);
    assert_eq!(put_json(&backend, "a", &1i64, None, &cipher).await.unwrap(), Cas::Ok);
    let a_etag = etag_of(&backend, "a").await.unwrap();
    // A committed record whose expected etag no longer matches, exactly what a
    // non-participating writer leaves behind.
    assert_eq!(
        put_json(&backend, "a", &99i64, Some(&a_etag), &cipher).await.unwrap(),
        Cas::Ok
    );
    let record = UpdateRecord {
        format: crate::RecordFormat::CURRENT,
        txn_id: "raced".into(),
        status: UpdateStatus::Committed,
        started_at_ms: 1,
        ops: vec![UpdateOp::update("a".into(), &2i64, &a_etag).unwrap()],
    };
    assert_eq!(
        put_json(&backend, &record_key("raced"), &record, None, &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    hold_lock(&backend, &cipher, "a", "raced").await;

    recover_stale_updates(&backend, &cipher, Duration::from_millis(1))
        .await
        .unwrap();

    assert_eq!(
        value_at(&backend, &cipher, "a").await,
        Some(2),
        "a committed transaction must not be left half-applied"
    );
}

#[tokio::test]
async fn recovery_finishes_an_abandoned_aborting_record() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = backend_and_cipher(dir.path(), LocalEngine::Files);
    let record = UpdateRecord {
        format: crate::RecordFormat::CURRENT,
        txn_id: "swept".into(),
        status: UpdateStatus::Aborting,
        started_at_ms: 1,
        ops: vec![UpdateOp::create("a".into(), &1i64).unwrap()],
    };
    assert_eq!(
        put_json(&backend, &record_key("swept"), &record, None, &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    hold_lock(&backend, &cipher, "a", "swept").await;

    let recovered = recover_stale_updates(&backend, &cipher, Duration::from_millis(1))
        .await
        .unwrap();

    assert_eq!(
        recovered.recovered, 1,
        "a sweep that died mid-abort must be finished by the next one"
    );
    assert!(locks(&backend).await.is_empty());
    assert!(records(&backend).await.is_empty());
}
