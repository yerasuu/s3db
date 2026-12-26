use super::*;
use crate::Cas;
use crate::local::LocalBackend;
use crate::payload::get_json;

fn test_backend_and_cipher(root: &std::path::Path) -> (LocalBackend, Cipher) {
    test_backend_and_cipher_with(root, crate::config::LocalEngine::Files)
}

fn test_backend_and_cipher_with(root: &std::path::Path, engine: crate::config::LocalEngine) -> (LocalBackend, Cipher) {
    let backend = LocalBackend::new(&crate::config::LocalParams {
        bucket: root.to_string_lossy().to_string(),
        engine,
    });
    let cipher = Cipher::derive("test passphrase", &[11u8; crate::cipher::SALT_LEN]).unwrap();
    (backend, cipher)
}

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
struct Widget {
    count: u32,
}

#[tokio::test]
async fn rerun_after_partial_crash_treats_the_already_applied_op_as_ours() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let ops = vec![
        TxnOp::create("a.json".to_string(), &Widget { count: 1 }).unwrap(),
        TxnOp::create("b.json".to_string(), &Widget { count: 2 }).unwrap(),
        TxnOp::create("c.json".to_string(), &Widget { count: 3 }).unwrap(),
    ];
    // Simulates a crash after a previous `run` wrote its own txn record and
    // applied only this one op, then died before reaching the next op --
    // the record is what makes this a genuine "my own prior attempt",
    // distinct from some unrelated write that merely happens to match.
    let sealed: Vec<_> = ops.iter().map(|op| seal_op(&cipher, op).unwrap()).collect();
    let crashed_record = TxnRecord {
        format: crate::RecordFormat::CURRENT,
        txn_id: "crashed-attempt".to_string(),
        status: TxnStatus::Preparing,
        started_at_ms: 0,
        ops: ops.clone(),
        sealed_hashes: sealed.iter().map(|body| sealed_hash(body)).collect(),
        swept_at_ms: None,
        ended: false,
    };
    assert_eq!(
        put_json(
            &backend,
            &txn_key(&crashed_record.txn_id),
            &crashed_record,
            None,
            &cipher
        )
        .await
        .unwrap(),
        Cas::Ok
    );
    assert_eq!(
        backend.put_cas(&ops[0].key, sealed[0].clone(), None).await.unwrap(),
        Cas::Ok
    );

    let cas = run(&backend, &cipher, ops).await.unwrap();
    assert_eq!(cas, Cas::Ok);
    for (key, expected) in [("a.json", 1), ("b.json", 2), ("c.json", 3)] {
        let (value, etag) = get_json::<Widget>(&backend, key, &cipher).await.unwrap();
        assert_eq!(value.count, expected);
        assert!(etag.is_some());
    }
    // The crashed attempt's own record isn't this `run` call's to clean up
    // -- that's `recover_stale`'s job, once it's old enough. `run` only ever
    // deletes the record it itself wrote.
    assert_eq!(
        list_all_keys(&backend, ".conf/txn/").await.unwrap(),
        vec![txn_key(&crashed_record.txn_id)]
    );
}

#[tokio::test]
async fn recover_stale_rolls_back_an_abandoned_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let op = TxnOp::create("a.json".to_string(), &Widget { count: 1 }).unwrap();
    let sealed = seal_op(&cipher, &op).unwrap();
    let record = TxnRecord {
        format: crate::RecordFormat::CURRENT,
        txn_id: "deadbeef".to_string(),
        status: TxnStatus::Preparing,
        started_at_ms: 0, // arbitrarily old
        ops: vec![op.clone()],
        sealed_hashes: vec![sealed_hash(&sealed)],
        swept_at_ms: None,
        ended: false,
    };
    assert_eq!(
        put_json(&backend, &txn_key(&record.txn_id), &record, None, &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    // Simulates the real partial-apply a crashed `run` would leave behind.
    assert_eq!(backend.put_cas(&op.key, sealed, None).await.unwrap(), Cas::Ok);

    let recovered = recover_stale(&backend, &cipher, Duration::ZERO).await.unwrap();
    assert_eq!(recovered, 1);
    let (_, etag) = get_json::<Widget>(&backend, &op.key, &cipher).await.unwrap();
    assert!(etag.is_none());
    // Kept for a second look, in case the attempt was only stalled.
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(recover_stale(&backend, &cipher, Duration::ZERO).await.unwrap(), 0);
    assert!(list_all_keys(&backend, ".conf/txn/").await.unwrap().is_empty());
}
