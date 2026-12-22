//! A table with a schema only ever holds rows it can flush.

use s3db::{
    Backend, Cipher, ColumnDef, LocalBackend, LocalEngine, LocalParams, Schema, Table, TableConfig, Value, ValueKind,
};
use std::path::Path;
use std::sync::Arc;

#[allow(deprecated)]
fn config(dir: &Path) -> TableConfig {
    let bucket: Arc<dyn Backend> = Arc::new(LocalBackend::new(&LocalParams {
        bucket: dir.join("bucket").to_string_lossy().into_owned(),
        engine: LocalEngine::Files,
    }));
    let cipher = Cipher::derive("lsm typed passphrase", &[8u8; 16]).unwrap();
    TableConfig::new(bucket, cipher, "t", dir.join("t.wal"))
}

fn numbers() -> Schema {
    Schema::new(vec![ColumnDef {
        name: "n".into(),
        kind: ValueKind::Int64,
    }])
}

#[tokio::test]
async fn bytes_that_are_not_a_row_are_refused_and_never_block_a_flush() {
    let dir = tempfile::tempdir().unwrap();
    let table = Table::open(config(dir.path()).with_schema(numbers())).await.unwrap();
    table.put_typed(b"typed".to_vec(), vec![Value::Int64(1)]).await.unwrap();

    let wrong_kind = rmp_serde::to_vec_named(&[Value::Bool(true)]).unwrap();
    let too_many = rmp_serde::to_vec_named(&[Value::Int64(1), Value::Int64(2)]).unwrap();
    for bytes in [b"not a row".to_vec(), Vec::new(), wrong_kind, too_many] {
        let refused = table.put(b"bad".to_vec(), bytes.clone()).await;
        assert!(refused.is_err(), "accepted {bytes:?}");
    }
    assert_eq!(table.get(b"bad").await.unwrap(), None);

    // Already encoded rows are still welcome.
    let row = rmp_serde::to_vec_named(&[Value::Int64(2)]).unwrap();
    table.put(b"encoded".to_vec(), row).await.unwrap();
    assert_eq!(table.flush().await.unwrap().unwrap().row_count, 2);
    assert_eq!(table.get_typed(b"typed").await.unwrap(), Some(vec![Value::Int64(1)]));
    assert_eq!(table.get_typed(b"encoded").await.unwrap(), Some(vec![Value::Int64(2)]));
}

/// A log from before `put` checked its bytes can still hold such a row.
#[tokio::test]
async fn a_bad_row_already_in_the_log_is_named_and_can_be_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let untyped = Table::open(config(dir.path())).await.unwrap();
    let wrong_kind = rmp_serde::to_vec_named(&[Value::Bool(true)]).unwrap();
    untyped.put(b"bad".to_vec(), wrong_kind).await.unwrap();
    drop(untyped);

    let table = Table::open(config(dir.path()).with_schema(numbers())).await.unwrap();
    let error = format!("{:#}", table.flush().await.unwrap_err());
    assert!(error.contains(&format!("{:?}", b"bad")), "which row? {error}");
    table.delete(b"bad".to_vec()).await.unwrap();
    table.flush().await.unwrap().unwrap();
}

/// A null is stored exactly like the gap a deleted row leaves, so it is the
/// row being alive that tells them apart.
#[tokio::test]
async fn a_json_null_reads_back_and_does_not_hide_the_rest_of_its_block() {
    let schema = Schema::new(vec![
        ColumnDef {
            name: "n".into(),
            kind: ValueKind::Int64,
        },
        ColumnDef {
            name: "extra".into(),
            kind: ValueKind::Json,
        },
    ]);
    let row = |n, extra| vec![Value::Int64(n), Value::Json(extra)];
    let dir = tempfile::tempdir().unwrap();
    let table = Table::open(config(dir.path()).with_schema(schema)).await.unwrap();
    let null = row(1, serde_json::Value::Null);
    let full = row(2, serde_json::json!({"a": null}));
    table.put_typed(b"null".to_vec(), null.clone()).await.unwrap();
    table.put_typed(b"full".to_vec(), full.clone()).await.unwrap();
    table.delete(b"gone".to_vec()).await.unwrap();
    table.flush().await.unwrap().unwrap();

    let live = vec![(b"full".to_vec(), full.clone()), (b"null".to_vec(), null.clone())];
    assert_eq!(table.get_typed(b"null").await.unwrap(), Some(null));
    assert_eq!(table.get_typed(b"full").await.unwrap(), Some(full));
    assert_eq!(table.get_typed(b"gone").await.unwrap(), None);
    assert_eq!(table.scan_typed(None, None).await.unwrap(), live);

    table.delete(b"gone".to_vec()).await.unwrap();
    table.flush().await.unwrap().unwrap();
    table.compact().await.unwrap();
    assert_eq!(table.scan_typed(None, None).await.unwrap(), live);
}
