//! A table with a schema only ever holds rows it can flush.

use s3db::ErrorKind;
use s3db::{
    Acknowledge, Backend, Cipher, ColumnDef, LocalBackend, LocalEngine, LocalParams, Predicate, Schema, Table,
    TableConfig, Value, ValueKind, WriterAccess,
};
use std::path::Path;
use std::sync::Arc;

#[allow(deprecated)]
fn config(dir: &Path) -> TableConfig {
    let bucket: Arc<dyn Backend> = Arc::new(LocalBackend::new(&LocalParams::new(
        dir.join("bucket").to_string_lossy().into_owned(),
        LocalEngine::Files,
    )));
    let cipher = Cipher::derive("lsm typed passphrase", &[8u8; 16]).unwrap();
    TableConfig::new(bucket, cipher, "t", dir.join("t.wal"))
}

fn numbers() -> Schema {
    Schema::new(vec![ColumnDef::new("n", ValueKind::Int64)])
}

#[tokio::test]
async fn bytes_that_are_not_a_row_are_refused_and_never_block_a_flush() {
    let dir = tempfile::tempdir().unwrap();
    let table = Table::open(
        config(dir.path()).with_schema(numbers()),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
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
    let untyped = Table::open(config(dir.path()), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    let wrong_kind = rmp_serde::to_vec_named(&[Value::Bool(true)]).unwrap();
    untyped.put(b"bad".to_vec(), wrong_kind).await.unwrap();
    drop(untyped);

    let table = Table::open(
        config(dir.path()).with_schema(numbers()),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    let error = table.flush().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{:#}", error);
    let error = format!("{error:#}");
    assert!(error.contains(&format!("{:?}", b"bad")), "which row? {error}");
    table.delete(b"bad".to_vec()).await.unwrap();
    table.flush().await.unwrap().unwrap();
}

/// A null is stored exactly like the gap a deleted row leaves, so it is the
/// row being alive that tells them apart.
#[tokio::test]
async fn a_json_null_reads_back_and_does_not_hide_the_rest_of_its_block() {
    let schema = Schema::new(vec![
        ColumnDef::new("n", ValueKind::Int64),
        ColumnDef::new("extra", ValueKind::Json),
    ]);
    let row = |n, extra| vec![Value::Int64(n), Value::Json(extra)];
    let dir = tempfile::tempdir().unwrap();
    let table = Table::open(
        config(dir.path()).with_schema(schema),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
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

fn nested_json(depth: usize) -> Value {
    Value::Json((0..depth).fold(serde_json::Value::Null, |inner, _| {
        serde_json::Value::Array(vec![inner])
    }))
}

fn nested_array(depth: usize) -> Value {
    (0..depth).fold(Value::Int64(1), |inner, _| Value::Array(vec![inner]))
}

/// MessagePack is only decoded down to a certain depth, and a row sits deeper
/// in a block than on its own.
#[test]
fn a_nested_row_is_either_refused_or_flushed_readable() {
    // Decoding a thousand levels in an unoptimized build takes more stack than
    // a test thread has.
    let run = || {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build();
        runtime.unwrap().block_on(nested_rows());
    };
    let thread = std::thread::Builder::new().stack_size(64 * 1024 * 1024);
    thread.spawn(run).unwrap().join().unwrap();
}

async fn nested_rows() {
    type Nested = fn(usize) -> Value;
    let cases: [(ValueKind, Nested); 2] = [(ValueKind::Json, nested_json), (ValueKind::Array, nested_array)];
    for (kind, nested) in cases {
        let dir = tempfile::tempdir().unwrap();
        let schema = Schema::new(vec![ColumnDef::new("v", kind)]);
        let table = Table::open(
            config(dir.path()).with_schema(schema),
            WriterAccess::SingleProcess,
            Acknowledge::InLocalLog,
        )
        .await
        .unwrap();
        let (mut accepted, mut refused) = (0, 0);
        for depth in 1010..1030usize {
            let key = depth.to_be_bytes().to_vec();
            let row = vec![nested(depth)];
            let bytes = rmp_serde::to_vec_named(&row).unwrap();
            let typed = table.put_typed(key.clone(), row.clone()).await;
            assert_eq!(
                typed.is_ok(),
                table.put(key.clone(), bytes).await.is_ok(),
                "{kind:?} {depth}"
            );
            if typed.is_err() {
                refused += 1;
                continue;
            }
            accepted += 1;
            table
                .flush()
                .await
                .unwrap_or_else(|e| panic!("{kind:?} {depth}: {e:#}"));
            let read = table.get_typed(&key).await;
            let read = read.unwrap_or_else(|e| panic!("{kind:?} {depth}: {e:#}"));
            assert!(read == Some(row), "{kind:?} {depth}");
        }
        assert!(
            accepted > 0 && refused > 0,
            "{kind:?}: {accepted} accepted, {refused} refused"
        );
        table.compact().await.unwrap();
        assert_eq!(table.scan(None, None).await.unwrap().len(), accepted, "{kind:?}");
    }
}

/// What a buggy writer, or a table opened with another schema, leaves behind.
/// Handing it over would give the caller a kind its schema rules out, and only a
/// later compaction would notice.
#[tokio::test]
async fn a_column_of_another_kind_than_the_schema_is_refused() {
    let of = |kind| Schema::new(vec![ColumnDef::new("n", kind)]);
    let dir = tempfile::tempdir().unwrap();
    let table = Table::open(
        config(dir.path()).with_schema(numbers()),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    table.put_typed(b"a".to_vec(), vec![Value::Int64(5)]).await.unwrap();
    table.flush().await.unwrap().unwrap();
    drop(table);

    // A timestamp is stored as the same integer, so only the kind differs.
    for kind in [ValueKind::Text, ValueKind::Timestamp] {
        let table = Table::open(
            config(dir.path()).with_schema(of(kind)),
            WriterAccess::SingleProcess,
            Acknowledge::InLocalLog,
        )
        .await
        .unwrap();
        let error = table.get_typed(b"a").await.expect_err("not of the declared kind");
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{:#}", error);
        let error = format!("{error:#}");
        assert!(
            error.contains("Int64") && error.contains(&format!("{kind:?}")),
            "{error}"
        );
        assert!(table.scan_typed(None, None).await.is_err(), "{kind:?}");
    }
    let table = Table::open(
        config(dir.path()).with_schema(numbers()),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    assert_eq!(table.get_typed(b"a").await.unwrap(), Some(vec![Value::Int64(5)]));
}

/// The rows a flush hasn't checked yet come from the log as they were written:
/// by a table without this schema, or by a version that took any bytes.
#[tokio::test]
async fn an_unflushed_row_of_another_type_is_refused_by_every_typed_read() {
    let wrong_rows = [
        vec![Value::Bool(true)],
        vec![Value::Timestamp(5)],
        vec![Value::Int64(1), Value::Int64(2)],
        Vec::new(),
    ];
    for wrong in wrong_rows {
        let dir = tempfile::tempdir().unwrap();
        let untyped = Table::open(config(dir.path()), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .unwrap();
        for (key, row) in [(b"bad", &wrong), (b"new", &vec![Value::Int64(7)])] {
            let row = rmp_serde::to_vec_named(row).unwrap();
            untyped.put(key.to_vec(), row).await.unwrap();
        }
        drop(untyped);

        let table = Table::open(
            config(dir.path()).with_schema(numbers()),
            WriterAccess::SingleProcess,
            Acknowledge::InLocalLog,
        )
        .await
        .unwrap();
        let error = table.get_typed(b"bad").await.expect_err("not of the declared type");
        let error = format!("{error:#}");
        assert!(error.contains(&format!("{:?}", b"bad")), "which row? {error}");
        assert!(table.scan_typed(None, None).await.is_err(), "{wrong:?}");
        let sevens = [Predicate::Eq(0, Value::Int64(7))];
        assert!(table.scan_typed_where(None, None, &sevens).await.is_err(), "{wrong:?}");

        // The rest stays readable, and so does everything once it is gone.
        let good = vec![(b"new".to_vec(), vec![Value::Int64(7)])];
        assert_eq!(table.get_typed(b"new").await.unwrap(), Some(vec![Value::Int64(7)]));
        assert_eq!(table.scan_typed(Some(b"c"), None).await.unwrap(), good);
        table.delete(b"bad".to_vec()).await.unwrap();
        assert_eq!(table.scan_typed(None, None).await.unwrap(), good);
        assert_eq!(table.scan_typed_where(None, None, &sevens).await.unwrap(), good);
    }
}
