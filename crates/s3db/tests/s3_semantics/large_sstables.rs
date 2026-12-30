//! Compaction reads whole SSTables, which can be larger than what the driver takes into memory for others.

use super::*;
use s3db::{Acknowledge, S3Params, Table, TableConfig, WriterAccess};

#[tokio::test]
async fn an_sstable_over_the_limit_of_reads_is_compacted() {
    const LIMIT: u64 = 32 * 1024 * 1024;
    let (fake, _) = Fake::start(Endpoint::Aws).await;
    let mut params = S3Params::new("b", "AKIDEXAMPLE", "secret".to_string().into());
    params.endpoint_url = Some(format!("http://{}", fake.addr));
    params.path_style = true;
    params.allow_insecure_http = true;
    params.max_get_bytes = LIMIT;
    // The decorators of this crate have to let the driver know as well.
    let s3 = build_backend(&BackendConfig::S3(params)).unwrap();
    let s3 = build_resilient_backend(s3, ResilienceConfig::default(), Arc::new(NoopMetrics)).backend;
    let dir = tempfile::tempdir().unwrap();
    let cipher = Cipher::from_key(&[7; 32], CipherAlgorithm::default());
    let config = TableConfig::new(s3.clone(), cipher, "t", dir.path().join("t.wal"));
    let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    for row in 0..9u8 {
        let mut value = vec![0; 4 * 1024 * 1024];
        // So that compression doesn't get it under the limit.
        getrandom::fill(&mut value).unwrap();
        table.put(vec![row], value).await.unwrap();
    }
    table.flush().await.unwrap().unwrap();
    let listed = s3.list_prefix("t/sst/").await.unwrap();
    assert!(matches!(listed.as_slice(), [(_, size)] if *size > LIMIT), "{listed:?}");
    assert_eq!(
        ErrorKind::of(&s3.get(&listed[0].0).await.unwrap_err()),
        ErrorKind::Refused
    );

    table.put(b"small".to_vec(), b"v".to_vec()).await.unwrap();
    table.flush().await.unwrap().unwrap();
    let report = table.compact().await.unwrap();
    assert_eq!(
        (report.sstables_before, report.sstables_after, report.rows_after),
        (2, 1, 10)
    );
}
