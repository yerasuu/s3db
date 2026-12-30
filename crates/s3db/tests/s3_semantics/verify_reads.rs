//! What `s3db-inspect verify` asks a store for.

use super::*;
use s3db::db::{Database, NewDatabase, Options};
use std::time::Duration;

pub(super) const PASSPHRASE: &str = "verify reads passphrase";

/// A database that nobody checkpointed has all of its log after what is flushed, which tells what objects it needs
/// and is verified too.
#[tokio::test]
async fn verify_reads_each_record_of_a_log_once() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let cipher = s3db::bootstrap::get_or_create_cipher(s3.as_ref(), PASSPHRASE)
        .await
        .unwrap();
    let new = NewDatabase::new(10).with_retention(10);
    let database = Database::open_or_create(Arc::clone(&s3), cipher.into(), "app/main", new, Options::default())
        .await
        .unwrap();
    for table in ["a", "b", "c", "d"] {
        database.create_table(table, Duration::from_secs(60)).await.unwrap();
    }
    drop(database);
    let before: Vec<usize> = (1..=4).map(|lsn| reads(&fake, lsn)).collect();

    let (text, is_ok) = verify(&fake, "").await;
    assert!(is_ok, "{text}");
    // `FORMAT` and the records.
    assert!(
        text.contains("checked 5 object(s), 0 failed to decrypt, 0 skipped"),
        "{text}"
    );

    let by_verify: Vec<usize> = (1..=4).map(|lsn| reads(&fake, lsn) - before[lsn - 1]).collect();
    // The start of the first one is also asked for, which tells whether the log was trimmed.
    assert_eq!(by_verify, [2, 1, 1, 1]);
}

fn reads(fake: &Fake, lsn: usize) -> usize {
    let request = format!("GET app/main/log/0000000000000000/{lsn:04}");
    fake.seen
        .lock()
        .unwrap()
        .iter()
        .filter(|seen| **seen == request)
        .count()
}

/// Runs `s3db-inspect verify` on the bucket of `fake`: its output, and whether it succeeded.
pub(super) async fn verify(fake: &Fake, prefix: &str) -> (String, bool) {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("s3.json");
    let settings = serde_json::json!({
        "driver": "s3", "bucket": "b", "access_key_id": "AKIDEXAMPLE", "secret_access_key": "secret",
        "endpoint_url": format!("http://{}", fake.addr), "path_style": true, "allow_insecure_http": true,
    });
    std::fs::write(&config, settings.to_string()).unwrap();
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_s3db-inspect"));
    command.env("S3DB_PASSPHRASE", PASSPHRASE);
    command.env_remove("S3DB_RETIRED_PASSPHRASES");
    command.arg("--config").arg(&config).args(["verify", prefix]);
    // Elsewhere, as the fake answers from this thread.
    let output = tokio::task::spawn_blocking(move || command.output().unwrap());
    let output = output.await.unwrap();
    let text = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
    (text, output.status.success())
}
