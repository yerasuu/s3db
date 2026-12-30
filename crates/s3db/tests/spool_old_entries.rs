//! Writes queued by the versions that stored a body as a list of numbers: they are owed as any other.
//! `compat.rs` has files that those versions wrote.

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use s3db::{Backend, LocalBackend, LocalEngine, LocalParams, SpooledBackend};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

const TABLE: redb::TableDefinition<&str, &[u8]> = redb::TableDefinition::new("pending_writes");

/// As 0.8.x wrote it, `accepted` aside, which builds of 0.9.0 from before its release added.
#[derive(serde::Serialize)]
struct OldWrite {
    key: &'static str,
    expected_etag: Option<String>,
    body: Vec<u8>,
    order: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    accepted: Option<bool>,
}

fn spool_file(spool: &Path) -> PathBuf {
    let paths = std::fs::read_dir(spool).unwrap().map(|entry| entry.unwrap().path());
    let mut files = paths.filter(|path| path.extension().is_some_and(|extension| extension == "redb"));
    let file = files.next().unwrap();
    assert!(files.next().is_none());
    file
}

#[tokio::test]
async fn a_write_in_the_old_form_is_not_lost() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("store").to_string_lossy().into_owned();
    let store: Arc<dyn Backend> = Arc::new(LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb)));
    let spool = dir.path().join("spool");
    // One in the form of today, in the same file.
    let dead = SpooledBackend::new(store.clone(), &spool);
    dead.enqueue("new", b"new".to_vec(), None).await.unwrap();
    drop(dead);
    let file = spool_file(&spool);
    let body: Vec<u8> = (0..=255).cycle().take(5000).collect();
    let old = |key, order, accepted| OldWrite {
        key,
        expected_etag: None,
        body: body.clone(),
        order,
        accepted,
    };
    {
        let db = redb::Database::open(&file).unwrap();
        let txn = db.begin_write().unwrap();
        for (op_id, write) in [
            ("0a", old("accepted", 1, Some(true))),
            ("0b", old("of 0.8", 2, None)),
            ("0c", old("empty", 3, Some(true))),
        ] {
            let write = OldWrite {
                body: if write.key == "empty" { Vec::new() } else { write.body },
                ..write
            };
            let write = rmp_serde::to_vec_named(&write).unwrap();
            txn.open_table(TABLE).unwrap().insert(op_id, write.as_slice()).unwrap();
        }
        txn.commit().unwrap();
    }
    let handle = std::fs::File::open(&file).unwrap();
    handle
        .set_modified(SystemTime::now() - Duration::from_secs(120))
        .unwrap();

    let report = SpooledBackend::new(store.clone(), &spool)
        .recover_pending()
        .await
        .unwrap();

    assert_eq!((report.resolved, report.set_aside, report.still_pending), (3, 1, 0));
    assert_eq!(store.get("new").await.unwrap().0, b"new");
    assert!(store.get("accepted").await.unwrap().0 == body);
    assert_eq!(store.get("empty").await.unwrap().0, b"");
    // Its caller was told that it had failed, so somebody has to look at it.
    let kept = std::fs::read_dir(spool.join("rejected"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let kept: serde_json::Value = serde_json::from_slice(&std::fs::read(kept.path()).unwrap()).unwrap();
    assert_eq!(kept["key"], "of 0.8");
    assert!(BASE64.decode(kept["body"].as_str().unwrap()).unwrap() == body);
}
