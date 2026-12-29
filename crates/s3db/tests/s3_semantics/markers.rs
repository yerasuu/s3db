//! What is undone or released on an endpoint without conditional deletes: nobody else's
//! write goes with it, and what stays in its place is nothing to every reader.

use super::*;
use s3db::{SecondaryIndex, delete_prefix, object_exists};

const UNCONDITIONAL: [Endpoint; 2] = [Endpoint::DeletesAnyway, Endpoint::RefusesConditionalDelete];
const MARKER: &[u8] = b"s3db deleted object\n";

/// Another writer stores `body` at `key` right before the request that would remove what is
/// there, whichever that is.
fn write_before_removal(fake: &Fake, key: &str, body: &[u8]) {
    for method in ["PUT", "DELETE"] {
        fake.next(&format!("{method} {key}"), Mishap::Write(body.to_vec()));
    }
}

fn stored(fake: &Fake, key: &str) -> Option<Vec<u8>> {
    fake.objects.lock().unwrap().get(key).map(|(body, _)| body.clone())
}

/// Runs a batch of `data/a` and `data/b` that dies when it gets to `data/b`.
async fn die_halfway(fake: &Fake, s3: &dyn Backend) {
    let ops = vec![
        TxnOp::create("data/a".into(), &1i64).unwrap(),
        TxnOp::create("data/b".into(), &2i64).unwrap(),
    ];
    fake.next("PUT data/b", Mishap::Fail);
    assert!(txn::run(s3, &cipher(), ops).await.is_err());
    assert!(
        stored(fake, "data/a").is_some(),
        "a transient failure leaves it to the sweep"
    );
}

/// The write of a retry that took the key over, already reported as committed.
#[tokio::test]
async fn undoing_a_transaction_keeps_what_was_written_right_before_the_delete() {
    for endpoint in UNCONDITIONAL {
        let (fake, s3) = Fake::start(endpoint).await;
        die_halfway(&fake, &*s3).await;
        write_before_removal(&fake, "data/a", b"committed by a retry");

        assert_eq!(sweep(&*s3).await, 1);
        assert_eq!(stored(&fake, "data/a").as_deref(), Some(&b"committed by a retry"[..]));
    }
}

/// One of these is confirmed by its holder just as it is being released.
#[tokio::test]
async fn releasing_a_claim_keeps_one_made_right_before_the_delete() {
    let plain = SecondaryIndex::new("idx", "email", Segment::Raw);
    let sharded = ShardedIndex::new("idx", "name", Segment::Raw);
    for endpoint in UNCONDITIONAL {
        let (fake, s3) = Fake::start(endpoint).await;
        assert!(plain.claim_once(&*s3, &cipher(), "x", &1u32).await.unwrap());
        assert!(sharded.claim_once(&*s3, &cipher(), "x", &1u32).await.unwrap());
        let keys: Vec<String> = fake.keys().into_iter().filter(|key| key.contains('x')).collect();
        assert_eq!(keys.len(), 2, "{keys:?}");
        for key in &keys {
            let newer = cipher().seal(key, &[2], CompressionStrategy::None).unwrap();
            write_before_removal(&fake, key, &newer);
        }

        assert!(!plain.release_if_held_by(&*s3, &cipher(), "x", &1u32).await.unwrap());
        sharded.release(&*s3, &cipher(), "x").await.unwrap();

        assert_eq!(plain.resolve(&*s3, &cipher(), "x").await.unwrap().0, Some(2u32));
        assert_eq!(sharded.resolve(&*s3, &cipher(), "x").await.unwrap().0, Some(2u32));
    }
}

#[tokio::test]
async fn an_undone_key_is_absent_for_every_reader_and_can_be_created_again() {
    for endpoint in UNCONDITIONAL {
        let (fake, s3) = Fake::start(endpoint).await;
        die_halfway(&fake, &*s3).await;
        assert_eq!(sweep(&*s3).await, 1);
        assert_eq!(stored(&fake, "data/a").as_deref(), Some(MARKER));
        fake.store("data/c", b"live");

        assert_eq!(s3.get("data/a").await.unwrap(), (Vec::new(), None));
        for (offset, len) in [(0, 0), (0, 20), (5, 3)] {
            let err = s3.get_range("data/a", offset, len).await.unwrap_err();
            assert_eq!(ErrorKind::of(&err), ErrorKind::NotFound, "{err:#}");
        }
        #[cfg(feature = "streaming")]
        {
            let dir = tempfile::tempdir().unwrap();
            let dest = dir.path().join("dest");
            let err = s3.get_stream("data/a", &dest).await.unwrap_err();
            assert_eq!(ErrorKind::of(&err), ErrorKind::NotFound, "{err:#}");
            assert!(!dest.exists());
        }
        assert!(!object_exists(&*s3, "data/a").await.unwrap());
        assert_eq!(s3.list_prefix("data/").await.unwrap(), [("data/c".to_string(), 4)]);
        let page = s3.list_page("data/", None, 1).await.unwrap();
        assert_eq!(
            page.entries,
            [("data/c".to_string(), 4)],
            "a page of markers isn't the end"
        );

        let ops = vec![
            TxnOp::create("data/a".into(), &3i64).unwrap(),
            TxnOp::create("data/b".into(), &4i64).unwrap(),
        ];
        assert_eq!(txn::run(&*s3, &cipher(), ops).await.unwrap(), Cas::Ok);
        assert_eq!(get_json::<i64>(&*s3, "data/a", &cipher()).await.unwrap().0, 3);
        assert_eq!(
            s3.put_cas("data/a", b"late".to_vec(), None).await.unwrap(),
            Cas::Conflict
        );
        assert!(delete_prefix(&*s3, "data/").await.unwrap().is_complete());
    }
}

/// Two creates over the same marker: only one can have it.
#[tokio::test]
async fn a_create_does_not_overwrite_one_that_replaced_the_marker_first() {
    let (fake, s3) = Fake::start(Endpoint::DeletesAnyway).await;
    fake.store("k", MARKER);
    fake.next("HEAD k", Mishap::Write(MARKER.to_vec()));
    assert_eq!(s3.put_cas("k", b"first".to_vec(), None).await.unwrap(), Cas::Ok);

    fake.store("k", MARKER);
    // The etag here isn't the MD5 of the body, so the marker is read as well.
    fake.next("GET k", Mishap::Write(b"other".to_vec()));
    assert_eq!(s3.put_cas("k", b"second".to_vec(), None).await.unwrap(), Cas::Conflict);
    assert_eq!(stored(&fake, "k").as_deref(), Some(&b"other"[..]));
}

/// An object as long as a marker is one like any other.
#[tokio::test]
async fn an_object_the_size_of_a_marker_is_not_taken_for_one() {
    let (fake, s3) = Fake::start(Endpoint::DeletesAnyway).await;
    let body = vec![b'x'; MARKER.len()];
    fake.store("k", &body);
    assert_eq!(s3.get("k").await.unwrap().0, body);
    assert_eq!(s3.get_range("k", 0, body.len() as u64).await.unwrap(), body);
    assert_eq!(
        s3.list_prefix("").await.unwrap(),
        [("k".to_string(), body.len() as u64)]
    );
    assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Conflict);
}

/// The locks are taken over their own markers, batch after batch.
#[tokio::test]
async fn updates_go_on_where_locks_leave_markers() {
    for endpoint in UNCONDITIONAL {
        let (_fake, s3) = Fake::start(endpoint).await;
        for value in 0..3i64 {
            let (_, etag) = s3.get("data/a").await.unwrap();
            let op = match etag {
                Some(etag) => UpdateOp::update("data/a".into(), &value, &etag).unwrap(),
                None => UpdateOp::create("data/a".into(), &value).unwrap(),
            };
            assert!(run_update(&*s3, &cipher(), vec![op]).await.unwrap().is_committed());
            assert_eq!(get_json::<i64>(&*s3, "data/a", &cipher()).await.unwrap().0, value);
        }
        assert!(s3.list_prefix(".conf/txn-update/").await.unwrap().is_empty());
    }
}

/// Where the endpoint can delete on condition nothing is left behind.
#[tokio::test]
async fn no_marker_is_left_where_the_etag_is_checked() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    die_halfway(&fake, &*s3).await;
    assert_eq!(sweep(&*s3).await, 1);
    assert_eq!(stored(&fake, "data/a"), None);
}

/// A marker needs nothing of the probe, which the credentials may not be allowed to finish.
#[tokio::test]
async fn a_refused_probe_does_not_bring_back_the_plain_delete() {
    let (fake, s3) = Fake::start(Endpoint::DeniesDeletingProbes).await;
    die_halfway(&fake, &*s3).await;
    write_before_removal(&fake, "data/a", b"newer");
    assert_eq!(sweep(&*s3).await, 1);
    assert_eq!(stored(&fake, "data/a").as_deref(), Some(&b"newer"[..]));
    assert_eq!(fake.count("DELETE data/"), 0);
}
