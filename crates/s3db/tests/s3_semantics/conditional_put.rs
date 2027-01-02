//! A server that ignores the conditions of a `PUT` answers as if they had been met, and
//! whoever wrote last wins without anybody knowing. It has to be found out before anything
//! is written, and no other server may be taken for one.

use super::*;

const NOTES: Collection = Collection::new("notes");
const IGNORING: [(Endpoint, &str); 2] = [
    (Endpoint::IgnoresIfNoneMatch, "If-None-Match"),
    (Endpoint::IgnoresIfMatch, "If-Match"),
];

/// Right for one write after another only.
const OVERLAPPING: [(Endpoint, &str); 2] = [
    (Endpoint::TakesOverlapping("if-none-match"), "If-None-Match"),
    (Endpoint::TakesOverlapping("if-match"), "If-Match"),
];

/// The writes of a probe one after another, before those that race for one key.
const ALONE: usize = 3;
const WRITERS: usize = 4;
/// All of those of a probe that nothing goes wrong with: a race for each header.
const PROBE: usize = ALONE + 2 * WRITERS;

fn probe_puts(fake: &Fake) -> usize {
    fake.count(&format!("PUT {PUT_PROBE}"))
}

/// Has the first `earlier` writes of a probe go well, and then `mishap` with the next one.
fn next_probe(fake: &Fake, earlier: usize, mishap: Mishap) {
    let any = format!("PUT {PUT_PROBE}*");
    for _ in 0..earlier {
        fake.next(&any, Mishap::Nothing);
    }
    fake.next(&any, mishap);
}

#[track_caller]
fn assert_refused<T: std::fmt::Debug>(result: anyhow::Result<T>, header: &str) {
    let error = result.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(s3db::backend::is_permanent(&error), "{error:#}");
    let text = format!("{error:#}");
    assert!(text.contains("doesn't honour conditional writes"), "{text}");
    assert!(text.contains(&format!("ignores {header} on PUT")), "{text}");
}

#[track_caller]
fn assert_refused_for_overlaps<T: std::fmt::Debug>(result: anyhow::Result<T>, header: &str) {
    let error = result.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(s3db::backend::is_permanent(&error), "{error:#}");
    let text = format!("{error:#}");
    assert!(text.contains("conditional writes made at the same time"), "{text}");
    assert!(text.contains(&format!("with the same {header} for one key")), "{text}");
}

/// Two writers at once were both told that they had won, and one of the writes was gone.
#[tokio::test]
async fn a_server_that_takes_simultaneous_writes_gets_none() {
    for (endpoint, header) in OVERLAPPING {
        let (fake, s3) = Fake::start(endpoint).await;
        let s3 = retrying(s3);
        let etag = fake.store("k", b"theirs");
        let (one, other) = tokio::join!(
            s3.put_cas("new", b"one".to_vec(), None),
            s3.put_cas("new", b"other".to_vec(), None)
        );
        assert_refused_for_overlaps(one, header);
        assert_refused_for_overlaps(other, header);
        assert_refused_for_overlaps(s3.put_cas("k", b"mine".to_vec(), Some(&etag)).await, header);
        assert_eq!(fake.keys(), ["k"], "nothing written, and the probe cleaned up");
        assert_eq!(s3.get("k").await.unwrap(), (b"theirs".to_vec(), Some(etag)));
        assert_eq!(probe_puts(&fake), PROBE, "asked once, and the error isn't retried");
    }
}

/// Two winners are enough to tell, whatever became of the others.
#[tokio::test]
async fn simultaneous_writes_that_are_taken_are_seen_next_to_one_that_fails() {
    for mishap in [|| Mishap::Fail, || Mishap::Answer(429, "TooManyRequests")] {
        for ((endpoint, header), race) in OVERLAPPING.into_iter().zip([ALONE, ALONE + WRITERS]) {
            let (fake, s3) = Fake::start(endpoint).await;
            next_probe(&fake, race, mishap());
            assert_refused_for_overlaps(s3.put_cas("k", b"v".to_vec(), None).await, header);
            assert_eq!(fake.keys(), [""; 0]);
            // By the race that had the failure: no other was held for that header.
            assert_eq!(probe_puts(&fake), PROBE);
        }
    }
}

/// AWS answers a `409` to a write that overlaps another, and R2 can answer a `429`. It is
/// not stored in either case, so the server is right.
#[tokio::test]
async fn a_server_that_turns_simultaneous_writes_away_is_not_refused() {
    for (status, code) in [(409, "ConditionalRequestConflict"), (429, "TooManyRequests")] {
        let (fake, s3) = Fake::start(Endpoint::TakesOneAtATime(status, code)).await;
        assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
        assert_eq!(s3.put_cas("k", b"w".to_vec(), None).await.unwrap(), Cas::Conflict);
        assert_eq!(fake.keys(), ["k"], "{code}");
        assert!(fake.turned_away() >= 2, "{code}: one in the race of each header");
    }
}

#[tokio::test]
async fn a_race_that_nobody_wins_is_held_again() {
    for (status, code) in [(409, "ConditionalRequestConflict"), (429, "TooManyRequests")] {
        for earlier in [ALONE, ALONE + WRITERS] {
            let (fake, s3) = Fake::start(Endpoint::Aws).await;
            next_probe(&fake, earlier, Mishap::Answer(status, code));
            for _ in 1..WRITERS {
                next_probe(&fake, 0, Mishap::Answer(status, code));
            }
            assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
            assert_eq!(probe_puts(&fake), PROBE + WRITERS);
            assert_eq!(fake.keys(), ["k"]);
        }
    }
}

/// It shows nothing about the server, neither good nor bad.
#[tokio::test]
async fn races_that_nobody_ever_wins_are_neither_a_yes_nor_remembered() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    next_probe(&fake, ALONE, Mishap::Answer(429, "TooManyRequests"));
    for _ in 1..3 * WRITERS {
        next_probe(&fake, 0, Mishap::Answer(429, "TooManyRequests"));
    }
    let error = s3.put_cas("k", b"v".to_vec(), None).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(!s3db::backend::is_permanent(&error), "{error:#}");
    assert!(fake.keys().is_empty(), "{:?}", fake.keys());
    assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
}

/// Only write and delete access to the probes is asked for.
#[tokio::test]
async fn credentials_that_can_not_read_the_probes_can_write() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    for _ in 0..WRITERS {
        fake.next(&format!("HEAD {PUT_PROBE}*"), Mishap::Answer(403, "AccessDenied"));
    }
    assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!(fake.keys(), ["k"]);
}

#[tokio::test]
async fn a_server_that_ignores_either_condition_gets_no_write() {
    for (endpoint, header) in IGNORING {
        let (fake, s3) = Fake::start(endpoint).await;
        let s3 = retrying(s3);
        let etag = fake.store("k", b"theirs");
        for (key, expected) in [("k", None), ("new", None), ("k", Some("\"v0\"")), ("k", Some(&*etag))] {
            assert_refused(s3.put_cas(key, b"mine".to_vec(), expected).await, header);
        }
        assert_eq!(fake.keys(), ["k"], "nothing written, and the probe cleaned up");
        assert_eq!(s3.get("k").await.unwrap(), (b"theirs".to_vec(), Some(etag)));
        assert_eq!(fake.count("PUT k") + fake.count("PUT new"), 0);
        assert_eq!(probe_puts(&fake), ALONE, "asked once, and the error isn't retried");
    }
}

#[tokio::test]
async fn nothing_built_on_conditional_writes_changes_such_a_bucket() {
    for (endpoint, header) in IGNORING {
        let (fake, s3) = Fake::start(endpoint).await;
        let (s3, cipher) = (s3.as_ref(), &cipher());
        let (_other, good) = Fake::start(Endpoint::Aws).await;
        assert_eq!(NOTES.put(&*good, cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
        fake.store("notes/a.json", &good.get("notes/a.json").await.unwrap().0);

        assert_refused(NOTES.put(s3, cipher, "b", &1u32, None).await, header);
        assert_refused(NOTES.delete(s3, cipher, "a").await, header);
        let create = || TxnOp::create("data/a".to_string(), &1u32).unwrap();
        assert_refused(txn::run(s3, cipher, vec![create()]).await, header);
        let create = UpdateOp::create("data/a".to_string(), &1u32).unwrap();
        assert_refused(run_update(s3, cipher, vec![create]).await, header);
        assert_eq!(fake.keys(), ["notes/a.json"]);
        assert_eq!(NOTES.get::<u32>(s3, cipher, "a").await.unwrap().0, Some(1));
    }
}

#[tokio::test]
async fn concurrent_first_writes_share_one_probe() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let writes = (0..20).map(|n| {
        let s3 = s3.clone();
        async move { s3.put_cas(&format!("k{n}"), b"v".to_vec(), None).await }
    });
    for written in futures::future::join_all(writes).await {
        assert_eq!(written.unwrap(), Cas::Ok);
    }
    assert_eq!((probe_puts(&fake), fake.count("DELETE")), (PROBE, 2));
    assert_eq!(fake.keys().len(), 20, "{:?}", fake.keys());
}

#[tokio::test]
async fn a_probe_that_fails_does_not_fail_the_writes_that_waited_for_it() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    next_probe(&fake, 0, Mishap::Fail);
    let writes = (0..5).map(|n| {
        let s3 = s3.clone();
        async move { s3.put_cas(&format!("k{n}"), b"v".to_vec(), None).await }
    });
    let written = futures::future::join_all(writes).await;
    assert_eq!(written.iter().filter(|written| written.is_err()).count(), 1);
    assert_eq!(fake.keys().len(), 4, "{:?}", fake.keys());
}

/// Their credentials may not allow any write.
#[tokio::test]
async fn reading_asks_nothing() {
    let (fake, s3) = Fake::start(Endpoint::IgnoresIfNoneMatch).await;
    fake.store("k", b"v");
    s3.get("k").await.unwrap();
    s3.get_range("k", 0, 1).await.unwrap();
    s3.list_prefix("").await.unwrap();
    s3.list_page("", None, 10).await.unwrap();
    assert_eq!(fake.count("PUT") + fake.count("DELETE"), 0);
}

/// Whichever of its requests fails: the write isn't sent, and the next one asks again.
#[tokio::test]
async fn a_probe_without_an_answer_is_neither_a_yes_nor_remembered() {
    for earlier in 0..PROBE {
        // The writes of a race are all sent before any is answered.
        let sent = match earlier {
            _ if earlier < ALONE => earlier + 1,
            _ if earlier < ALONE + WRITERS => ALONE + WRITERS,
            _ => PROBE,
        };
        for mishap in [Mishap::Fail, Mishap::LoseReply] {
            let (fake, s3) = Fake::start(Endpoint::Aws).await;
            next_probe(&fake, earlier, mishap);
            let error = s3.put_cas("k", b"v".to_vec(), None).await.unwrap_err();
            assert!(!s3db::backend::is_permanent(&error), "{error:#}");
            assert!(format!("{error:#}").contains("nothing was written"), "{error:#}");
            assert!(fake.keys().is_empty(), "{:?}", fake.keys());

            assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
            assert_eq!(fake.keys(), ["k"]);
            assert_eq!(probe_puts(&fake), sent + PROBE);
        }
    }
}

#[tokio::test]
async fn a_retry_gets_past_a_probe_that_failed() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    next_probe(&fake, 1, Mishap::Fail);
    assert_eq!(retrying(s3).put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!(fake.count("PUT k"), 1);
}

#[tokio::test]
async fn credentials_that_can_not_reach_the_probes_can_not_write() {
    let (fake, s3) = Fake::start(Endpoint::DeniesProbes).await;
    for asked in 1..3 {
        let error = s3.put_cas("k", b"v".to_vec(), None).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        let text = format!("{error:#}");
        assert!(
            text.contains(".conf/s3-delete-probe/") && text.contains("AccessDenied"),
            "{text}"
        );
        let others = fake.count("") - fake.count(&format!("GET {MARK}"));
        assert_eq!(others, asked, "one request, with nothing to clean up");
    }
}

#[tokio::test]
async fn credentials_that_can_not_delete_leave_two_objects() {
    let (fake, s3) = Fake::start(Endpoint::DeniesDeletingProbes).await;
    for key in ["k", "l"] {
        assert_eq!(s3.put_cas(key, b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    }
    let keys = fake.keys();
    assert_eq!(keys.len(), 4, "{keys:?}");
    assert!(keys[..2].iter().all(|key| key.starts_with(PUT_PROBE)), "{keys:?}");
}

/// As MEGA S4 and others say of a body damaged on its way.
const REFUSED_AS_DAMAGED: [fn() -> Mishap; 4] = [
    || Mishap::Answer(400, "BadDigest"),
    || Mishap::Answer(400, "XAmzContentSHA256Mismatch"),
    || Mishap::Answer(400, "XAmzContentChecksumMismatch"),
    || Mishap::Damage,
];

#[tokio::test]
async fn a_probe_write_that_is_alone_and_refused_as_damaged_is_sent_once_more() {
    for mishap in REFUSED_AS_DAMAGED {
        for earlier in 0..ALONE {
            let (fake, s3) = Fake::start(Endpoint::Aws).await;
            next_probe(&fake, earlier, mishap());
            assert_eq!(
                s3.put_cas("k", b"v".to_vec(), None).await.unwrap(),
                Cas::Ok,
                "{earlier}"
            );
            assert_eq!(probe_puts(&fake), PROBE + 1, "{earlier}");
            assert_eq!(fake.keys(), ["k"]);
        }
    }
}

/// Sent again it would come after the others. One refused write leaves the race able to tell; with only the winner left
/// there is another race.
#[tokio::test]
async fn a_race_write_refused_as_damaged_is_not_sent_again() {
    for mishap in REFUSED_AS_DAMAGED {
        for earlier in [ALONE, ALONE + WRITERS] {
            for (damaged, more) in [(1, 0), (WRITERS - 1, WRITERS)] {
                let (fake, s3) = Fake::start(Endpoint::Aws).await;
                next_probe(&fake, earlier, mishap());
                for _ in 1..damaged {
                    next_probe(&fake, 0, mishap());
                }
                let put = s3.put_cas("k", b"v".to_vec(), None).await;
                assert_eq!(put.unwrap(), Cas::Ok, "{earlier} {damaged}");
                assert_eq!(probe_puts(&fake), PROBE + more, "{earlier} {damaged}");
                assert_eq!(fake.keys(), ["k"]);
            }
        }
    }
}

/// Only one write of each race was looked at, so nothing has competed with it.
#[tokio::test]
async fn races_whose_writes_are_refused_as_damaged_say_nothing_of_the_server() {
    for endpoint in [Endpoint::Aws, Endpoint::TakesOverlapping("if-none-match")] {
        for mishap in REFUSED_AS_DAMAGED {
            let (fake, s3) = Fake::start(endpoint).await;
            for race in 0..3 {
                next_probe(&fake, if race == 0 { ALONE } else { 1 }, mishap());
                for _ in 2..WRITERS {
                    next_probe(&fake, 0, mishap());
                }
            }
            let error = s3.put_cas("k", b"v".to_vec(), None).await.unwrap_err();
            assert!(!s3db::backend::is_permanent(&error), "{error:#}");
            assert!(format!("{error:#}").contains("nothing was written"), "{error:#}");
            assert_eq!(probe_puts(&fake), ALONE + 3 * WRITERS);
            assert!(fake.keys().is_empty(), "{:?}", fake.keys());

            // Not remembered.
            let put = s3.put_cas("k", b"v".to_vec(), None).await;
            match endpoint {
                Endpoint::Aws => assert_eq!(put.unwrap(), Cas::Ok),
                _ => assert_refused_for_overlaps(put, "If-None-Match"),
            }
        }
    }
}

/// R2 takes one write per second to the same key, and AWS answers a `409` while another
/// request for it is under way. Neither says anything about the condition.
#[tokio::test]
async fn an_answer_that_is_put_off_is_waited_for() {
    for (status, code) in [(429, "TooManyRequests"), (409, "ConditionalRequestConflict")] {
        for earlier in 0..PROBE {
            let (fake, s3) = Fake::start(Endpoint::Aws).await;
            next_probe(&fake, earlier, Mishap::Answer(status, code));
            assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
            assert_eq!(fake.keys(), ["k"]);
        }
        let (fake, s3) = Fake::start(Endpoint::IgnoresIfNoneMatch).await;
        next_probe(&fake, 1, Mishap::Answer(status, code));
        assert_refused(s3.put_cas("k", b"v".to_vec(), None).await, "If-None-Match");
    }
}

#[tokio::test]
async fn a_server_whose_failed_conditions_are_a_409_is_not_refused() {
    let (fake, s3) = Fake::start(Endpoint::ConflictIs(409, "PreconditionFailed")).await;
    assert_eq!(s3.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!(s3.put_cas("k", b"w".to_vec(), None).await.unwrap(), Cas::Conflict);
    assert_eq!(fake.keys(), ["k"]);
}

/// The prefix is documented as safe to clean up, and the answer is kept for good.
#[tokio::test]
async fn a_probe_object_deleted_meanwhile_does_not_condemn_the_server() {
    for earlier in 1..PROBE {
        let (fake, s3) = Fake::start(Endpoint::Aws).await;
        next_probe(&fake, earlier, Mishap::Vanish);
        let put = retrying(s3).put_cas("k", b"v".to_vec(), None).await;
        assert_eq!(put.unwrap(), Cas::Ok);
        assert_eq!(fake.keys(), ["k"]);
    }
}

/// The server can be upgraded, so the write is still owed.
#[tokio::test]
async fn a_queued_write_refused_for_the_server_stays_queued() {
    for (endpoint, header) in IGNORING {
        let (fake, s3) = Fake::start(endpoint).await;
        fake.store("taken", b"theirs");
        let dir = tempfile::tempdir().unwrap();
        let queued = leave_a_pending_write(s3.clone(), dir.path(), "k").await;
        {
            let spool = spooling(s3, dir.path());
            assert_refused(spool.backend.put_cas("taken", b"v".to_vec(), None).await, header);
            let spool = spool.spool.unwrap();
            spool.enqueue("taken", b"v".to_vec(), None).await.unwrap();
            let report = spool.recover_pending().await.unwrap();
            assert_eq!((report.resolved, report.set_aside, report.still_pending), (0, 1, 1));
        }
        assert_eq!(fake.keys(), ["taken"]);
        assert_eq!(fake.objects.lock().unwrap()["taken"].0, b"theirs");

        disown(&queued);
        let (upgraded, s3) = Fake::start(Endpoint::Aws).await;
        assert_eq!(recover(s3, dir.path()).await, (1, 0));
        assert_eq!(upgraded.keys(), ["k"]);
    }
}
