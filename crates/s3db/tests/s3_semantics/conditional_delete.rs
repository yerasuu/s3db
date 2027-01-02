//! A server can turn down every stale `DELETE` that comes on its own and still delete a
//! version stored while the request was under way. The writer was told that it is there.

use super::*;
use s3db::delete_object_cas;

/// The probe's own `PUT` and `DELETE` requests while nothing goes wrong: two objects created,
/// a wrong etag tried, two of each kind in each of two races, and two objects removed.
const PUTS: usize = 6;
const DELETES: usize = 7;
/// Without the removals, which decide nothing.
const DECIDING_DELETES: usize = DELETES - 2;

fn probe_requests(fake: &Fake) -> [usize; 2] {
    ["PUT", "DELETE"].map(|method| fake.count(&format!("{method} {PROBE}")))
}

/// Has the first `earlier` requests of `method` go well, and then `mishap` with the next one.
fn next_probe(fake: &Fake, method: &str, earlier: usize, mishap: Mishap) {
    let any = format!("{method} {PROBE}*");
    for _ in 0..earlier {
        fake.next(&any, Mishap::Nothing);
    }
    fake.next(&any, mishap);
}

/// Both were told that they had won, and the new version was gone.
#[tokio::test]
async fn a_delete_never_takes_a_version_written_meanwhile() {
    for endpoint in [Endpoint::Aws, Endpoint::DeletesOverlapping] {
        let (fake, s3) = Fake::start(endpoint).await;
        // So that no check comes between the two requests.
        let first = fake.store("first", b"v");
        assert_eq!(delete_object_cas(&*s3, "first", &first).await.unwrap(), Cas::Ok);
        assert_eq!(s3.put_cas("other", b"v".to_vec(), None).await.unwrap(), Cas::Ok);

        let read = fake.store("k", b"old");
        let write = async {
            while fake.count("DELETE k") + fake.count("PUT k") == 0 {
                tokio::task::yield_now().await;
            }
            s3.put_cas("k", b"new".to_vec(), Some(&read)).await.unwrap()
        };
        let (deleted, written) = tokio::join!(delete_object_cas(&*s3, "k", &read), write);
        assert_eq!((deleted.unwrap(), written), (Cas::Ok, Cas::Conflict));
        assert_eq!(s3.get("k").await.unwrap(), (Vec::new(), None));
        // A server that overlaps gets none, whatever became of this one.
        assert_eq!(fake.count("DELETE k"), usize::from(endpoint == Endpoint::Aws));
    }
}

#[tokio::test]
async fn a_server_that_deletes_what_is_written_meanwhile_gets_no_conditional_delete() {
    let (fake, s3) = Fake::start(Endpoint::DeletesOverlapping).await;
    let s3 = retrying(s3);
    let etag = fake.store("k", b"v");
    for _ in 0..2 {
        let error = s3.delete_cas("k", &etag).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        let text = format!("{error:#}");
        assert!(text.contains("no conditional delete"), "{text}");
        assert!(text.contains("written at the same time"), "{text}");
    }
    assert_eq!(fake.keys(), ["k"], "the object stays and the probe's is cleaned up");
    assert_eq!(fake.count("DELETE k"), 0);
    // The first race tells: one object, the wrong etag, two of each kind, and the removal.
    assert_eq!(probe_requests(&fake), [3, 4], "asked once, and the error isn't retried");
    assert_eq!(s3.delete("k").await.unwrap().confirmed, 1);
}

/// One of each kind is enough to tell, whatever became of the others.
#[tokio::test]
async fn a_race_that_both_win_is_seen_next_to_a_request_that_fails() {
    for mishap in [|| Mishap::Fail, || Mishap::Answer(429, "TooManyRequests")] {
        let (fake, s3) = Fake::start(Endpoint::DeletesOverlapping).await;
        next_probe(&fake, "DELETE", 1, mishap());
        let error = s3.delete_cas("k", "\"v1\"").await.unwrap_err();
        assert!(format!("{error:#}").contains("no conditional delete"), "{error:#}");
        assert_eq!(fake.keys(), [""; 0]);
        // Seen by the race of the request that failed, and not by a later one.
        assert_eq!(probe_requests(&fake), [3, 4]);
    }
}

#[tokio::test]
async fn concurrent_first_deletes_share_one_probe() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let deletes = (0..20).map(|n| {
        let (key, s3) = (format!("k{n}"), s3.clone());
        let etag = fake.store(&key, b"v");
        async move { s3.delete_cas(&key, &etag).await }
    });
    for deleted in futures::future::join_all(deletes).await {
        assert_eq!(deleted.unwrap(), Cas::Ok);
    }
    assert_eq!(probe_requests(&fake), [PUTS, DELETES]);
    assert_eq!(fake.count(&format!("HEAD {PROBE}")), 8);
    assert_eq!(fake.keys(), [""; 0]);
}

/// None of these says that the server is wrong: a request turned away, one that never got an
/// answer, and an object removed by whoever cleans the prefix up.
#[tokio::test]
async fn no_mishap_of_a_probe_condemns_a_right_server() {
    let mishaps: [fn() -> Mishap; 6] = [
        || Mishap::Answer(429, "TooManyRequests"),
        || Mishap::Answer(409, "ConditionalRequestConflict"),
        || Mishap::Answer(409, "OperationAborted"),
        || Mishap::Fail,
        || Mishap::LoseReply,
        || Mishap::Vanish,
    ];
    for (method, requests) in [("PUT", PUTS), ("DELETE", DECIDING_DELETES)] {
        for (earlier, mishap) in (0..requests).flat_map(|earlier| mishaps.map(|mishap| (earlier, mishap))) {
            // With nothing there the wrong etag is answered with a `404`, which tells nothing
            // and isn't retried.
            if matches!((method, earlier, mishap()), ("DELETE", 0, Mishap::Vanish)) {
                continue;
            }
            let (fake, s3) = Fake::start(Endpoint::Aws).await;
            next_probe(&fake, method, earlier, mishap());
            let etag = fake.store("k", b"v");
            let deleted = retrying(s3).delete_cas("k", &etag).await;
            assert_eq!(deleted.unwrap(), Cas::Ok, "{method} {earlier}");
            assert_eq!(fake.keys(), [""; 0], "{method} {earlier}");
        }
    }
}

/// AWS answers a `409` to a request that overlaps another, and others may give a `429`. It is
/// not carried out in either case.
#[tokio::test]
async fn a_server_that_turns_simultaneous_requests_away_has_conditional_deletes() {
    for (status, code) in [(409, "ConditionalRequestConflict"), (429, "TooManyRequests")] {
        let (fake, s3) = Fake::start(Endpoint::TakesOneAtATime(status, code)).await;
        let etag = fake.store("k", b"v");
        assert_eq!(s3.delete_cas("k", &etag).await.unwrap(), Cas::Ok, "{code}");
        assert_eq!(fake.keys(), [""; 0], "{code}");
        assert!(fake.turned_away() >= 2, "{code}: one in each race");
    }
}

#[tokio::test]
async fn a_race_without_an_answer_deletes_nothing_and_is_not_remembered() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    next_probe(&fake, "DELETE", 1, Mishap::LoseReply);
    let etag = fake.store("k", b"v");
    let error = s3.delete_cas("k", &etag).await.unwrap_err();
    assert!(!s3db::backend::is_permanent(&error), "{error:#}");
    assert_eq!(fake.keys(), ["k"]);
    assert_eq!(s3.delete_cas("k", &etag).await.unwrap(), Cas::Ok);
    assert_eq!(fake.keys(), [""; 0]);
}

/// Races that nobody wins show nothing, and there is an end to them.
#[tokio::test]
async fn races_that_nobody_ever_wins_delete_nothing() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    // Each race has its object created first, which has to go well.
    for _ in 0..4 {
        next_probe(&fake, "PUT", 1, Mishap::Answer(429, "TooManyRequests"));
        next_probe(&fake, "PUT", 0, Mishap::Answer(429, "TooManyRequests"));
    }
    next_probe(&fake, "DELETE", 1, Mishap::Answer(429, "TooManyRequests"));
    for _ in 1..8 {
        next_probe(&fake, "DELETE", 0, Mishap::Answer(429, "TooManyRequests"));
    }
    let etag = fake.store("k", b"v");
    let error = s3.delete_cas("k", &etag).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(!s3db::backend::is_permanent(&error), "{error:#}");
    assert_eq!(fake.keys(), ["k"]);
    assert_eq!(s3.delete_cas("k", &etag).await.unwrap(), Cas::Ok);
}

/// S3 answers `403` instead of `404` to credentials that can't list the key, so a write that
/// lost to a delete can get one.
#[tokio::test]
async fn a_denied_loser_of_a_race_does_not_condemn_the_server() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    next_probe(&fake, "PUT", 1, Mishap::Answer(403, "AccessDenied"));
    next_probe(&fake, "PUT", 0, Mishap::Answer(403, "AccessDenied"));
    let etag = fake.store("k", b"v");
    assert_eq!(s3.delete_cas("k", &etag).await.unwrap(), Cas::Ok);
    assert_eq!(fake.keys(), [""; 0]);
}

/// Nothing was done, and there are more races.
#[tokio::test]
async fn a_race_write_refused_as_damaged_costs_no_more_than_the_race() {
    for code in ["BadDigest", "XAmzContentSHA256Mismatch", "XAmzContentChecksumMismatch"] {
        // One write of the first race, of the second, and both of the first, which then shows nothing.
        for (earlier, damaged, races) in [(1, 1, 2), (2, 1, 2), (4, 1, 2), (1, 2, 3)] {
            let (fake, s3) = Fake::start(Endpoint::Aws).await;
            next_probe(&fake, "PUT", earlier, Mishap::Answer(400, code));
            for _ in 1..damaged {
                next_probe(&fake, "PUT", 0, Mishap::Answer(400, code));
            }
            let etag = fake.store("k", b"v");
            let deleted = s3.delete_cas("k", &etag).await;
            assert_eq!(deleted.unwrap(), Cas::Ok, "{code} {earlier}");
            assert_eq!(probe_requests(&fake)[0], 3 * races, "{code} {earlier}");
            assert_eq!(fake.keys(), [""; 0], "{code} {earlier}");
        }
    }
}

/// A delete wins each of the races, but no write has competed with it. MEGA S4 says `SignatureDoesNotMatch` of a body
/// damaged on its way.
#[tokio::test]
async fn races_whose_writes_are_all_damaged_say_nothing_of_the_server() {
    for (status, code) in [(400, "BadDigest"), (403, "SignatureDoesNotMatch")] {
        let (fake, s3) = Fake::start(Endpoint::DeletesOverlapping).await;
        for _ in 0..4 {
            next_probe(&fake, "PUT", 1, Mishap::Answer(status, code));
            next_probe(&fake, "PUT", 0, Mishap::Answer(status, code));
        }
        let etag = fake.store("k", b"v");
        let error = s3.delete_cas("k", &etag).await.unwrap_err();
        assert!(!s3db::backend::is_permanent(&error), "{error:#}");
        assert!(format!("{error:#}").contains(code), "{error:#}");
        assert_eq!((probe_requests(&fake)[0], fake.keys()), (12, vec!["k".to_string()]));

        // Not remembered.
        let error = s3.delete_cas("k", &etag).await.unwrap_err();
        assert!(format!("{error:#}").contains("no conditional delete"), "{error:#}");
        assert_eq!(fake.keys(), ["k"]);
    }
}

/// The write that creates the object of the next race is alone, so what it is told is about the credential.
#[tokio::test]
async fn a_credential_that_stops_working_during_the_races_is_still_final() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    // Both writes of the first race, and the next object, which is asked for twice.
    next_probe(&fake, "PUT", 1, Mishap::Answer(403, "SignatureDoesNotMatch"));
    for _ in 0..3 {
        next_probe(&fake, "PUT", 0, Mishap::Answer(403, "SignatureDoesNotMatch"));
    }
    let etag = fake.store("k", b"v");
    let error = s3.delete_cas("k", &etag).await.unwrap_err();
    assert!(s3db::backend::is_permanent(&error), "{error:#}");
    assert_eq!((probe_requests(&fake)[0], fake.keys()), (5, vec!["k".to_string()]));
}

/// As MEGA S4 says of a body damaged on its way. The first two are of the objects that the races are for; the writes of a
/// race aren't sent again, as there are more races.
#[tokio::test]
async fn a_probe_write_refused_for_its_signature_does_not_fail_the_check() {
    for (earlier, is_sent_again) in [(0, true), (3, true), (1, false), (2, false)] {
        let (fake, s3) = Fake::start(Endpoint::Aws).await;
        next_probe(&fake, "PUT", earlier, Mishap::Damage);
        let etag = fake.store("k", b"v");
        let deleted = s3.delete_cas("k", &etag).await;
        assert_eq!(deleted.unwrap(), Cas::Ok, "{earlier}");
        assert_eq!(probe_requests(&fake)[0], PUTS + usize::from(is_sent_again), "{earlier}");
        assert_eq!(fake.keys(), [""; 0], "{earlier}");
    }
}

/// Nobody else writes those objects, so the write goes again, once.
#[tokio::test]
async fn a_probe_object_refused_as_damaged_is_created_again() {
    for code in ["BadDigest", "XAmzContentSHA256Mismatch", "XAmzContentChecksumMismatch"] {
        // The object of each race.
        for earlier in [0, 3] {
            let (fake, s3) = Fake::start(Endpoint::Aws).await;
            next_probe(&fake, "PUT", earlier, Mishap::Answer(400, code));
            let etag = fake.store("k", b"v");
            let deleted = s3.delete_cas("k", &etag).await;
            assert_eq!(deleted.unwrap(), Cas::Ok, "{code} {earlier}");
            assert_eq!(probe_requests(&fake)[0], PUTS + 1, "{code} {earlier}");
            assert_eq!(fake.keys(), [""; 0], "{code} {earlier}");
        }

        let (fake, s3) = Fake::start(Endpoint::Aws).await;
        next_probe(&fake, "PUT", 0, Mishap::Answer(400, code));
        next_probe(&fake, "PUT", 0, Mishap::Answer(400, code));
        let etag = fake.store("k", b"v");
        let error = s3.delete_cas("k", &etag).await.unwrap_err();
        assert!(!s3db::backend::is_permanent(&error), "{error:#}");
        assert_eq!(
            (probe_requests(&fake)[0], fake.keys()),
            (2, vec!["k".to_string()]),
            "{code}"
        );
    }
}

/// A wrong credential gets the same answer however often it is asked.
#[tokio::test]
async fn a_probe_with_a_wrong_credential_ends_after_two_requests() {
    let (fake, s3) = Fake::start(Endpoint::Fails(403, "SignatureDoesNotMatch")).await;
    let error = retrying(s3).delete_cas("k", "\"v1\"").await.unwrap_err();
    assert!(s3db::backend::is_permanent(&error), "{error:#}");
    assert_eq!(fake.count("PUT"), 2);
}
