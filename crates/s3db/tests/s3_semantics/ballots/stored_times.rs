//! When the listings of ballots say that a key was stored, by what corrects the times of a wrong clock.

use super::super::stored_times::{DAY, HOUR_MS, TTL_KEY, changes, fill, kinds, times, trusting};
use super::super::wrong_clock::{HOUR, assert_near, deadline_ms};
use super::*;
use s3db::clock_skew::{RepairReport, TimeOf, WhyLeft, check, repair};

/// A bucket of ballots, in a store whose clock is right, that a machine has filled whose clock was an hour ahead. Its
/// objects have the names that `renamed` gives them.
async fn written_ahead(renamed: impl Fn(&str) -> String) -> (Served, Arc<dyn Backend>) {
    let written = start().await;
    fill(&*connect(&written), &cipher(), DAY).await;
    let (fake, _) = Fake::start_at(-HOUR, false).await;
    fake.gives_md5.store(true, Ordering::Relaxed);
    fake.says_stored_at.store(true, Ordering::Relaxed);
    fake.page.store(1000, Ordering::Relaxed);
    for (key, (body, _)) in written.objects.lock().unwrap().iter() {
        fake.store(&renamed(key), body);
    }
    let s3 = connect(&fake);
    (fake, s3)
}

fn not_said(report: &RepairReport) -> usize {
    let left = report.unproven.iter();
    left.filter(|left| left.why == WhyLeft::NotSaid).count()
}

#[tokio::test]
async fn what_a_clock_that_was_ahead_has_stored_is_put_right() {
    let (fake, s3) = written_ahead(str::to_string).await;
    let (s3, options) = (&*s3, trusting(90 * DAY));
    let right = fake.now_ms();
    let before = fake.snapshot();

    let found = check(s3, &cipher(), &options).await.unwrap();
    assert_eq!(
        (kinds(&found).len(), found.left.total(), not_said(&found)),
        (8, 0, 0),
        "{found:?}"
    );
    assert!(kinds(&found).contains(&TimeOf::Deadline), "{found:?}");
    assert!(fake.snapshot() == before, "it only looks");

    let done = repair(s3, &cipher(), &options).await.unwrap();
    assert_eq!(done, found);
    let [archived, deleted, created, deadline] = times(&*connect(&fake)).await;
    for time in [archived, deleted, created, deadline - 24 * HOUR_MS] {
        assert_near(time, right);
    }
    let again = repair(s3, &cipher(), &options).await.unwrap();
    assert!(again.skewed.is_empty() && again.left.is_empty(), "{again:?}");
}

/// The time of its object is then that of whoever finished it, maybe days later. By that a time that was right would be
/// wrong, or the other way round.
#[tokio::test]
async fn what_another_process_finished_says_no_time() {
    // As it is named then: under a ballot that isn't the one that it was written with first.
    let (fake, s3) = written_ahead(|key| match key.split_once(".a") {
        Some((ballot, end)) if key.starts_with(ROOT) => {
            let (size, _) = end.split_once('-').unwrap();
            format!("{ballot}.a{size}-{:032x}--", 7)
        }
        _ => key.to_string(),
    })
    .await;
    let before = fake.snapshot();
    let done = repair(&*s3, &cipher(), &trusting(DAY).allow_due()).await.unwrap();
    assert!(done.skewed.is_empty() && done.left.is_empty(), "{done:?}");
    assert_eq!(not_said(&done), 8, "{done:?}");
    assert!(fake.snapshot() == before && changes(&fake) == 0);
}

/// The same with one that is really finished by another, by the listing itself.
#[tokio::test]
async fn a_listing_that_finishes_a_value_says_no_time_of_it() {
    let (fake, s3) = written_ahead(str::to_string).await;
    let deadline = deadline_ms(&*s3, "ttl").await;
    let (body, etag) = s3.get(TTL_KEY).await.unwrap();
    let values = || {
        let names = ballots(&fake).into_iter();
        let of_key = names.filter(|name| name.starts_with(&format!("{ROOT}{TTL_KEY}!")) && name.contains(".a"));
        of_key.collect::<Vec<_>>()
    };
    let before = values();
    // Above it, and without having seen it, so that it isn't firm.
    fake.store(&name(TTL_KEY, &ballot(1 << 20, 9), ".p-"), b"");
    let listed = s3.list_prefix(TTL_KEY).await.unwrap();
    assert_eq!(listed, [(TTL_KEY.to_string(), body.len() as u64)]);
    assert!(values().len() == 1 && values() != before, "it wasn't finished");
    assert_eq!(s3.get(TTL_KEY).await.unwrap(), (body, etag));

    let done = repair(&*s3, &cipher(), &trusting(90 * DAY)).await.unwrap();
    assert_eq!((kinds(&done).len(), not_said(&done)), (7, 1), "{done:?}");
    assert_eq!(deadline_ms(&*s3, "ttl").await, deadline);
}
