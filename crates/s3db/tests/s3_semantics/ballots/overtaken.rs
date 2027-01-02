//! Calls on a collection or an index that lose track of a write of theirs, because another process wrote over it before
//! they saw it there. They look at what there is by then, instead of failing with what nobody could tell them.

use super::*;
use s3db::cipher::{Cipher, SALT_LEN};
use s3db::coalescer::WriteCoalescer;
use s3db::collection::{Collection, PurgeState, Singleton, Update};
use s3db::index::{SecondaryIndex, Segment};
use s3db::multi_index::MultiIndex;

const WIDGETS: Collection = Collection::new("widgets");
const NAME: &str = "counter";

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
struct Widget {
    count: u32,
    /// Who added to it, each once.
    by: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Stopped {
    /// The value is on its way, and by the time it lands it doesn't count.
    BeforeItLands,
    /// It counts, and whoever sent it hasn't seen that yet.
    BeforeItIsSeen,
}

const BOTH: [Stopped; 2] = [Stopped::BeforeItLands, Stopped::BeforeItIsSeen];

fn cipher() -> Cipher {
    Cipher::derive("test passphrase", &[5u8; SALT_LEN]).unwrap()
}

/// The requests that store something of `key`, as names of ballots escape it.
fn puts_of(key: &str) -> String {
    format!("PUT {ROOT}{}!*", key.replace('"', "\"R"))
}

fn stop(fake: &Fake, key: &str, stopped: Stopped) -> unruly_store::Held {
    let (hold, held) = unruly_store::hold();
    let hold = Mishap::Hold(hold);
    let puts = puts_of(key);
    // Its claim.
    fake.next(&puts, Mishap::Nothing);
    match stopped {
        Stopped::BeforeItLands => fake.next(&puts, hold),
        Stopped::BeforeItIsSeen => fake.next(&puts, Mishap::Then(vec![("GET ".to_string(), hold)])),
    }
    held
}

async fn add(s3: &dyn Backend, who: &str) -> anyhow::Result<Widget> {
    let change = |widget: &mut Widget| {
        widget.count += 1;
        widget.by.push(who.to_string());
        Ok(Update::Write)
    };
    WIDGETS.update(s3, &cipher(), NAME, change).await
}

async fn live_etag(s3: &dyn Backend) -> String {
    let etag = s3.get(&WIDGETS.key(NAME).unwrap()).await.unwrap().1;
    etag.unwrap()
}

/// Of `key`, which depends on the etag of the value that both replace.
async fn both_add(key: impl Fn(&str) -> String, stopped: Stopped) {
    let fake = start().await;
    let (slow, other) = (ready(&fake).await, ready(&fake).await);
    add(&*other, "first").await.unwrap();
    let key = key(&live_etag(&*other).await);
    let mut held = stop(&fake, &key, stopped);
    let call = tokio::spawn(async move { add(&*slow, "slow").await });
    held.arrived().await;
    // So that the time that the other one records is a later one.
    tokio::time::sleep(Duration::from_millis(5)).await;
    add(&*other, "other").await.unwrap();
    held.release().await;
    call.await
        .unwrap()
        .unwrap_or_else(|error| panic!("{key}, {stopped:?}: {error:#}"));
    let (found, _) = WIDGETS.get::<Widget>(&*other, &cipher(), NAME).await.unwrap();
    let mut found = found.unwrap();
    found.by.sort_unstable();
    assert_eq!(
        (found.count, found.by),
        (3, ["first", "other", "slow"].map(String::from).to_vec()),
        "{key}, {stopped:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn two_that_record_when_they_archived_the_same_version_both_go_on() {
    for stopped in BOTH {
        both_add(|etag| format!("widgets/.history/{NAME}/{etag}.meta.json"), stopped).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn two_that_archive_the_same_version_both_go_on() {
    for stopped in BOTH {
        both_add(|etag| format!("widgets/.history/{NAME}/{etag}.json"), stopped).await;
    }
}

/// The history tells whether the value was there, so the change is made again only if it wasn't.
#[tokio::test(flavor = "multi_thread")]
async fn an_update_that_lost_its_turn_is_made_once() {
    for stopped in BOTH {
        both_add(|_| WIDGETS.key(NAME).unwrap(), stopped).await;
    }
}

const ONE: &str = "one.json";

fn add_one(widget: &mut Widget) -> anyhow::Result<Update> {
    widget.count += 1;
    Ok(Update::Write)
}

async fn add_to_one(s3: &dyn Backend) -> anyhow::Result<()> {
    Singleton::new(ONE).update(s3, &cipher(), add_one).await.map(|_| ())
}

async fn count_of_one(s3: &dyn Backend) -> u32 {
    Singleton::new(ONE).get::<Widget>(s3, &cipher()).await.unwrap().0.count
}

/// One that adds to the object, which has been added to `before` times, and what it says after `meanwhile`.
async fn add_while(
    before: u32,
    stopped: Stopped,
    meanwhile: impl AsyncFnOnce(&Fake, &dyn Backend),
) -> (anyhow::Result<()>, u32) {
    let fake = start().await;
    let (slow, other) = (ready(&fake).await, ready(&fake).await);
    for _ in 0..before {
        add_to_one(&*other).await.unwrap();
    }
    let mut held = stop(&fake, ONE, stopped);
    let call = tokio::spawn(async move { add_to_one(&*slow).await });
    held.arrived().await;
    meanwhile(&fake, &*other).await;
    held.release().await;
    let said = call.await.unwrap();
    (said, count_of_one(&*connect(&fake)).await)
}

/// The value above says what was replaced: the one that is looked for, or the same that it was to replace.
#[tokio::test(flavor = "multi_thread")]
async fn without_history_the_next_writes_tell_whether_it_was_there() {
    for before in [1, 7] {
        for since in 1..=REMEMBERED as u32 {
            for stopped in BOTH {
                let meanwhile = async |_: &Fake, other: &dyn Backend| {
                    for _ in 0..since {
                        add_to_one(other).await.unwrap();
                    }
                };
                let (said, count) = add_while(before, stopped, meanwhile).await;
                said.unwrap_or_else(|error| panic!("{since}, {stopped:?}: {error:#}"));
                assert_eq!(count, before + since + 1, "{since}, {stopped:?}");
            }
        }
    }
}

/// Until it is firm it may be the one that never counts.
#[tokio::test(flavor = "multi_thread")]
async fn the_next_write_is_made_firm_before_it_tells() {
    for stopped in BOTH {
        let meanwhile = async |fake: &Fake, other: &dyn Backend| {
            add_to_one(other).await.unwrap();
            fake.store(&name(ONE, &ballot(50, 1), ".p-"), b"");
        };
        let (said, count) = add_while(1, stopped, meanwhile).await;
        said.unwrap_or_else(|error| panic!("{stopped:?}: {error:#}"));
        assert_eq!(count, 3, "{stopped:?}");
    }
}

/// With more since than the last one tells of, it says nothing. To say either would be to lose the change or to make it
/// twice.
#[tokio::test(flavor = "multi_thread")]
async fn without_history_it_is_unknown_after_more_than_names_tell_of() {
    for stopped in BOTH {
        let meanwhile = async |_: &Fake, other: &dyn Backend| {
            for _ in 0..=REMEMBERED {
                add_to_one(other).await.unwrap();
            }
        };
        let (said, count) = add_while(1, stopped, meanwhile).await;
        let error = said.unwrap_err();
        assert!(deaths::said_by(&error), "{stopped:?}: {error:#}");
        let was_counted = stopped == Stopped::BeforeItIsSeen;
        assert_eq!(count, 2 + REMEMBERED as u32 + u32::from(was_counted), "{stopped:?}");
    }
}

/// Neither has anything to replace. The one that gets there says which claims it saw, and that of the other is one.
#[tokio::test(flavor = "multi_thread")]
async fn of_two_that_created_a_key_the_first_one_tells() {
    for since in 1..=REMEMBERED as u32 {
        for stopped in BOTH {
            let meanwhile = async |_: &Fake, other: &dyn Backend| {
                for _ in 0..since {
                    add_to_one(other).await.unwrap();
                }
            };
            let (said, count) = add_while(0, stopped, meanwhile).await;
            said.unwrap_or_else(|error| panic!("{since}, {stopped:?}: {error:#}"));
            assert_eq!(count, since + 1, "{since}, {stopped:?}");
        }
    }
}

/// It may have been there, and been deleted before the other one created the key again. Or there is no room for its claim,
/// because of what was written since or of the claims of others.
#[tokio::test(flavor = "multi_thread")]
async fn of_two_that_created_a_key_nothing_tells_after_a_deletion_or_without_room() {
    for stopped in BOTH {
        let deleted = async |_: &Fake, other: &dyn Backend| {
            add_to_one(other).await.unwrap();
            other.delete(ONE).await.unwrap().ensure_complete().unwrap();
            add_to_one(other).await.unwrap();
        };
        let (said, count) = add_while(0, stopped, deleted).await;
        let error = said.unwrap_err();
        assert!(deaths::said_by(&error), "{stopped:?}: {error:#}");
        assert_eq!(count, 1, "{stopped:?}");
    }
    let many = async |_: &Fake, other: &dyn Backend| {
        for _ in 0..=REMEMBERED {
            add_to_one(other).await.unwrap();
        }
    };
    let (said, count) = add_while(0, Stopped::BeforeItLands, many).await;
    let error = said.unwrap_err();
    assert!(deaths::said_by(&error), "{error:#}");
    assert_eq!(count, 1 + REMEMBERED as u32);
    // The lowest one and the last two are those that the first write says.
    let crowded = async |fake: &Fake, other: &dyn Backend| {
        for (counter, random) in [(1, u128::MAX), (2, 1), (3, 1)] {
            fake.store(&name(ONE, &ballot(counter, random), ".p-"), b"");
        }
        add_to_one(other).await.unwrap();
    };
    let (said, count) = add_while(0, Stopped::BeforeItLands, crowded).await;
    let error = said.unwrap_err();
    assert!(deaths::said_by(&error), "{error:#}");
    assert_eq!(count, 1);
}

/// What `claim` says if its value may have been there, and was gone before `holder` got to claim the same.
async fn claimed_while<F>(key: &str, holder: &str, claim: impl FnOnce(Arc<dyn Backend>) -> F) -> anyhow::Result<bool>
where
    F: Future<Output = anyhow::Result<bool>> + Send + 'static,
{
    let fake = start().await;
    let (slow, other) = (ready(&fake).await, ready(&fake).await);
    let mut held = stop(&fake, key, Stopped::BeforeItIsSeen);
    let call = tokio::spawn(claim(slow));
    held.arrived().await;
    other.delete(key).await.unwrap().ensure_complete().unwrap();
    let sealed = put_json(&*other, key, &holder.to_string(), None, &cipher()).await;
    assert_eq!(sealed.unwrap(), Cas::Ok);
    held.release().await;
    call.await.unwrap()
}

/// Nobody can say whether the claim was there, and it isn't any more. That somebody else has the value is the answer, unless
/// it could be this very claim.
#[tokio::test(flavor = "multi_thread")]
async fn a_claim_that_lost_its_turn_goes_by_who_has_the_value() {
    const BY_EMAIL: SecondaryIndex = SecondaryIndex::new("index", "email", Segment::Raw);
    let single = BY_EMAIL.key("name").unwrap();
    let sharded = || ShardedIndex::new("index", "email", Segment::Raw);
    let in_shard = {
        let fake = start().await;
        let s3 = ready(&fake).await;
        assert!(sharded().claim_once(&*s3, &cipher(), "name", &"x").await.unwrap());
        s3.list_prefix("index/").await.unwrap().remove(0).0
    };
    for holder in ["another", "me"] {
        let once = claimed_while(&single, holder, |s3| async move {
            BY_EMAIL.claim_once(&*s3, &cipher(), "name", &"me").await
        });
        let once_sharded = claimed_while(&in_shard, holder, |s3| async move {
            sharded().claim_once(&*s3, &cipher(), "name", &"me").await
        });
        for said in [once.await, once_sharded.await] {
            match holder {
                "another" => assert!(!said.unwrap()),
                _ => assert!(deaths::said_by(&said.unwrap_err())),
            }
        }
    }
}

/// Two that count the same are two changes, and only one of them is there at first. What is stored tells them apart, also without
/// encryption.
#[tokio::test(flavor = "multi_thread")]
async fn an_equal_value_of_somebody_else_is_not_taken_for_its_own() {
    for cipher in [cipher(), Cipher::disabled()] {
        let fake = start().await;
        let (slow, other) = (ready(&fake).await, ready(&fake).await);
        let mut held = stop(&fake, ONE, Stopped::BeforeItLands);
        let call = {
            let cipher = cipher.clone();
            tokio::spawn(async move { Singleton::new(ONE).update(&*slow, &cipher, add_one).await })
        };
        held.arrived().await;
        Singleton::new(ONE).update(&*other, &cipher, add_one).await.unwrap();
        held.release().await;
        call.await.unwrap().unwrap();
        let (found, _) = Singleton::new(ONE).get::<Widget>(&*other, &cipher).await.unwrap();
        assert_eq!(found.count, 2, "{:?}", cipher.mode());
    }
}

/// It is asked that the store has these bytes, and it has them, whoever they are from.
#[tokio::test(flavor = "multi_thread")]
async fn a_coalesced_write_is_done_if_somebody_else_stored_the_same_bytes() {
    for (theirs, is_done) in [(&b"same"[..], true), (b"theirs", false)] {
        let fake = start().await;
        let (slow, other) = (ready(&fake).await, ready(&fake).await);
        let mut held = stop(&fake, "raw", Stopped::BeforeItLands);
        let coalescer = WriteCoalescer::new(slow, Duration::from_millis(1));
        let call = tokio::spawn(async move { coalescer.write_confirmed("raw".to_string(), b"same".to_vec()).await });
        held.arrived().await;
        create(&*other, "raw", theirs).await;
        // After this it can't tell whether it was there.
        other.delete("raw").await.unwrap().ensure_complete().unwrap();
        create(&*other, "raw", theirs).await;
        held.release().await;
        match call.await.unwrap() {
            Ok(written) => assert_eq!((written, is_done), (Cas::Ok, true)),
            Err(error) => assert!(!is_done && deaths::said_by(&error), "{error:#}"),
        }
        assert_eq!(read(&*other, "raw").await.as_deref(), Some(theirs));
    }
}

/// Of a write that nobody knows of, or of none though there was one.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_that_names_another_write_tells_nothing() {
    for replaced in [None, Some(8), Some(u128::MAX)] {
        for stopped in BOTH {
            let meanwhile = async |fake: &Fake, _: &dyn Backend| {
                // The one that it was to replace, as the last one comes first. Its own would say that it is there.
                let value = ballots(fake).into_iter().rfind(|name| name.contains(".a")).unwrap();
                let body = fake.snapshot()[&value].0.clone();
                fake.store(&name(ONE, &ballot(50, 9), ".p-"), b"");
                let end = value_of(9, &body);
                let end = replaced.map_or(end.clone(), |replaced| over(&end, replaced));
                fake.store(&name(ONE, &ballot(50, 9), &end), &body);
            };
            let (said, _) = add_while(1, stopped, meanwhile).await;
            let error = said.unwrap_err();
            assert!(deaths::said_by(&error), "{replaced:?}, {stopped:?}: {error:#}");
        }
    }
}

/// Whoever calls the backend is told too: that it was done, or that it wasn't and somebody else has the key.
#[tokio::test(flavor = "multi_thread")]
async fn a_conditional_change_is_told_by_the_next_write() {
    for stopped in BOTH {
        for deletes in [false, true] {
            let fake = start().await;
            let (slow, other) = (ready(&fake).await, ready(&fake).await);
            create(&*other, "k", b"one").await;
            let mut held = stop(&fake, "k", stopped);
            let call = tokio::spawn(async move {
                match deletes {
                    true => slow.delete_cas("k", &md5_of(b"one")).await,
                    false => slow.put_cas("k", b"slow".to_vec(), Some(&md5_of(b"one"))).await,
                }
            });
            held.arrived().await;
            let etag = other.get("k").await.unwrap().1;
            let put = other.put_cas("k", b"other".to_vec(), etag.as_deref()).await.unwrap();
            assert_eq!(put, Cas::Ok);
            held.release().await;
            let expected = match stopped {
                Stopped::BeforeItLands => Cas::Conflict,
                Stopped::BeforeItIsSeen => Cas::Ok,
            };
            assert_eq!(call.await.unwrap().unwrap(), expected, "{stopped:?}, {deletes}");
            assert_eq!(read(&*other, "k").await.as_deref(), Some(&b"other"[..]));
        }
    }
}

/// It takes whatever there is, so one that never was there is made again. The value that it makes firm on the way isn't
/// its own, and has another length.
#[cfg(feature = "streaming")]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_lost_its_turn_is_stored_once() {
    for stopped in BOTH {
        for is_firm in [true, false] {
            let fake = start().await;
            let (slow, other) = (ready(&fake).await, ready(&fake).await);
            create(&*other, "k", b"one").await;
            let mut held = stop(&fake, "k", stopped);
            let source = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(source.path(), b"a file").unwrap();
            let call = tokio::spawn(async move { slow.put_stream("k", source.path()).await });
            held.arrived().await;
            let etag = other.get("k").await.unwrap().1;
            let put = other.put_cas("k", b"other".to_vec(), etag.as_deref()).await.unwrap();
            assert_eq!(put, Cas::Ok);
            if !is_firm {
                fake.store(&name("k", &ballot(50, 1), ".p-"), b"");
            }
            held.release().await;
            let case = format!("{stopped:?}, {is_firm}");
            call.await.unwrap().unwrap_or_else(|error| panic!("{case}: {error:#}"));
            let expected = match stopped {
                Stopped::BeforeItLands => &b"a file"[..],
                Stopped::BeforeItIsSeen => b"other",
            };
            assert_eq!(read(&*other, "k").await.as_deref(), Some(expected), "{case}");
            assert_eq!(uploads(&fake), Vec::<String>::new(), "{case}");
        }
    }
}

/// Without a history either, and by way of a collection.
#[tokio::test(flavor = "multi_thread")]
async fn an_entry_without_history_is_changed_once() {
    const PLAIN: Collection = Collection::new("plain").without_history();
    for stopped in BOTH {
        let fake = start().await;
        let (slow, other) = (ready(&fake).await, ready(&fake).await);
        PLAIN.update(&*other, &cipher(), NAME, add_one).await.unwrap();
        let mut held = stop(&fake, &PLAIN.key(NAME).unwrap(), stopped);
        let call = tokio::spawn(async move { PLAIN.update(&*slow, &cipher(), NAME, add_one).await });
        held.arrived().await;
        PLAIN.update(&*other, &cipher(), NAME, add_one).await.unwrap();
        held.release().await;
        call.await
            .unwrap()
            .unwrap_or_else(|error| panic!("{stopped:?}: {error:#}"));
        let (found, _) = PLAIN.get::<Widget>(&*other, &cipher(), NAME).await.unwrap();
        assert_eq!(found.unwrap().count, 3, "{stopped:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delete_that_lost_its_turn_is_done_once() {
    for stopped in BOTH {
        let fake = start().await;
        let (slow, other) = (ready(&fake).await, ready(&fake).await);
        add(&*other, "first").await.unwrap();
        let mut held = stop(&fake, &WIDGETS.key(NAME).unwrap(), stopped);
        let call = tokio::spawn(async move { WIDGETS.delete(&*slow, &cipher(), NAME).await });
        held.arrived().await;
        add(&*other, "other").await.unwrap();
        held.release().await;
        let state = call
            .await
            .unwrap()
            .unwrap_or_else(|error| panic!("{stopped:?}: {error:#}"));
        assert_eq!(state, PurgeState::Purged, "{stopped:?}");
        let (found, _) = WIDGETS.get::<Widget>(&*other, &cipher(), NAME).await.unwrap();
        // If it was there, the other one began anew after it, and nobody asked to delete that.
        let is_left = stopped == Stopped::BeforeItIsSeen;
        assert_eq!(
            found.map(|found| found.by),
            is_left.then(|| vec!["other".to_string()]),
            "{stopped:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn two_that_add_the_same_member_both_do() {
    for stopped in BOTH {
        let fake = start().await;
        let (slow, other) = (ready(&fake).await, ready(&fake).await);
        let by_tag = MultiIndex::new("index", "tag", Segment::Base64);
        let add = async |s3: &dyn Backend| {
            let by_tag = MultiIndex::new("index", "tag", Segment::Base64);
            by_tag.add(s3, &cipher(), "red", "one", &1u32).await
        };
        // The key of its only member, from another bucket.
        let like = start().await;
        add(&*ready(&like).await).await.unwrap();
        let listed = ready(&like).await.list_prefix("index").await.unwrap();
        let mut held = stop(&fake, &listed[0].0, stopped);
        let call = tokio::spawn(async move { add(&*slow).await });
        held.arrived().await;
        add(&*other).await.unwrap();
        held.release().await;
        call.await
            .unwrap()
            .unwrap_or_else(|error| panic!("{stopped:?}: {error:#}"));
        assert_eq!(
            by_tag.members(&*other, &cipher(), "red").await.unwrap(),
            ["one"],
            "{stopped:?}"
        );
    }
}

/// The same holder may have claimed it after this release was carried out, so that claim stays too.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_that_lost_its_turn_goes_by_who_has_it_now() {
    for stopped in BOTH {
        for next in ["holder", "another"] {
            let fake = start().await;
            let (slow, other) = (ready(&fake).await, ready(&fake).await);
            let by_email = SecondaryIndex::new("index", "email", Segment::Base64);
            let holder = "holder".to_string();
            assert!(by_email.claim_once(&*other, &cipher(), "a@b", &holder).await.unwrap());
            let mut held = stop(&fake, &by_email.key("a@b").unwrap(), stopped);
            let call = tokio::spawn(async move {
                let by_email = SecondaryIndex::new("index", "email", Segment::Base64);
                by_email.release_if_held_by(&*slow, &cipher(), "a@b", &holder).await
            });
            held.arrived().await;
            by_email.release(&*other, "a@b").await.unwrap();
            let next = next.to_string();
            assert!(by_email.claim_once(&*other, &cipher(), "a@b", &next).await.unwrap());
            held.release().await;
            let released = call.await.unwrap();
            let found = by_email.resolve::<String>(&*other, &cipher(), "a@b").await.unwrap().0;
            assert_eq!(found.as_ref(), Some(&next), "{stopped:?}: {released:?}");
            match (next.as_str(), released) {
                ("holder", Err(error)) => assert!(deaths::said_by(&error), "{stopped:?}: {error:#}"),
                ("another", Ok(false)) => {}
                (_, released) => panic!("{stopped:?}, {next}: {released:?}"),
            }
        }
    }
}

/// How many of 200 were told that it was done and that nobody knows, and what was there in the end. With a store that takes
/// no time to answer one process gets to write many times while the others wait, which is as bad as it gets.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "takes minutes: to measure how often nobody knows"]
async fn how_often_nobody_knows() {
    const EACH: u32 = 25;
    for latency in [0, 30] {
        let fake = start().await;
        fake.latency.store(latency, Ordering::Relaxed);
        let writers = (0..8).map(|_| {
            let fake = Arc::clone(&fake);
            tokio::spawn(async move {
                let s3 = ready(&fake).await;
                let (mut done, mut unknown) = (0, 0);
                while done + unknown < EACH {
                    match add_to_one(&*s3).await {
                        Ok(()) => done += 1,
                        Err(error) if deaths::said_by(&error) => unknown += 1,
                        // Nothing was written.
                        Err(_) => {}
                    }
                }
                (done, unknown)
            })
        });
        let said = futures::future::join_all(writers).await.into_iter().map(Result::unwrap);
        let (done, unknown) = said.fold((0, 0), |all, one| (all.0 + one.0, all.1 + one.1));
        let listings = fake.count("GET ");
        let counted = count_of_one(&*connect(&fake)).await;
        println!("{latency} ms: {done} done, {unknown} unknown, {counted} counted, {listings} listings and reads");
        assert!((done..=done + unknown).contains(&counted));
    }
}

/// The same of those that create a key at once, of which one gets to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "takes minutes: to measure how often nobody knows"]
async fn how_often_nobody_knows_who_created_a_key() {
    const KEYS: usize = 50;
    for (writers, latency) in [(2, 0), (4, 0), (8, 0), (40, 0), (4, 30), (8, 30)] {
        let fake = start().await;
        fake.latency.store(latency, Ordering::Relaxed);
        let s3 = futures::future::join_all((0..writers).map(|_| ready(&fake))).await;
        let (mut conflicts, mut unknown, mut undone) = (0, 0, 0);
        for key in 0..KEYS {
            let key = format!("k{key}");
            let creations = s3.iter().enumerate().map(|(who, s3)| {
                let (s3, key) = (Arc::clone(s3), key.clone());
                tokio::spawn(async move { s3.put_cas(&key, who.to_string().into_bytes(), None).await })
            });
            let mut done = Vec::new();
            for (who, said) in futures::future::join_all(creations).await.into_iter().enumerate() {
                match said.unwrap() {
                    Ok(Cas::Ok) => done.push(who.to_string().into_bytes()),
                    Ok(Cas::Conflict) => conflicts += 1,
                    Err(error) if deaths::said_by(&error) => unknown += 1,
                    // Nothing was written.
                    Err(_) => undone += 1,
                }
            }
            let there = read(&*s3[0], &key).await;
            assert!(done.len() <= 1, "{} created it", done.len());
            assert!(done.is_empty() || there.as_ref() == done.first());
        }
        println!("{writers} at once, {latency} ms: {conflicts} conflicts, {unknown} unknown, {undone} not done");
    }
}
