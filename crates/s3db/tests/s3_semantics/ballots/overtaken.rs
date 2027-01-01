//! Calls on a collection or an index that lose track of a write of theirs, because another process wrote over it before
//! they saw it there. They look at what there is by then, instead of failing with what nobody could tell them.

use super::*;
use s3db::cipher::{Cipher, SALT_LEN};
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

/// Nothing tells it without a history. To say either would be to lose the change or to make it twice.
#[tokio::test(flavor = "multi_thread")]
async fn without_history_it_is_still_unknown() {
    for stopped in BOTH {
        let fake = start().await;
        let (slow, other) = (ready(&fake).await, ready(&fake).await);
        let single = Singleton::new("one.json");
        let add = |widget: &mut Widget| {
            widget.count += 1;
            Ok(Update::Write)
        };
        single.update(&*other, &cipher(), add).await.unwrap();
        let mut held = stop(&fake, "one.json", stopped);
        let call = tokio::spawn(async move { Singleton::new("one.json").update(&*slow, &cipher(), add).await });
        held.arrived().await;
        single.update(&*other, &cipher(), add).await.unwrap();
        held.release().await;
        let error = call.await.unwrap().unwrap_err();
        assert!(deaths::said_by(&error), "{stopped:?}: {error:#}");
        let was_counted = stopped == Stopped::BeforeItIsSeen;
        let (found, _) = single.get::<Widget>(&*other, &cipher()).await.unwrap();
        assert_eq!(found.count, 2 + u32::from(was_counted), "{stopped:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delete_that_lost_its_turn_deletes_what_there_is() {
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
        assert_eq!(
            WIDGETS.get::<Widget>(&*other, &cipher(), NAME).await.unwrap().0,
            None,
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
            let released = call
                .await
                .unwrap()
                .unwrap_or_else(|error| panic!("{stopped:?}, {next}: {error:#}"));
            let found = by_email.resolve::<String>(&*other, &cipher(), "a@b").await.unwrap().0;
            let is_left = next == "another";
            assert_eq!((released, found), (!is_left, is_left.then_some(next)), "{stopped:?}");
        }
    }
}
