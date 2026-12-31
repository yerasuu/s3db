use super::*;
use crate::landing::MAY_STILL_LAND;

fn long_ago() -> Instant {
    Instant::now() - MAY_STILL_LAND - Duration::from_secs(1)
}

fn keys(key: &str) -> Arc<[String]> {
    Arc::new([key.to_string()])
}

/// Here, as nothing public makes those 31 minutes pass.
#[test]
fn what_was_not_answered_long_ago_keeps_nobody_from_its_key() {
    for kind in [
        Kind::Delete,
        Kind::Store,
        Kind::Create,
        Kind::CreateOverMarker,
        Kind::CreateForGood,
    ] {
        let unanswered = Unanswered::default();
        unanswered.note("k", kind, long_ago());
        assert!(unanswered.ensure_would_stay("k").is_ok(), "{kind:?}");
        assert_eq!(unanswered.removal("k").unwrap(), Removal::Any, "{kind:?}");
        assert!(unanswered.ensure_nothing_to_store().is_ok(), "{kind:?}");
    }
}

/// And so it is gone from memory.
#[test]
fn what_can_not_land_any_more_gives_its_room_back() {
    let unanswered = Unanswered::default();
    unanswered.note("old", Kind::Delete, long_ago());
    unanswered.note("new", Kind::Delete, Instant::now());
    drop(unanswered.begin(keys("k"), Kind::Delete, || true).unwrap());
    let notes = unanswered.lock();
    assert_eq!(notes.by_key.keys().collect::<Vec<_>>(), ["new"]);
    assert_eq!(notes.bytes, cost("new"));
}

/// Here, as it would take a hundred thousand keys.
#[test]
fn without_room_what_could_do_harm_is_not_sent_and_creations_go_on() {
    let unanswered = Unanswered::default();
    unanswered.lock().bytes = MAX_BYTES;
    for kind in [Kind::Delete, Kind::Store] {
        let error = unanswered.begin(keys("k"), kind, || true).err().unwrap();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Overloaded, "{error:#}");
    }

    let creation = unanswered.begin(keys("k"), Kind::Create, || true).unwrap();
    creation.0.is_under_way.store(true, Ordering::Relaxed);
    drop(creation);
    // Its key wasn't kept, so it may be any.
    let error = unanswered.removal("other").unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
    assert!(unanswered.ensure_would_stay("other").is_ok());
}

/// Whoever sent them had room for them, but there may be many of those.
#[test]
fn notes_of_others_that_there_is_no_room_for_count_for_any_key() {
    let learned = |kind| {
        let unanswered = Unanswered::default();
        unanswered.lock().bytes = MAX_BYTES;
        let key = Some("k".to_string());
        let at = Instant::now();
        unanswered.lock().learn(Note { key, kind, at });
        unanswered
    };
    let deleted = learned(Kind::Delete);
    assert!(deleted.ensure_would_stay("other").is_err());
    assert!(deleted.removal("other").is_err());
    let created = learned(Kind::Create);
    assert!(created.ensure_would_stay("other").is_ok());
    assert!(created.removal("other").is_err());
    assert!(created.created_under("docs/").is_err());
}
