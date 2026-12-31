//! What becomes of the markers of deleted objects once nothing can land any more that they were left for.

use super::*;

const OLD: u32 = 32 * 60;
const DOCS: Collection = Collection::new("docs");

impl Store {
    fn set_age(&self, key: &str, seconds: u32) {
        self.ages.lock().unwrap().insert(key.to_string(), seconds);
    }

    fn put(&self, key: &str, body: &[u8]) {
        self.objects.lock().unwrap().insert(key.to_string(), body.to_vec());
    }
}

/// Has the driver find out what the endpoint honours, as any use of it but listing does.
async fn use_conditions(s3: &S3Backend) {
    assert_eq!(s3.put_cas("used", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    let etag = s3.get("used").await.unwrap().1.unwrap();
    assert_eq!(delete_object_cas(s3, "used", &etag).await.unwrap(), Cas::Ok);
}

async fn list_nothing(s3: &S3Backend) {
    assert_eq!(s3.list_prefix("docs/").await.unwrap(), []);
}

/// A store whose `docs/a.json` has the marker that comes before its removal.
async fn with_closing_marker() -> (Arc<Store>, S3Backend, Vec<u8>) {
    let (store, s3) = Store::start(Endpoint::default()).await;
    use_conditions(&s3).await;
    store.put("docs/a.json", MARKER);
    store.set_age("docs/a.json", OLD);
    list_nothing(&s3).await;
    let closing = store.stored("docs/a.json").unwrap();
    assert_ne!(closing, MARKER);
    (store, s3, closing)
}

#[tokio::test]
async fn an_old_marker_goes_in_two_steps_with_the_time_a_request_can_take_between_them() {
    for is_paged in [false, true] {
        let list = async |s3: &S3Backend| match is_paged {
            false => list_nothing(s3).await,
            true => assert_eq!(s3.list_page("docs/", None, 10).await.unwrap().entries, []),
        };
        let (store, s3) = Store::start(Endpoint::default()).await;
        let stored = || store.stored("docs/a.json");
        let set_age = |seconds| store.set_age("docs/a.json", seconds);
        use_conditions(&s3).await;
        store.next("PUT docs/a.json", Mishap::Late);
        assert!(s3.put_cas("docs/a.json", b"v".to_vec(), None).await.is_err());
        s3.delete("docs/a.json").await.unwrap().ensure_complete().unwrap();
        assert_eq!(stored().unwrap(), MARKER);
        // The creation may still land for all this driver knows, whatever the store says of the age.
        set_age(OLD);
        list(&s3).await;
        assert_eq!(stored().unwrap(), MARKER);

        // As after a restart.
        let s3 = again(&store).await;
        use_conditions(&s3).await;
        set_age(30 * 60);
        list(&s3).await;
        assert_eq!(stored().unwrap(), MARKER);
        set_age(OLD);
        list(&s3).await;
        let closing = stored().unwrap();
        assert_ne!(closing, MARKER);
        assert_eq!(closing.len(), MARKER.len());
        set_age(30 * 60);
        list(&s3).await;
        assert_eq!(stored().unwrap(), closing);
        set_age(OLD);
        list(&s3).await;
        assert_eq!(stored(), None);
    }
}

/// Another driver for the same store.
async fn again(store: &Arc<Store>) -> S3Backend {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let serving = Arc::clone(store);
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(Arc::clone(&serving).answer(socket));
        }
    });
    connect(address)
}

/// It is nothing to a reader, and a creation takes its place.
#[tokio::test]
async fn a_closing_marker_is_no_object() {
    let (store, s3, _) = with_closing_marker().await;
    assert_eq!(s3.get("docs/a.json").await.unwrap(), (Vec::new(), None));
    for (offset, len) in [(0, 0), (0, 20), (5, 3)] {
        let error = s3.get_range("docs/a.json", offset, len).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::NotFound, "{error:#}");
    }
    assert!(!object_exists(&s3, "docs/a.json").await.unwrap());
    // One that has the key by the time the marker is to go.
    store.next("DELETE docs/a.json", Mishap::Late);
    store.set_age("docs/a.json", OLD);
    list_nothing(&s3).await;
    assert_eq!(DOCS.put(&s3, &cipher(), "a", &1u32, None).await.unwrap(), Cas::Ok);
    store.land();
    assert_eq!(DOCS.get::<u32>(&s3, &cipher(), "a").await.unwrap().0, Some(1));
}

/// Somebody else is about to delete the marker that a removal finds in place of a creation without an answer.
#[tokio::test]
async fn a_late_creation_does_not_come_back_where_a_marker_was_about_to_go() {
    for removed_by in ["delete", "entry", "prefix"] {
        let (store, tidying, closing) = with_closing_marker().await;
        let s3 = again(&store).await;
        store.next("PUT docs/a.json", Mishap::Late);
        assert!(s3.put_cas("docs/a.json", b"v".to_vec(), None).await.is_err());
        store.set_age("docs/a.json", OLD);
        store.next("DELETE docs/a.json", Mishap::Late);
        list_nothing(&tidying).await;
        assert_eq!(store.stored("docs/a.json").unwrap(), closing, "{removed_by}");

        match removed_by {
            "delete" => s3.delete("docs/a.json").await.unwrap().ensure_complete().unwrap(),
            "entry" => drop(DOCS.delete(&s3, &cipher(), "a").await.unwrap()),
            _ => assert!(delete_prefix(&s3, "docs/").await.unwrap().is_complete()),
        }
        assert_eq!(store.stored("docs/a.json").unwrap(), MARKER, "{removed_by}");
        // The delete first, which would free the key.
        store.late.lock().unwrap().reverse();
        store.land();
        assert_eq!(store.stored("docs/a.json").unwrap(), MARKER, "{removed_by}");
    }
}

/// The one that a removal finds may be old, and what it needs it for isn't.
#[tokio::test]
async fn a_late_creation_does_not_come_back_when_somebody_else_removes_the_prefix() {
    for removed_by in ["delete", "read", "prefix"] {
        for ignores_delete_conditions in [false, true] {
            let endpoint = Endpoint {
                ignores_delete_conditions,
                ..Endpoint::default()
            };
            let (store, s3) = Store::start(endpoint).await;
            store.next("PUT docs/a.json", Mishap::Late);
            assert!(s3.put_cas("docs/a.json", b"v".to_vec(), None).await.is_err());
            store.put("docs/a.json", MARKER);
            store.set_age("docs/a.json", OLD);
            match removed_by {
                "delete" => s3.delete("docs/a.json").await.unwrap().ensure_complete().unwrap(),
                "read" => drop(DOCS.delete(&s3, &cipher(), "a").await.unwrap()),
                _ => assert!(delete_prefix(&s3, "docs/").await.unwrap().is_complete()),
            }
            let other = again(&store).await;
            assert!(delete_prefix(&other, "docs/").await.unwrap().is_complete());
            store.land();
            assert_eq!(s3.get("docs/a.json").await.unwrap().1, None, "{removed_by}");
        }
    }
}

#[tokio::test]
async fn whoever_only_lists_sends_no_writes() {
    let (store, s3) = Store::start(Endpoint::default()).await;
    store.put("docs/a.json", MARKER);
    store.set_age("docs/a.json", OLD);
    list_nothing(&s3).await;
    let seen = store.take_seen();
    assert!(seen.iter().all(|request| request.starts_with("GET ")), "{seen:?}");
    assert_eq!(store.stored("docs/a.json").unwrap(), MARKER);
}

/// There only a plain delete could do it, which takes whatever is there by then. A removal of the prefix sends those
/// anyway.
#[tokio::test]
async fn without_conditional_deletes_old_markers_go_with_their_prefix_alone() {
    let endpoint = Endpoint {
        ignores_delete_conditions: true,
        ..Endpoint::default()
    };
    let (store, s3) = Store::start(endpoint).await;
    use_conditions(&s3).await;
    for key in ["docs/a.json", "docs/b.json", "docs2/a.json"] {
        store.put(key, MARKER);
    }
    store.set_age("docs/a.json", OLD);
    store.set_age("docs2/a.json", OLD);
    list_nothing(&s3).await;
    assert_eq!(store.stored("docs/a.json").unwrap(), MARKER);

    assert!(delete_prefix(&s3, "docs/").await.unwrap().is_complete());
    assert_eq!(store.stored("docs/a.json"), None);
    // Another process may have left it a moment ago for a creation that is still to land.
    assert_eq!(store.stored("docs/b.json").unwrap(), MARKER);
    assert_eq!(store.stored("docs2/a.json").unwrap(), MARKER);
}
