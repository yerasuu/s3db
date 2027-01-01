//! What a store that can't arbitrate writes has to be tried against: writes that land after their
//! caller gave up, answers that never come, listings behind the store, and server-side copies.

use super::*;
use aws_sdk_s3::error::ProvideErrorMetadata;
use tokio::sync::oneshot;

/// Every object of the fake at one moment, key to body and version.
pub(super) type Snapshot = BTreeMap<String, (Vec<u8>, u128)>;

/// The fake's end of a [`Held`] request.
pub(super) struct Hold {
    arrived: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
    applied: oneshot::Sender<u16>,
}

impl Hold {
    /// Waits for the test to let the request go, and returns where to tell the status it ended
    /// with. `None` if the test dropped it.
    pub(super) async fn wait(self) -> Option<oneshot::Sender<u16>> {
        // Nobody may be waiting to hear that it arrived.
        let _ = self.arrived.send(());
        self.release.await.ok()?;
        Some(self.applied)
    }
}

/// A request that the fake has not carried out yet. Dropped, it never is.
pub(super) struct Held {
    arrived: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
    applied: oneshot::Receiver<u16>,
}

impl Held {
    /// [`Self::release`] of one whose status nobody tells.
    #[cfg(feature = "streaming")]
    pub(super) fn let_go(self) {
        self.release.send(()).unwrap();
    }

    pub(super) async fn arrived(&mut self) {
        (&mut self.arrived).await.unwrap();
    }

    /// Lets the request be carried out, against what is stored by now, and returns the status
    /// it got.
    pub(super) async fn release(self) -> u16 {
        self.release.send(()).unwrap();
        self.applied.await.unwrap()
    }
}

/// For a [`Mishap`], and for the test that lets the request go.
pub(super) fn hold() -> (Hold, Held) {
    let (arrived, has_arrived) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let (applied, was_applied) = oneshot::channel();
    let hold = Hold {
        arrived,
        release: released,
        applied,
    };
    let held = Held {
        arrived: has_arrived,
        release,
        applied: was_applied,
    };
    (hold, held)
}

impl Fake {
    /// Keeps the next `request` from being carried out until the [`Held`] is released.
    pub(super) fn hold(&self, request: &str) -> Held {
        let (hold, held) = hold();
        self.next(request, Mishap::Hold(hold));
        held
    }

    pub(super) fn snapshot(&self) -> Snapshot {
        self.objects.lock().unwrap().clone()
    }

    /// `CopyObject`. The etag of S3 is a digest of the content, so the copy has the source's.
    pub(super) fn copy(&self, request: &Request) -> Response {
        let source = percent_decoded(&request.headers["x-amz-copy-source"]);
        let source = source.trim_start_matches('/').strip_prefix("b/").unwrap();
        let Some((body, version)) = self.objects.lock().unwrap().get(source).cloned() else {
            return error(404, "NoSuchKey");
        };
        let unmet = request
            .headers
            .get("x-amz-copy-source-if-match")
            .is_some_and(|named| !is_met(named, Some(&etag(version))));
        if unmet {
            return error(412, "PreconditionFailed");
        }
        let etag = self.store_as(&request.key, &body, version);
        Response {
            status: 200,
            body: format!("<?xml version=\"1.0\"?><CopyObjectResult><ETag>{etag}</ETag></CopyObjectResult>")
                .into_bytes(),
            etag: None,
            content_range: None,
        }
    }

    /// An S3 client with nothing of the driver's, for what the driver doesn't send.
    fn client(&self) -> aws_sdk_s3::Client {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                "AKIDEXAMPLE",
                "secret",
                None,
                None,
                "test",
            ))
            .endpoint_url(format!("http://{}", self.addr))
            .force_path_style(true)
            .build();
        aws_sdk_s3::Client::from_conf(config)
    }
}

/// Starts a creation of `k` that the fake holds, and gives it up.
async fn create_and_give_up(fake: &Fake, s3: &Arc<dyn Backend>) -> Held {
    let mut held = fake.hold("PUT k");
    let s3 = Arc::clone(s3);
    let attempt = tokio::spawn(async move { s3.put_cas("k", b"late".to_vec(), None).await });
    held.arrived().await;
    attempt.abort();
    assert!(attempt.await.unwrap_err().is_cancelled());
    held
}

#[tokio::test]
async fn a_held_write_lands_when_released_after_its_caller_gave_up() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let held = create_and_give_up(&fake, &s3).await;
    assert!(fake.keys().is_empty());
    assert_eq!(held.release().await, 200);
    assert_eq!(s3.get("k").await.unwrap().0, b"late");
}

/// Its condition is checked against what is there when it lands, not when it was sent.
#[tokio::test]
async fn a_held_write_meets_what_was_stored_meanwhile() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    let held = create_and_give_up(&fake, &s3).await;
    assert_eq!(s3.put_cas("k", b"first".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!(held.release().await, 412);
    assert_eq!(s3.get("k").await.unwrap().0, b"first");
}

#[tokio::test]
async fn a_write_whose_answer_is_cut_is_stored_and_reported_as_an_error() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    fake.next("PUT k", Mishap::CutReply);
    let result = s3.put_cas("k", b"v".to_vec(), None).await;
    assert!(result.is_err(), "{result:?}");
    assert_eq!(fake.count("PUT k"), 1);
    assert_eq!(s3.get("k").await.unwrap().0, b"v");
}

#[tokio::test]
async fn a_stale_listing_lacks_the_latest_writes_and_deletes() {
    let (fake, s3) = Fake::start(Endpoint::Aws).await;
    fake.store("a", b"v");
    fake.store("b", b"v");
    let then = fake.snapshot();
    s3.delete("a").await.unwrap().ensure_complete().unwrap();
    fake.store("c", b"v");

    fake.next("GET ", Mishap::ListAsOf(then));
    assert_eq!(names(&s3.list_prefix("").await.unwrap()), ["a", "b"]);
    assert_eq!(names(&s3.list_prefix("").await.unwrap()), ["b", "c"]);
}

#[tokio::test]
async fn a_copy_has_the_content_and_the_etag_of_its_source() {
    let (fake, _s3) = Fake::start(Endpoint::Aws).await;
    let etag = fake.store("dir/a b", b"body");
    let client = fake.client();
    let copy = |source: &str| client.copy_object().bucket("b").key("copy").copy_source(source);

    let missing = copy("b/none").send().await.unwrap_err();
    assert_eq!(missing.code(), Some("NoSuchKey"), "{missing:?}");
    let changed = copy("b/dir/a%20b").copy_source_if_match("\"v0\"").send().await;
    let changed = changed.unwrap_err();
    assert_eq!(changed.code(), Some("PreconditionFailed"), "{changed:?}");
    assert_eq!(fake.keys(), ["dir/a b"]);

    let copied = copy("b/dir/a%20b").copy_source_if_match(&etag).send().await.unwrap();
    assert_eq!(copied.copy_object_result().unwrap().e_tag(), Some(etag.as_str()));
    assert_eq!(fake.snapshot()["copy"].0, b"body");

    let listed = client.list_objects_v2().bucket("b").send().await.unwrap();
    let etags: Vec<_> = listed.contents().iter().map(|object| object.e_tag()).collect();
    assert_eq!(etags, [Some(etag.as_str()); 2]);
}
