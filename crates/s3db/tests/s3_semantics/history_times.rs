//! The time of an archived version that goes on an endpoint without conditional deletes:
//! what a restore writes meanwhile stays, and what is left there is told.

use super::*;
use s3db::{GcReport, gc};
use serde_json::json;

const UNCONDITIONAL: [Endpoint; 2] = [Endpoint::DeletesAnyway, Endpoint::RefusesConditionalDelete];
const MARKER: &[u8] = b"s3db deleted object\n";
const WIDGETS: Collection = Collection::new("widgets");

/// One archived version, and what a backup has of it.
struct Archived {
    fake: Arc<Fake>,
    s3: Arc<dyn Backend>,
    version: String,
    value_key: String,
    time_key: String,
    backed_up: Vec<(String, Vec<u8>)>,
    archived_at: u64,
}

impl Archived {
    async fn new(endpoint: Endpoint) -> Self {
        let (fake, s3) = Fake::start(endpoint).await;
        for value in [1u32, 2] {
            let (_, etag) = s3.get("widgets/a.json").await.unwrap();
            let put = WIDGETS.put(&*s3, &cipher(), "a", &value, etag.as_deref()).await;
            assert_eq!(put.unwrap(), Cas::Ok);
        }
        let versions = WIDGETS.list_versions(&*s3, "a").await.unwrap();
        let [version] = versions.try_into().unwrap();
        let value_key = format!("widgets/.history/a/{version}.json");
        let time_key = format!("widgets/.history/a/{version}.meta.json");
        let backed_up = [&value_key, &time_key].map(|key| (key.clone(), stored(&fake, key).unwrap()));
        let archived_at = WIDGETS.version_timestamp(&*s3, &cipher(), "a", &version).await.unwrap();
        Archived {
            fake,
            s3,
            version,
            value_key,
            time_key,
            backed_up: backed_up.into(),
            archived_at: archived_at.unwrap(),
        }
    }

    /// As a sweep dates a version that it finds without its time.
    async fn make_up_time(&self) {
        self.s3.delete(&self.time_key).await.unwrap().ensure_complete().unwrap();
        assert_eq!(self.prune(Duration::from_secs(3600)).await.history_versions_dated, 1);
        assert_eq!(self.time().await, None);
    }

    async fn prune(&self, max_age: Duration) -> GcReport {
        tokio::time::sleep(Duration::from_millis(5)).await;
        let config = GcConfig::default().with_history_max_age(Some(max_age));
        gc::sweep(&*self.s3, &cipher(), &WIDGETS, &config).await.unwrap()
    }

    async fn forget(&self) -> bool {
        let forgotten = WIDGETS.forget_history_version(&*self.s3, "a", &self.version).await;
        forgotten.unwrap()
    }

    async fn time(&self) -> Option<u64> {
        let time = WIDGETS
            .version_timestamp(&*self.s3, &cipher(), "a", &self.version)
            .await;
        time.unwrap()
    }

    /// Right before the request that removes the time, whichever that is.
    fn restored_before_removal(&self) {
        let restored = Mishap::StoreAll(self.backed_up.clone());
        self.fake.next(&format!("CHANGE {}", self.time_key), restored);
    }

    async fn assert_restored(&self) {
        assert!(stored(&self.fake, &self.value_key).is_some());
        assert_eq!(self.time().await, Some(self.archived_at));
    }
}

fn stored(fake: &Fake, key: &str) -> Option<Vec<u8>> {
    fake.objects.lock().unwrap().get(key).map(|(body, _)| body.clone())
}

/// A damaged time and one that a sweep made up both give way to the one of the backup.
#[tokio::test]
async fn forgetting_a_version_keeps_the_time_restored_right_before_the_delete() {
    for endpoint in UNCONDITIONAL {
        for is_damaged in [true, false] {
            let archived = Archived::new(endpoint).await;
            if is_damaged {
                archived.fake.store(&archived.time_key, b"damaged");
            } else {
                archived.make_up_time().await;
            }
            archived.restored_before_removal();

            assert!(archived.forget().await);

            archived.assert_restored().await;
        }
    }
}

#[tokio::test]
async fn a_sweep_keeps_the_time_restored_right_before_it_removes_one_that_was_made_up() {
    for endpoint in UNCONDITIONAL {
        let archived = Archived::new(endpoint).await;
        archived.make_up_time().await;
        archived.restored_before_removal();

        let _ = archived.prune(Duration::ZERO).await;

        archived.assert_restored().await;
    }
}

/// A damaged usual time, which goes along with the short one that it is read in place of.
#[tokio::test]
async fn a_sweep_keeps_the_time_restored_right_before_it_removes_a_damaged_one() {
    for endpoint in UNCONDITIONAL {
        let archived = Archived::new(endpoint).await;
        let (record, _) = get_json::<serde_json::Value>(&*archived.s3, &archived.time_key, &cipher())
            .await
            .unwrap();
        let short = archived.time_key.replace(".meta.json", ".time");
        let copied = put_json(&*archived.s3, &short, &record, None, &cipher()).await;
        assert_eq!(copied.unwrap(), Cas::Ok);
        archived.fake.store(&archived.time_key, b"damaged");
        archived.restored_before_removal();

        let _ = archived.prune(Duration::ZERO).await;

        archived.assert_restored().await;
        assert_eq!(
            stored(&archived.fake, &archived.time_key).as_ref(),
            Some(&archived.backed_up[1].1)
        );
    }
}

/// It used to stay whole, and be read by every sweep.
#[tokio::test]
async fn a_time_that_was_made_up_leaves_a_marker_and_is_counted_once() {
    for endpoint in UNCONDITIONAL {
        let archived = Archived::new(endpoint).await;
        archived.make_up_time().await;

        let report = archived.prune(Duration::ZERO).await;

        assert_eq!((report.history_versions_pruned, report.is_complete()), (1, true));
        assert_eq!(stored(&archived.fake, &archived.time_key).as_deref(), Some(MARKER));
        assert_eq!(archived.prune(Duration::ZERO).await, GcReport::default());
        // One that a sweep of 0.8.x counted and left there goes the same way.
        let left = json!({ "format": 1, "archived_at_ms": 0, "first_seen_at_ms": 7, "removed_by": "x" });
        let put = put_json(&*archived.s3, &archived.time_key, &left, None, &cipher()).await;
        assert_eq!(put.unwrap(), Cas::Ok);
        assert_eq!(archived.prune(Duration::ZERO).await, GcReport::default());
        assert_eq!(stored(&archived.fake, &archived.time_key).as_deref(), Some(MARKER));
    }
}

/// Or the history of an entry that is often replaced would never stop growing.
#[tokio::test]
async fn pruning_a_version_with_its_own_time_leaves_nothing() {
    for endpoint in [UNCONDITIONAL[0], UNCONDITIONAL[1], Endpoint::Aws] {
        let archived = Archived::new(endpoint).await;
        assert_eq!(archived.prune(Duration::ZERO).await.history_versions_pruned, 1);
        assert_eq!(stored(&archived.fake, &archived.value_key), None);
        assert_eq!(stored(&archived.fake, &archived.time_key), None);
    }
}

#[tokio::test]
async fn forgetting_a_version_leaves_a_marker_only_without_conditional_deletes() {
    for (endpoint, left) in [
        (UNCONDITIONAL[0], Some(MARKER)),
        (UNCONDITIONAL[1], Some(MARKER)),
        (Endpoint::Aws, None),
    ] {
        let archived = Archived::new(endpoint).await;
        assert!(archived.forget().await);
        assert_eq!(stored(&archived.fake, &archived.time_key).as_deref(), left);
        assert_eq!(archived.time().await, None);
        assert!(!archived.forget().await);
        assert_eq!(archived.prune(Duration::ZERO).await, GcReport::default());
    }
}

/// How many warnings the collections log.
#[derive(Clone, Default)]
struct Warnings(Arc<AtomicUsize>);

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "s3db::collection" && *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// Somebody writes a time of the version again, alone or with the version, at one key or
/// at both.
#[tokio::test]
async fn forgetting_a_version_tells_of_each_time_that_it_leaves_without_it() {
    for endpoint in [UNCONDITIONAL[0], UNCONDITIONAL[1], Endpoint::Aws] {
        for (is_twice, is_restored, expected) in [(false, false, 1), (true, false, 2), (false, true, 0)] {
            let archived = Archived::new(endpoint).await;
            let short = archived.time_key.replace(".meta.json", ".time");
            let mut keys = vec![&archived.time_key];
            if is_twice {
                archived.fake.store(&short, b"any");
                keys.push(&short);
            }
            for key in &keys {
                let written = if is_restored {
                    Mishap::StoreAll(archived.backed_up.clone())
                } else {
                    Mishap::Write(b"newer".to_vec())
                };
                archived.fake.next(&format!("CHANGE {key}"), written);
            }
            let warnings = Warnings::default();
            let _guard = log_capture::set_default(warnings.clone());

            assert!(archived.forget().await);

            assert_eq!(
                warnings.0.load(Ordering::Relaxed),
                expected,
                "{is_twice}, {is_restored}"
            );
            for key in keys {
                assert!(stored(&archived.fake, key).is_some_and(|body| body != MARKER));
            }
            if is_restored {
                archived.assert_restored().await;
            } else {
                // As the documentation says, another call removes them.
                assert!(!archived.forget().await);
                assert_eq!(warnings.0.load(Ordering::Relaxed), expected);
                assert_eq!(archived.prune(Duration::ZERO).await, GcReport::default());
            }
        }
    }
}
