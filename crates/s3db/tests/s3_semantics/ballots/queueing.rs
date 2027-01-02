//! Writes that wait in the spool, delivered to a bucket of ballots.

use super::deaths::{KEY, cut, each, nth};
use super::*;
use crate::wrong_clock::Decorator;
use s3db::DeleteOutcome;
use tokio::runtime::Runtime;

const OLD: &[u8] = b"old";
const QUEUED: &[u8] = b"queued";
const OTHER: &[u8] = b"other";

/// As if whoever has the files of `dir` had gone a while ago, so that others take them.
fn leave_spool(dir: &Path) {
    for entry in std::fs::read_dir(dir.join("spool")).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let file = std::fs::File::options().write(true).open(path).unwrap();
            file.set_modified(SystemTime::now() - Duration::from_secs(120)).unwrap();
        }
    }
}

/// A key with `before`, and a write over that in the spool of a process that is gone.
async fn queued(before: Option<&[u8]>) -> (Served, tempfile::TempDir) {
    let fake = start().await;
    let s3 = ready(&fake).await;
    if let Some(before) = before {
        create(&*s3, KEY, before).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let stack = spooling(s3, dir.path());
    let etag = before.map(md5_of);
    let spool = stack.spool.as_ref().unwrap();
    spool.enqueue(KEY, QUEUED.to_vec(), etag.as_deref()).await.unwrap();
    drop(stack);
    leave_spool(dir.path());
    (fake, dir)
}

async fn deliver(fake: &Fake, dir: &Path) -> RecoveryReport {
    let stack = spooling(connect(fake), dir);
    stack.spool.unwrap().recover_pending().await.unwrap()
}

#[tokio::test]
async fn a_queued_write_is_delivered_once_and_only_where_it_was_for() {
    let dir = tempfile::tempdir().unwrap();
    let fake = start().await;
    let plain = leave_a_pending_body(fake.connect(), dir.path(), "plain", b"v".to_vec()).await;

    let stack = spooling(connect(&fake), dir.path());
    let spool = stack.spool.unwrap();
    spool.enqueue(KEY, QUEUED.to_vec(), None).await.unwrap();
    assert_eq!(read(&*stack.backend, KEY).await, None);
    let report = spool.recover_pending().await.unwrap();
    assert_eq!((report.resolved, report.still_pending), (1, 0));
    assert_eq!(read(&*connect(&fake), KEY).await.as_deref(), Some(QUEUED));
    assert!(
        plain.exists(),
        "what was queued without ballots would be lost in this layout"
    );
    assert_eq!(read(&*connect(&fake), "plain").await, None);

    let replaced = md5_of(QUEUED);
    spool.enqueue(KEY, OTHER.to_vec(), Some(&replaced)).await.unwrap();
    assert_eq!(spool.recover_pending().await.unwrap().resolved, 1);
    assert_eq!(read(&*connect(&fake), KEY).await.as_deref(), Some(OTHER));
    assert_eq!(ballots(&fake).len(), 2);
    assert_eq!(spool.recover_pending().await.unwrap(), RecoveryReport::default());

    // Nor the other way round.
    let file = leave_a_pending_body(connect(&fake), dir.path(), "ballots", b"v".to_vec()).await;
    let before = fake.snapshot();
    assert_eq!(recover(fake.connect(), dir.path()).await.0, 0);
    assert!(file.exists() && fake.snapshot() == before);
}

/// `backend` inside one from outside the crate, if it `is_wrapped`.
fn wrap(backend: Arc<dyn Backend>, is_wrapped: bool) -> Arc<dyn Backend> {
    match is_wrapped {
        true => Arc::new(Decorator {
            inner: backend,
            in_a_task: true,
        }),
        false => backend,
    }
}

/// A decorator from outside hides the type of the driver, and with it which layout the writes are for.
#[tokio::test]
async fn what_is_queued_over_a_decorator_is_only_delivered_where_it_was_for() {
    for is_by_ballots in [false, true] {
        for (is_wrapped, is_taker_wrapped) in [(true, false), (true, true), (false, true)] {
            let case = format!("ballots: {is_by_ballots}, wrapped: {is_wrapped}, then {is_taker_wrapped}");
            let fake = start_as(Endpoint::Aws).await;
            let driver = |by_ballots| match by_ballots {
                true => connect(&fake),
                false => fake.connect(),
            };
            let dir = tempfile::tempdir().unwrap();
            let owner = wrap(driver(is_by_ballots), is_wrapped);
            let file = leave_a_pending_body(owner, dir.path(), KEY, QUEUED.to_vec()).await;

            let other = wrap(driver(!is_by_ballots), is_taker_wrapped);
            assert_eq!(recover(other, dir.path()).await, (0, 0), "{case}");
            assert!(file.exists() && fake.keys().is_empty(), "{case}");

            let same = wrap(driver(is_by_ballots), is_taker_wrapped);
            assert_eq!(recover(same, dir.path()).await, (1, 0), "{case}");
            let found = driver(is_by_ballots).get(KEY).await.unwrap().0;
            assert_eq!(found, QUEUED, "{case}");
        }
    }
}

/// Two drivers, of which it is its own affair which one gets what.
#[derive(Debug)]
struct Both(Arc<dyn Backend>, Arc<dyn Backend>);

#[async_trait::async_trait]
impl Backend for Both {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn max_list_bytes(&self) -> u64 {
        self.0.max_list_bytes().min(self.1.max_list_bytes())
    }
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, etag: Option<&str>) -> anyhow::Result<Cas> {
        self.0.put_cas(key, body, etag).await
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> anyhow::Result<Cas> {
        self.0.delete_cas(key, etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.0.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }
}

/// Under the name of either, a backend of that one alone would take what may be for the other.
#[tokio::test]
async fn what_is_queued_over_two_drivers_has_the_name_of_neither() {
    let (one, other) = (start().await, start().await);
    let dir = tempfile::tempdir().unwrap();
    let both = Arc::new(Both(connect(&one), connect(&other)));
    let file = leave_a_pending_body(both, dir.path(), KEY, QUEUED.to_vec()).await;
    let name = file.file_stem().unwrap().to_str().unwrap();
    assert!(!name.contains('-'), "{name}");
}

/// Somebody has written the key since it was queued.
#[tokio::test]
async fn a_queued_write_goes_over_nothing_but_what_it_was_for() {
    for before in [Some(OLD), None] {
        let (fake, dir) = queued(before).await;
        let other = connect(&fake);
        let etag = before.map(md5_of);
        let put = other.put_cas(KEY, OTHER.to_vec(), etag.as_deref()).await.unwrap();
        assert_eq!(put, Cas::Ok);
        let report = deliver(&fake, dir.path()).await;
        assert_eq!(
            (report.set_aside, report.still_pending),
            (1, 0),
            "{before:?}: {report:?}"
        );
        assert_eq!(read(&*other, KEY).await.as_deref(), Some(OTHER), "{before:?}");
    }
}

/// How many requests a delivery takes.
async fn requests_of(before: Option<&[u8]>) -> usize {
    let (fake, dir) = queued(before).await;
    fake.seen.lock().unwrap().clear();
    assert_eq!(deliver(&fake, dir.path()).await.resolved, 1);
    fake.count("")
}

/// The process that delivers it dies at any request, which lands before or after the next one delivers it, or never.
/// Somebody may have written over it by then.
#[tokio::test]
async fn a_delivery_that_is_cut_is_finished_by_the_next_and_undoes_nothing() {
    let mut cases = Vec::new();
    for before in [Some(OLD), None] {
        for at in 0..requests_of(before).await {
            for lands in [false, true] {
                cases.extend([(before, at, lands, false), (before, at, lands, true)]);
            }
        }
    }
    each(cases, |(before, at, lands, is_overwritten)| async move {
        let case = format!("over {before:?}, request {at}, lands: {lands}, overwritten: {is_overwritten}");
        let (fake, dir) = queued(before).await;
        let (hold, mut held) = unruly_store::hold();
        nth(&fake, at, Mishap::Hold(hold));
        // With a runtime of its own, as what goes on by itself has to die too.
        let process = Runtime::new().unwrap();
        let (config, root) = (fake.config(MODE), dir.path().to_path_buf());
        process.spawn(async move {
            let stack = spooling(build_backend(&config).unwrap(), &root);
            stack.spool.unwrap().recover_pending().await
        });
        held.arrived().await;
        tokio::task::spawn_blocking(move || process.shutdown_timeout(Duration::from_secs(10)))
            .await
            .unwrap();
        leave_spool(dir.path());

        let other = connect(&fake);
        if is_overwritten {
            let found = read(&*other, KEY).await;
            let etag = found.as_deref().map(md5_of);
            let put = other.put_cas(KEY, OTHER.to_vec(), etag.as_deref()).await.unwrap();
            assert_eq!(put, Cas::Ok, "{case}");
        }
        let expected = if is_overwritten { OTHER } else { QUEUED };
        if lands && at % 2 == 0 {
            held.release().await;
            let report = deliver(&fake, dir.path()).await;
            assert_eq!(report.still_pending, 0, "{case}: {report:?}");
        } else {
            let report = deliver(&fake, dir.path()).await;
            assert_eq!(report.still_pending, 0, "{case}: {report:?}");
            assert_eq!(read(&*other, KEY).await.as_deref(), Some(expected), "{case}");
            if lands {
                held.release().await;
            }
        }
        assert_eq!(read(&*other, KEY).await.as_deref(), Some(expected), "{case}");
        leave_spool(dir.path());
        let again = deliver(&fake, dir.path()).await;
        assert_eq!((again.resolved, again.still_pending), (0, 0), "{case}: {again:?}");
        assert_eq!(read(&*connect(&fake), KEY).await.as_deref(), Some(expected), "{case}");
    })
    .await;
}

/// The same process goes on, without having heard what came of one request or of any from some on.
#[tokio::test]
async fn a_delivery_without_an_answer_is_finished_later() {
    let mut cases = Vec::new();
    for before in [Some(OLD), None] {
        for at in 0..requests_of(before).await {
            for is_working in [false, true] {
                cases.extend([(before, at, is_working, 1), (before, at, is_working, 200)]);
            }
        }
    }
    each(cases, |(before, at, is_working, missing)| async move {
        let case = format!("over {before:?}, {missing} from request {at}, working: {is_working}");
        let (fake, dir) = queued(before).await;
        nth(&fake, at, cut(is_working));
        for _ in 1..missing {
            fake.next("*", cut(is_working));
        }
        let stack = spooling(connect(&fake), dir.path());
        let spool = stack.spool.unwrap();
        let first = spool.recover_pending().await.unwrap();
        fake.mishaps.lock().unwrap().clear();
        let found = read(&*connect(&fake), KEY).await;
        assert!([before, Some(QUEUED)].contains(&found.as_deref()), "{case}: {found:?}");
        if first.still_pending == 0 {
            assert_eq!(found.as_deref(), Some(QUEUED), "{case}");
            return;
        }
        let second = spool.recover_pending().await.unwrap();
        assert_eq!((second.resolved, second.still_pending), (1, 0), "{case}: {second:?}");
        assert_eq!(read(&*connect(&fake), KEY).await.as_deref(), Some(QUEUED), "{case}");
    })
    .await;
}
