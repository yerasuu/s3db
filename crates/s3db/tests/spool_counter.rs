//! A spool whose `order/counter` was lost or damaged: what is queued afterwards is still newer
//! than all that was numbered before, or an accepted write would be dropped as outdated.

use s3db::{Backend, Cas, LocalBackend, LocalEngine, LocalParams, SpooledBackend};
use std::path::{Path, PathBuf};
use std::sync::Arc;

struct Setup {
    dir: tempfile::TempDir,
    store: Arc<dyn Backend>,
}

impl Setup {
    fn new() -> Setup {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("data").to_string_lossy().into_owned();
        let store = Arc::new(LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb)));
        Setup { dir, store }
    }

    fn order(&self) -> PathBuf {
        self.dir.path().join("spool/order")
    }

    fn counter(&self) -> PathBuf {
        self.order().join("counter")
    }

    /// As another process would open it: a queue of its own in the same directory.
    fn process(&self) -> SpooledBackend {
        SpooledBackend::new(Arc::clone(&self.store), self.dir.path().join("spool"))
    }

    /// One that keeps a file open in the directory, so that no sweep forgets the order of
    /// what it delivers, after giving out `numbers` of them.
    async fn busy_process(&self, numbers: usize) -> SpooledBackend {
        let process = self.process();
        for _ in 0..numbers {
            process.enqueue("other", b"value".to_vec(), None).await.unwrap();
        }
        process
    }

    /// Leaves `k` with a record of a high number, and without a value.
    async fn deliver_and_delete(&self, process: &SpooledBackend) {
        process.enqueue("k", b"first".to_vec(), None).await.unwrap();
        assert_eq!(sweep(process).await, (1, 0, 0));
        self.store.delete("k").await.unwrap().ensure_complete().unwrap();
        assert!(logs(&self.order()).len() > 1, "the order of `k` was forgotten");
    }

    async fn value(&self) -> Option<Vec<u8>> {
        let (body, etag) = self.store.get("k").await.unwrap();
        etag.map(|_| body)
    }

    async fn first_version(&self) -> Option<String> {
        let put = self.store.put_cas("k", b"v1".to_vec(), None).await.unwrap();
        assert_eq!(put, Cas::Ok);
        self.store.get("k").await.unwrap().1
    }
}

fn logs(order: &Path) -> Vec<PathBuf> {
    let files = std::fs::read_dir(order).unwrap().map(|file| file.unwrap().path());
    files
        .filter(|path| path.extension().is_some_and(|extension| extension == "log"))
        .collect()
}

/// Resolved, set aside and still pending.
async fn sweep(process: &SpooledBackend) -> (usize, usize, usize) {
    let report = process.recover_pending().await.unwrap();
    (report.resolved, report.set_aside, report.still_pending)
}

/// A number as every version stores it.
fn slot(number: u64) -> Vec<u8> {
    [number.to_le_bytes(), (!number).to_le_bytes()].concat()
}

#[tokio::test]
async fn a_write_queued_after_the_counter_is_deleted_is_delivered() {
    let s = Setup::new();
    let _busy = s.busy_process(5).await;
    let process = s.process();
    s.deliver_and_delete(&process).await;
    // As the error of a damaged one says to.
    std::fs::write(s.counter(), [7; 32]).unwrap();
    process.enqueue("k", b"second".to_vec(), None).await.unwrap_err();
    std::fs::remove_file(s.counter()).unwrap();

    process.enqueue("k", b"second".to_vec(), None).await.unwrap();

    assert_eq!(sweep(&process).await, (1, 0, 0));
    assert_eq!(s.value().await.as_deref(), Some(&b"second"[..]));
}

/// 0.8.x starts again from one, and may have done so before the upgrade.
#[tokio::test]
async fn a_counter_that_an_earlier_version_started_again_is_corrected() {
    let s = Setup::new();
    let _busy = s.busy_process(5).await;
    let process = s.process();
    s.deliver_and_delete(&process).await;
    std::fs::write(s.counter(), [vec![0; 16], slot(1)].concat()).unwrap();

    process.enqueue("k", b"second".to_vec(), None).await.unwrap();

    assert_eq!(sweep(&process).await, (1, 0, 0));
    assert_eq!(s.value().await.as_deref(), Some(&b"second"[..]));
}

/// 0.8.x takes the highest number it can read in the file.
#[tokio::test]
async fn an_earlier_version_can_still_read_the_counter() {
    let s = Setup::new();
    let _busy = s.busy_process(3).await;
    let counter = std::fs::read(s.counter()).unwrap();
    let numbers: Vec<u64> = counter
        .as_chunks::<16>()
        .0
        .iter()
        .map(|slot| slot.split_at(8))
        .map(|(number, complement)| [number, complement].map(|half| u64::from_le_bytes(half.try_into().unwrap())))
        .filter(|[number, complement]| *complement == !number)
        .map(|[number, _]| number)
        .collect();
    assert_eq!(numbers.len(), 2, "{counter:?}");
    assert_eq!(numbers[0].abs_diff(numbers[1]), 1, "{counter:?}");
}

/// The other way round: a delete with too low a number wouldn't supersede what others queued.
#[tokio::test]
async fn a_delete_after_the_counter_is_deleted_still_supersedes_what_was_queued() {
    let s = Setup::new();
    let queued = s.busy_process(5).await;
    queued.enqueue("k", b"queued".to_vec(), None).await.unwrap();
    std::fs::remove_file(s.counter()).unwrap();

    s.process().delete("k").await.unwrap().ensure_complete().unwrap();
    let _ = sweep(&queued).await;

    assert_eq!(s.value().await, None);
}

/// Queueing goes on if a write's line can't be written, and its number is then only in a
/// file that a running process has locked.
#[tokio::test]
async fn a_write_is_newer_than_one_whose_number_was_not_recorded() {
    let s = Setup::new();
    let etag = s.first_version().await;
    let older = s.busy_process(5).await;
    older.enqueue("k", b"v2".to_vec(), etag.as_deref()).await.unwrap();
    std::fs::remove_dir_all(s.order()).unwrap();
    let newer = s.process();
    newer.enqueue("k", b"v3".to_vec(), etag.as_deref()).await.unwrap();

    let _ = sweep(&older).await;
    let _ = sweep(&newer).await;

    assert_eq!(s.value().await.as_deref(), Some(&b"v3"[..]));
}

/// The number before the last one is what is left then, and the last one was given already.
#[tokio::test]
async fn a_damaged_last_number_is_not_given_again() {
    // So that each of the two places for a number has the last one once.
    for numbers in [4, 5] {
        let s = Setup::new();
        let etag = s.first_version().await;
        let older = s.busy_process(numbers).await;
        let before = std::fs::read(s.counter()).unwrap();
        older.enqueue("k", b"v2".to_vec(), etag.as_deref()).await.unwrap();
        let mut counter = std::fs::read(s.counter()).unwrap();
        let last = (0..counter.len()).find(|at| counter[*at] != before[*at]).unwrap() / 16 * 16;
        counter[last..last + 8].fill(7);
        std::fs::write(s.counter(), counter).unwrap();
        let newer = s.process();
        newer.enqueue("k", b"v3".to_vec(), etag.as_deref()).await.unwrap();

        assert_eq!(sweep(&older).await.1, 0, "{numbers}");
        assert_eq!(sweep(&newer).await, (1, 0, 0), "{numbers}");

        assert_eq!(s.value().await.as_deref(), Some(&b"v3"[..]), "{numbers}");
    }
}

/// Lines that say nothing are passed over, and one that leaves no number above it is an error for
/// the caller, not a write out of order.
#[tokio::test]
async fn damaged_records_never_lower_the_next_number() {
    let s = Setup::new();
    let _busy = s.busy_process(1).await;
    let process = s.process();
    s.deliver_and_delete(&process).await;
    for log in logs(&s.order()) {
        let whole = std::fs::read(&log).unwrap();
        std::fs::write(&log, [&b"{\"Settled\":\n\xff\xfe\n"[..], &whole].concat()).unwrap();
    }
    std::fs::remove_file(s.counter()).unwrap();
    process.enqueue("k", b"second".to_vec(), None).await.unwrap();
    assert_eq!(sweep(&process).await, (1, 0, 0));
    assert_eq!(s.value().await.as_deref(), Some(&b"second"[..]));

    let highest = format!("{{\"Settled\":{}}}\n", u64::MAX);
    std::fs::write(s.order().join("tampered.log"), highest).unwrap();
    std::fs::remove_file(s.counter()).unwrap();
    let refused = process.enqueue("k", b"third".to_vec(), None).await.unwrap_err();
    assert!(format!("{refused:#}").contains("no number is left"), "{refused:#}");
    assert_eq!(sweep(&process).await, (0, 0, 0), "nothing was queued");
}

/// Runs `queue`, and then has the counter give out the numbers it took once more, as 0.8.x does
/// after starting again.
async fn repeating_numbers(s: &Setup, queue: impl Future<Output = anyhow::Result<()>>) {
    let before = std::fs::read(s.counter()).unwrap();
    queue.await.unwrap();
    std::fs::write(s.counter(), before).unwrap();
}

/// How many lines the order of `k` has for each number, or the tests below prove nothing.
fn assert_shares_a_number(s: &Setup) {
    let lines: Vec<String> = logs(&s.order())
        .iter()
        .flat_map(|log| {
            let text = std::fs::read_to_string(log).unwrap();
            text.lines().map(str::to_string).collect::<Vec<_>>()
        })
        .collect();
    let number = |line: &String| {
        let line: serde_json::Value = serde_json::from_str(line).ok()?;
        line.get("Left")?.get("order")?.as_u64()
    };
    let numbers: Vec<u64> = lines.iter().filter_map(number).collect();
    let distinct: std::collections::HashSet<&u64> = numbers.iter().collect();
    assert_eq!(distinct.len() + 1, numbers.len(), "{lines:?}");
}

#[tokio::test]
async fn a_write_that_shares_its_number_with_a_delivered_one_is_set_aside() {
    for creates in [true, false] {
        let s = Setup::new();
        let etag = if creates { None } else { s.first_version().await };
        let first = s.busy_process(1).await;
        repeating_numbers(&s, first.enqueue("k", b"first".to_vec(), etag.as_deref())).await;
        let second = s.process();
        second.enqueue("k", b"second".to_vec(), etag.as_deref()).await.unwrap();
        assert_shares_a_number(&s);

        assert_eq!(sweep(&first).await, (2, 0, 0), "creates: {creates}");
        // Its file would be too new for the other to tell whose value the key has.
        drop(first);

        assert_eq!(sweep(&second).await, (0, 1, 0), "creates: {creates}");
        assert_eq!(s.value().await.as_deref(), Some(&b"first"[..]), "creates: {creates}");
    }
}

#[tokio::test]
async fn a_write_that_shares_its_number_with_a_delivered_one_is_stored_if_the_key_is_free() {
    let s = Setup::new();
    let first = s.busy_process(1).await;
    repeating_numbers(&s, first.enqueue("k", b"first".to_vec(), None)).await;
    let second = s.process();
    second.enqueue("k", b"second".to_vec(), None).await.unwrap();
    assert_shares_a_number(&s);
    assert_eq!(sweep(&first).await, (2, 0, 0));
    s.store.delete("k").await.unwrap().ensure_complete().unwrap();

    assert_eq!(sweep(&second).await, (1, 0, 0));

    assert_eq!(s.value().await.as_deref(), Some(&b"second"[..]));
}

/// Then only one queued write has the number, and it still isn't the one that was stored.
#[tokio::test]
async fn a_write_that_shares_its_number_with_one_that_was_not_queued_is_set_aside() {
    let s = Setup::new();
    let queued = s.busy_process(1).await;
    repeating_numbers(&s, queued.enqueue("k", b"queued".to_vec(), None)).await;
    let put = s.process().put_cas("k", b"direct".to_vec(), None).await.unwrap();
    assert_eq!(put, Cas::Ok);

    assert_eq!(sweep(&queued).await, (1, 1, 0), "the resolved one is of `other`");

    assert_eq!(s.value().await.as_deref(), Some(&b"direct"[..]));
}
