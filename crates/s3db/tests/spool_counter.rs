//! A spool whose `order/counter` was lost, damaged or put back: what is queued afterwards is still
//! newer than all that was numbered before, or an accepted write would be dropped as outdated.

use s3db::{Backend, Cas, LocalBackend, LocalEngine, LocalParams, SpooledBackend};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

/// `crate::not_over_ballots!(why, test)`: a test that `s3_semantics`, which mounts this file over ballots, ignores. By
/// the path it is the one of that binary there, and this one where this file is the binary.
#[allow(unused_macros)]
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}
#[allow(unused_imports)]
pub(crate) use not_over_ballots;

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

    fn log_of_k(&self) -> PathBuf {
        let hash: String = Sha256::digest("k").iter().map(|byte| format!("{byte:02x}")).collect();
        self.order().join(format!("{hash}.log"))
    }

    fn record(&self, line: &serde_json::Value) {
        std::fs::create_dir_all(self.order()).unwrap();
        let mut log = std::fs::read(self.log_of_k()).unwrap_or_default();
        log.extend(format!("\n{line}\n").into_bytes());
        std::fs::write(self.log_of_k(), log).unwrap();
    }

    /// Leaves in the spool a write of `k` that a process of 0.8.x, gone by now, had queued with
    /// this number.
    fn queue_as_0_8(&self, op_id: &str, order: u64, body: &[u8], expected_etag: Option<&str>) {
        #[derive(serde::Serialize)]
        struct PendingWrite<'a> {
            key: &'a str,
            expected_etag: Option<&'a str>,
            body: &'a [u8],
            order: u64,
        }
        let write = PendingWrite {
            key: "k",
            expected_etag,
            body,
            order,
        };
        let write = rmp_serde::to_vec_named(&write).unwrap();
        let spool = self.dir.path().join("spool");
        std::fs::create_dir_all(&spool).unwrap();
        let file = spool.join(format!("{op_id}.redb"));
        let table: redb::TableDefinition<&str, &[u8]> = redb::TableDefinition::new("pending_writes");
        let db = redb::Database::create(&file).unwrap();
        let txn = db.begin_write().unwrap();
        txn.open_table(table).unwrap().insert(op_id, write.as_slice()).unwrap();
        txn.commit().unwrap();
        drop(db);
        age(&file);
    }

    /// The line that 0.8.x adds for such a write once its caller has the error.
    fn record_as_0_8(&self, op_id: &str, order: u64, body: &[u8], expected_etag: Option<&str>) {
        let digest: String = Sha256::digest(body).iter().map(|byte| format!("{byte:02x}")).collect();
        self.record(&serde_json::json!({ "Left": {
            "op_id": op_id,
            "order": order,
            "expected_etag": expected_etag,
            "digest": digest,
            "over": null,
            "has_met_another": false,
        }}));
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

/// Makes a file of the queue old enough to be taken over.
fn age(file: &Path) {
    let file = std::fs::File::options().write(true).open(file).unwrap();
    file.set_modified(SystemTime::now() - Duration::from_secs(120)).unwrap();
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

/// A write queued in a spool of its own, with a counter that is a copy of that of `s` when it was
/// `counter`, so that it gets a number that `s` gives as well. This version doesn't repeat one that
/// it finds recorded, but 0.8.x does after starting again.
struct Repeated {
    spool: PathBuf,
}

impl Repeated {
    async fn enqueue(s: &Setup, counter: &[u8], body: &[u8], etag: Option<&str>) -> Repeated {
        let spool = s.dir.path().join("elsewhere");
        std::fs::create_dir_all(spool.join("order")).unwrap();
        std::fs::write(spool.join("order/counter"), counter).unwrap();
        let process = SpooledBackend::new(Arc::clone(&s.store), &spool);
        process.enqueue("k", body.to_vec(), etag).await.unwrap();
        Repeated { spool }
    }

    /// Hands the write over to the spool of `s`, too new for a sweep to look at it yet.
    fn move_to(&self, s: &Setup) -> PathBuf {
        let files = std::fs::read_dir(&self.spool).unwrap().map(|file| file.unwrap().path());
        let [file] = files
            .filter(|path| path.extension().is_some_and(|extension| extension == "redb"))
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        let moved = s.dir.path().join("spool").join(file.file_name().unwrap());
        std::fs::rename(&file, &moved).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&moved)
            .unwrap()
            .set_modified(SystemTime::now())
            .unwrap();
        moved
    }

    /// The tests below prove nothing otherwise.
    fn assert_shares_a_number(&self, s: &Setup) {
        let number = |order: &Path| {
            let log = std::fs::read_to_string(order.join(s.log_of_k().file_name().unwrap())).unwrap();
            let line: serde_json::Value = serde_json::from_str(log.trim()).unwrap();
            line["Left"]["order"].as_u64().unwrap()
        };
        assert_eq!(number(&s.order()), number(&self.spool.join("order")));
    }
}

crate::not_over_ballots! {
    "a spool names what it keeps of an S3 store after the store, and the test looks for the names of a local one",
#[tokio::test]
async fn a_write_that_shares_its_number_with_a_delivered_one_is_set_aside() {
    for creates in [true, false] {
        let s = Setup::new();
        let etag = if creates { None } else { s.first_version().await };
        let first = s.busy_process(1).await;
        let counter = std::fs::read(s.counter()).unwrap();
        first.enqueue("k", b"first".to_vec(), etag.as_deref()).await.unwrap();
        let second = Repeated::enqueue(&s, &counter, b"second", etag.as_deref()).await;
        second.assert_shares_a_number(&s);
        let file = second.move_to(&s);

        assert_eq!(sweep(&first).await, (2, 0, 0), "creates: {creates}");
        // Its file would be too new for the other to tell whose value the key has.
        drop(first);
        age(&file);

        assert_eq!(sweep(&s.process()).await, (0, 1, 0), "creates: {creates}");
        assert_eq!(s.value().await.as_deref(), Some(&b"first"[..]), "creates: {creates}");
    }
}
}

crate::not_over_ballots! {
    "a spool names what it keeps of an S3 store after the store, and the test looks for the names of a local one",
#[tokio::test]
async fn a_write_that_shares_its_number_with_a_delivered_one_is_stored_if_the_key_is_free() {
    let s = Setup::new();
    let first = s.busy_process(1).await;
    let counter = std::fs::read(s.counter()).unwrap();
    first.enqueue("k", b"first".to_vec(), None).await.unwrap();
    let second = Repeated::enqueue(&s, &counter, b"second", None).await;
    second.assert_shares_a_number(&s);
    let file = second.move_to(&s);
    assert_eq!(sweep(&first).await, (2, 0, 0));
    s.store.delete("k").await.unwrap().ensure_complete().unwrap();
    age(&file);

    assert_eq!(sweep(&s.process()).await, (1, 0, 0));

    assert_eq!(s.value().await.as_deref(), Some(&b"second"[..]));
}
}

crate::not_over_ballots! {
    "a spool names what it keeps of an S3 store after the store, and the test looks for the names of a local one",
/// Then only one queued write has the number, and it still isn't the one that was stored.
#[tokio::test]
async fn a_write_that_shares_its_number_with_one_that_was_not_queued_is_set_aside() {
    let s = Setup::new();
    let queued = s.busy_process(1).await;
    queued.enqueue("k", b"queued".to_vec(), None).await.unwrap();
    let log = std::fs::read_to_string(s.log_of_k()).unwrap();
    let line: serde_json::Value = serde_json::from_str(log.trim()).unwrap();
    // As 0.8.x does for a write that the store confirms.
    let put = s.store.put_cas("k", b"direct".to_vec(), None).await.unwrap();
    assert_eq!(put, Cas::Ok);
    s.record(&serde_json::json!({ "Settled": line["Left"]["order"] }));

    assert_eq!(sweep(&queued).await, (1, 1, 0), "the resolved one is of `other`");

    assert_eq!(s.value().await.as_deref(), Some(&b"direct"[..]));
}
}

#[tokio::test]
async fn a_write_queued_after_an_older_counter_is_put_back_is_delivered() {
    let s = Setup::new();
    let busy = s.busy_process(1).await;
    let older = std::fs::read(s.counter()).unwrap();
    for _ in 0..5 {
        busy.enqueue("other", b"value".to_vec(), None).await.unwrap();
    }
    let process = s.process();
    s.deliver_and_delete(&process).await;
    std::fs::write(s.counter(), older).unwrap();

    process.enqueue("k", b"second".to_vec(), None).await.unwrap();

    assert_eq!(sweep(&process).await, (1, 0, 0));
    assert_eq!(s.value().await.as_deref(), Some(&b"second"[..]));
}

#[tokio::test]
async fn the_last_update_stays_after_an_older_counter_is_put_back() {
    for older_sweeps_first in [true, false] {
        let s = Setup::new();
        let etag = s.first_version().await;
        let older = s.busy_process(1).await;
        let counter = std::fs::read(s.counter()).unwrap();
        for _ in 0..5 {
            older.enqueue("other", b"value".to_vec(), None).await.unwrap();
        }
        older.enqueue("k", b"v2".to_vec(), etag.as_deref()).await.unwrap();
        std::fs::write(s.counter(), counter).unwrap();
        let newer = s.process();
        newer.enqueue("k", b"v3".to_vec(), etag.as_deref()).await.unwrap();

        let mut processes = [&newer, &older];
        if older_sweeps_first {
            processes.reverse();
        }
        for process in processes {
            assert_eq!(sweep(process).await.2, 0, "{older_sweeps_first}");
        }

        assert_eq!(s.value().await.as_deref(), Some(&b"v3"[..]), "{older_sweeps_first}");
    }
}

/// With the number of the creation, or a lower one, it wouldn't be taken for newer.
#[tokio::test]
async fn a_delete_after_an_older_counter_is_put_back_supersedes_what_was_queued() {
    for numbers_lost in [1, 5] {
        for is_many in [false, true] {
            let s = Setup::new();
            let queued = s.busy_process(1).await;
            let older = std::fs::read(s.counter()).unwrap();
            for _ in 1..numbers_lost {
                queued.enqueue("other", b"value".to_vec(), None).await.unwrap();
            }
            queued.enqueue("k", b"queued".to_vec(), None).await.unwrap();
            std::fs::write(s.counter(), older).unwrap();

            let process = s.process();
            let deleted = if is_many {
                process.delete_many(&["unknown".to_string(), "k".to_string()]).await
            } else {
                process.delete("k").await
            };
            deleted.unwrap().ensure_complete().unwrap();
            let _ = sweep(&queued).await;

            assert_eq!(s.value().await, None, "{numbers_lost} {is_many}");
        }
    }
}

const OP_ID: &str = "00112233445566778899aabbccddeeff";

crate::not_over_ballots! {
    "a spool names what it keeps of an S3 store after the store, and the test looks for the names of a local one",
/// Its number is lower only because 0.8.x started the counter again. Whether it was queued
/// before or after the key was deleted can't be told.
#[tokio::test]
async fn a_write_numbered_below_an_older_change_is_set_aside_and_not_dropped() {
    for is_recorded in [true, false] {
        let s = Setup::new();
        let _busy = s.busy_process(5).await;
        s.deliver_and_delete(&s.process()).await;
        s.queue_as_0_8(OP_ID, 1, b"second", None);
        if is_recorded {
            s.record_as_0_8(OP_ID, 1, b"second", None);
        }

        assert_eq!(sweep(&s.process()).await, (0, 1, 0), "{is_recorded}");

        assert_eq!(s.value().await, None, "{is_recorded}");
        let rejected = s.dir.path().join("spool/rejected").join(format!("{OP_ID}.json"));
        let kept: serde_json::Value = serde_json::from_slice(&std::fs::read(rejected).unwrap()).unwrap();
        assert_eq!(kept["body"], "c2Vjb25k", "{is_recorded}");
    }
}
}

/// One queued before the counter was started again, and delivered after, has a higher number.
#[tokio::test]
async fn a_write_is_not_dropped_for_the_delivery_of_one_queued_before_it() {
    let s = Setup::new();
    let _busy = s.busy_process(5).await;
    let older = s.process();
    older.enqueue("k", b"first".to_vec(), None).await.unwrap();
    s.queue_as_0_8(OP_ID, 1, b"second", None);
    s.record_as_0_8(OP_ID, 1, b"second", None);
    let file = s.dir.path().join("spool").join(format!("{OP_ID}.redb"));
    let now = std::fs::File::options().write(true).open(&file).unwrap();
    now.set_modified(SystemTime::now()).unwrap();
    assert_eq!(sweep(&older).await, (1, 0, 0));
    s.store.delete("k").await.unwrap().ensure_complete().unwrap();
    age(&file);

    assert_eq!(sweep(&s.process()).await, (0, 1, 0));
}

crate::not_over_ballots! {
    "a spool names what it keeps of an S3 store after the store, and the test looks for the names of a local one",
/// Nobody has to look at one that is sure to be older than the delete.
#[tokio::test]
async fn a_write_of_an_earlier_version_is_dropped_if_its_key_is_deleted_later() {
    let s = Setup::new();
    let _busy = s.busy_process(5).await;
    s.queue_as_0_8(OP_ID, 1, b"queued", None);
    s.record_as_0_8(OP_ID, 1, b"queued", None);
    s.process().delete("k").await.unwrap().ensure_complete().unwrap();

    assert_eq!(sweep(&s.process()).await, (1, 0, 0));
    assert_eq!(s.value().await, None);
}
}

crate::not_over_ballots! {
    "a spool names what it keeps of an S3 store after the store, and the test looks for the names of a local one",
/// What 0.8.x left there with a lower number may be newer than the update, if it isn't known to
/// have been queued first.
#[tokio::test]
async fn an_update_does_not_replace_a_value_that_may_be_newer() {
    for is_first in [true, false] {
        let s = Setup::new();
        let etag = s.first_version().await;
        if is_first {
            s.record_as_0_8(OP_ID, 1, b"landed", etag.as_deref());
        }
        let process = s.process();
        process
            .enqueue("k", b"accepted".to_vec(), etag.as_deref())
            .await
            .unwrap();
        if !is_first {
            s.record_as_0_8(OP_ID, 1, b"landed", etag.as_deref());
        }
        let landed = s.store.put_cas("k", b"landed".to_vec(), etag.as_deref()).await;
        assert_eq!(landed.unwrap(), Cas::Ok);

        let (swept, value) = if is_first {
            ((1, 0, 0), &b"accepted"[..])
        } else {
            ((0, 1, 0), &b"landed"[..])
        };
        assert_eq!(sweep(&process).await, swept, "{is_first}");
        assert_eq!(s.value().await.as_deref(), Some(value), "{is_first}");
    }
}
}
