use super::faulty::{Fault, Faulty, Marking, Op};
use super::tombstone_races::dies;
use s3db::ErrorKind;
use s3db::backup::{
    BackupOptions, Destination, OnExisting, RestoreOptions, Source, backup_collection, restore_collection,
};
use s3db::ttl::{clear_expiry, expire_due, expiry_of, set_expiry, set_ttl};
use s3db::{
    Backend, Cas, Cipher, Collection, DeleteOutcome, ExpiryConfig, ExpiryReport, GcConfig, MAX_UPDATE_ATTEMPTS,
    get_json, list_all_keys, put_json,
};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The deadline record as it is stored.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct ExpiryAt {
    expires_at_ms: u64,
}

const SESSIONS: Collection = Collection::new("sessions");
const ENTRY: &str = "sessions/a.json";
const DEADLINE: &str = "sessions/.expiry-at/a.json";
fn hard() -> ExpiryConfig {
    let mut built = ExpiryConfig::default();
    built.soft = false;
    built
}
fn soft() -> ExpiryConfig {
    let mut built = ExpiryConfig::default();
    built.soft = true;
    built
}

fn at(ms: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms)
}

async fn put(backend: &Faulty, cipher: &Cipher, name: &str, value: u32) {
    let cas = SESSIONS.put(backend, cipher, name, &value, None).await.unwrap();
    assert_eq!(cas, Cas::Ok);
}

async fn value(backend: &Faulty, cipher: &Cipher, name: &str) -> Option<u32> {
    SESSIONS.get(backend, cipher, name).await.unwrap().0
}

async fn sweep(backend: &Faulty, cipher: &Cipher, config: &ExpiryConfig) -> anyhow::Result<ExpiryReport> {
    expire_due(backend, cipher, &SESSIONS, at(2_000), config).await
}

/// A sweep that reports `a` as not expired; the reason it gives.
async fn fails_on_a(backend: &dyn Backend, cipher: &Cipher, config: &ExpiryConfig) -> String {
    let report = expire_due(backend, cipher, &SESSIONS, at(2_000), config).await.unwrap();
    assert_eq!(report.failures.total(), 1, "{report:?}");
    assert_eq!(report.failures.kept()[0].name, "a");
    report.failures.kept()[0].error.clone()
}

/// `a` holds 1 and is due.
async fn due_entry(root: &std::path::Path) -> (Arc<Faulty>, Arc<Cipher>) {
    let (backend, cipher) = Faulty::new(root);
    put(&backend, &cipher, "a", 1).await;
    set_expiry(backend.as_ref(), &cipher, &SESSIONS, "a", at(1_000))
        .await
        .unwrap();
    (backend, cipher)
}

async fn assert_expires_now(backend: &Faulty, cipher: &Cipher, config: &ExpiryConfig) {
    assert_eq!(sweep(backend, cipher, config).await.unwrap().expired, 1);
    assert_eq!(value(backend, cipher, "a").await, None);
    assert_eq!(expiry_of(backend, cipher, &SESSIONS, "a").await.unwrap(), None);
    let left = list_all_keys(backend, "sessions/.expiry/").await.unwrap();
    assert_eq!(left, Vec::<String>::new());
}

/// Such an entry used to fail every soft sweep and stay claimed by it.
#[tokio::test]
async fn an_entry_that_cannot_be_decrypted_is_reported_and_left_unclaimed() {
    // Without a claim, and with the one a failed sweep used to leave behind.
    for claimed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        let (sound, etag) = backend.get(ENTRY).await.unwrap();
        assert_eq!(
            backend
                .put_cas(ENTRY, b"damaged".to_vec(), etag.as_deref())
                .await
                .unwrap(),
            Cas::Ok
        );
        if claimed {
            let (_, damaged) = backend.get(ENTRY).await.unwrap();
            let marker = serde_json::json!({
                "expires_at_ms": u64::MAX,
                "claim": { "entry_etag": damaged, "takeovers": 0 },
            });
            let (_, etag) = backend.get(DEADLINE).await.unwrap();
            assert_eq!(
                put_json(backend.as_ref(), DEADLINE, &marker, etag.as_deref(), &cipher)
                    .await
                    .unwrap(),
                Cas::Ok
            );
        }

        for _ in 0..2 {
            let report = sweep(&backend, &cipher, &soft()).await.unwrap();
            assert_eq!((report.expired, report.unarchivable), (0, 1), "{claimed}");
        }
        assert_eq!(
            expiry_of(backend.as_ref(), &cipher, &SESSIONS, "a").await.unwrap(),
            Some(at(1_000))
        );
        set_expiry(backend.as_ref(), &cipher, &SESSIONS, "a", at(1_500))
            .await
            .unwrap();
        clear_expiry(backend.as_ref(), &cipher, &SESSIONS, "a").await.unwrap();
        assert_eq!(
            sweep(&backend, &cipher, &soft()).await.unwrap(),
            ExpiryReport::default()
        );

        // Its deadline still applies once it can be read again.
        set_expiry(backend.as_ref(), &cipher, &SESSIONS, "a", at(1_000))
            .await
            .unwrap();
        assert_eq!(sweep(&backend, &cipher, &soft()).await.unwrap().unarchivable, 1);
        let (_, damaged) = backend.get(ENTRY).await.unwrap();
        assert_eq!(
            backend.put_cas(ENTRY, sound, damaged.as_deref()).await.unwrap(),
            Cas::Ok
        );
        assert_expires_now(&backend, &cipher, &soft()).await;
    }
}

#[tokio::test]
async fn an_expiry_that_failed_halfway_is_finished_by_the_next_sweep() {
    for config in [hard(), soft()] {
        let faults = [
            (Op::Get, ENTRY, Fault::Fail),
            (Op::DeleteCas, ENTRY, Fault::Fail),
            (Op::DeleteCas, ENTRY, Fault::LandThenFail),
            (Op::DeleteCas, DEADLINE, Fault::Fail),
        ];
        for (op, key, fault) in faults {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = due_entry(dir.path()).await;
            backend.next(op, key, fault);
            fails_on_a(backend.as_ref(), &cipher, &config).await;

            assert_expires_now(&backend, &cipher, &config).await;
        }
    }
}

#[tokio::test]
async fn an_expiry_cancelled_halfway_is_finished_by_the_next_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    // Not after some time: on a busy machine it could be over before the sweep gets to the delete, and the next one would
    // be the one to wait there, for ever.
    let (stop, reached) = dies();
    backend.next(Op::DeleteCas, ENTRY, stop);
    let config = hard();
    tokio::select! {
        ended = sweep(&backend, &cipher, &config) => panic!("it was meant to be cancelled: {ended:?}"),
        _ = reached => {}
    }
    assert!(!backend.has_faults());
    assert_eq!(value(&backend, &cipher, "a").await, Some(1));

    assert_expires_now(&backend, &cipher, &hard()).await;
}

#[tokio::test]
async fn one_entry_failing_does_not_keep_the_others_from_expiring() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    put(&backend, &cipher, "b", 2).await;
    set_expiry(backend.as_ref(), &cipher, &SESSIONS, "b", at(1_500))
        .await
        .unwrap();

    backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
    let report = sweep(&backend, &cipher, &hard()).await.unwrap();
    assert_eq!(report.expired, 1, "what did expire is reported too");
    assert_eq!(report.failures.total(), 1);
    assert_eq!(report.failures.kept()[0].name, "a");
    assert!(report.failures.kept()[0].error.contains("injected"), "{report:?}");
    assert_eq!(value(&backend, &cipher, "a").await, Some(1));
    assert_eq!(value(&backend, &cipher, "b").await, None);
}

/// Losing the claim to another sweep says nothing about that sweep finishing,
/// so the due marker that lets a later one take over has to stay.
#[tokio::test]
async fn losing_the_claim_to_a_sweep_that_dies_keeps_the_entry_due() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    let (other, other_cipher) = (Arc::clone(&backend), Arc::clone(&cipher));
    let dies = async move {
        other.next(Op::DeleteCas, ENTRY, Fault::Fail);
        fails_on_a(other.as_ref(), &other_cipher, &hard()).await;
    };
    backend.next(Op::Put, DEADLINE, Fault::After(Box::pin(dies)));

    assert_eq!(
        sweep(&backend, &cipher, &hard()).await.unwrap(),
        ExpiryReport::default()
    );
    assert_expires_now(&backend, &cipher, &hard()).await;
}

/// Two sweeps hold the same claim; one finishes and the name is used again
/// before the other gets to delete.
#[tokio::test]
async fn an_entry_created_after_its_predecessor_expired_survives_a_slower_sweep() {
    for config in [hard(), soft()] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        let (other, other_cipher) = (Arc::clone(&backend), Arc::clone(&cipher));
        let finishes = async move {
            assert_eq!(sweep(&other, &other_cipher, &config).await.unwrap().expired, 1);
            put(&other, &other_cipher, "a", 2).await;
        };
        backend.next(Op::Get, ENTRY, Fault::After(Box::pin(finishes)));

        assert_eq!(sweep(&backend, &cipher, &config).await.unwrap().expired, 0);
        assert_eq!(value(&backend, &cipher, "a").await, Some(2));
    }
}

/// `u64::MAX` is what a "never" deadline saturates to, and also how a sweep
/// marks an entry it is deleting.
#[tokio::test]
async fn a_deadline_of_never_is_not_taken_for_an_unfinished_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    let old_marker = list_all_keys(backend.as_ref(), "sessions/.expiry/").await.unwrap();
    let (body, _) = backend.get(&old_marker[0]).await.unwrap();
    set_ttl(backend.as_ref(), &cipher, &SESSIONS, "a", Duration::MAX)
        .await
        .unwrap();
    // The superseded marker is dropped best-effort; here that didn't land.
    assert_eq!(backend.put_cas(&old_marker[0], body, None).await.unwrap(), Cas::Ok);

    let report = sweep(&backend, &cipher, &hard()).await.unwrap();
    assert_eq!((report.expired, report.stale_markers), (0, 1));
    assert_eq!(value(&backend, &cipher, "a").await, Some(1));
}

/// The ways a sweep can delete the entry and not get to its markers.
fn deleted_but_unfinished() -> [(Op, &'static str, Fault); 2] {
    [
        (Op::DeleteCas, ENTRY, Fault::LandThenFail),
        (Op::DeleteCas, DEADLINE, Fault::Fail),
    ]
}

#[tokio::test]
async fn a_name_reused_after_a_half_done_expiry_keeps_its_new_entry() {
    for config in [hard(), soft()] {
        for (op, key, fault) in deleted_but_unfinished() {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = due_entry(dir.path()).await;
            backend.next(op, key, fault);
            fails_on_a(backend.as_ref(), &cipher, &config).await;
            put(&backend, &cipher, "a", 2).await;

            let report = sweep(&backend, &cipher, &config).await.unwrap();
            assert_eq!((report.expired, report.stale_markers), (0, 1), "{op:?} {key}");
            assert_eq!(value(&backend, &cipher, "a").await, Some(2));
            assert_eq!(
                expiry_of(backend.as_ref(), &cipher, &SESSIONS, "a").await.unwrap(),
                None
            );
            let left = list_all_keys(backend.as_ref(), "sessions/.expiry/").await.unwrap();
            assert_eq!(left, Vec::<String>::new());
        }
    }
}

#[tokio::test]
async fn a_name_reused_after_a_half_done_expiry_takes_a_new_deadline() {
    for (op, key, fault) in deleted_but_unfinished() {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        backend.next(op, key, fault);
        fails_on_a(backend.as_ref(), &cipher, &hard()).await;
        put(&backend, &cipher, "a", 2).await;
        set_expiry(backend.as_ref(), &cipher, &SESSIONS, "a", at(3_000))
            .await
            .unwrap();

        assert_eq!(sweep(&backend, &cipher, &hard()).await.unwrap().expired, 0);
        assert_eq!(value(&backend, &cipher, "a").await, Some(2));
        let later = expire_due(backend.as_ref(), &cipher, &SESSIONS, at(3_000), &hard()).await;
        assert_eq!(later.unwrap().expired, 1);
        assert_eq!(value(&backend, &cipher, "a").await, None);
    }
}

#[tokio::test]
async fn an_entry_still_to_be_deleted_takes_no_new_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
    fails_on_a(backend.as_ref(), &cipher, &hard()).await;

    let renewed = set_expiry(backend.as_ref(), &cipher, &SESSIONS, "a", at(9_000)).await;
    let error = renewed.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{:#}", error);
    assert!(error.to_string().contains("purging"));
    assert_eq!(sweep(&backend, &cipher, &hard()).await.unwrap().expired, 1);
    assert_eq!(value(&backend, &cipher, "a").await, None);
}

/// Rewriting an entry doesn't move its deadline, not even mid-sweep.
#[tokio::test]
async fn an_entry_rewritten_while_it_expires_still_expires() {
    for config in [hard(), soft()] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        let (other, other_cipher) = (backend.sibling(), Arc::clone(&cipher));
        let rewrites = async move {
            let (_, etag) = other.get(ENTRY).await.unwrap();
            let cas = SESSIONS
                .put(other.as_ref(), &other_cipher, "a", &2u32, etag.as_deref())
                .await;
            assert_eq!(cas.unwrap(), Cas::Ok);
        };
        backend.next(Op::DeleteCas, ENTRY, Fault::After(Box::pin(rewrites)));

        assert_expires_now(&backend, &cipher, &config).await;
    }
}

/// The slower sweep started the claim, so it takes an entry that changed for the
/// same one rewritten, unless it notices that another sweep took over.
#[tokio::test]
async fn a_sweep_that_lost_its_claim_spares_the_entry_created_since() {
    for config in [hard(), soft()] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        let (other, other_cipher) = (backend.sibling(), Arc::clone(&cipher));
        let half_finishes = async move {
            other.next(Op::DeleteCas, DEADLINE, Fault::Fail);
            fails_on_a(other.as_ref(), &other_cipher, &config).await;
            put(&other, &other_cipher, "a", 2).await;
        };
        backend.next(Op::DeleteCas, ENTRY, Fault::After(Box::pin(half_finishes)));

        assert_eq!(sweep(&backend, &cipher, &config).await.unwrap().expired, 0);
        assert_eq!(value(&backend, &cipher, "a").await, Some(2));
        assert_eq!(sweep(&backend, &cipher, &config).await.unwrap().expired, 0);
        assert_eq!(value(&backend, &cipher, "a").await, Some(2));
    }
}

/// A claim as v0.6.3 stores it: the deadline alone.
async fn put_old_claim(backend: &Faulty, cipher: &Cipher) {
    let (_, etag) = get_json::<ExpiryAt>(backend, DEADLINE, cipher).await.unwrap();
    let claim = ExpiryAt {
        expires_at_ms: u64::MAX,
    };
    assert_eq!(
        put_json(backend, DEADLINE, &claim, etag.as_deref(), cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
}

#[tokio::test]
async fn a_claim_in_the_old_format_is_finished() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    put_old_claim(&backend, &cipher).await;

    assert_expires_now(&backend, &cipher, &hard()).await;
}

#[tokio::test]
async fn an_expiry_is_not_cancelled_once_a_sweep_is_deleting_the_entry() {
    for config in [hard(), soft()] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        let (other, other_cipher) = (backend.sibling(), Arc::clone(&cipher));
        let cancels = async move {
            let cancelled = clear_expiry(other.as_ref(), &other_cipher, &SESSIONS, "a").await;
            let error = cancelled.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{:#}", error);
            assert!(error.to_string().contains("purging"));
        };
        backend.next(Op::DeleteCas, ENTRY, Fault::After(Box::pin(cancels)));

        assert_expires_now(&backend, &cipher, &config).await;
        assert!(!backend.has_faults());
        clear_expiry(backend.as_ref(), &cipher, &SESSIONS, "a").await.unwrap();
    }
}

#[tokio::test]
async fn a_half_done_expiry_can_be_cancelled_for_the_entry_created_after_it() {
    for (op, key, fault) in deleted_but_unfinished() {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        backend.next(op, key, fault);
        fails_on_a(backend.as_ref(), &cipher, &hard()).await;
        put(&backend, &cipher, "a", 2).await;

        clear_expiry(backend.as_ref(), &cipher, &SESSIONS, "a").await.unwrap();
        assert_eq!(sweep(&backend, &cipher, &hard()).await.unwrap().expired, 0);
        assert_eq!(value(&backend, &cipher, "a").await, Some(2));
    }
}

/// Runs `set_expiry` for the deadline `due_marker` stands for just before that
/// marker is deleted by whoever found it replaced or finished.
fn set_again_before_its_marker_goes(backend: &Arc<Faulty>, cipher: &Arc<Cipher>, due_marker: &str) {
    for op in [Op::Delete, Op::DeleteCas] {
        let (other, other_cipher) = (backend.sibling(), Arc::clone(cipher));
        let sets = async move {
            if value(&other, &other_cipher, "a").await.is_none() {
                put(&other, &other_cipher, "a", 2).await;
            }
            set_expiry(other.as_ref(), &other_cipher, &SESSIONS, "a", at(1_000))
                .await
                .unwrap();
        };
        backend.next(op, due_marker, Fault::After(Box::pin(sets)));
    }
}

async fn due_marker(backend: &Faulty) -> String {
    list_all_keys(backend, "sessions/.expiry/").await.unwrap().remove(0)
}

/// Moves the deadline of `a` to 9000 and leaves the due marker it had, as a `set_expiry`
/// that dies at the end.
async fn replace_deadline_only(backend: &Faulty, cipher: &Cipher) -> String {
    let marker = due_marker(backend).await;
    let (body, _) = backend.get(&marker).await.unwrap();
    set_expiry(backend, cipher, &SESSIONS, "a", at(9_000)).await.unwrap();
    assert_eq!(backend.put_cas(&marker, body, None).await.unwrap(), Cas::Ok);
    marker
}

/// A due marker as v0.7.1 stores it.
async fn put_old_marker(backend: &Faulty, cipher: &Cipher, name: &str, ms: u64) {
    let key = format!("sessions/.expiry/{ms:020}/{name}.json");
    assert_eq!(put_json(backend, &key, &7u64, None, cipher).await.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn a_deadline_set_again_while_it_is_being_replaced_is_met() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    set_again_before_its_marker_goes(&backend, &cipher, &due_marker(&backend).await);
    set_expiry(backend.as_ref(), &cipher, &SESSIONS, "a", at(9_000))
        .await
        .unwrap();

    let other = backend.sibling();
    assert_eq!(
        expiry_of(other.as_ref(), &cipher, &SESSIONS, "a").await.unwrap(),
        Some(at(1_000))
    );
    assert_eq!(sweep(&other, &cipher, &hard()).await.unwrap().expired, 1);
    assert_eq!(value(&other, &cipher, "a").await, None);
}

#[tokio::test]
async fn a_deadline_set_again_while_it_is_being_cancelled_is_met() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    // Cancelling drops the reverse marker first, so the deadline comes back.
    set_again_before_its_marker_goes(&backend, &cipher, &due_marker(&backend).await);
    clear_expiry(backend.as_ref(), &cipher, &SESSIONS, "a").await.unwrap();

    assert_expires_now(&backend.sibling(), &cipher, &hard()).await;
}

#[tokio::test]
async fn a_deadline_set_again_as_a_sweep_drops_its_marker_is_met() {
    for stale in [true, false] {
        for config in [hard(), soft()] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = due_entry(dir.path()).await;
            let due_marker = if stale {
                replace_deadline_only(&backend, &cipher).await
            } else {
                due_marker(&backend).await
            };
            set_again_before_its_marker_goes(&backend, &cipher, &due_marker);
            let report = sweep(&backend, &cipher, &config).await.unwrap();
            assert_eq!(report.expired, u64::from(!stale));

            assert_expires_now(&backend.sibling(), &cipher, &config).await;
        }
    }
}

#[tokio::test]
async fn an_entry_that_never_expires_takes_a_new_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    for deadline in [at(u64::MAX), at(u64::MAX), at(1_000)] {
        set_expiry(backend.as_ref(), &cipher, &SESSIONS, "a", deadline)
            .await
            .unwrap();
    }
    assert_expires_now(&backend, &cipher, &hard()).await;
}

#[tokio::test]
async fn a_claim_in_the_old_format_is_not_taken_for_a_deadline_of_never() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    put_old_claim(&backend, &cipher).await;
    for deadline in [at(u64::MAX), at(u64::MAX), at(9_000)] {
        let renewed = set_expiry(backend.as_ref(), &cipher, &SESSIONS, "a", deadline).await;
        assert!(renewed.unwrap_err().to_string().contains("purging"), "{deadline:?}");
    }
    assert_expires_now(&backend, &cipher, &hard()).await;
}

/// Taken while a sweep that died is still to be finished: its claim says that the
/// deadline had passed, not which one it was.
#[tokio::test]
async fn a_backup_of_an_entry_being_expired_keeps_it_due() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    let bucket = backend.as_ref();
    let sessions = SESSIONS;
    let restore = || {
        restore_collection(
            Source::new(bucket, &cipher),
            Destination::new(bucket, &cipher),
            &sessions,
            "daily",
            RestoreOptions::default().on_existing(OnExisting::Overwrite),
        )
    };
    backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
    fails_on_a(backend.as_ref(), &cipher, &hard()).await;
    let manifest = backup_collection(
        Source::new(bucket, &cipher),
        Destination::new(bucket, &cipher),
        &SESSIONS,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(manifest.expiry_deadlines, 1);

    let error = restore().await.unwrap_err();
    assert!(error.to_string().contains("expiry sweep"), "{error:#}");
    assert_expires_now(&backend, &cipher, &hard()).await;

    restore().await.unwrap();
    assert_eq!(value(&backend, &cipher, "a").await, Some(1));
    let deadline = expiry_of(bucket, &cipher, &SESSIONS, "a").await.unwrap();
    assert!(deadline.is_some_and(|due| due <= SystemTime::now()), "{deadline:?}");
    let report = expire_due(bucket, &cipher, &SESSIONS, SystemTime::now(), &hard())
        .await
        .unwrap();
    assert_eq!(report.expired, 1);
    assert_eq!(value(&backend, &cipher, "a").await, None);
}

/// The same storage without conditional deletes: they fail for good, as on R2.
#[derive(Debug)]
struct NoConditionalDelete(Arc<Faulty>);

#[async_trait::async_trait]
impl Backend for NoConditionalDelete {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        self.0.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_cas(&self, key: &str, _: &str) -> anyhow::Result<Cas> {
        Err(s3db::backend::permanent(anyhow::anyhow!(
            "{key}: this backend has no conditional delete"
        )))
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
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &std::path::Path) -> anyhow::Result<()> {
        self.0.put_stream(key, source).await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &std::path::Path) -> anyhow::Result<()> {
        self.0.get_stream(key, dest).await
    }
}

/// It used to stay claimed, so its deadline could never be moved again.
#[tokio::test]
async fn an_entry_whose_delete_is_refused_takes_a_new_deadline() {
    for config in [hard(), soft()] {
        // Without a claim, and with the one a sweep of v0.7.1 left there.
        for claimed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = due_entry(dir.path()).await;
            if claimed {
                backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
                fails_on_a(backend.as_ref(), &cipher, &config).await;
            }
            let refusing = NoConditionalDelete(Arc::clone(&backend));
            for _ in 0..2 {
                let error = fails_on_a(&refusing, &cipher, &config).await;
                assert!(error.contains("no conditional delete"), "{error}");
                let deadline = expiry_of(&refusing, &cipher, &SESSIONS, "a").await.unwrap();
                assert_eq!(deadline, Some(at(1_000)), "{config:?} {claimed}");
            }

            set_expiry(&refusing, &cipher, &SESSIONS, "a", at(9_000)).await.unwrap();
            // Nor does anything finish that delete once the store allows it.
            let gc = {
                let mut built = GcConfig::default();
                built.tombstone_retry_age = Duration::ZERO;
                built
            };
            tokio::time::sleep(Duration::from_millis(5)).await;
            assert!(
                s3db::gc::sweep(backend.as_ref(), &cipher, &SESSIONS, &gc)
                    .await
                    .unwrap()
                    .is_complete()
            );
            assert_eq!(sweep(&backend, &cipher, &config).await.unwrap().expired, 0);
            assert_eq!(value(&backend, &cipher, "a").await, Some(1), "{config:?} {claimed}");

            set_expiry(backend.as_ref(), &cipher, &SESSIONS, "a", at(1_000))
                .await
                .unwrap();
            assert_expires_now(&backend, &cipher, &config).await;
        }
    }
}

/// The next sweep used to take the claim for one on an entry deleted since, and
/// dropped the deadline: the entry never expired.
#[tokio::test]
async fn an_entry_rewritten_too_often_while_it_expires_is_still_due() {
    for config in [hard(), soft()] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        for number in 2..=MAX_UPDATE_ATTEMPTS + 1 {
            let (other, other_cipher) = (backend.sibling(), Arc::clone(&cipher));
            let rewrites = async move {
                let (_, etag) = other.get(ENTRY).await.unwrap();
                let cas = SESSIONS
                    .put(other.as_ref(), &other_cipher, "a", &number, etag.as_deref())
                    .await;
                assert_eq!(cas.unwrap(), Cas::Ok);
            };
            backend.next(Op::DeleteCas, ENTRY, Fault::After(Box::pin(rewrites)));
        }

        let error = fails_on_a(backend.as_ref(), &cipher, &config).await;
        assert!(error.contains("too many CAS conflicts"), "{error}");
        // Once more before the next sweep.
        let after = backend.sibling();
        let (_, etag) = after.get(ENTRY).await.unwrap();
        let cas = SESSIONS.put(after.as_ref(), &cipher, "a", &0u32, etag.as_deref()).await;
        assert_eq!(cas.unwrap(), Cas::Ok);
        assert_expires_now(&after, &cipher, &config).await;
    }
}

/// It used to fail every time, deleting the deadline being conditional.
#[tokio::test]
async fn an_expiry_is_cancelled_without_conditional_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    let refusing = NoConditionalDelete(Arc::clone(&backend));
    for _ in 0..2 {
        clear_expiry(&refusing, &cipher, &SESSIONS, "a").await.unwrap();
        assert_eq!(expiry_of(&refusing, &cipher, &SESSIONS, "a").await.unwrap(), None);
    }
    assert_eq!(sweep(&backend, &cipher, &hard()).await.unwrap().expired, 0);
    assert_eq!(value(&backend, &cipher, "a").await, Some(1));

    set_expiry(&refusing, &cipher, &SESSIONS, "a", at(1_000)).await.unwrap();
    assert_expires_now(&backend, &cipher, &hard()).await;
}

/// Where deletes can't be conditional the record of the deadline stays, and says
/// that there is none.
#[tokio::test]
async fn an_expiry_is_cancelled_even_if_its_record_stays() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    let refusing = NoConditionalDelete(Arc::clone(&backend));
    clear_expiry(&refusing, &cipher, &SESSIONS, "a").await.unwrap();
    assert!(backend.get(DEADLINE).await.unwrap().1.is_some());

    assert_eq!(expiry_of(&refusing, &cipher, &SESSIONS, "a").await.unwrap(), None);
    assert_eq!(sweep(&backend, &cipher, &hard()).await.unwrap().expired, 0);
    assert_eq!(value(&backend, &cipher, "a").await, Some(1));
    let manifest = backup_collection(
        Source::new(backend.as_ref(), &cipher),
        Destination::new(backend.as_ref(), &cipher),
        &SESSIONS,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(manifest.expiry_deadlines, 0);

    clear_expiry(backend.as_ref(), &cipher, &SESSIONS, "a").await.unwrap();
    assert_eq!(backend.get(DEADLINE).await.unwrap().1, None);
}

/// Gives `a` an entry, if it has none, and a deadline of 9000 just before the
/// record of its deadline is deleted.
fn set_before_the_record_goes(backend: &Arc<Faulty>, cipher: &Arc<Cipher>) {
    let (other, other_cipher) = (backend.sibling(), Arc::clone(cipher));
    let sets = async move { set_later(&other, &other_cipher).await };
    backend.next(Op::Delete, DEADLINE, Fault::After(Box::pin(sets)));
}

async fn set_later(backend: &Faulty, cipher: &Cipher) {
    if value(backend, cipher, "a").await.is_none() {
        put(backend, cipher, "a", 2).await;
    }
    set_expiry(backend, cipher, &SESSIONS, "a", at(9_000)).await.unwrap();
}

/// The deadline used to go with the record of the one cancelled, although
/// `set_expiry` had returned `Ok`.
#[tokio::test]
async fn a_deadline_set_while_the_last_one_is_cancelled_is_kept_without_conditional_deletes() {
    // The second time, over the record that the first one leaves.
    for cancelled_before in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        let refusing = NoConditionalDelete(Arc::clone(&backend));
        if cancelled_before {
            clear_expiry(&refusing, &cipher, &SESSIONS, "a").await.unwrap();
        }
        set_before_the_record_goes(&backend, &cipher);
        clear_expiry(&refusing, &cipher, &SESSIONS, "a").await.unwrap();
        assert_a_later_deadline_counts(&backend, &cipher).await;
    }
}

/// The same for the sweep that ends the deadline of a name without an entry.
#[tokio::test]
async fn a_deadline_set_while_the_last_one_is_finished_is_kept_without_conditional_deletes() {
    for config in [hard(), soft()] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_name_without_entry(dir.path()).await;
        let refusing = NoConditionalDelete(Arc::clone(&backend));
        set_before_the_record_goes(&backend, &cipher);
        let report = expire_due(&refusing, &cipher, &SESSIONS, at(2_000), &config).await;
        assert!(report.unwrap().failures.is_empty());
        assert_a_later_deadline_counts(&backend, &cipher).await;
    }
}

async fn assert_a_later_deadline_counts(backend: &Faulty, cipher: &Cipher) {
    let other = backend.sibling();
    if backend.has_faults() {
        // Nothing deleted the record, so nobody has set it yet.
        set_later(&other, cipher).await;
    }
    let deadline = expiry_of(other.as_ref(), cipher, &SESSIONS, "a").await.unwrap();
    assert_eq!(deadline, Some(at(9_000)));
    let report = expire_due(other.as_ref(), cipher, &SESSIONS, at(9_000), &hard()).await;
    assert_eq!(report.unwrap().expired, 1);
    assert_eq!(value(&other, cipher, "a").await, None);
}

/// The record left by a cancelled deadline is no deadline, so a restore must not
/// spare it as one.
#[tokio::test]
async fn a_restore_gives_a_deleted_name_its_deadline_over_a_cancelled_one() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    let refusing = Marking::new(&backend, "/.restore.json");
    let deadline = SystemTime::now() + Duration::from_secs(3_600);
    set_expiry(&refusing, &cipher, &SESSIONS, "a", deadline).await.unwrap();
    let deadline = expiry_of(&refusing, &cipher, &SESSIONS, "a").await.unwrap();
    SESSIONS.delete(backend.as_ref(), &cipher, "a").await.unwrap();
    let _ = backup_collection(
        Source::new(&refusing, &cipher),
        Destination::new(&refusing, &cipher),
        &SESSIONS,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap();
    clear_expiry(&refusing, &cipher, &SESSIONS, "a").await.unwrap();

    restore_collection(
        Source::new(&refusing, &cipher),
        Destination::new(&refusing, &cipher),
        &SESSIONS,
        "daily",
        RestoreOptions::default().on_existing(OnExisting::Overwrite),
    )
    .await
    .unwrap();
    assert!(deadline.is_some());
    assert_eq!(expiry_of(&refusing, &cipher, &SESSIONS, "a").await.unwrap(), deadline);
}

/// A sweep that starts between two requests of `clear_expiry`, and is about to
/// delete the entry when that returns. Checking the deadline and then deleting it
/// would answer `Ok` here and lose the entry.
#[tokio::test]
async fn an_entry_whose_expiry_was_cancelled_outlives_a_sweep_in_between() {
    for config in [hard(), soft()] {
        for op in [Op::Get, Op::Put] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = due_entry(dir.path()).await;
            let (sweeper, sweep_cipher) = (backend.sibling(), Arc::clone(&cipher));
            let (deleting, about_to_delete) = tokio::sync::oneshot::channel::<()>();
            let (go_on, resumed) = tokio::sync::oneshot::channel::<()>();
            let pause = async move {
                let _ = deleting.send(());
                let _ = resumed.await;
            };
            sweeper.next(Op::DeleteCas, ENTRY, Fault::After(Box::pin(pause)));
            let (started, sweeping) = tokio::sync::oneshot::channel();
            let starts = async move {
                let mut running = tokio::spawn(async move { sweep(&sweeper, &sweep_cipher, &config).await.unwrap() });
                // It ends without deleting anything if the entry isn't due anymore.
                tokio::select! {
                    _ = about_to_delete => { let _ = started.send(Some(running)); }
                    report = &mut running => {
                        assert_eq!(report.unwrap().expired, 0);
                        let _ = started.send(None);
                    }
                }
            };
            backend.next(op, DEADLINE, Fault::After(Box::pin(starts)));

            let refusing = NoConditionalDelete(Arc::clone(&backend));
            let cancelled = clear_expiry(&refusing, &cipher, &SESSIONS, "a").await;
            assert!(!backend.has_faults(), "{op:?}");
            let _ = go_on.send(());
            if let Some(running) = sweeping.await.unwrap() {
                let report = running.await.unwrap();
                assert_eq!(report.expired, u64::from(cancelled.is_err()), "{op:?} {report:?}");
            }
            let left = value(&backend, &cipher, "a").await;
            match cancelled {
                Ok(()) => assert_eq!(left, Some(1), "{op:?} {config:?}"),
                Err(e) => {
                    assert!(e.to_string().contains("purging"), "{e:#}");
                    assert_eq!(left, None, "{op:?} {config:?}");
                }
            }
        }
    }
}

/// Older releases leave them there. They used to stay for good, counted again by every sweep.
#[tokio::test]
async fn markers_of_old_deadlines_go_without_conditional_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    let refusing = NoConditionalDelete(Arc::clone(&backend));
    put(&backend, &cipher, "b", 2).await;
    set_expiry(&refusing, &cipher, &SESSIONS, "b", at(1_000)).await.unwrap();
    clear_expiry(&refusing, &cipher, &SESSIONS, "b").await.unwrap();
    for deadline in [1_500, 9_000] {
        set_expiry(&refusing, &cipher, &SESSIONS, "a", at(deadline))
            .await
            .unwrap();
    }
    for (name, deadline) in [("a", 1_000), ("a", 1_500), ("b", 1_000)] {
        put_old_marker(&backend, &cipher, name, deadline).await;
    }

    for stale in [3, 0] {
        let report = expire_due(&refusing, &cipher, &SESSIONS, at(2_000), &hard())
            .await
            .unwrap();
        assert_eq!((report.stale_markers, report.expired), (stale, 0), "{report:?}");
        assert!(report.failures.is_empty(), "{report:?}");
    }
    assert_eq!(list_all_keys(&refusing, "sessions/.expiry/").await.unwrap().len(), 1);
    assert_eq!(
        expiry_of(&refusing, &cipher, &SESSIONS, "a").await.unwrap(),
        Some(at(9_000))
    );
    let report = expire_due(backend.as_ref(), &cipher, &SESSIONS, at(9_000), &hard()).await;
    assert_eq!(report.unwrap().expired, 1);
    assert_eq!(value(&backend, &cipher, "b").await, Some(2));
}

/// A plain delete takes whatever is there, the marker of a deadline that has just
/// been set again included.
#[tokio::test]
async fn a_deadline_set_again_is_met_without_conditional_deletes() {
    for by in ["set", "clear", "sweep"] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        let refusing = NoConditionalDelete(Arc::clone(&backend));
        let due_marker = if by == "sweep" {
            replace_deadline_only(&backend, &cipher).await
        } else {
            due_marker(&backend).await
        };
        set_again_before_its_marker_goes(&backend, &cipher, &due_marker);
        match by {
            "set" => set_expiry(&refusing, &cipher, &SESSIONS, "a", at(9_000)).await.unwrap(),
            "clear" => clear_expiry(&refusing, &cipher, &SESSIONS, "a").await.unwrap(),
            _ => {
                let report = expire_due(&refusing, &cipher, &SESSIONS, at(2_000), &hard())
                    .await
                    .unwrap();
                assert_eq!((report.stale_markers, report.expired), (1, 0), "{report:?}");
                assert!(report.failures.is_empty(), "{report:?}");
            }
        }

        let other = backend.sibling();
        assert_expires_now(&other, &cipher, &hard()).await;
    }
}

/// A store without conditional deletes for the records of an expiry but not for the
/// entries, as R2 and MinIO are.
#[derive(Debug)]
struct DeletesEntriesOnly(NoConditionalDelete);

#[async_trait::async_trait]
impl Backend for DeletesEntriesOnly {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        self.0.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.0.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> anyhow::Result<Cas> {
        if key == ENTRY {
            return self.0.0.delete_cas(key, expected_etag).await;
        }
        self.0.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }
}

fn store(backend: Arc<Faulty>, conditional: bool) -> Arc<dyn Backend> {
    if conditional {
        backend
    } else {
        Arc::new(DeletesEntriesOnly(NoConditionalDelete(backend)))
    }
}

/// All of a sweep by another process, and what it reports.
fn other_sweep(
    backend: &Arc<Faulty>,
    cipher: &Arc<Cipher>,
    conditional: bool,
    config: ExpiryConfig,
) -> (Fault, tokio::sync::oneshot::Receiver<ExpiryReport>) {
    let (other, cipher) = (store(backend.sibling(), conditional), Arc::clone(cipher));
    let (tell, told) = tokio::sync::oneshot::channel();
    let whole_sweep = async move {
        let report = expire_due(other.as_ref(), &cipher, &SESSIONS, at(2_000), &config).await;
        tell.send(report.unwrap()).unwrap();
    };
    (Fault::After(Box::pin(whole_sweep)), told)
}

/// One has deleted the entry when the other takes its claim over and finishes. Both
/// counted it.
#[tokio::test]
async fn an_entry_that_two_sweeps_expire_at_once_counts_once() {
    for config in [hard(), soft()] {
        for conditional in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = due_entry(dir.path()).await;
            let (whole_sweep, told) = other_sweep(&backend, &cipher, conditional, config);
            // How the claim ends, which without conditional deletes is its second write.
            let ends = if conditional { Op::DeleteCas } else { Op::Put };
            if !conditional {
                backend.next(ends, DEADLINE, Fault::After(Box::pin(async {})));
            }
            backend.next(ends, DEADLINE, whole_sweep);

            let store = store(Arc::clone(&backend), conditional);
            let ours = expire_due(store.as_ref(), &cipher, &SESSIONS, at(2_000), &config)
                .await
                .unwrap();
            assert!(!backend.has_faults(), "{conditional}");
            let theirs = told.await.unwrap();
            for report in [&ours, &theirs] {
                assert!(report.failures.is_empty(), "{conditional} {report:?}");
            }
            assert_eq!(ours.expired + theirs.expired, 1, "{conditional} {ours:?} {theirs:?}");
            assert_eq!(ours.stale_markers + theirs.stale_markers, 0, "{conditional}");
            assert_eq!(value(&backend, &cipher, "a").await, None);
        }
    }
}

/// Both counted it.
#[tokio::test]
async fn a_stale_marker_that_two_sweeps_drop_at_once_counts_once() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    let marker = replace_deadline_only(&backend, &cipher).await;
    let (whole_sweep, told) = other_sweep(&backend, &cipher, true, hard());
    backend.next(Op::DeleteCas, &marker, whole_sweep);

    let ours = sweep(&backend, &cipher, &hard()).await.unwrap();
    assert!(!backend.has_faults());
    let theirs = told.await.unwrap();
    assert_eq!((ours.stale_markers, theirs.stale_markers), (0, 1));
    assert_eq!(value(&backend, &cipher, "a").await, Some(1));
}

/// It was counted as an entry that the sweep had removed.
#[tokio::test]
async fn a_due_name_whose_entry_is_already_gone_did_not_expire() {
    for config in [hard(), soft()] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_name_without_entry(dir.path()).await;

        for stale in [1, 0] {
            let report = sweep(&backend, &cipher, &config).await.unwrap();
            assert_eq!((report.expired, report.stale_markers), (0, stale), "{report:?}");
        }
    }
}

/// `a` is due and was deleted without its deadline.
async fn due_name_without_entry(root: &std::path::Path) -> (Arc<Faulty>, Arc<Cipher>) {
    let (backend, cipher) = due_entry(root).await;
    backend.delete(ENTRY).await.unwrap().ensure_complete().unwrap();
    (backend, cipher)
}

/// It used to stay claimed, and every sweep reported it as a failure.
#[tokio::test]
async fn a_due_name_without_an_entry_is_done_with_without_conditional_deletes() {
    for config in [hard(), soft()] {
        // Without a claim, and with the one such a sweep used to leave behind.
        for claimed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = due_name_without_entry(dir.path()).await;
            if claimed {
                backend.next(Op::DeleteCas, DEADLINE, Fault::Fail);
                fails_on_a(backend.as_ref(), &cipher, &config).await;
            }
            let refusing = NoConditionalDelete(Arc::clone(&backend));

            let report = expire_due(&refusing, &cipher, &SESSIONS, at(2_000), &config)
                .await
                .unwrap();
            assert!(report.failures.is_empty(), "{claimed} {report:?}");
            assert_eq!((report.expired, report.stale_markers), (0, 1), "{claimed}");
            assert_eq!(expiry_of(&refusing, &cipher, &SESSIONS, "a").await.unwrap(), None);
            let left = list_all_keys(&refusing, "sessions/.expiry/").await.unwrap();
            assert_eq!(left, Vec::<String>::new());
        }
    }
}

/// The claim left on a name without an entry has nothing to do with the one
/// created since, which has to stay and take a deadline of its own.
#[tokio::test]
async fn a_name_reused_after_a_half_done_expiry_is_released_without_conditional_deletes() {
    for config in [hard(), soft()] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_name_without_entry(dir.path()).await;
        backend.next(Op::DeleteCas, DEADLINE, Fault::Fail);
        fails_on_a(backend.as_ref(), &cipher, &config).await;
        put(&backend, &cipher, "a", 2).await;
        let refusing = NoConditionalDelete(Arc::clone(&backend));

        for stale in [1, 0] {
            let report = expire_due(&refusing, &cipher, &SESSIONS, at(2_000), &config)
                .await
                .unwrap();
            assert!(report.failures.is_empty(), "{report:?}");
            assert_eq!((report.expired, report.stale_markers), (0, stale));
        }
        assert_eq!(value(&backend, &cipher, "a").await, Some(2));
        assert_eq!(expiry_of(&refusing, &cipher, &SESSIONS, "a").await.unwrap(), None);

        set_expiry(&refusing, &cipher, &SESSIONS, "a", at(1_000)).await.unwrap();
        assert_expires_now(&backend, &cipher, &config).await;
    }
}

/// The due marker goes with a plain delete there, which also takes the one of an
/// entry created meanwhile and given the same deadline.
#[tokio::test]
async fn a_deadline_set_again_as_its_name_is_done_with_is_met_without_conditional_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_name_without_entry(dir.path()).await;
    let due_marker = due_marker(&backend).await;
    set_again_before_its_marker_goes(&backend, &cipher, &due_marker);
    let refusing = NoConditionalDelete(Arc::clone(&backend));

    let report = expire_due(&refusing, &cipher, &SESSIONS, at(2_000), &hard())
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{report:?}");

    let other = backend.sibling();
    assert_eq!(value(&other, &cipher, "a").await, Some(2));
    assert_expires_now(&other, &cipher, &hard()).await;
}

/// The conditional write is what ends the claim: nothing deletes its record.
#[tokio::test]
async fn a_claim_whose_record_stays_is_over_without_conditional_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_name_without_entry(dir.path()).await;
    let refusing = NoConditionalDelete(Arc::clone(&backend));

    let report = expire_due(&refusing, &cipher, &SESSIONS, at(2_000), &hard())
        .await
        .unwrap();
    assert!(backend.get(DEADLINE).await.unwrap().1.is_some());
    assert!(report.failures.is_empty(), "{report:?}");
    put(&backend, &cipher, "a", 2).await;
    assert_eq!(expiry_of(&refusing, &cipher, &SESSIONS, "a").await.unwrap(), None);
    assert_eq!(
        expire_due(&refusing, &cipher, &SESSIONS, at(2_000), &hard())
            .await
            .unwrap(),
        ExpiryReport::default()
    );
    assert_eq!(value(&backend, &cipher, "a").await, Some(2));
}

/// It used to fail, and so did every attempt to finish it.
#[tokio::test]
async fn a_restore_replaces_a_damaged_deadline_without_conditional_deletes() {
    for backed_up in [Some(at(1_000)), None] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        let refusing = Marking::new(&backend, "/.restore.json");
        if backed_up.is_none() {
            clear_expiry(&refusing, &cipher, &SESSIONS, "a").await.unwrap();
        }
        let _ = backup_collection(
            Source::new(&refusing, &cipher),
            Destination::new(&refusing, &cipher),
            &SESSIONS,
            "daily",
            BackupOptions::default(),
        )
        .await
        .unwrap();
        let (_, etag) = backend.get(DEADLINE).await.unwrap();
        let damaged = backend.put_cas(DEADLINE, b"damaged".to_vec(), etag.as_deref()).await;
        assert_eq!(damaged.unwrap(), Cas::Ok);

        restore_collection(
            Source::new(&refusing, &cipher),
            Destination::new(&refusing, &cipher),
            &SESSIONS,
            "daily",
            RestoreOptions::default().on_existing(OnExisting::Overwrite),
        )
        .await
        .unwrap();

        assert_eq!(expiry_of(&refusing, &cipher, &SESSIONS, "a").await.unwrap(), backed_up);
        let report = sweep(&backend, &cipher, &hard()).await.unwrap();
        assert_eq!(report.expired, u64::from(backed_up.is_some()));
    }
}

/// It used to answer 1970, and before that the mark of the sweep, millions of
/// years ahead.
#[tokio::test]
async fn an_entry_being_expired_keeps_its_deadline() {
    for config in [hard(), soft()] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        for _ in 0..2 {
            // The second sweep takes over the claim of the first.
            backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
            fails_on_a(backend.as_ref(), &cipher, &config).await;
            let deadline = expiry_of(backend.as_ref(), &cipher, &SESSIONS, "a").await.unwrap();
            assert_eq!(deadline, Some(at(1_000)), "{config:?}");
        }
        assert_expires_now(&backend, &cipher, &config).await;
    }
}

/// Looked at while the delete that such a store refuses is under way.
#[tokio::test]
async fn an_entry_keeps_its_deadline_during_a_sweep_without_conditional_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    let (other, other_cipher) = (backend.sibling(), Arc::clone(&cipher));
    let looks = async move {
        let mark = get_json::<ExpiryAt>(other.as_ref(), DEADLINE, &other_cipher).await;
        assert_eq!(mark.unwrap().0.expires_at_ms, u64::MAX, "not claimed yet");
        let deadline = expiry_of(other.as_ref(), &other_cipher, &SESSIONS, "a").await;
        assert_eq!(deadline.unwrap(), Some(at(1_000)));
    };
    // The first read is the one that makes the claim.
    backend.next(Op::Get, ENTRY, Fault::After(Box::pin(async {})));
    backend.next(Op::Get, ENTRY, Fault::After(Box::pin(looks)));
    fails_on_a(&NoConditionalDelete(Arc::clone(&backend)), &cipher, &hard()).await;
    assert!(!backend.has_faults());
}

/// The marker of a replaced deadline can be what brings the next sweep to the
/// claim of an older release, and the entry used to be left with that deadline.
#[tokio::test]
async fn an_entry_that_could_not_expire_gets_back_the_deadline_it_had() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    let refusing = NoConditionalDelete(Arc::clone(&backend));
    set_expiry(&refusing, &cipher, &SESSIONS, "a", at(1_500)).await.unwrap();
    backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
    fails_on_a(backend.as_ref(), &cipher, &hard()).await;
    let claim = get_json::<serde_json::Value>(backend.as_ref(), DEADLINE, &cipher).await;
    let (mut claim, etag) = claim.unwrap();
    assert!(claim.as_object_mut().unwrap().remove("due_id").is_some());
    let cas = put_json(backend.as_ref(), DEADLINE, &claim, etag.as_deref(), &cipher).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
    let marker = due_marker(&backend).await;
    backend.delete(&marker).await.unwrap().ensure_complete().unwrap();
    for deadline in [1_000, 1_500] {
        put_old_marker(&backend, &cipher, "a", deadline).await;
    }

    let report = expire_due(&refusing, &cipher, &SESSIONS, at(1_200), &hard()).await;
    assert_eq!(report.unwrap().failures.total(), 1);
    let deadline = expiry_of(&refusing, &cipher, &SESSIONS, "a").await.unwrap();
    assert_eq!(deadline, Some(at(1_500)));
    assert_expires_now(&backend, &cipher, &hard()).await;
}

/// Claims of older releases, without the deadline they replaced: it has passed.
#[tokio::test]
async fn an_entry_claimed_by_an_older_release_is_not_reported_as_valid() {
    for with_entry in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        if with_entry {
            let (_, entry) = backend.get(ENTRY).await.unwrap();
            let (_, etag) = backend.get(DEADLINE).await.unwrap();
            let claim = serde_json::json!({
                "expires_at_ms": u64::MAX,
                "claim": { "entry_etag": entry, "takeovers": 0 },
            });
            let cas = put_json(backend.as_ref(), DEADLINE, &claim, etag.as_deref(), &cipher).await;
            assert_eq!(cas.unwrap(), Cas::Ok);
        } else {
            put_old_claim(&backend, &cipher).await;
        }

        let deadline = expiry_of(backend.as_ref(), &cipher, &SESSIONS, "a").await.unwrap();
        assert_eq!(deadline, Some(UNIX_EPOCH), "{with_entry}");
        assert_expires_now(&backend, &cipher, &hard()).await;
    }
}

#[tokio::test]
async fn a_half_done_expiry_is_no_deadline_of_the_entry_created_after_it() {
    for (op, key, fault) in deleted_but_unfinished() {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        backend.next(op, key, fault);
        fails_on_a(backend.as_ref(), &cipher, &hard()).await;

        let deadline = expiry_of(backend.as_ref(), &cipher, &SESSIONS, "a").await.unwrap();
        assert_eq!(deadline, None, "{op:?} {key}");
        put(&backend, &cipher, "a", 2).await;
        let deadline = expiry_of(backend.as_ref(), &cipher, &SESSIONS, "a").await.unwrap();
        assert_eq!(deadline, None, "{op:?} {key}");
    }
}

/// Where a record is in `files` if the name leaves no room for the usual key.
fn hashed_key(prefix: &str, name: &str) -> String {
    let hash: String = Sha256::digest(name).iter().map(|byte| format!("{byte:02x}")).collect();
    format!("{prefix}.by-hash/{hash}.json")
}

/// The deadline of a long name as in a bucket that was moved from a store with no room
/// for the usual key.
async fn moved_deadline(backend: &Faulty, cipher: &Cipher, name: &str, ms: u64) {
    put(backend, cipher, name, 1).await;
    set_expiry(backend, cipher, &SESSIONS, name, at(ms)).await.unwrap();
    let prefix = "sessions/.expiry-at/";
    let usual = format!("{prefix}{name}.json");
    let (mut record, _) = get_json::<serde_json::Value>(backend, &usual, cipher).await.unwrap();
    record["name"] = serde_json::Value::from(name);
    let moved = put_json(backend, &hashed_key(prefix, name), &record, None, cipher).await;
    assert_eq!(moved.unwrap(), Cas::Ok);
    backend.delete(&usual).await.unwrap().ensure_complete().unwrap();
}

/// With one at each key, clearing the deadline would bring back the other.
#[tokio::test]
async fn a_long_name_whose_deadline_is_cleared_and_set_twice_at_once_has_one() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let name = "n".repeat(200);
    let b = backend.as_ref();
    moved_deadline(b, &cipher, &name, 1_000).await;
    let (other, other_cipher, same) = (backend.sibling(), cipher.clone(), name.clone());
    let meanwhile = async move {
        let other = other.as_ref();
        clear_expiry(other, &other_cipher, &SESSIONS, &same).await.unwrap();
        set_expiry(other, &other_cipher, &SESSIONS, &same, at(1_200))
            .await
            .unwrap();
    };
    let hashed = hashed_key("sessions/.expiry-at/", &name);
    backend.next(Op::Put, &hashed, Fault::After(Box::pin(meanwhile)));

    set_expiry(b, &cipher, &SESSIONS, &name, at(1_500)).await.unwrap();

    assert!(!backend.has_faults(), "the race was never set up");
    assert_eq!(list_all_keys(b, "sessions/.expiry-at/").await.unwrap().len(), 1);
    assert_eq!(expiry_of(b, &cipher, &SESSIONS, &name).await.unwrap(), Some(at(1_500)));
    clear_expiry(b, &cipher, &SESSIONS, &name).await.unwrap();
    assert_eq!(expiry_of(b, &cipher, &SESSIONS, &name).await.unwrap(), None);
    assert_eq!(sweep(b, &cipher, &hard()).await.unwrap().expired, 0);
    assert_eq!(value(b, &cipher, &name).await, Some(1));
}

/// Cleared and not set again meanwhile, it goes where every new one does.
#[tokio::test]
async fn a_deadline_set_as_that_of_a_moved_bucket_is_cleared_is_met() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let name = "n".repeat(200);
    let b = backend.as_ref();
    moved_deadline(b, &cipher, &name, 1_000).await;
    let (other, other_cipher, same) = (backend.sibling(), cipher.clone(), name.clone());
    let cleared = async move {
        clear_expiry(other.as_ref(), &other_cipher, &SESSIONS, &same)
            .await
            .unwrap();
    };
    let hashed = hashed_key("sessions/.expiry-at/", &name);
    backend.next(Op::Put, &hashed, Fault::After(Box::pin(cleared)));

    set_expiry(b, &cipher, &SESSIONS, &name, at(1_500)).await.unwrap();

    assert!(!backend.has_faults(), "the race was never set up");
    let kept = list_all_keys(b, "sessions/.expiry-at/").await.unwrap();
    assert_eq!(kept, [format!("sessions/.expiry-at/{name}.json")]);
    assert_eq!(sweep(b, &cipher, &hard()).await.unwrap().expired, 1);
    assert_eq!(value(b, &cipher, &name).await, None);
}
