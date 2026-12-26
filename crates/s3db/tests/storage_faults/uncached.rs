//! What another process wrote after this one cached the key, on the stack
//! `build_resilient_backend` composes with a request cache on top.

use crate::faulty::{Fault, Faulty, Op};
use s3db::MIN_ORPHAN_PART_AGE;
use s3db::backup::{
    BackupOptions, BlobSource, Destination, OnExisting, RestoreOptions, Source, backup_blobs, backup_collection,
    delete_backup, restore_blobs, restore_collection,
};
use s3db::gc::sweep;
use s3db::migrate::migrate_entries;
use s3db::snapshot::ReadSnapshot;
use s3db::ttl::{clear_expiry, expire_due, expiry_of, set_expiry};
use s3db::{
    Backend, Blob, Cas, Cipher, Collection, ExpiryConfig, GcConfig, NoopMetrics, PurgeState, RequestCache,
    ResilienceConfig, Rewrite, Tombstone, UpdateOp, build_resilient_backend, get_json, list_all_keys, put_json,
    run_update,
};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn at(ms: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms)
}

const SESSIONS: Collection = Collection::new("sessions");

struct Setup {
    /// The driver under `ours`.
    faulty: Arc<Faulty>,
    ours: Arc<RequestCache>,
    theirs: Arc<Faulty>,
    cipher: Arc<Cipher>,
}

fn setup(root: &Path) -> Setup {
    let (faulty, cipher) = Faulty::new(&root.join("bucket"));
    let config = {
        let mut built = ResilienceConfig::default();
        built.local_dir = root.join("local");
        built
    };
    let stack = build_resilient_backend(faulty.clone(), config, Arc::new(NoopMetrics)).backend;
    Setup {
        ours: Arc::new(RequestCache::new(stack)),
        theirs: faulty.sibling(),
        faulty,
        cipher,
    }
}

async fn write(backend: &dyn Backend, key: &str, body: &[u8]) {
    let (_, etag) = backend.get(key).await.unwrap();
    assert_eq!(
        backend.put_cas(key, body.to_vec(), etag.as_deref()).await.unwrap(),
        Cas::Ok
    );
}

#[tokio::test]
async fn an_uncached_read_sees_a_foreign_write_and_so_do_the_reads_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    write(s.theirs.as_ref(), "a", b"v1").await;
    assert_eq!(s.ours.get("a").await.unwrap().0, b"v1");
    write(s.theirs.as_ref(), "a", b"v2").await;
    assert_eq!(s.ours.get("a").await.unwrap().0, b"v1", "the caches are in play");

    assert_eq!(s.ours.get_uncached("a").await.unwrap().0, b"v2");

    // Kept by the caches, or this would fail.
    s.faulty.next(Op::Get, "a", Fault::Fail);
    assert_eq!(s.ours.get("a").await.unwrap().0, b"v2");
    assert!(s.faulty.has_faults());
}

/// An uncached read is retried like any other.
#[tokio::test]
async fn an_uncached_read_goes_through_the_retries() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    write(s.theirs.as_ref(), "a", b"v1").await;
    s.faulty.next(Op::Get, "a", Fault::Fail);
    assert_eq!(s.ours.get_uncached("a").await.unwrap().0, b"v1");
    assert!(!s.faulty.has_faults());
}

#[tokio::test]
async fn an_update_with_an_outdated_etag_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    assert_eq!(
        put_json(s.theirs.as_ref(), "a", &1u32, None, &s.cipher).await.unwrap(),
        Cas::Ok
    );
    let (_, outdated) = get_json::<u32>(s.ours.as_ref(), "a", &s.cipher).await.unwrap();
    assert_eq!(
        put_json(s.theirs.as_ref(), "a", &2u32, outdated.as_deref(), &s.cipher)
            .await
            .unwrap(),
        Cas::Ok
    );

    let op = UpdateOp::update("a".into(), &3u32, &outdated.unwrap()).unwrap();
    assert!(
        !run_update(s.ours.as_ref(), &s.cipher, vec![op])
            .await
            .unwrap()
            .is_committed()
    );
    assert_eq!(
        get_json::<u32>(s.theirs.as_ref(), "a", &s.cipher).await.unwrap().0,
        2,
        "the other process's write is still there"
    );
}

/// The sweep would take the new due marker for a leftover of the deadline it
/// has cached, and delete the only thing that makes the entry expire.
#[tokio::test]
async fn an_entry_another_process_made_expire_sooner_expires() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    assert_eq!(
        SESSIONS
            .put(s.theirs.as_ref(), &s.cipher, "a", &1u32, None)
            .await
            .unwrap(),
        Cas::Ok
    );
    set_expiry(s.ours.as_ref(), &s.cipher, &SESSIONS, "a", at(9_000))
        .await
        .unwrap();
    assert_eq!(
        expiry_of(s.ours.as_ref(), &s.cipher, &SESSIONS, "a").await.unwrap(),
        Some(at(9_000))
    );
    set_expiry(s.theirs.as_ref(), &s.cipher, &SESSIONS, "a", at(1_000))
        .await
        .unwrap();

    let report = expire_due(
        s.ours.as_ref(),
        &s.cipher,
        &SESSIONS,
        at(2_000),
        &ExpiryConfig::default(),
    )
    .await;
    assert_eq!(report.unwrap().expired, 1);
}

#[tokio::test]
async fn an_expiry_set_by_another_process_is_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    assert_eq!(
        expiry_of(s.ours.as_ref(), &s.cipher, &SESSIONS, "a").await.unwrap(),
        None
    );
    set_expiry(s.theirs.as_ref(), &s.cipher, &SESSIONS, "a", at(1_000))
        .await
        .unwrap();

    clear_expiry(s.ours.as_ref(), &s.cipher, &SESSIONS, "a").await.unwrap();
    let left = expiry_of(s.theirs.as_ref(), &s.cipher, &SESSIONS, "a").await.unwrap();
    assert_eq!(left, None);
}

/// `a`, created by the other process after this one cached that it isn't there.
async fn created_unseen(s: &Setup) {
    let ours = async || SESSIONS.get::<u32>(s.ours.as_ref(), &s.cipher, "a").await.unwrap().0;
    assert_eq!(ours().await, None);
    assert_eq!(
        SESSIONS
            .put(s.theirs.as_ref(), &s.cipher, "a", &1u32, None)
            .await
            .unwrap(),
        Cas::Ok
    );
    assert_eq!(ours().await, None, "the caches are in play");
}

async fn stored(s: &Setup) -> Option<u32> {
    SESSIONS.get(s.theirs.as_ref(), &s.cipher, "a").await.unwrap().0
}

#[tokio::test]
async fn an_entry_another_process_created_is_deleted() {
    for keeps_a_copy in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let s = setup(dir.path());
        created_unseen(&s).await;

        if keeps_a_copy {
            SESSIONS.delete(s.ours.as_ref(), &s.cipher, "a").await.unwrap();
        } else {
            let deleted = SESSIONS.delete_without_archive(s.ours.as_ref(), &s.cipher, "a").await;
            deleted.unwrap();
        }
        assert_eq!(stored(&s).await, None, "keeps a copy: {keeps_a_copy}");

        let restored = SESSIONS.restore::<u32>(s.ours.as_ref(), &s.cipher, "a").await;
        assert_eq!(restored.is_ok(), keeps_a_copy);
    }
}

/// Its tombstone names no version, so all that says whether the delete is still
/// owed is whether something is there.
#[tokio::test]
async fn a_pending_delete_is_not_settled_by_a_cached_absence() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    created_unseen(&s).await;
    let pending = {
        let mut built = Tombstone::default();
        built.deleted_at_ms = 1;
        built.purge_state = PurgeState::Pending;
        built.restore_etag = None;
        built
    };
    assert_eq!(
        put_json(s.theirs.as_ref(), "sessions/.deleted/a.json", &pending, None, &s.cipher)
            .await
            .unwrap(),
        Cas::Ok
    );

    assert!(
        !SESSIONS
            .retry_pending_purge(s.ours.as_ref(), &s.cipher, "a")
            .await
            .unwrap()
    );
    assert_eq!(stored(&s).await, Some(1));
}

/// Stores `value` in `a` from the other process, and returns its etag.
async fn overwrite(s: &Setup, value: u32) -> String {
    let theirs = s.theirs.as_ref();
    let (_, etag) = SESSIONS.get::<u32>(theirs, &s.cipher, "a").await.unwrap();
    let cas = SESSIONS.put(theirs, &s.cipher, "a", &value, etag.as_deref()).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
    theirs.get("sessions/a.json").await.unwrap().1.unwrap()
}

/// The etag may come from anywhere, a client's `If-Match` say, so it can be
/// newer than what this process has cached.
#[tokio::test]
async fn an_overwrite_archives_the_value_another_process_wrote() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    overwrite(&s, 1).await;
    SESSIONS.get::<u32>(s.ours.as_ref(), &s.cipher, "a").await.unwrap();
    let etag = overwrite(&s, 2).await;
    let cached = SESSIONS.get::<u32>(s.ours.as_ref(), &s.cipher, "a").await.unwrap().0;
    assert_eq!(cached, Some(1), "the caches are in play");

    let cas = SESSIONS
        .put(s.ours.as_ref(), &s.cipher, "a", &3u32, Some(&etag))
        .await
        .unwrap();
    assert_eq!(cas, Cas::Ok);
    assert_eq!(stored(&s).await, Some(3));
    let replaced = SESSIONS
        .get_version::<u32>(s.theirs.as_ref(), &s.cipher, "a", &etag)
        .await;
    assert_eq!(replaced.unwrap(), Some(2));
}

const DOCS: Blob = Blob::new("docs");

async fn put_blob(backend: &dyn Backend, cipher: &Cipher, body: &[u8]) {
    let (_, etag) = DOCS.head(backend, cipher, "a").await.unwrap();
    let cas = DOCS.put(backend, cipher, "a", body, etag.as_deref()).await.unwrap();
    assert_eq!(cas, Cas::Ok);
}

async fn blob(s: &Setup) -> Option<Vec<u8>> {
    let theirs: Arc<dyn Backend> = s.theirs.clone();
    DOCS.get(&theirs, &s.cipher, "a").await.unwrap().0
}

#[tokio::test]
async fn a_blob_another_process_created_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    assert!(DOCS.head(s.ours.as_ref(), &s.cipher, "a").await.unwrap().0.is_none());
    put_blob(s.theirs.as_ref(), &s.cipher, b"v1").await;

    assert!(
        DOCS.delete(s.ours.as_ref(), &s.cipher, "a")
            .await
            .unwrap()
            .is_complete()
    );
    assert_eq!(list_all_keys(s.theirs.as_ref(), "docs/").await.unwrap(), [""; 0]);
}

/// Moves the stored blob to a generation written long ago.
async fn age_blob(backend: &dyn Backend, cipher: &Cipher) {
    let (manifest, etag) = DOCS.head(backend, cipher, "a").await.unwrap();
    let mut manifest = manifest.unwrap();
    let old = "0000000000001-cafe";
    for index in 0..manifest.parts {
        let from = format!("docs/.parts/a/{}/{index:04}", manifest.generation);
        let to = format!("docs/.parts/a/{old}/{index:04}");
        let plain = cipher
            .open(&from, &backend.get_uncached(&from).await.unwrap().0)
            .unwrap();
        let sealed = cipher
            .seal(&to, &plain, s3db::cipher::CompressionStrategy::None)
            .unwrap();
        assert_eq!(backend.put_cas(&to, sealed, None).await.unwrap(), Cas::Ok);
    }
    manifest.generation = old.to_string();
    assert_eq!(
        put_json(backend, "docs/a.json", &manifest, etag.as_deref(), cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
}

/// Whether the manifest is cached as absent or as an older one, the parts of the
/// blob now stored look like nobody's.
#[tokio::test]
async fn the_orphan_sweep_keeps_the_parts_another_process_published() {
    for replaces_one in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let s = setup(dir.path());
        if replaces_one {
            put_blob(s.theirs.as_ref(), &s.cipher, b"v1").await;
        }
        DOCS.head(s.ours.as_ref(), &s.cipher, "a").await.unwrap();
        put_blob(s.theirs.as_ref(), &s.cipher, b"v2").await;
        // Old enough for the sweep, which a blob just written isn't.
        age_blob(s.theirs.as_ref(), &s.cipher).await;

        assert!(
            DOCS.sweep_orphan_parts(s.ours.as_ref(), &s.cipher, "a", MIN_ORPHAN_PART_AGE)
                .await
                .unwrap()
                .is_complete()
        );
        assert_eq!(blob(&s).await.as_deref(), Some(&b"v2"[..]), "{replaces_one}");
    }
}

#[tokio::test]
async fn an_overwritten_blob_leaves_no_parts_of_the_one_another_process_wrote() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    put_blob(s.theirs.as_ref(), &s.cipher, b"v1").await;
    DOCS.head(s.ours.as_ref(), &s.cipher, "a").await.unwrap();
    put_blob(s.theirs.as_ref(), &s.cipher, b"v2").await;
    let (_, etag) = DOCS.head(s.theirs.as_ref(), &s.cipher, "a").await.unwrap();

    let cas = DOCS.put(s.ours.as_ref(), &s.cipher, "a", b"v3", etag.as_deref()).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
    assert_eq!(blob(&s).await.as_deref(), Some(&b"v3"[..]));
    let parts = list_all_keys(s.theirs.as_ref(), "docs/.parts/").await.unwrap();
    assert_eq!(parts.len(), 1, "{parts:?}");
}

async fn prune_history(s: &Setup, max_age: Duration) {
    // An archive has to be older than `max_age`, in whole milliseconds.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = {
        let mut built = GcConfig::default();
        built.history_max_age = Some(max_age);
        built
    };
    assert!(
        sweep(s.ours.as_ref(), &s.cipher, &SESSIONS, &config)
            .await
            .unwrap()
            .is_complete()
    );
}

#[tokio::test]
async fn the_history_sweep_keeps_what_another_process_deleted_restorable() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    let theirs = s.theirs.as_ref();
    overwrite(&s, 1).await;
    // Caches that there is no tombstone.
    assert!(SESSIONS.restore::<u32>(s.ours.as_ref(), &s.cipher, "a").await.is_err());
    SESSIONS.delete(theirs, &s.cipher, "a").await.unwrap();

    prune_history(&s, Duration::ZERO).await;
    SESSIONS.restore::<u32>(theirs, &s.cipher, "a").await.unwrap();
    assert_eq!(stored(&s).await, Some(1));
}

/// The live value is archived by an overwrite that failed, and the entry is
/// deleted, counting on that archive, just before the sweep would remove it.
#[tokio::test]
async fn the_history_sweep_keeps_the_archive_of_a_live_value_it_had_not_seen() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    let theirs = s.theirs.clone();
    overwrite(&s, 1).await;
    SESSIONS.get::<u32>(s.ours.as_ref(), &s.cipher, "a").await.unwrap();
    let etag = overwrite(&s, 2).await;
    theirs.next(Op::Put, "sessions/a.json", Fault::Fail);
    let failed = SESSIONS.put(theirs.as_ref(), &s.cipher, "a", &3u32, Some(&etag)).await;
    assert!(failed.is_err());

    let (other, cipher) = (theirs.clone(), s.cipher.clone());
    let delete = async move {
        SESSIONS.delete(other.as_ref(), &cipher, "a").await.unwrap();
    };
    let archive = format!("sessions/.history/a/{etag}.json");
    s.faulty.next(Op::Delete, &archive, Fault::After(Box::pin(delete)));
    prune_history(&s, Duration::ZERO).await;

    assert!(s.faulty.has_faults(), "the archive was left alone");
}

/// A version archived by an attempt that failed gets a later time once it is
/// really replaced.
#[tokio::test]
async fn the_history_sweep_goes_by_the_time_another_process_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    let theirs = s.theirs.as_ref();
    let etag = overwrite(&s, 1).await;
    let cas = SESSIONS.put(theirs, &s.cipher, "a", &2u32, Some(&etag)).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
    let time_key = format!("sessions/.history/a/{etag}.meta.json");
    let (recorded, time_etag) = get_json::<serde_json::Value>(theirs, &time_key, &s.cipher)
        .await
        .unwrap();
    let old = serde_json::json!({ "archived_at_ms": 1 });
    assert_eq!(
        put_json(theirs, &time_key, &old, time_etag.as_deref(), &s.cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    let cached = SESSIONS.version_timestamp(s.ours.as_ref(), &s.cipher, "a", &etag).await;
    assert_eq!(cached.unwrap(), Some(1));
    let time_etag = theirs.get(&time_key).await.unwrap().1;
    assert_eq!(
        put_json(theirs, &time_key, &recorded, time_etag.as_deref(), &s.cipher)
            .await
            .unwrap(),
        Cas::Ok
    );

    prune_history(&s, Duration::from_secs(3600)).await;
    let kept = SESSIONS.get_version::<u32>(theirs, &s.cipher, "a", &etag).await;
    assert_eq!(kept.unwrap(), Some(1));
}

#[tokio::test]
async fn a_restore_brings_back_what_another_process_deleted_last() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    let theirs = s.theirs.as_ref();
    overwrite(&s, 1).await;
    SESSIONS.delete(theirs, &s.cipher, "a").await.unwrap();
    SESSIONS.list_tombstones(s.ours.as_ref(), &s.cipher).await.unwrap();
    overwrite(&s, 2).await;
    SESSIONS.get::<u32>(s.ours.as_ref(), &s.cipher, "a").await.unwrap();
    overwrite(&s, 3).await;
    SESSIONS.delete(theirs, &s.cipher, "a").await.unwrap();

    SESSIONS.restore::<u32>(s.ours.as_ref(), &s.cipher, "a").await.unwrap();
    assert_eq!(stored(&s).await, Some(3));
}

#[tokio::test]
async fn a_pending_delete_another_process_left_is_retried() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    let theirs = s.theirs.clone();
    overwrite(&s, 1).await;
    SESSIONS.delete(theirs.as_ref(), &s.cipher, "a").await.unwrap();
    SESSIONS.list_tombstones(s.ours.as_ref(), &s.cipher).await.unwrap();
    overwrite(&s, 2).await;
    theirs.next(Op::DeleteCas, "sessions/a.json", Fault::Fail);
    assert!(SESSIONS.delete(theirs.as_ref(), &s.cipher, "a").await.is_err());

    assert!(
        SESSIONS
            .retry_pending_purge(s.ours.as_ref(), &s.cipher, "a")
            .await
            .unwrap()
    );
    assert_eq!(stored(&s).await, None);
}

#[tokio::test]
async fn a_backup_another_process_finished_is_not_written_over() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    let ours: Arc<dyn Backend> = s.ours.clone();
    let theirs: Arc<dyn Backend> = s.theirs.clone();
    let c = &s.cipher;
    // Caches that neither backup exists.
    assert!(
        restore_blobs(
            BlobSource::new(&ours, c),
            Destination::new(theirs.as_ref(), c),
            &DOCS,
            "b1",
            RestoreOptions::default().on_existing(OnExisting::Overwrite)
        )
        .await
        .is_err()
    );
    put_blob(theirs.as_ref(), c, b"v1").await;
    backup_blobs(
        BlobSource::new(&theirs, c),
        Destination::new(theirs.as_ref(), c),
        &DOCS,
        "b1",
    )
    .await
    .unwrap();
    put_blob(theirs.as_ref(), c, b"v2").await;

    assert!(
        backup_blobs(
            BlobSource::new(&theirs, c),
            Destination::new(ours.as_ref(), c),
            &DOCS,
            "b1"
        )
        .await
        .is_err()
    );
    restore_blobs(
        BlobSource::new(&theirs, c),
        Destination::new(theirs.as_ref(), c),
        &DOCS,
        "b1",
        RestoreOptions::default().on_existing(OnExisting::Overwrite),
    )
    .await
    .unwrap();
    assert_eq!(blob(&s).await.as_deref(), Some(&b"v1"[..]));
}

/// Skipped, it would keep the old shape for good: the version says the whole
/// collection has the new one.
#[tokio::test]
async fn a_migration_rewrites_an_entry_another_process_created() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    created_unseen(&s).await;
    let ours: Arc<dyn Backend> = s.ours.clone();

    let report = migrate_entries(ours.as_ref(), &s.cipher, &SESSIONS, 1, "add ten", |old: u32| {
        Ok(Rewrite::Write(old + 10))
    })
    .await;
    assert!(report.unwrap().is_clean());
    assert_eq!(stored(&s).await, Some(11));
}

/// A backup of `SESSIONS` taken by the process with the caches, restored into a
/// bucket of its own.
async fn backed_up_by_ours(s: &Setup, dir: &Path) -> Setup {
    let c = &s.cipher;
    backup_collection(
        Source::new(s.ours.as_ref(), c),
        Destination::new(s.theirs.as_ref(), c),
        &SESSIONS,
        "b1",
        BackupOptions::default(),
    )
    .await
    .unwrap();
    let dest = setup(dir);
    restore_collection(
        Source::new(s.theirs.as_ref(), c),
        Destination::new(dest.theirs.as_ref(), c),
        &SESSIONS,
        "b1",
        RestoreOptions::default(),
    )
    .await
    .unwrap();
    dest
}

#[tokio::test]
async fn a_backup_holds_what_another_process_wrote_last() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    overwrite(&s, 1).await;
    SESSIONS.get::<u32>(s.ours.as_ref(), &s.cipher, "a").await.unwrap();
    overwrite(&s, 2).await;

    let restored = tempfile::tempdir().unwrap();
    let dest = backed_up_by_ours(&s, restored.path()).await;
    assert_eq!(stored(&dest).await, Some(2));
}

#[tokio::test]
async fn a_backup_holds_an_entry_another_process_created() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    created_unseen(&s).await;

    let restored = tempfile::tempdir().unwrap();
    let dest = backed_up_by_ours(&s, restored.path()).await;
    assert_eq!(stored(&dest).await, Some(1));
}

/// A stale tombstone would lead a restore to an older value than the one the
/// last delete removed.
#[tokio::test]
async fn a_backup_holds_the_last_delete_another_process_made() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    let theirs = s.theirs.as_ref();
    overwrite(&s, 1).await;
    SESSIONS.delete(theirs, &s.cipher, "a").await.unwrap();
    SESSIONS.list_tombstones(s.ours.as_ref(), &s.cipher).await.unwrap();
    overwrite(&s, 2).await;
    SESSIONS.delete(theirs, &s.cipher, "a").await.unwrap();

    let restored = tempfile::tempdir().unwrap();
    let dest = backed_up_by_ours(&s, restored.path()).await;
    SESSIONS
        .restore::<u32>(dest.theirs.as_ref(), &s.cipher, "a")
        .await
        .unwrap();
    assert_eq!(stored(&dest).await, Some(2));
}

#[tokio::test]
async fn a_backup_holds_the_creation_time_another_process_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    let theirs = s.theirs.as_ref();
    let unseen = SESSIONS.created_at(s.ours.as_ref(), &s.cipher, "a").await.unwrap();
    assert_eq!(unseen, None);
    let cas = SESSIONS.put(theirs, &s.cipher, "a", &1u32, None).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
    let created = SESSIONS.created_at(theirs, &s.cipher, "a").await.unwrap();
    assert!(created.is_some());

    let restored = tempfile::tempdir().unwrap();
    let dest = backed_up_by_ours(&s, restored.path()).await;
    let kept = SESSIONS.created_at(dest.theirs.as_ref(), &s.cipher, "a").await;
    assert_eq!(kept.unwrap(), created);
}

/// Resumed from the cursor it had cached, the restore would write again over
/// what has been stored since, and only then fail at its checkpoint.
#[tokio::test]
async fn a_restore_resumes_from_where_another_process_left_it() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    let (theirs, c) = (s.theirs.clone(), &s.cipher);
    overwrite(&s, 1).await;
    assert_eq!(
        SESSIONS.put(theirs.as_ref(), c, "b", &1u32, None).await.unwrap(),
        Cas::Ok
    );
    SESSIONS.delete(theirs.as_ref(), c, "b").await.unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let backup = setup(elsewhere.path()).theirs;
    backup_collection(
        Source::new(theirs.as_ref(), c),
        Destination::new(backup.as_ref(), c),
        &SESSIONS,
        "b1",
        BackupOptions::default(),
    )
    .await
    .unwrap();
    let restored = tempfile::tempdir().unwrap();
    let dest = setup(restored.path());
    let restore = async |backend: &dyn Backend| {
        restore_collection(
            Source::new(backup.as_ref(), c),
            Destination::new(backend, c),
            &SESSIONS,
            "b1",
            RestoreOptions::default(),
        )
        .await
    };

    dest.theirs.next(Op::Put, "sessions/a.json", Fault::Fail);
    assert!(restore(dest.theirs.as_ref()).await.is_err());
    dest.ours.get("sessions/.restore.json").await.unwrap();
    dest.theirs.next(Op::Put, "sessions/.deleted/.by-hash/*", Fault::Fail);
    assert!(restore(dest.theirs.as_ref()).await.is_err());
    overwrite(&dest, 2).await;

    restore(dest.ours.as_ref()).await.unwrap();
    assert_eq!(stored(&dest).await, Some(2));
}

/// The source of a backup has to be read as it is, not as this process last saw it.
#[tokio::test]
async fn a_blob_backup_holds_what_another_process_wrote_last() {
    // What is cached of the older state: the blob whole, its absence, or only its
    // manifest, whose parts the newer write has swept.
    for (existed, read_whole) in [(true, true), (false, false), (true, false)] {
        let dir = tempfile::tempdir().unwrap();
        let s = setup(dir.path());
        let c = &s.cipher;
        let ours: Arc<dyn Backend> = s.ours.clone();
        let theirs: Arc<dyn Backend> = s.theirs.clone();
        if existed {
            put_blob(theirs.as_ref(), c, b"v1").await;
        }
        if read_whole {
            DOCS.get(&ours, c, "a").await.unwrap();
        } else {
            DOCS.head(ours.as_ref(), c, "a").await.unwrap();
        }
        put_blob(theirs.as_ref(), c, b"v2").await;

        let elsewhere = tempfile::tempdir().unwrap();
        let dest = setup(elsewhere.path());
        backup_blobs(
            BlobSource::new(&ours, c),
            Destination::new(theirs.as_ref(), c),
            &DOCS,
            "b1",
        )
        .await
        .unwrap();
        restore_blobs(
            BlobSource::new(&theirs, c),
            Destination::new(dest.theirs.as_ref(), c),
            &DOCS,
            "b1",
            RestoreOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            blob(&dest).await.as_deref(),
            Some(&b"v2"[..]),
            "existed: {existed}, read whole: {read_whole}"
        );
    }
}

/// `delete_backup` frees an id, so what was cached under it may be of a backup
/// that is gone.
#[tokio::test]
async fn a_blob_restore_reads_the_backup_that_has_the_id_now() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    let c = &s.cipher;
    let source: Arc<dyn Backend> = s.theirs.clone();
    let elsewhere = tempfile::tempdir().unwrap();
    let backup = setup(elsewhere.path());
    let cached: Arc<dyn Backend> = backup.ours.clone();
    let take = async || {
        backup_blobs(
            BlobSource::new(&source, c),
            Destination::new(backup.theirs.as_ref(), c),
            &DOCS,
            "b1",
        )
        .await
    };

    put_blob(source.as_ref(), c, b"v1").await;
    take().await.unwrap();
    let first = tempfile::tempdir().unwrap();
    let dest = setup(first.path());
    restore_blobs(
        BlobSource::new(&cached, c),
        Destination::new(dest.theirs.as_ref(), c),
        &DOCS,
        "b1",
        RestoreOptions::default(),
    )
    .await
    .unwrap();

    delete_backup(backup.theirs.as_ref(), "b1").await.unwrap();
    put_blob(source.as_ref(), c, b"v2").await;
    assert_eq!(DOCS.put(source.as_ref(), c, "b", b"w", None).await.unwrap(), Cas::Ok);
    take().await.unwrap();
    let second = tempfile::tempdir().unwrap();
    let dest = setup(second.path());
    restore_blobs(
        BlobSource::new(&cached, c),
        Destination::new(dest.theirs.as_ref(), c),
        &DOCS,
        "b1",
        RestoreOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(blob(&dest).await.as_deref(), Some(&b"v2"[..]));
}

async fn replace_record(backend: &dyn Backend, cipher: &Cipher, key: &str, record: serde_json::Value) {
    let (_, etag) = get_json::<serde_json::Value>(backend, key, cipher).await.unwrap();
    assert!(etag.is_some(), "{key} is not there to be replaced");
    let cas = put_json(backend, key, &record, etag.as_deref(), cipher).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

/// As above, for everything a collection's backup holds. A resumed restore is the
/// harder case: it doesn't read the whole backup first.
#[tokio::test]
async fn a_restore_reads_the_backup_that_has_the_id_now() {
    const FIRST: u64 = 4_000_000_000_000;
    const SECOND: u64 = 5_000_000_000_000;
    for resumed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let s = setup(dir.path());
        let c = &s.cipher;
        let source = s.theirs.as_ref();
        let elsewhere = tempfile::tempdir().unwrap();
        let backup = setup(elsewhere.path());
        let take = async || {
            backup_collection(
                Source::new(source, c),
                Destination::new(backup.theirs.as_ref(), c),
                &SESSIONS,
                "b1",
                BackupOptions::default(),
            )
            .await
            .unwrap();
        };
        let restore = async |from: &dyn Backend, to: &dyn Backend| {
            restore_collection(
                Source::new(from, c),
                Destination::new(to, c),
                &SESSIONS,
                "b1",
                RestoreOptions::default(),
            )
            .await
        };

        // `a` lives, `b` and `d` are deleted; `d` leaves only a time and a deadline.
        assert_eq!(SESSIONS.put(source, c, "a", &1u32, None).await.unwrap(), Cas::Ok);
        let replaced = source.get("sessions/a.json").await.unwrap().1.unwrap();
        assert_eq!(
            SESSIONS.put(source, c, "a", &2u32, Some(&replaced)).await.unwrap(),
            Cas::Ok
        );
        assert_eq!(SESSIONS.put(source, c, "b", &1u32, None).await.unwrap(), Cas::Ok);
        SESSIONS.delete(source, c, "b").await.unwrap();
        assert_eq!(SESSIONS.put(source, c, "d", &1u32, None).await.unwrap(), Cas::Ok);
        set_expiry(source, c, &SESSIONS, "d", at(FIRST)).await.unwrap();
        SESSIONS.delete_without_archive(source, c, "d").await.unwrap();
        set_expiry(source, c, &SESSIONS, "a", at(FIRST)).await.unwrap();
        let archived_key = format!("sessions/.history/a/{replaced}.meta.json");
        let records = async |number: u64| {
            replace_record(
                source,
                c,
                &archived_key,
                serde_json::json!({ "archived_at_ms": number }),
            )
            .await;
            for name in ["a", "d"] {
                let key = format!("sessions/.created/{name}.json");
                replace_record(source, c, &key, serde_json::json!({ "created_at_ms": number })).await;
            }
        };
        records(1).await;
        take().await;
        let first = tempfile::tempdir().unwrap();
        restore(backup.ours.as_ref(), setup(first.path()).theirs.as_ref())
            .await
            .unwrap();

        delete_backup(backup.theirs.as_ref(), "b1").await.unwrap();
        let (_, etag) = SESSIONS.get::<u32>(source, c, "a").await.unwrap();
        assert_eq!(
            SESSIONS.put(source, c, "a", &3u32, etag.as_deref()).await.unwrap(),
            Cas::Ok
        );
        assert_eq!(SESSIONS.put(source, c, "b", &5u32, None).await.unwrap(), Cas::Ok);
        SESSIONS.delete(source, c, "b").await.unwrap();
        for name in ["a", "d"] {
            set_expiry(source, c, &SESSIONS, name, at(SECOND)).await.unwrap();
        }
        records(2).await;
        take().await;

        let second = tempfile::tempdir().unwrap();
        let dest = setup(second.path());
        let to = dest.theirs.as_ref();
        if resumed {
            dest.theirs.next(Op::Get, "sessions/.expiry-at/a.json", Fault::Fail);
            assert!(restore(backup.theirs.as_ref(), to).await.is_err());
            assert!(!dest.theirs.has_faults());
        }
        restore(backup.ours.as_ref(), to).await.unwrap();

        assert_eq!(SESSIONS.get::<u32>(to, c, "a").await.unwrap().0, Some(3), "{resumed}");
        let archived = SESSIONS.version_timestamp(to, c, "a", &replaced).await;
        assert_eq!(archived.unwrap(), Some(2), "{resumed}");
        for name in ["a", "d"] {
            let created = SESSIONS.created_at(to, c, name).await.unwrap();
            assert_eq!(created, Some(2), "{name}, {resumed}");
            let expiry = expiry_of(to, c, &SESSIONS, name).await.unwrap();
            assert_eq!(expiry, Some(at(SECOND)), "{name}, {resumed}");
        }
        SESSIONS.restore::<u32>(to, c, "b").await.unwrap();
        assert_eq!(SESSIONS.get::<u32>(to, c, "b").await.unwrap().0, Some(5), "{resumed}");
    }
}

/// A snapshot taken now, with what the other process does next later than it.
async fn snapshot(s: &Setup) -> ReadSnapshot {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let snap = ReadSnapshot::open(s.ours.as_ref(), &s.cipher, Duration::from_secs(60))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    snap
}

async fn seen(s: &Setup, snap: &ReadSnapshot) -> Option<u32> {
    let got = snap.get::<u32>(s.ours.as_ref(), &s.cipher, &SESSIONS, "a").await;
    got.unwrap()
}

async fn replace(s: &Setup, etag: Option<&str>, value: u32) {
    let cas = SESSIONS.put(s.theirs.as_ref(), &s.cipher, "a", &value, etag).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

/// Cached, the time of the version is missing or is that of an attempt to
/// replace it that didn't land, and either way the newer value is taken.
#[tokio::test]
async fn a_snapshot_goes_by_the_time_another_process_recorded() {
    for attempt_failed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let s = setup(dir.path());
        let etag = overwrite(&s, 1).await;
        if attempt_failed {
            s.theirs.next(Op::Put, "sessions/a.json", Fault::Fail);
            let failed = SESSIONS
                .put(s.theirs.as_ref(), &s.cipher, "a", &2u32, Some(&etag))
                .await;
            assert!(failed.is_err());
        }
        let cached = SESSIONS.version_timestamp(s.ours.as_ref(), &s.cipher, "a", &etag).await;
        assert_eq!(cached.unwrap().is_some(), attempt_failed);

        let snap = snapshot(&s).await;
        replace(&s, Some(&etag), 2).await;
        assert_eq!(seen(&s, &snap).await, Some(1), "attempt failed: {attempt_failed}");
    }
}

#[tokio::test]
async fn a_snapshot_sees_what_another_process_wrote_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    let etag = overwrite(&s, 1).await;
    SESSIONS.get::<u32>(s.ours.as_ref(), &s.cipher, "a").await.unwrap();
    replace(&s, Some(&etag), 2).await;

    let snap = snapshot(&s).await;
    assert_eq!(seen(&s, &snap).await, Some(2));
}

#[tokio::test]
async fn a_snapshot_does_not_see_what_another_process_created_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    let cached = SESSIONS.created_at(s.ours.as_ref(), &s.cipher, "a").await;
    assert_eq!(cached.unwrap(), None);

    let snap = snapshot(&s).await;
    replace(&s, None, 1).await;
    assert_eq!(seen(&s, &snap).await, None);
}

/// An etag used again gets its archive written over, as `local` buckets from
/// 0.6.3 have.
#[tokio::test]
async fn a_snapshot_reads_the_archive_as_another_process_left_it() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    let etag = overwrite(&s, 1).await;
    let snap = snapshot(&s).await;
    replace(&s, Some(&etag), 2).await;
    let cached = SESSIONS
        .get_version::<u32>(s.ours.as_ref(), &s.cipher, "a", &etag)
        .await;
    assert_eq!(cached.unwrap(), Some(1));

    let archive = format!("sessions/.history/a/{etag}.json");
    let (_, archived) = s.theirs.get(&archive).await.unwrap();
    assert_eq!(
        put_json(s.theirs.as_ref(), &archive, &9u32, archived.as_deref(), &s.cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    assert_eq!(seen(&s, &snap).await, Some(9));
}
