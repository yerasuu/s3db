//! A listing that couldn't read an entry says so. One entry less looks like a
//! complete answer, down to an empty collection when no entry can be read.

use crate::faulty::{Fault, Faulty, Op};
use s3db::batch_loader::MemoryBudget;
use s3db::cipher::SALT_LEN;
use s3db::{Backend, CacheConfig, CachedBackend, Cas, Cipher, Collection, MultiIndex, RequestCache, Segment};
use std::sync::Arc;

static USERS: Collection = Collection::new("users");
const BY_ROLE: MultiIndex = MultiIndex::new("idx", "role", Segment::Raw);

/// The users and members `cipher` lists: everything, what matches, by index.
async fn listed(backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>) -> [anyhow::Result<Vec<u32>>; 3] {
    let sorted = |mut values: Vec<u32>| {
        values.sort_unstable();
        values
    };
    let members = BY_ROLE
        .members_with::<u32>(backend, cipher, "admin", MemoryBudget::default())
        .await;
    [
        USERS.list_all::<u32>(backend, cipher).await.map(sorted),
        USERS.find_all(backend, cipher, |_: &u32| true).await.map(sorted),
        members.map(|all| all.into_iter().map(|(_, value)| value).collect()),
    ]
}

async fn seeded(root: &std::path::Path) -> (Arc<Faulty>, Arc<Cipher>, [String; 2]) {
    let (backend, cipher) = Faulty::new(root);
    for (name, value) in [("ana", 1u32), ("bob", 2)] {
        assert_eq!(
            USERS.put(backend.as_ref(), &cipher, name, &value, None).await.unwrap(),
            Cas::Ok
        );
        BY_ROLE
            .add(backend.as_ref(), &cipher, "admin", name, &value)
            .await
            .unwrap();
    }
    let keys = [USERS.key("bob").unwrap(), BY_ROLE.entry_key("admin", "bob").unwrap()];
    (backend, cipher, keys)
}

#[tokio::test]
async fn an_entry_that_fails_to_load_fails_the_listing() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher, [user, member]) = seeded(dir.path()).await;
    let backend: Arc<dyn Backend> = faulty.clone();
    faulty.next(Op::Get, &user, Fault::Fail);
    faulty.next(Op::Get, &user, Fault::Fail);
    faulty.next(Op::Get, &member, Fault::Fail);

    for listing in listed(&backend, &cipher).await {
        assert!(listing.is_err(), "{listing:?}");
    }
    for listing in listed(&backend, &cipher).await {
        assert_eq!(listing.unwrap(), [1, 2]);
    }
}

#[tokio::test]
async fn a_key_that_opens_nothing_is_not_an_empty_collection() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, _, _) = seeded(dir.path()).await;
    let backend: Arc<dyn Backend> = faulty;
    let wrong = Arc::new(Cipher::derive("another passphrase", &[29u8; SALT_LEN]).unwrap());

    for listing in listed(&backend, &wrong).await {
        assert!(listing.is_err(), "{listing:?}");
    }
}

#[tokio::test]
async fn an_entry_deleted_while_listing_is_left_out() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher, keys) = seeded(dir.path()).await;
    let backend: Arc<dyn Backend> = faulty.clone();
    for key in keys {
        let other = faulty.sibling();
        let gone = key.clone();
        let delete = Box::pin(async move {
            other.delete(&gone).await.unwrap().ensure_complete().unwrap();
        });
        faulty.next(Op::Get, &key, Fault::After(delete));
    }

    for listing in listed(&backend, &cipher).await {
        assert_eq!(listing.unwrap(), [1]);
    }
    assert!(!faulty.has_faults());
}

#[tokio::test]
async fn an_entry_a_cache_remembers_as_absent_is_not_left_out() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher, _) = seeded(dir.path()).await;
    let store: Arc<dyn Backend> = faulty;
    let caches: [Arc<dyn Backend>; 2] = [
        Arc::new(CachedBackend::new(Arc::clone(&store), CacheConfig::default())),
        Arc::new(RequestCache::new(Arc::clone(&store))),
    ];
    for cache in &caches {
        for key in [USERS.key("cid").unwrap(), BY_ROLE.entry_key("admin", "cid").unwrap()] {
            assert_eq!(cache.get(&key).await.unwrap().1, None);
        }
    }
    // Written by another process, which the caches can't know about.
    assert_eq!(
        USERS.put(store.as_ref(), &cipher, "cid", &3u32, None).await.unwrap(),
        Cas::Ok
    );
    BY_ROLE
        .add(store.as_ref(), &cipher, "admin", "cid", &3u32)
        .await
        .unwrap();

    for cache in &caches {
        for listing in listed(cache, &cipher).await {
            assert_eq!(listing.unwrap(), [1, 2, 3]);
        }
    }
}
