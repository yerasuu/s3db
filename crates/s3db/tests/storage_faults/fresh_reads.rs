//! `object_exists` and `get_json_uncached` answer with what the store holds now.

use super::LocalBackend;
use super::faulty::{Fault, Faulty, Op};
use s3db::Backend;
use s3db::{
    CacheConfig, CachedBackend, Cas, LocalEngine, LocalParams, RequestCache, delete_object, get_json,
    get_json_uncached, object_exists, put_json,
};
use std::sync::Arc;

#[tokio::test]
async fn neither_repeats_what_a_cache_remembers() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let theirs = backend.sibling();
    let cached = CachedBackend::new(backend, CacheConfig::default());
    let ours = RequestCache::new(Arc::new(cached));
    assert_eq!(get_json::<u32>(&ours, "a", &cipher).await.unwrap(), (0, None));
    assert!(!object_exists(&ours, "a").await.unwrap());

    assert_eq!(
        put_json(theirs.as_ref(), "a", &1u32, None, &cipher).await.unwrap(),
        Cas::Ok
    );
    assert_eq!(get_json::<u32>(&ours, "a", &cipher).await.unwrap(), (0, None));
    assert!(object_exists(&ours, "a").await.unwrap());
    let (value, etag) = get_json_uncached::<u32>(&ours, "a", &cipher).await.unwrap();
    assert_eq!(value, 1);
    // Unlike what the cache had, it can be written over.
    let written = put_json(&ours, "a", &2u32, etag.as_deref(), &cipher).await;
    assert_eq!(written.unwrap(), Cas::Ok);

    let deleted = delete_object(theirs.as_ref(), "a").await.unwrap();
    assert_eq!(deleted.confirmed, 1);
    assert_eq!(get_json::<u32>(&ours, "a", &cipher).await.unwrap().0, 2);
    assert!(!object_exists(&ours, "a").await.unwrap());
    assert_eq!(get_json_uncached::<u32>(&ours, "a", &cipher).await.unwrap(), (0, None));
}

#[tokio::test]
#[allow(deprecated)]
async fn a_key_that_only_starts_others_does_not_exist() {
    let dir = tempfile::tempdir().unwrap();
    for engine in [LocalEngine::Files, LocalEngine::Redb] {
        let root = dir.path().join(format!("{engine:?}"));
        let backend = LocalBackend::new(&LocalParams::new(root.to_string_lossy().into_owned(), engine));
        for key in ["dir/a-1", "dir/ab", "dir/a.json/b", "dir/b"] {
            assert_eq!(backend.put_cas(key, b"x".to_vec(), None).await.unwrap(), Cas::Ok);
        }
        for key in ["dir/a", "dir", "dir/", "dir/a.json", "", "dir/c"] {
            assert!(!object_exists(&backend, key).await.unwrap(), "{engine:?} {key:?}");
        }
        assert_eq!(backend.put_cas("dir/a", b"x".to_vec(), None).await.unwrap(), Cas::Ok);
        for key in ["dir/a", "dir/ab", "dir/a.json/b", "dir/b"] {
            assert!(object_exists(&backend, key).await.unwrap(), "{engine:?} {key:?}");
        }
        // Other ways to write the path of `dir/b`, and none that a file can have.
        for key in ["dir//b", "dir/b/", "dir/../dir/b"] {
            let found = object_exists(&backend, key).await;
            assert!(!found.unwrap_or(false), "{engine:?} {key:?}");
        }
    }
}

#[tokio::test]
async fn a_store_that_fails_is_no_answer() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    backend.next(Op::List, "a", Fault::Fail);
    backend.next(Op::Get, "a", Fault::Fail);
    assert!(object_exists(backend.as_ref(), "a").await.is_err());
    assert!(get_json_uncached::<u32>(backend.as_ref(), "a", &cipher).await.is_err());
}
