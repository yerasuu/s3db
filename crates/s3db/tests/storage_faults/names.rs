use crate::faulty::Faulty;
use s3db::ErrorKind;
use s3db::gc::sweep;
use s3db::{Cas, Collection, GcConfig};
use std::time::Duration;

const REPOS: Collection = Collection::new("repos");

/// An entry's name can be the parent of another's, so one's history prefix
/// contains the other's.
#[tokio::test]
async fn the_history_of_a_name_leaves_out_the_names_nested_under_it() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let mut archived = Vec::new();
    for name in ["acme", "acme/web"] {
        assert_eq!(
            REPOS.put(backend.as_ref(), &cipher, name, &1u32, None).await.unwrap(),
            Cas::Ok
        );
        let (_, etag) = REPOS.get::<u32>(backend.as_ref(), &cipher, name).await.unwrap();
        assert_eq!(
            REPOS
                .put(backend.as_ref(), &cipher, name, &2u32, etag.as_deref())
                .await
                .unwrap(),
            Cas::Ok
        );
        archived.push((name, etag.unwrap()));
    }
    for (name, etag) in &archived {
        let versions = REPOS.list_versions(backend.as_ref(), name).await.unwrap();
        assert_eq!(versions, std::slice::from_ref(etag), "{name}");
    }

    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = {
        let mut built = GcConfig::default();
        built.history_max_age = Some(Duration::ZERO);
        built
    };
    let report = sweep(backend.as_ref(), &cipher, &REPOS, &config).await.unwrap();
    assert_eq!(report.history_versions_pruned, 2);
    for (name, _) in &archived {
        let versions = REPOS.list_versions(backend.as_ref(), name).await.unwrap();
        assert_eq!(versions, Vec::<String>::new(), "{name}");
    }
}

#[tokio::test]
async fn a_page_of_no_names_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    assert_eq!(
        REPOS.put(backend.as_ref(), &cipher, "a", &1u32, None).await.unwrap(),
        Cas::Ok
    );

    for after in [None, Some("a")] {
        let err = REPOS.list_names_page(backend.as_ref(), after, 0).await.unwrap_err();
        assert!(err.to_string().contains("limit"), "{err}");
        assert_eq!(ErrorKind::of(&err), ErrorKind::InvalidInput, "{:#}", err);
    }
}
