//! `#[entity(index(segment = "hashed"))]`: the generated methods take the
//! bucket's `IndexHasher`, and the indexed value appears in no key.

use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Entity, IndexHasher, LocalBackend, LocalEngine, LocalParams, list_all_keys,
};
use std::path::Path;

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize, Entity)]
#[entity(collection = "users")]
struct User {
    #[entity(key)]
    id: String,
    #[entity(index(segment = "hashed"))]
    email: String,
    #[entity(index(segment = "hashed", root = "contacts", kind = "phone", pointer_field = "user_id"))]
    phone: Option<String>,
    #[entity(index)]
    nick: String,
}

fn local(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[8; 32], CipherAlgorithm::default())
}

fn user(id: &str, email: &str, phone: Option<&str>) -> User {
    User {
        id: id.into(),
        email: email.into(),
        phone: phone.map(str::to_string),
        nick: format!("nick-{id}"),
    }
}

async fn index_keys(backend: &dyn Backend) -> Vec<String> {
    let mut keys = list_all_keys(backend, "users.index/").await.unwrap();
    keys.extend(list_all_keys(backend, "contacts/").await.unwrap());
    keys
}

#[tokio::test]
async fn the_generated_methods_index_by_hash() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let h = IndexHasher::get_or_create(&b, &c).await.unwrap();
    let ana = user("u1", "ana@example.org", Some("+34600111222"));
    let eve = user("u2", "ana@example.org", None);
    assert_eq!(ana.put(&b, &c, None).await.unwrap(), Cas::Ok);
    assert_eq!(eve.put(&b, &c, None).await.unwrap(), Cas::Ok);

    assert!(ana.claim_email(&b, &c, &h).await.unwrap());
    assert!(ana.claim_phone(&b, &c, &h).await.unwrap());
    assert!(ana.claim_nick(&b, &c).await.unwrap());
    assert!(!eve.claim_email(&b, &c, &h).await.unwrap());
    assert!(eve.claim_phone(&b, &c, &h).await.unwrap(), "no phone, nothing to claim");

    let keys = index_keys(&b).await;
    assert_eq!(keys.len(), 3, "{keys:?}");
    for key in &keys {
        assert!(!key.contains("example") && !key.contains("600111222"), "{key}");
    }
    assert!(keys.iter().any(|key| key.starts_with("users.index/email/.h1/")));
    assert!(keys.iter().any(|key| key.starts_with("contacts/phone/.h1/")));
    assert!(keys.contains(&"users.index/nick/nick-u1.json".to_string()));
    assert_eq!(
        User::email_index(&h).key("ana@example.org").unwrap(),
        *keys.iter().find(|key| key.contains("/email/")).unwrap()
    );

    let found = User::find_by_email(&b, &c, &h, "ana@example.org").await.unwrap();
    assert_eq!(found, Some(ana.clone()));
    let found = User::find_by_phone(&b, &c, &h, "+34600111222").await.unwrap();
    assert_eq!(found, Some(ana.clone()));
    assert_eq!(User::find_by_email(&b, &c, &h, "eve@example.org").await.unwrap(), None);

    assert!(!eve.release_email(&b, &c, &h).await.unwrap(), "held by another entity");
    assert!(ana.release_email(&b, &c, &h).await.unwrap());
    assert!(ana.release_phone(&b, &c, &h).await.unwrap());
    assert_eq!(User::find_by_email(&b, &c, &h, "ana@example.org").await.unwrap(), None);
    assert_eq!(index_keys(&b).await, ["users.index/nick/nick-u1.json"]);
}

#[tokio::test]
async fn reindexing_and_transactions_use_the_hashed_key() {
    let dir = tempfile::tempdir().unwrap();
    let b = local(dir.path());
    let c = cipher();
    let h = IndexHasher::get_or_create(&b, &c).await.unwrap();
    let ana = user("u1", "ana@example.org", Some("+34600111222"));
    let joe = user("u2", "joe@example.org", None);
    assert_eq!(ana.put(&b, &c, None).await.unwrap(), Cas::Ok);
    assert_eq!(joe.put(&b, &c, None).await.unwrap(), Cas::Ok);

    let report = User::reindex_email(&b, &c, &h).await.unwrap();
    assert_eq!((report.entities, report.indexed), (2, 2), "{report:?}");
    let report = User::reindex_phone(&b, &c, &h).await.unwrap();
    assert_eq!((report.entities, report.indexed), (2, 1), "{report:?}");
    assert_eq!(
        User::find_by_email(&b, &c, &h, "joe@example.org").await.unwrap(),
        Some(joe.clone())
    );

    let op = ana.email_claim_op(&h).unwrap().unwrap();
    assert_eq!(op.key, User::email_index(&h).key("ana@example.org").unwrap());
    assert!(joe.phone_claim_op(&h).unwrap().is_none());
    assert!(ana.nick_claim_op().unwrap().is_some());
}
