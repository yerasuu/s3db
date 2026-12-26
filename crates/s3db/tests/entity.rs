//! End-to-end check that `#[derive(Entity)]` produces the same
//! `Collection`/`SecondaryIndex` behavior a hand-written entity implements
//! by hand.
//!
//! Just needs *a* working backend, still on the deprecated `Files` engine --
//! this is an integration test crate, outside the library, so it only has
//! the public API to work with (no internal test helper to reuse).
#![allow(deprecated)]

use s3db::ErrorKind;
use s3db::{Backend, Cas, Cipher, Entity, LocalBackend, LocalEngine, LocalParams};
use std::sync::Arc;

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize, Entity)]
#[entity(collection = ".conf/accounts")]
struct Account {
    #[entity(key)]
    username: String,
    #[entity(index)]
    email: Option<String>,
    #[entity(index(segment = "base64"))]
    fingerprint: Option<String>,
    is_admin: bool,
}

/// Mirrors a hand-written index whose root/kind/pointer-field don't follow
/// the macro's own defaults (collection prefix / field name / `"key"`) — the
/// shape a real migration of an already-deployed entity needs, so an
/// existing on-disk index doesn't silently move or reshape underneath it.
#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize, Entity)]
#[entity(collection = ".conf/widgets")]
struct Widget {
    #[entity(key)]
    id: String,
    #[entity(index(root = ".conf/index", kind = "widget-owner", pointer_field = "owner_id"))]
    owner: Option<String>,
}

fn test_backend_and_cipher(root: &std::path::Path) -> (LocalBackend, Cipher) {
    let backend = LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().to_string(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::derive("test passphrase", &[3u8; s3db::cipher::SALT_LEN]).unwrap();
    (backend, cipher)
}

#[tokio::test]
async fn put_then_get_roundtrips_by_key() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let account = Account {
        username: "alice".into(),
        email: None,
        fingerprint: None,
        is_admin: true,
    };

    assert_eq!(account.put(&backend, &cipher, None).await.unwrap(), s3db::Cas::Ok);
    let (fetched, etag) = Account::get(&backend, &cipher, "alice").await.unwrap();
    assert_eq!(fetched, Some(account));
    assert!(etag.is_some());
}

#[test]
fn write_key_matches_the_collection_key() {
    let mut buf = String::new();
    Account::write_key(&mut buf, "alice").unwrap();
    assert_eq!(buf, Account::COLLECTION.key("alice").unwrap());
}

#[tokio::test]
async fn get_reports_none_for_a_missing_key() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let (fetched, etag) = Account::get(&backend, &cipher, "nobody").await.unwrap();
    assert_eq!(fetched, None);
    assert_eq!(etag, None);
}

#[tokio::test]
async fn indexed_field_claims_and_resolves_back_to_the_owning_entity() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let account = Account {
        username: "alice".into(),
        email: Some("alice@example.com".into()),
        fingerprint: None,
        is_admin: false,
    };
    assert_eq!(account.put(&backend, &cipher, None).await.unwrap(), Cas::Ok);

    assert!(account.claim_email(&backend, &cipher).await.unwrap());
    let found = Account::find_by_email(&backend, &cipher, "alice@example.com")
        .await
        .unwrap();
    assert_eq!(found, Some(account));
}

#[tokio::test]
async fn claiming_an_already_taken_index_value_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let alice = Account {
        username: "alice".into(),
        email: Some("shared@example.com".into()),
        fingerprint: None,
        is_admin: false,
    };
    let bob = Account {
        username: "bob".into(),
        email: Some("shared@example.com".into()),
        fingerprint: None,
        is_admin: false,
    };
    assert_eq!(alice.put(&backend, &cipher, None).await.unwrap(), Cas::Ok);
    assert_eq!(bob.put(&backend, &cipher, None).await.unwrap(), Cas::Ok);

    assert!(alice.claim_email(&backend, &cipher).await.unwrap());
    assert!(!bob.claim_email(&backend, &cipher).await.unwrap());
}

#[tokio::test]
async fn claiming_a_none_optional_index_is_a_no_op_success() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let account = Account {
        username: "alice".into(),
        email: None,
        fingerprint: None,
        is_admin: false,
    };
    assert!(account.claim_email(&backend, &cipher).await.unwrap());
    // Nothing was claimed, so a real (never-claimed) address resolves to
    // nothing. Deliberately not the empty string: an empty index segment is
    // rejected outright now, which would test the guard rather than the
    // no-op-claim behaviour this test is about.
    assert_eq!(
        Account::find_by_email(&backend, &cipher, "nobody@example.com")
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn base64_segment_index_round_trips_a_slash_containing_value() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let account = Account {
        username: "alice".into(),
        email: None,
        fingerprint: Some("SHA256:abc/def+ghi".into()),
        is_admin: false,
    };
    assert_eq!(account.put(&backend, &cipher, None).await.unwrap(), Cas::Ok);
    assert!(account.claim_fingerprint(&backend, &cipher).await.unwrap());
    let found = Account::find_by_fingerprint(&backend, &cipher, "SHA256:abc/def+ghi")
        .await
        .unwrap();
    assert_eq!(found, Some(account));
}

#[tokio::test]
async fn release_then_find_by_reports_missing() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let account = Account {
        username: "alice".into(),
        email: Some("alice@example.com".into()),
        fingerprint: None,
        is_admin: false,
    };
    assert_eq!(account.put(&backend, &cipher, None).await.unwrap(), Cas::Ok);
    account.claim_email(&backend, &cipher).await.unwrap();
    assert!(account.release_email(&backend, &cipher).await.unwrap());
    assert_eq!(
        Account::find_by_email(&backend, &cipher, "alice@example.com")
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn list_keys_returns_every_stored_username_sorted() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    assert_eq!(
        Account {
            username: "bob".into(),
            email: None,
            fingerprint: None,
            is_admin: false,
        }
        .put(&backend, &cipher, None)
        .await
        .unwrap(),
        Cas::Ok
    );
    assert_eq!(
        Account {
            username: "alice".into(),
            email: None,
            fingerprint: None,
            is_admin: false,
        }
        .put(&backend, &cipher, None)
        .await
        .unwrap(),
        Cas::Ok
    );
    assert_eq!(
        Account::list_keys(&backend).await.unwrap(),
        vec!["alice".to_string(), "bob".to_string()]
    );
}

#[tokio::test]
async fn default_index_root_never_leaks_into_list_keys_or_list_all() {
    // Regression check: an index whose root nests under the entity's own
    // collection prefix would get swept up by `list_names`/`list_all`'s
    // recursive scan as if it were a stored entity -- the default root must
    // land on a sibling prefix, never inside `Account::COLLECTION`'s own.
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let account = Account {
        username: "alice".into(),
        email: Some("alice@example.com".into()),
        fingerprint: None,
        is_admin: false,
    };
    assert_eq!(account.put(&backend, &cipher, None).await.unwrap(), Cas::Ok);
    account.claim_email(&backend, &cipher).await.unwrap();

    assert_eq!(Account::list_keys(&backend).await.unwrap(), vec!["alice".to_string()]);
    let backend: Arc<dyn Backend> = Arc::new(backend);
    let cipher = Arc::new(cipher);
    let all: Vec<Account> = Account::COLLECTION.list_all(&backend, &cipher).await.unwrap();
    assert_eq!(all, vec![account]);
}

#[test]
fn index_root_kind_and_pointer_field_overrides_match_a_hand_written_index() {
    // Same key shape `SecondaryIndex::new(".conf/index", "widget-owner", Segment::Raw)`
    // would build by hand -- proves the override lands on an arbitrary
    // root/kind, not just the macro's own collection-prefix/field-name defaults.
    assert_eq!(
        Widget::OWNER_INDEX.key("alice").unwrap(),
        ".conf/index/widget-owner/alice.json"
    );
}

#[tokio::test]
async fn claim_op_builds_a_txn_creating_the_override_shaped_pointer() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let widget = Widget {
        id: "w1".into(),
        owner: Some("alice".into()),
    };

    let ops = vec![widget.create_op().unwrap(), widget.owner_claim_op().unwrap().unwrap()];
    assert_eq!(s3db::txn::run(&backend, &cipher, ops).await.unwrap(), s3db::Cas::Ok);

    let (fetched, _) = Widget::get(&backend, &cipher, "w1").await.unwrap();
    assert_eq!(fetched, Some(widget.clone()));
    let found = Widget::find_by_owner(&backend, &cipher, "alice").await.unwrap();
    assert_eq!(found, Some(widget));
}

#[tokio::test]
async fn claim_op_is_none_for_an_unset_optional_index() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let widget = Widget {
        id: "w2".into(),
        owner: None,
    };
    assert!(widget.owner_claim_op().unwrap().is_none());
    assert_eq!(widget.put(&backend, &cipher, None).await.unwrap(), Cas::Ok);
    assert_eq!(Widget::find_by_owner(&backend, &cipher, "nobody").await.unwrap(), None);
}

#[tokio::test]
async fn create_op_matches_a_plain_put_for_the_same_entity() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let account = Account {
        username: "alice".into(),
        email: None,
        fingerprint: None,
        is_admin: true,
    };
    assert_eq!(
        s3db::txn::run(&backend, &cipher, vec![account.create_op().unwrap()])
            .await
            .unwrap(),
        s3db::Cas::Ok
    );
    let (fetched, _) = Account::get(&backend, &cipher, "alice").await.unwrap();
    assert_eq!(fetched, Some(account));
}

/// A `Segment::Raw` index takes its `raw` straight into the object key, so
/// a value that isn't a single safe path component has to be refused rather
/// than silently relocating the pointer object.
#[tokio::test]
async fn a_raw_segment_index_refuses_a_path_unsafe_value() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    for bad in ["", "a/b", "..", ".hidden"] {
        let errors = [
            Widget::find_by_owner(&backend, &cipher, bad).await.err(),
            Widget::OWNER_INDEX.key(bad).err(),
        ];
        for error in errors {
            let error = error.unwrap_or_else(|| panic!("{bad:?} should be refused"));
            assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{bad:?}: {error:#}");
        }
    }
}

#[tokio::test]
async fn find_by_ignores_a_claim_the_entity_has_since_moved_away_from() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let mut account = Account {
        username: "alice".into(),
        email: Some("old@example.com".into()),
        fingerprint: None,
        is_admin: false,
    };
    assert_eq!(account.put(&backend, &cipher, None).await.unwrap(), Cas::Ok);
    account.claim_email(&backend, &cipher).await.unwrap();

    // Changed without releasing the claim, as after a failed release.
    account.email = Some("new@example.com".into());
    let (_, etag) = Account::get(&backend, &cipher, "alice").await.unwrap();
    assert_eq!(account.put(&backend, &cipher, etag.as_deref()).await.unwrap(), Cas::Ok);

    assert_eq!(
        Account::find_by_email(&backend, &cipher, "old@example.com")
            .await
            .unwrap(),
        None
    );
}

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize, Entity)]
#[entity(collection = ".conf/gadgets")]
struct Gadget {
    #[entity(key)]
    r#mod: String,
    #[entity(index)]
    r#type: String,
}

#[tokio::test]
async fn raw_identifier_fields_derive_under_their_plain_names() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let gadget = Gadget {
        r#mod: "g1".into(),
        r#type: "lamp".into(),
    };
    assert_eq!(gadget.put(&backend, &cipher, None).await.unwrap(), Cas::Ok);
    assert!(gadget.claim_type(&backend, &cipher).await.unwrap());

    assert_eq!(
        Gadget::TYPE_INDEX.key("lamp").unwrap(),
        ".conf/gadgets.index/type/lamp.json"
    );
    assert_eq!(
        Gadget::find_by_type(&backend, &cipher, "lamp").await.unwrap(),
        Some(gadget)
    );
}

fn account(username: &str, email: Option<&str>) -> Account {
    Account {
        username: username.into(),
        email: email.map(String::from),
        fingerprint: None,
        is_admin: false,
    }
}

#[tokio::test]
async fn releasing_a_claim_another_entity_holds_leaves_it_alone() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let alice = account("alice", Some("shared@example.com"));
    let bob = account("bob", Some("shared@example.com"));
    assert_eq!(alice.put(&backend, &cipher, None).await.unwrap(), Cas::Ok);
    assert_eq!(bob.put(&backend, &cipher, None).await.unwrap(), Cas::Ok);
    assert!(alice.claim_email(&backend, &cipher).await.unwrap());
    assert!(!bob.claim_email(&backend, &cipher).await.unwrap());

    assert!(!bob.release_email(&backend, &cipher).await.unwrap());
    let holder = Account::find_by_email(&backend, &cipher, "shared@example.com").await;
    assert_eq!(holder.unwrap().as_ref(), Some(&alice));

    assert!(alice.release_email(&backend, &cipher).await.unwrap());
    // Free already, and nothing to free.
    assert!(alice.release_email(&backend, &cipher).await.unwrap());
    assert!(account("carol", None).release_email(&backend, &cipher).await.unwrap());
    assert!(bob.claim_email(&backend, &cipher).await.unwrap());
}

/// The struct's own methods and whatever is in scope where it is derived stay
/// out of the generated code's way.
mod crowded {
    // Never used by name: they are here to be mistaken for the real ones.
    #![allow(dead_code)]

    mod s3db {}
    mod serde {}
    mod anyhow {}
    mod std {}
    mod core {}
    struct String;
    struct Option;
    struct Result;
    struct Pointer;
    #[allow(non_snake_case)]
    fn Some() {}
    #[allow(non_snake_case)]
    fn Ok() {}
    trait Send {}
    trait Future {}

    #[derive(Debug, Default, Clone, PartialEq, ::serde::Serialize, ::serde::Deserialize, ::s3db::Entity)]
    #[entity(collection = "crowded")]
    pub struct User {
        #[entity(key)]
        pub id: ::std::string::String,
        #[entity(index)]
        pub email: ::core::option::Option<::std::string::String>,
        #[entity(index(segment = "base64"))]
        pub nick: ::std::string::String,
    }

    impl User {
        pub const COLLECTION: &'static str = "own";

        pub fn get(&self) -> &'static str {
            "own get"
        }

        pub fn put(&self) -> &'static str {
            "own put"
        }

        pub fn claim_email(&self) -> &'static str {
            "own claim"
        }
    }
}

#[tokio::test]
async fn a_struct_keeps_its_own_methods_of_the_same_name() {
    use crowded::{User, UserIndexes};

    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let user = User {
        id: "u1".into(),
        email: Some("u1@example.com".into()),
        nick: "a/b".into(),
    };
    assert_eq!(
        (user.get(), user.put(), user.claim_email()),
        ("own get", "own put", "own claim")
    );
    assert_eq!(User::COLLECTION, "own");

    assert_eq!(Entity::put(&user, &backend, &cipher, None).await.unwrap(), Cas::Ok);
    assert!(UserIndexes::claim_email(&user, &backend, &cipher).await.unwrap());
    assert!(user.claim_nick(&backend, &cipher).await.unwrap());
    let (stored, _) = <User as Entity>::get(&backend, &cipher, "u1").await.unwrap();
    assert_eq!(stored.as_ref(), Some(&user));
    let found = User::find_by_email(&backend, &cipher, "u1@example.com").await.unwrap();
    assert_eq!(found.as_ref(), Some(&user));
    assert_eq!(User::find_by_nick(&backend, &cipher, "a/b").await.unwrap(), Some(user));
}

/// What a trait makes possible: code for any entity, on a multi-threaded runtime.
#[tokio::test]
async fn generic_code_can_spawn_the_operations_of_any_entity() {
    async fn copy<T: Entity + 'static>(from: Arc<dyn Backend>, to: Arc<dyn Backend>, cipher: Arc<Cipher>) -> usize {
        let task = tokio::spawn(async move {
            let keys = T::list_keys(from.as_ref()).await.unwrap();
            for key in &keys {
                let entity = T::get(from.as_ref(), &cipher, key).await.unwrap().0.unwrap();
                assert_eq!(entity.entity_key(), key);
                assert_eq!(entity.put(to.as_ref(), &cipher, None).await.unwrap(), Cas::Ok);
                T::delete(from.as_ref(), &cipher, key).await.unwrap();
            }
            keys.len()
        });
        task.await.unwrap()
    }

    let (source, destination) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (from, cipher) = test_backend_and_cipher(source.path());
    let (to, _) = test_backend_and_cipher(destination.path());
    let (from, to, cipher): (Arc<dyn Backend>, Arc<dyn Backend>, _) = (Arc::new(from), Arc::new(to), Arc::new(cipher));
    let alice = account("alice", Some("alice@example.com"));
    assert_eq!(alice.put(from.as_ref(), &cipher, None).await.unwrap(), Cas::Ok);

    assert_eq!(copy::<Account>(from.clone(), to.clone(), cipher.clone()).await, 1);
    assert!(Account::list_keys(from.as_ref()).await.unwrap().is_empty());

    let found = tokio::spawn(async move {
        assert!(alice.claim_email(to.as_ref(), &cipher).await.unwrap());
        assert!(
            Account::reindex_email(to.as_ref(), &cipher)
                .await
                .unwrap()
                .is_complete()
        );
        let found = Account::find_by_email(to.as_ref(), &cipher, "alice@example.com").await;
        assert!(alice.release_email(to.as_ref(), &cipher).await.unwrap());
        found.unwrap()
    });
    assert_eq!(found.await.unwrap().unwrap().username, "alice");
}

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize, Entity)]
#[entity(collection = "visits", without_history)]
struct Visits {
    #[entity(key)]
    page: String,
    count: u64,
}

#[tokio::test]
async fn an_entity_keeps_history_unless_it_says_otherwise() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = test_backend_and_cipher(dir.path());
    let mut widget = Widget {
        id: "home".into(),
        owner: None,
    };
    let mut visits = Visits {
        page: "home".into(),
        count: 1,
    };
    assert_eq!(widget.put(&backend, &cipher, None).await.unwrap(), Cas::Ok);
    assert_eq!(visits.put(&backend, &cipher, None).await.unwrap(), Cas::Ok);
    widget.owner = Some("ana".into());
    visits.count = 2;
    let (_, etag) = Widget::get(&backend, &cipher, "home").await.unwrap();
    assert_eq!(widget.put(&backend, &cipher, etag.as_deref()).await.unwrap(), Cas::Ok);
    let (_, etag) = Visits::get(&backend, &cipher, "home").await.unwrap();
    assert_eq!(visits.put(&backend, &cipher, etag.as_deref()).await.unwrap(), Cas::Ok);

    let versions = Widget::COLLECTION.list_versions(&backend, "home").await.unwrap();
    assert_eq!(versions.len(), 1);
    let versions = Visits::COLLECTION.list_versions(&backend, "home").await.unwrap();
    assert!(versions.is_empty());
}
