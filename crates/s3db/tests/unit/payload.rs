use super::*;
use crate::Cas;

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
struct Widget {
    count: u32,
    name: String,
}

#[tokio::test]
async fn get_json_plain_stays_readable_as_plain_json() {
    let dir = tempfile::tempdir().unwrap();
    let backend = crate::local::test_support::files_backend(dir.path());
    assert_eq!(
        put_json_plain(
            &backend,
            "k",
            &Widget {
                count: 5,
                name: "plain".into(),
            },
            None,
        )
        .await
        .unwrap(),
        Cas::Ok
    );
    let (raw, _etag) = backend.get("k").await.unwrap();
    // Genuinely human-readable JSON on the wire, not MessagePack.
    assert!(serde_json::from_slice::<serde_json::Value>(&raw).is_ok());
    let (value, _etag): (Widget, _) = get_json_plain(&backend, "k").await.unwrap();
    assert_eq!(
        value,
        Widget {
            count: 5,
            name: "plain".into()
        }
    );
}
