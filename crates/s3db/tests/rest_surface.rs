//! Drives `rest::serve` over a real loopback socket: what the server answers to
//! a client it cannot trust is only visible from outside.
#![cfg(feature = "rest")]
#![allow(deprecated)]

use s3db::{
    Backend, Cas, Cipher, Collection, CompressionStrategy, DeleteOutcome, ErrorKind, LocalBackend, LocalEngine,
    LocalParams, SecondaryIndex, Segment,
};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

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

async fn serving(root: &std::path::Path) -> SocketAddr {
    let backend: Arc<dyn Backend> = Arc::new(LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().to_string(),
        LocalEngine::Files,
    )));
    let cipher = Cipher::derive("rest surface test", &[3u8; 16]).unwrap();
    assert_eq!(
        Collection::new("users")
            .put(backend.as_ref(), &cipher, "alice", &"secret".to_string(), None)
            .await
            .unwrap(),
        Cas::Ok
    );
    // `serve` doesn't report the port it bound, so one is picked beforehand.
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    tokio::spawn(s3db::rest::serve(backend, cipher, addr));
    while TcpStream::connect(addr).await.is_err() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    addr
}

/// The whole response, empty if the server dropped the connection.
async fn get(addr: SocketAddr, path: &str, host: Option<&str>) -> String {
    let host = host.map(|h| format!("Host: {h}\r\n")).unwrap_or_default();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(format!("GET {path} HTTP/1.1\r\n{host}Connection: close\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut out = Vec::new();
    let _ = stream.read_to_end(&mut out).await;
    String::from_utf8_lossy(&out).into_owned()
}

crate::not_over_ballots! {
    "what is known of the clock of an S3 store is not what is known of this machine, which is that of a local bucket",
/// Of a `local` engine there is no other clock.
#[tokio::test]
async fn it_tells_of_the_clocks() {
    let dir = tempfile::tempdir().unwrap();
    let response = get(serving(dir.path()).await, "/clock", Some("localhost")).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response:?}");
    let body: serde_json::Value = serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(body["is_skewed"], false);
    assert_eq!(body["status"]["verdict"], "unknown");
}
}

#[tokio::test]
async fn a_zero_limit_gets_an_answer() {
    let dir = tempfile::tempdir().unwrap();
    let addr = serving(dir.path()).await;

    let response = get(addr, "/collections/users?limit=0", Some("localhost")).await;

    assert!(response.starts_with("HTTP/1.1 200"), "{response:?}");
    assert!(response.contains("alice"), "{response:?}");
}

#[tokio::test]
async fn only_loopback_host_names_are_served() {
    let dir = tempfile::tempdir().unwrap();
    let addr = serving(dir.path()).await;
    let port = addr.port();

    for host in [
        addr.to_string(),
        "127.0.0.1".into(),
        "LocalHost.".into(),
        format!("localhost:{port}"),
        format!("[::1]:{port}"),
    ] {
        let response = get(addr, "/collections/users/alice", Some(&host)).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{host}: {response:?}");
    }

    // A name a web page controls resolves to 127.0.0.1 and still reaches the socket.
    for host in [
        Some("evil.example".to_string()),
        Some(format!("evil.example:{port}")),
        Some("localhost.evil.example".to_string()),
        Some("127.0.0.1.evil.example".to_string()),
        Some("192.0.2.1".to_string()),
        None,
    ] {
        for path in ["/collections", "/collections/users", "/collections/users/alice"] {
            let response = get(addr, path, host.as_deref()).await;
            assert!(response.starts_with("HTTP/1.1 403"), "{host:?} {path}: {response:?}");
            assert!(
                !response.contains("alice") && !response.contains("secret"),
                "{response:?}"
            );
        }
    }
}

/// Asks for `path` over HTTP/2 without TLS, naming the server the way that
/// protocol does. Returns whether the answer was a 200, and its body.
async fn get_h2(addr: SocketAddr, path: &str, authority: &str, host: Option<&str>) -> (bool, String) {
    fn frame(kind: u8, flags: u8, stream: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = vec![0, 0, payload.len() as u8, kind, flags, 0, 0, 0, stream];
        out.extend_from_slice(payload);
        out
    }
    fn text(value: &str) -> Vec<u8> {
        [&[value.len() as u8], value.as_bytes()].concat()
    }
    const DATA: u8 = 0;
    const HEADERS: u8 = 1;
    const SETTINGS: u8 = 4;
    const END_STREAM: u8 = 1;
    const END_HEADERS: u8 = 4;

    // HPACK: `:method: GET` and `:scheme: http` whole from the static table,
    // then `:path` and `:authority` by the index of their names.
    let mut headers = vec![0x82, 0x86, 0x04];
    headers.extend(text(path));
    headers.push(0x01);
    headers.extend(text(authority));
    if let Some(host) = host {
        headers.push(0x00);
        headers.extend(text("host"));
        headers.extend(text(host));
    }
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = [
        b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec(),
        frame(SETTINGS, 0, 0, &[]),
        frame(HEADERS, END_STREAM | END_HEADERS, 1, &headers),
    ];
    stream.write_all(&request.concat()).await.unwrap();

    let (mut ok, mut body) = (false, Vec::new());
    loop {
        let mut head = [0; 9];
        stream.read_exact(&mut head).await.expect("the server speaks HTTP/2");
        let mut payload = vec![0; u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize];
        stream.read_exact(&mut payload).await.unwrap();
        match head[3] {
            // `:status: 200` is a single byte in the static table.
            HEADERS => ok = payload.first() == Some(&0x88),
            DATA => body.extend(payload),
            _ => continue,
        }
        if head[4] & END_STREAM != 0 {
            return (ok, String::from_utf8_lossy(&body).into_owned());
        }
    }
}

/// HTTP/2 names the server in `:authority`, and browsers send no `Host` then.
#[tokio::test]
async fn http2_requests_are_held_to_the_same_names() {
    let dir = tempfile::tempdir().unwrap();
    let addr = serving(dir.path()).await;
    let path = "/collections/users/alice";

    for (authority, host) in [(addr.to_string(), None), ("localhost".into(), Some("localhost"))] {
        let (ok, body) = get_h2(addr, path, &authority, host).await;
        assert!(ok && body.contains("secret"), "{authority} {host:?}: {body}");
    }
    for (authority, host) in [
        ("evil.example", None),
        ("evil.example", Some("localhost")),
        ("localhost", Some("evil.example")),
    ] {
        let (ok, body) = get_h2(addr, path, authority, host).await;
        assert!(!ok && !body.contains("secret"), "{authority} {host:?}: {body}");
    }
}

/// Stores `plain` as the MessagePack of `users/{name}`, past what the typed API
/// would write, as whoever holds the key could.
async fn store_raw(root: &std::path::Path, name: &str, plain: &[u8]) {
    let backend = LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().to_string(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::derive("rest surface test", &[3u8; 16]).unwrap();
    let key = format!("users/{name}.json");
    let sealed = cipher.seal(&key, plain, CompressionStrategy::None).unwrap();
    assert_eq!(backend.put_cas(&key, sealed, None).await.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn a_key_that_is_itself_a_map_does_not_inflate_the_answer() {
    let dir = tempfile::tempdir().unwrap();
    let addr = serving(dir.path()).await;
    // {{{"a": nil}: nil}: nil}, and so on.
    let mut plain = vec![0x81; 20];
    plain.extend([0xa1, b'a']);
    plain.extend([0xc0; 20]);
    store_raw(dir.path(), "keys", &plain).await;

    let response = get(addr, "/collections/users/keys", Some("localhost")).await;

    assert!(response.starts_with("HTTP/1.1 200"), "{response:.300}");
    assert!(response.contains("<map key 0>"), "{response:.300}");
    assert!(response.len() < 1000, "{} bytes", response.len());
}

#[tokio::test]
async fn a_string_that_is_not_utf8_is_shown_as_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let addr = serving(dir.path()).await;
    // {"a": str(0xff 0xfe)}
    store_raw(dir.path(), "latin", &[0x81, 0xa1, b'a', 0xa2, 0xff, 0xfe]).await;

    let response = get(addr, "/collections/users/latin", Some("localhost")).await;

    assert!(response.starts_with("HTTP/1.1 200"), "{response:?}");
    assert!(response.contains(r#"{"a":"base64://4="}"#), "{response:?}");
}

#[tokio::test]
async fn a_value_nested_too_deeply_is_an_error_not_a_stack_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let addr = serving(dir.path()).await;
    let nested = |depth| {
        // [[[nil]]], and so on.
        let mut plain = vec![0x91; depth];
        plain.push(0xc0);
        plain
    };
    store_raw(dir.path(), "ordinary", &nested(200)).await;
    store_raw(dir.path(), "hostile", &nested(1000)).await;

    let ordinary = get(addr, "/collections/users/ordinary", Some("localhost")).await;
    let hostile = get(addr, "/collections/users/hostile", Some("localhost")).await;

    assert!(ordinary.starts_with("HTTP/1.1 200"), "{ordinary:.300}");
    assert!(hostile.starts_with("HTTP/1.1 500"), "{hostile:.300}");
}

/// A store whose reads fail with the class the key is named after.
#[derive(Debug)]
struct Failing(LocalBackend);

#[async_trait::async_trait]
impl Backend for Failing {
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        let kind = match key {
            "users/input.json" => ErrorKind::InvalidInput,
            "users/missing.json" => ErrorKind::NotFound,
            "users/conflict.json" => ErrorKind::Conflict,
            "users/unconfirmed.json" => ErrorKind::Unconfirmed,
            "users/unavailable.json" => ErrorKind::Unavailable,
            "users/corrupt.json" => ErrorKind::Corrupt,
            _ => return self.0.get(key).await,
        };
        Err(kind.tag(anyhow::anyhow!("internal detail about {key}")))
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        self.0.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> anyhow::Result<Cas> {
        self.0.delete_cas(key, etag).await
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
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[tokio::test]
async fn the_class_of_a_failure_picks_the_status_and_nothing_else_leaks() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().to_string(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::derive("rest surface test", &[3u8; 16]).unwrap();
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    tokio::spawn(s3db::rest::serve(Arc::new(Failing(store)), cipher, addr));
    while TcpStream::connect(addr).await.is_err() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    for (name, status) in [
        ("input", "400"),
        ("missing", "404"),
        ("conflict", "409"),
        ("unconfirmed", "503"),
        ("unavailable", "503"),
        ("corrupt", "500"),
    ] {
        let response = get(addr, &format!("/collections/users/{name}"), Some("localhost")).await;
        assert!(
            response.starts_with(&format!("HTTP/1.1 {status}")),
            "{name}: {response:?}"
        );
        assert!(!response.contains("internal detail"), "{name}: {response:?}");
    }
}

/// The JSON a response carries.
fn body(response: &str) -> serde_json::Value {
    assert!(response.starts_with("HTTP/1.1 200"), "{response:.300}");
    let (_, body) = response.split_once("\r\n\r\n").expect("a response has a body");
    serde_json::from_str(body).unwrap()
}

/// A MessagePack map of already encoded keys and values.
fn msgpack_map(entries: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    let mut out = vec![0xde];
    out.extend((entries.len() as u16).to_be_bytes());
    for (key, value) in entries {
        out.extend(key);
        out.extend(value);
    }
    out
}

fn msgpack_str(text: &str) -> Vec<u8> {
    [&[0xd9, text.len() as u8], text.as_bytes()].concat()
}

/// MessagePack tells apart keys that read the same in JSON, and allows the same
/// one twice. None of those entries may vanish from the answer.
#[tokio::test]
async fn map_keys_that_read_the_same_keep_all_their_entries() {
    let dir = tempfile::tempdir().unwrap();
    let addr = serving(dir.path()).await;
    let float = |f: f64| [&[0xcb], f.to_be_bytes().as_slice()].concat();
    let keys = [
        // The integer is stored first: the string still keeps the plain name.
        vec![0x01],
        msgpack_str("1"),
        msgpack_str("1"),
        // A name a renamed key would otherwise take.
        msgpack_str("1 <2>"),
        vec![0xc4, 1, 0],
        msgpack_str("\"base64:AA==\""),
        vec![0xc0],
        float(f64::NAN),
        float(f64::INFINITY),
        vec![0x90],
        msgpack_str("<array key 9>"),
    ];
    let entries: Vec<_> = keys
        .into_iter()
        .zip(0..)
        .map(|(key, value)| (key, vec![value]))
        .collect();
    store_raw(dir.path(), "clash", &msgpack_map(&entries)).await;

    let response = get(addr, "/collections/users/clash", Some("localhost")).await;

    assert_eq!(
        body(&response),
        serde_json::json!({
            "1": 1,
            "1 <3>": 2,
            "1 <4>": 0,
            "1 <2>": 3,
            "\"base64:AA==\"": 5,
            "\"base64:AA==\" <2>": 4,
            "null": 6,
            "null <2>": 7,
            "null <3>": 8,
            "<array key 9>": 10,
            "<array key 9> <2>": 9,
        })
    );
}

/// The most entries that can share a name, each needing another one.
#[tokio::test]
async fn many_keys_that_read_the_same_are_all_named() {
    let dir = tempfile::tempdir().unwrap();
    let addr = serving(dir.path()).await;
    let entries = vec![(vec![0xc0], vec![0xc0]); usize::from(u16::MAX)];
    store_raw(dir.path(), "many", &msgpack_map(&entries)).await;

    let response = get(addr, "/collections/users/many", Some("localhost")).await;

    let body = body(&response);
    let map = body.as_object().unwrap();
    assert_eq!(map.len(), entries.len());
    assert!(map.contains_key("null <65535>"));
}

#[tokio::test]
async fn maps_nested_up_to_the_limit_are_served() {
    let dir = tempfile::tempdir().unwrap();
    let addr = serving(dir.path()).await;
    // {"a": {"a": ... nil}}
    let mut plain: Vec<u8> = [0x81, 0xa1, b'a'].repeat(255);
    plain.push(0xc0);
    store_raw(dir.path(), "maps", &plain).await;

    let response = get(addr, "/collections/users/maps", Some("localhost")).await;

    assert!(response.starts_with("HTTP/1.1 200"), "{response:.300}");
}

/// The index layouts put their pointers under `<root>/<kind>/`, which is no
/// collection to browse, but `.index` is also a name anyone may give one.
#[tokio::test]
async fn index_roots_are_not_listed_as_collections() {
    let dir = tempfile::tempdir().unwrap();
    let addr = serving(dir.path()).await;
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().to_string(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::derive("rest surface test", &[3u8; 16]).unwrap();
    for root in ["users.index", "by_email"] {
        assert!(
            SecondaryIndex::new(root, "email", Segment::Raw)
                .claim_once(&backend, &cipher, "a@example.org", &"alice".to_string())
                .await
                .unwrap()
        );
    }
    let entry = "value".to_string();
    let put = Collection::new("jobs.index")
        .put(&backend, &cipher, "first", &entry, None)
        .await;
    assert_eq!(put.unwrap(), Cas::Ok);

    let listed = get(addr, "/collections", Some("localhost")).await;
    assert_eq!(
        body(&listed),
        serde_json::json!({ "collections": ["by_email", "jobs.index", "users"] })
    );

    // Only the listing leaves it out.
    let entries = get(addr, "/collections/users.index", Some("localhost")).await;
    assert_eq!(body(&entries)["entries"], serde_json::json!(["email/a@example.org"]));
    let pointer = get(
        addr,
        "/collections/users.index/email%2Fa@example.org",
        Some("localhost"),
    )
    .await;
    assert_eq!(body(&pointer), serde_json::json!("alice"));
}

/// The listing is read page by page, and the only entry that tells a collection
/// from an index root can sort after every page of nested ones.
#[tokio::test]
async fn an_entry_on_a_later_page_keeps_its_collection_listed() {
    let dir = tempfile::tempdir().unwrap();
    let addr = serving(dir.path()).await;
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().to_string(),
        LocalEngine::Files,
    ));
    // More keys than one page of the server's holds. Listing reads no bodies.
    let nested = (0..600).map(|i| format!("late.index/a/{i:04}.json"));
    for key in nested.chain(["late.index/z.json".to_string()]) {
        assert_eq!(backend.put_cas(&key, vec![0], None).await.unwrap(), Cas::Ok);
    }

    let listed = get(addr, "/collections", Some("localhost")).await;

    assert_eq!(
        body(&listed),
        serde_json::json!({ "collections": ["late.index", "users"] })
    );
}

/// A database has no entries to browse, and listed as an empty collection it reads as
/// leftovers that are safe to delete.
#[tokio::test]
async fn the_roots_of_databases_are_not_listed_as_collections() {
    let dir = tempfile::tempdir().unwrap();
    let addr = serving(dir.path()).await;
    let backend = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().to_string(),
        LocalEngine::Files,
    ));
    // Listing reads no bodies, so the form of the keys is all there is.
    let keys = [
        "app/main/FORMAT",
        "app/main/log/0000000000000000/0001",
        "created/FORMAT",
        "trimmed/ckpt/00000000000000000007",
        "trimmed/sst/00000000000000000007-0123456789abcdef0123456789abcdef.sst",
        "trimmed/blob/00000000000000000007-0123456789abcdef0123456789abcdef",
        "mixed/db/FORMAT",
        "mixed/entry.json",
    ];
    for key in keys {
        assert_eq!(backend.put_cas(key, vec![0], None).await.unwrap(), Cas::Ok, "{key}");
    }

    let listed = get(addr, "/collections", Some("localhost")).await;

    assert_eq!(body(&listed), serde_json::json!({ "collections": ["mixed", "users"] }));
}
