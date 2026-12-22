//! Drives `rest::serve` over a real loopback socket: what the server answers to
//! a client it cannot trust is only visible from outside.
#![cfg(feature = "rest")]
#![allow(deprecated)]

use s3db::{Backend, Cipher, Collection, LocalBackend, LocalEngine, LocalParams};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn serving(root: &std::path::Path) -> SocketAddr {
    let backend: Arc<dyn Backend> = Arc::new(LocalBackend::new(&LocalParams {
        bucket: root.to_string_lossy().to_string(),
        engine: LocalEngine::Files,
    }));
    let cipher = Cipher::derive("rest surface test", &[3u8; 16]).unwrap();
    Collection::new("users")
        .put(backend.as_ref(), &cipher, "alice", &"secret".to_string(), None)
        .await
        .unwrap();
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
