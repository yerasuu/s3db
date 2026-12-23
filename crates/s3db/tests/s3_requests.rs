//! What the S3 driver puts on the wire, against a local server that answers
//! whatever each test needs.

use s3db::config::S3Params;
use s3db::{Backend, S3Backend};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// The request lines and bodies the server has been sent.
type Seen = Arc<Mutex<Vec<(String, String)>>>;

/// Answers the `n`th request with `reply(n)`: a status and a body.
async fn server(reply: impl Fn(usize) -> (u16, String) + Send + 'static) -> (S3Backend, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let seen = Seen::default();
    let log = seen.clone();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0u8; 4096];
            let (line, body) = loop {
                let read = stream.read(&mut chunk).await.unwrap();
                assert!(read > 0, "the request ended early");
                request.extend_from_slice(&chunk[..read]);
                let text = String::from_utf8_lossy(&request);
                let Some((head, body)) = text.split_once("\r\n\r\n") else {
                    continue;
                };
                let length = head
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .map_or(0, |(_, value)| value.trim().parse::<usize>().unwrap());
                if body.len() >= length {
                    break (head.lines().next().unwrap().to_string(), body.to_string());
                }
            };
            let n = {
                let mut log = log.lock().unwrap();
                log.push((line, body));
                log.len() - 1
            };
            let (status, body) = reply(n);
            let response = format!(
                "HTTP/1.1 {status} x\r\ncontent-type: application/xml\r\ncontent-length: {}\r\n\
                 connection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    let backend = S3Backend::new(&S3Params {
        bucket: "b".to_string(),
        region: Some("us-east-1".to_string()),
        endpoint_url: Some(format!("http://{address}")),
        access_key_id: "AKIA".to_string(),
        secret_access_key: "s3cret".to_string().into(),
        path_style: true,
        allow_insecure_http: true,
    })
    .unwrap();
    (backend, seen)
}

fn listing(encoding: &str, key: &str) -> String {
    format!(
        "<ListBucketResult><IsTruncated>false</IsTruncated>{encoding}\
         <Contents><Key>{key}</Key><Size>3</Size></Contents></ListBucketResult>"
    )
}

#[tokio::test]
async fn a_listing_asks_for_encoded_keys_and_decodes_them() {
    let (backend, seen) = server(|_| {
        let body = listing("<EncodingType>url</EncodingType>", "p/a+b%2B%EF%BF%BF");
        (200, body)
    })
    .await;
    let listed = backend.list_prefix("p/").await.unwrap();
    assert_eq!(listed, [("p/a b+\u{ffff}".to_string(), 3)]);
    let line = &seen.lock().unwrap()[0].0;
    assert!(line.contains("encoding-type=url"), "{line}");
}

#[tokio::test]
async fn a_listing_an_endpoint_did_not_encode_is_taken_as_it_comes() {
    let (backend, _) = server(|_| (200, listing("", "p/100%+"))).await;
    let page = backend.list_page("p/", None, 10).await.unwrap();
    assert_eq!(page.entries, [("p/100%+".to_string(), 3)]);
}
