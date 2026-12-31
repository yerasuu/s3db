//! An endpoint that takes no notice of the prefix of a listing lists the whole bucket. What is swept by such a listing
//! would be deleted, so it has to be an error before anything is.

use s3db::backend::is_permanent;
use s3db::{
    Backend, Cas, DeleteOutcome, ErrorKind, MultiIndex, RetryBackend, S3Backend, S3Params, Segment, delete_prefix,
};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const STORED: [&str; 4] = [".conf/encryption.json", "a/kept.json", "work/1.json", "work0/kept.json"];

/// Lists all of [`STORED`] whatever it is asked for, and keeps the request lines of anything else.
fn serve() -> (S3Params, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut params = S3Params::new("b", "AKIDEXAMPLE", "secret".to_string().into());
    params.endpoint_url = Some(format!("http://{}", listener.local_addr().unwrap()));
    params.path_style = true;
    params.allow_insecure_http = true;
    let others = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&others);
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            // One that the client closes unused is no request.
            let _ = answer(socket.unwrap(), &seen);
        }
    });
    (params, others)
}

fn answer(mut socket: TcpStream, others: &Mutex<Vec<String>>) -> Option<()> {
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") {
        socket.read_exact(&mut byte).ok()?;
        head.push(byte[0]);
    }
    let head = String::from_utf8(head).ok()?;
    let request = head.lines().next()?;
    if !(request.starts_with("GET ") && request.contains("list-type=2")) {
        others.lock().unwrap().push(request.to_string());
    }
    let mut body = "<ListBucketResult><IsTruncated>false</IsTruncated>".to_string();
    for key in STORED {
        body += &format!("<Contents><Key>{key}</Key><Size>700</Size></Contents>");
    }
    body += "</ListBucketResult>";
    let head = format!(
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    socket.write_all(head.as_bytes()).ok()?;
    socket.write_all(body.as_bytes()).ok()
}

fn assert_refused<T>(result: anyhow::Result<T>) {
    let error = result.map(drop).unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(is_permanent(&error), "{error:#}");
    assert!(format!("{error:#}").contains("prefix"), "{error:#}");
}

#[tokio::test]
async fn a_listing_with_other_keys_is_an_error_also_through_a_decorator() {
    let (params, _) = serve();
    let s3: Arc<dyn Backend> = Arc::new(S3Backend::new(&params).unwrap());
    let wrapped: Arc<dyn Backend> = Arc::new(RetryBackend::new(Arc::clone(&s3), 3, Duration::from_millis(1)));
    for backend in [s3, wrapped] {
        for prefix in ["work/", "work/1.json", "zzz"] {
            assert_refused(backend.list_prefix(prefix).await);
            assert_refused(backend.list_page(prefix, None, 10).await);
        }
        assert_eq!(backend.list_prefix("").await.unwrap().len(), STORED.len());
        assert_eq!(
            backend.list_page("", None, 10).await.unwrap().entries.len(),
            STORED.len()
        );
    }
}

#[tokio::test]
async fn sweeps_delete_nothing_by_such_a_listing() {
    let (params, others) = serve();
    let s3 = S3Backend::new(&params).unwrap();
    assert_refused(delete_prefix(&s3, "work/").await);
    let index = MultiIndex::new("work", "tag", Segment::Base64);
    assert_refused(index.clear(&s3, "x").await);
    assert_refused(s3db::backup::delete_backup(&s3, "old").await);
    assert_eq!(*others.lock().unwrap(), Vec::<String>::new());
}

/// A driver of the application, with only what has no provided body.
#[derive(Debug)]
struct IgnoresPrefix(Mutex<Vec<String>>);

#[async_trait::async_trait]
impl Backend for IgnoresPrefix {
    async fn get(&self, _: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        Ok((Vec::new(), None))
    }
    async fn put_cas(&self, _: &str, _: Vec<u8>, _: Option<&str>) -> anyhow::Result<Cas> {
        Ok(Cas::Ok)
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.delete_many(&[key.to_string()]).await
    }
    async fn delete_cas(&self, key: &str, _etag: &str) -> anyhow::Result<Cas> {
        self.0.lock().unwrap().push(key.to_string());
        Ok(Cas::Ok)
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.0.lock().unwrap().extend_from_slice(keys);
        Ok(DeleteOutcome::new(keys.len(), keys.len()))
    }
    async fn list_prefix(&self, _: &str) -> anyhow::Result<Vec<(String, u64)>> {
        Ok(STORED.iter().map(|key| (key.to_string(), 700)).collect())
    }
    async fn get_range(&self, _: &str, _: u64, _: u64) -> anyhow::Result<Vec<u8>> {
        anyhow::bail!("not used")
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[tokio::test]
async fn the_provided_page_of_a_listing_is_checked_too() {
    let backend = IgnoresPrefix(Mutex::default());
    assert_refused(delete_prefix(&backend, "work/").await);
    assert_eq!(*backend.0.lock().unwrap(), Vec::<String>::new());
}
