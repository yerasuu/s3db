//! What the `r2` driver sends along with an upload or a batch delete so that R2 can tell whether it arrived as it left,
//! and how it tells the same of a download.
//!
//! The driver only talks to Cloudflare's hosts. So each test runs itself again as another process, whose environment
//! names a proxy, which is a stub on this machine, and the one certificate to trust, which is the stub's
//! (`fixtures/r2_stub`, made for this and worth nothing). Nothing here leaves the machine.

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use md5::{Digest, Md5};
use s3db::{Backend, BackendConfig, Cas, ErrorKind, R2Params, RetryBackend, build_backend};
use std::collections::HashMap;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::crypto::aws_lc_rs::default_provider;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};

/// Set for the process that the driver runs in.
const IS_CLIENT: &str = "S3DB_TEST_R2_CLIENT";
const PROBES: &str = "/b/.conf/s3-delete-probe/";

struct Put {
    path: String,
    head: String,
    /// It was answered with a `400 BadDigest`.
    was_refused: bool,
}

/// R2 as far as these requests go. It damages the first body for a path that has `damaged` in it, and the first batch
/// delete of such a key. Of one with `garbled` in it, it keeps other bytes than those that arrived, and with `mended` only the
/// first time. Of a path with `spoilt` in it, it damages the first download, and with `rotten` all of them.
#[derive(Default)]
struct R2 {
    objects: Mutex<HashMap<String, Vec<u8>>>,
    puts: Mutex<Vec<Put>>,
    /// The heads of the batch deletes, and whether each was answered with a `400 BadDigest`.
    batches: Mutex<Vec<(String, bool)>>,
    /// The path of each `GET`.
    gets: Mutex<Vec<String>>,
}

fn header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    let mut fields = head.lines().filter_map(|line| line.split_once(':'));
    fields
        .find(|(field, _)| field.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.trim())
}

fn etag(body: &[u8]) -> String {
    let digest: String = Md5::digest(body).iter().map(|byte| format!("{byte:02x}")).collect();
    format!("\"{digest}\"")
}

async fn read_head(stream: &mut (impl AsyncRead + Unpin)) -> Option<String> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await.ok()?);
    }
    Some(String::from_utf8(head).unwrap())
}

#[track_caller]
fn assert_only_md5(head: &str) {
    assert!(header(head, "content-md5").is_some(), "{head}");
    let head = head.to_ascii_lowercase();
    let others = ["x-amz-checksum-", "x-amz-sdk-checksum-algorithm", "x-amz-trailer"];
    assert!(others.iter().all(|other| !head.contains(other)), "{head}");
}

impl R2 {
    async fn serve(self: Arc<Self>, mut socket: TcpStream, tls: TlsAcceptor) -> Option<()> {
        let connect = read_head(&mut socket).await?;
        assert!(
            connect.starts_with("CONNECT account.r2.cloudflarestorage.com:443 "),
            "{connect}"
        );
        socket.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await.ok()?;
        let mut stream = tls.accept(socket).await.ok()?;
        loop {
            let head = read_head(&mut stream).await?;
            let length = header(&head, "content-length").map_or(0, |length| length.parse().unwrap());
            let mut body = vec![0; length];
            stream.read_exact(&mut body).await.ok()?;
            stream.write_all(&self.answer(head, body)).await.ok()?;
            stream.flush().await.ok()?;
        }
    }

    fn answer(&self, head: String, mut body: Vec<u8>) -> Vec<u8> {
        let mut words = head.split(' ');
        let (method, target) = (words.next().unwrap().to_string(), words.next().unwrap());
        let path = target.split('?').next().unwrap().to_string();
        let mut objects = self.objects.lock().unwrap();
        let current = objects.get(&path).map(|stored| etag(stored));
        let found = current.as_ref().map(|etag| format!("ETag: {etag}\r\n"));
        let (status, fields, sent) = match (method.as_str(), found) {
            ("PUT", _) => {
                let mut puts = self.puts.lock().unwrap();
                if path.contains("damaged") && puts.iter().all(|put| put.path != path) {
                    body[0] ^= 1;
                }
                let digest = BASE64_STANDARD.encode(Md5::digest(&body));
                let was_refused = header(&head, "content-md5").is_some_and(|sent| sent != digest);
                let is_unmet = match header(&head, "if-match") {
                    Some(wanted) => current.as_deref() != Some(wanted),
                    None => header(&head, "if-none-match").is_some() && current.is_some(),
                };
                let is_first = puts.iter().all(|put| put.path != path);
                if path.contains("garbled") || path.contains("mended") && is_first {
                    body[0] ^= 1;
                }
                let etag = match path.contains("in-parts") {
                    true => "ETag: \"0123456789abcdef0123456789abcdef-2\"\r\n".to_string(),
                    false => format!("ETag: {}\r\n", etag(&body)),
                };
                let put = Put {
                    path: path.clone(),
                    head,
                    was_refused,
                };
                puts.push(put);
                if was_refused {
                    let error = b"<Error><Code>BadDigest</Code></Error>".to_vec();
                    ("400 Bad Request", String::new(), error)
                } else if is_unmet {
                    ("412 Precondition Failed", String::new(), Vec::new())
                } else {
                    objects.insert(path, body);
                    ("200 OK", etag, Vec::new())
                }
            }
            ("POST", _) => {
                let mut batches = self.batches.lock().unwrap();
                let mut asked = String::from_utf8(body).unwrap();
                if asked.contains("damaged") && batches.is_empty() {
                    // Another key, which nobody wanted to delete.
                    asked = asked.replace("damaged", "changed");
                }
                let digest = BASE64_STANDARD.encode(Md5::digest(&asked));
                let was_refused = header(&head, "content-md5").is_some_and(|sent| sent != digest);
                batches.push((head, was_refused));
                if was_refused {
                    let error = b"<Error><Code>BadDigest</Code></Error>".to_vec();
                    ("400 Bad Request", String::new(), error)
                } else {
                    let keys = asked.split("<Key>").skip(1).map(|rest| rest.split('<').next().unwrap());
                    let deleted: String = keys
                        .inspect(|key| drop(objects.remove(&format!("/b/{key}"))))
                        .map(|key| format!("<Deleted><Key>{key}</Key></Deleted>"))
                        .collect();
                    let result = format!("<DeleteResult>{deleted}</DeleteResult>");
                    ("200 OK", String::new(), result.into_bytes())
                }
            }
            ("DELETE", _) => {
                objects.remove(&path);
                return b"HTTP/1.1 204 No Content\r\n\r\n".to_vec();
            }
            (_, Some(etag)) => {
                let mut sent = objects[&path].clone();
                let mut fields = etag;
                if method == "GET" {
                    let mut gets = self.gets.lock().unwrap();
                    if path.contains("rotten") || path.contains("spoilt") && !gets.contains(&path) {
                        *sent.last_mut().unwrap() ^= 1;
                    }
                    gets.push(path.clone());
                    // Healthy ones, whose etag isn't the MD5 of what is sent.
                    let other = "0123456789abcdef0123456789abcdef";
                    fields = match path.as_str() {
                        "/b/in-parts" => format!("ETag: \"{other}-2\"\r\n"),
                        "/b/weak" => format!("ETag: W/\"{other}\"\r\n"),
                        "/b/opaque" => "ETag: \"some-version\"\r\n".to_string(),
                        "/b/encoded" => format!("ETag: \"{other}\"\r\nContent-Encoding: gzip\r\n"),
                        "/b/own-key" => {
                            format!("ETag: \"{other}\"\r\nx-amz-server-side-encryption-customer-algorithm: AES256\r\n")
                        }
                        _ => fields,
                    };
                }
                ("200 OK", fields, sent)
            }
            (_, None) => ("404 Not Found", String::new(), Vec::new()),
        };
        let answer = format!("HTTP/1.1 {status}\r\n{fields}Content-Length: {}\r\n\r\n", sent.len());
        let sent = if method == "HEAD" { &[][..] } else { &sent };
        [answer.as_bytes(), sent].concat()
    }

    /// The uploads that weren't for the driver's own checks, all of which have to have the one checksum that R2
    /// documents for them. It has been seen to turn down a second one.
    fn uploads(&self) -> Vec<(String, bool)> {
        let puts = self.puts.lock().unwrap();
        let ours = puts.iter().filter(|put| !put.path.starts_with(PROBES));
        ours.map(|put| {
            assert_only_md5(&put.head);
            (put.path.clone(), put.was_refused)
        })
        .collect()
    }
}

/// Runs `client` in a process of its own against a stub, which is returned. `None` in that process.
#[track_caller]
fn against_a_stub(test: &str, client: impl AsyncFnOnce(Arc<dyn Backend>)) -> Option<Arc<R2>> {
    let runtime = Runtime::new().unwrap();
    if std::env::var_os(IS_CLIENT).is_some() {
        let params = R2Params::new("b", "account", "AKIDEXAMPLE", "secret".to_string().into());
        runtime.block_on(client(build_backend(&BackendConfig::R2(params)).unwrap()));
        return None;
    }
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/r2_stub");
    let certificate = fixtures.join("certificate.pem");
    let chain = vec![CertificateDer::from_pem_file(&certificate).unwrap()];
    let key = PrivatePkcs8KeyDer::from(std::fs::read(fixtures.join("key.der")).unwrap());
    let tls = ServerConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(chain, key.into())
        .unwrap();
    let tls = TlsAcceptor::from(Arc::new(tls));
    let listener = runtime.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let proxy = format!("http://{}", listener.local_addr().unwrap());
    let r2 = Arc::new(R2::default());
    let serving = Arc::clone(&r2);
    runtime.spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(Arc::clone(&serving).serve(socket, tls.clone()));
        }
    });
    let ran = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(IS_CLIENT, "1")
        .env("HTTPS_PROXY", &proxy)
        .env("https_proxy", &proxy)
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .env("SSL_CERT_FILE", &certificate)
        .env_remove("SSL_CERT_DIR")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&ran.stdout);
    let complained = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success() && said.contains("1 passed"), "{said}{complained}");
    Some(r2)
}

/// Large enough for its digest to be made away from the runtime's own threads.
fn large() -> Vec<u8> {
    (0..3_000_001u32).map(|at| (at / 251) as u8).collect()
}

#[test]
fn an_upload_has_the_md5_of_its_body() {
    let r2 = against_a_stub("an_upload_has_the_md5_of_its_body", async |r2| {
        assert_eq!(r2.put_cas("small", b"one".to_vec(), None).await.unwrap(), Cas::Ok);
        let etag = r2.get("small").await.unwrap().1;
        let replaced = r2.put_cas("small", b"two".to_vec(), etag.as_deref()).await;
        assert_eq!(replaced.unwrap(), Cas::Ok);
        assert_eq!(r2.get("small").await.unwrap().0, b"two");
        assert_eq!(r2.put_cas("empty", Vec::new(), None).await.unwrap(), Cas::Ok);
        assert_eq!(r2.put_cas("large", large(), None).await.unwrap(), Cas::Ok);
        assert!(r2.get("large").await.unwrap().0 == large());
    });
    let Some(r2) = r2 else { return };
    let expected = ["/b/small", "/b/small", "/b/empty", "/b/large"].map(|path| (path.to_string(), false));
    assert_eq!(r2.uploads(), expected);
}

/// It is what happened to the request on its way, so another one can do better.
#[test]
fn an_upload_damaged_on_its_way_is_not_stored_and_is_sent_again() {
    let r2 = against_a_stub(
        "an_upload_damaged_on_its_way_is_not_stored_and_is_sent_again",
        async |r2| {
            let r2 = RetryBackend::new(r2, 2, Duration::from_millis(1));
            assert_eq!(r2.put_cas("damaged", b"value".to_vec(), None).await.unwrap(), Cas::Ok);
            assert_eq!(r2.get("damaged").await.unwrap().0, b"value");
        },
    );
    let Some(r2) = r2 else { return };
    let path = "/b/damaged".to_string();
    assert_eq!(r2.uploads(), [(path.clone(), true), (path, false)]);
}

/// The SDK insists on a checksum for it, a CRC32 of its own that R2 doesn't document.
#[test]
fn a_batch_delete_has_the_md5_of_its_body_and_is_sent_again_if_damaged() {
    let r2 = against_a_stub(
        "a_batch_delete_has_the_md5_of_its_body_and_is_sent_again_if_damaged",
        async |r2| {
            let r2 = RetryBackend::new(r2, 2, Duration::from_millis(1));
            // Not in the names that make the stub damage an upload.
            for key in ["one", "two", "changed-3"] {
                assert_eq!(r2.put_cas(key, b"value".to_vec(), None).await.unwrap(), Cas::Ok);
            }
            let keys = ["one", "two", "damaged-3"].map(str::to_string);
            let deleted = r2.delete_many(&keys).await.unwrap();
            assert_eq!((deleted.attempted, deleted.confirmed), (3, 3));
            assert_eq!(r2.get("one").await.unwrap().1, None);
            // What the damaged request named.
            assert_eq!(r2.get("changed-3").await.unwrap().0, b"value");
        },
    );
    let Some(r2) = r2 else { return };
    let batches = r2.batches.lock().unwrap();
    batches.iter().for_each(|(head, _)| assert_only_md5(head));
    let refused: Vec<bool> = batches.iter().map(|(_, refused)| *refused).collect();
    assert_eq!(refused, [true, false]);
}

#[cfg(feature = "streaming")]
#[test]
fn a_streamed_upload_has_the_md5_of_the_file() {
    let r2 = against_a_stub("a_streamed_upload_has_the_md5_of_the_file", async |r2| {
        let r2 = RetryBackend::new(r2, 2, Duration::from_millis(1));
        let dir = tempfile::tempdir().unwrap();
        for (key, body) in [("file", large()), ("damaged-file", large()), ("empty-file", Vec::new())] {
            let source = dir.path().join(key);
            std::fs::write(&source, &body).unwrap();
            r2.put_stream(key, &source).await.unwrap();
            assert!(r2.get(key).await.unwrap().0 == body, "{key}");
        }
    });
    let Some(r2) = r2 else { return };
    let expected = [
        ("/b/file", false),
        ("/b/damaged-file", true),
        ("/b/damaged-file", false),
        ("/b/empty-file", false),
    ];
    assert_eq!(
        r2.uploads(),
        expected.map(|(path, refused)| (path.to_string(), refused))
    );
}

/// The store says that all went well, and its etag that it has something else.
#[test]
fn an_upload_that_the_store_did_not_keep_is_sent_once_more_or_an_error() {
    let r2 = against_a_stub(
        "an_upload_that_the_store_did_not_keep_is_sent_once_more_or_an_error",
        async |r2| {
            let r2 = RetryBackend::new(r2, 2, Duration::from_millis(1));
            let error = r2.put_cas("garbled", b"value".to_vec(), None).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
            assert!(!s3db::backend::is_permanent(&error), "{error:#}");
            assert_eq!(r2.put_cas("mended", b"value".to_vec(), None).await.unwrap(), Cas::Ok);
            assert_eq!(r2.get("mended").await.unwrap().0, b"value");
            // Its ETag is no MD5, and says nothing.
            assert_eq!(r2.put_cas("in-parts", b"value".to_vec(), None).await.unwrap(), Cas::Ok);
        },
    );
    let Some(r2) = r2 else { return };
    let expected = ["/b/garbled", "/b/garbled", "/b/mended", "/b/mended", "/b/in-parts"];
    assert_eq!(r2.uploads(), expected.map(|path| (path.to_string(), false)));
}

/// It is as long as the file, so nothing else tells.
#[cfg(feature = "streaming")]
#[test]
fn a_streamed_upload_that_the_store_did_not_keep_is_sent_once_more_or_an_error() {
    let r2 = against_a_stub(
        "a_streamed_upload_that_the_store_did_not_keep_is_sent_once_more_or_an_error",
        async |r2| {
            let source = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(source.path(), b"value").unwrap();
            let error = r2.put_stream("garbled", source.path()).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
            assert!(!s3db::backend::is_permanent(&error), "{error:#}");
            r2.put_stream("mended", source.path()).await.unwrap();
            assert_eq!(r2.get("mended").await.unwrap().0, b"value");
            // Its ETag is no MD5, and says nothing.
            r2.put_stream("in-parts", source.path()).await.unwrap();
        },
    );
    let Some(r2) = r2 else { return };
    let expected = ["/b/garbled", "/b/garbled", "/b/mended", "/b/mended", "/b/in-parts"];
    assert_eq!(r2.uploads(), expected.map(|path| (path.to_string(), false)));
}

/// How many times each path was downloaded.
#[track_caller]
fn assert_downloads(r2: &R2, expected: &[(&str, usize)]) {
    let gets = r2.gets.lock().unwrap();
    for (path, times) in expected {
        assert_eq!(gets.iter().filter(|got| got == path).count(), *times, "{path}");
    }
}

#[test]
fn a_download_damaged_on_its_way_is_not_returned_and_is_repeated() {
    let r2 = against_a_stub(
        "a_download_damaged_on_its_way_is_not_returned_and_is_repeated",
        async |bare| {
            let r2 = RetryBackend::new(bare.clone(), 2, Duration::from_millis(1));
            for (key, body) in [("spoilt", b"value".to_vec()), ("spoilt-large", large())] {
                assert_eq!(r2.put_cas(key, body.clone(), None).await.unwrap(), Cas::Ok);
                assert!(r2.get(key).await.unwrap().0 == body, "{key}");
            }
            assert_eq!(r2.put_cas("rotten", b"value".to_vec(), None).await.unwrap(), Cas::Ok);
            let error = bare.get("rotten").await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
            assert!(!s3db::backend::is_permanent(&error), "{error:#}");
        },
    );
    let Some(r2) = r2 else { return };
    assert_downloads(&r2, &[("/b/spoilt", 2), ("/b/spoilt-large", 2), ("/b/rotten", 1)]);
}

const NO_MD5: [&str; 5] = ["in-parts", "weak", "opaque", "encoded", "own-key"];

#[test]
fn an_object_whose_etag_is_no_md5_of_it_is_read() {
    let r2 = against_a_stub("an_object_whose_etag_is_no_md5_of_it_is_read", async |r2| {
        for key in NO_MD5 {
            assert_eq!(r2.put_cas(key, b"value".to_vec(), None).await.unwrap(), Cas::Ok);
            assert_eq!(r2.get(key).await.unwrap().0, b"value", "{key}");
            #[cfg(feature = "streaming")]
            {
                let mut passed_on = Vec::new();
                r2.get_stream_to(key, &mut passed_on).await.unwrap();
                assert_eq!(passed_on, b"value", "{key}");
            }
        }
        assert_eq!(r2.put_cas("empty", Vec::new(), None).await.unwrap(), Cas::Ok);
        assert!(r2.get("empty").await.unwrap().1.is_some());
    });
    let Some(r2) = r2 else { return };
    assert_downloads(&r2, &[("/b/empty", 1)]);
}

#[cfg(feature = "streaming")]
#[test]
fn a_streamed_download_damaged_on_its_way_is_repeated_if_it_can_be() {
    let r2 = against_a_stub(
        "a_streamed_download_damaged_on_its_way_is_repeated_if_it_can_be",
        async |r2| {
            let dir = tempfile::tempdir().unwrap();
            let dest = dir.path().join("dest");
            for key in ["spoilt-file", "rotten-file", "spoilt-writer", "spoilt-device"] {
                assert_eq!(r2.put_cas(key, large(), None).await.unwrap(), Cas::Ok);
            }
            r2.get_stream("spoilt-file", &dest).await.unwrap();
            assert!(std::fs::read(&dest).unwrap() == large());

            std::fs::write(&dest, "old").unwrap();
            let error = r2.get_stream("rotten-file", &dest).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
            assert_eq!(std::fs::read(&dest).unwrap(), b"old");

            // What these got can't be taken back.
            let mut passed_on = Vec::new();
            let error = r2.get_stream_to("spoilt-writer", &mut passed_on).await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
            let error = r2
                .get_stream("spoilt-device", Path::new("/dev/null"))
                .await
                .unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
        },
    );
    let Some(r2) = r2 else { return };
    let expected = [
        ("/b/spoilt-file", 2),
        ("/b/rotten-file", 4),
        ("/b/spoilt-writer", 1),
        ("/b/spoilt-device", 1),
    ];
    assert_downloads(&r2, &expected);
}
