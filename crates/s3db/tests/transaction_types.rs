//! Values whose JSON form isn't what a typed read of the key expects, through
//! every way a transaction has of writing them.

use s3db::txn::{self, TxnOp};
use s3db::{
    Backend, Cas, Cipher, Collection, LocalBackend, LocalEngine, LocalParams, UpdateOp, list_all_keys, put_json,
    recover_stale_updates, run_update,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::Path;
use std::time::Duration;

const PEERS: Collection = Collection::new("peers");

/// Text for people and raw bytes otherwise, like `Uuid`.
#[derive(Debug, Clone, PartialEq, Default)]
struct Id([u8; 4]);

impl Serialize for Id {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            serializer.serialize_str(&u32::from_be_bytes(self.0).to_string())
        } else {
            serializer.serialize_bytes(&self.0)
        }
    }
}

impl<'de> Deserialize<'de> for Id {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        if deserializer.is_human_readable() {
            let text = String::deserialize(deserializer)?;
            return text.parse().map(|n: u32| Id(n.to_be_bytes())).map_err(D::Error::custom);
        }
        let bytes = serde_bytes::ByteBuf::deserialize(deserializer)?;
        bytes.as_slice().try_into().map(Id).map_err(D::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Peer {
    id: Id,
    address: IpAddr,
    previous: Option<IpAddr>,
    ports: BTreeMap<u16, String>,
}

impl Default for Peer {
    fn default() -> Self {
        peer(0)
    }
}

fn peer(n: u8) -> Peer {
    Peer {
        id: Id([n; 4]),
        address: Ipv4Addr::new(10, 0, 0, n).into(),
        previous: Some(Ipv6Addr::LOCALHOST.into()),
        ports: BTreeMap::from([(80, "http".to_string())]),
    }
}

/// `Redb` commits a batch natively; `Files` takes the record-and-sweep path S3
/// does.
#[allow(deprecated)]
const ENGINES: [LocalEngine; 2] = [LocalEngine::Redb, LocalEngine::Files];

fn open(root: &Path, engine: LocalEngine) -> (LocalBackend, Cipher) {
    let backend = LocalBackend::new(&LocalParams::new(root.to_string_lossy().into_owned(), engine));
    (backend, Cipher::from_key(&[7; 32], s3db::CipherAlgorithm::default()))
}

fn key(name: &str) -> String {
    PEERS.key(name).unwrap()
}

async fn read(backend: &dyn Backend, cipher: &Cipher, name: &str) -> (Peer, String) {
    let (peer, etag) = PEERS.get(backend, cipher, name).await.unwrap();
    (peer.unwrap(), etag.unwrap())
}

#[tokio::test]
async fn a_batch_stores_what_a_put_would() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = open(dir.path(), engine);
        let ops = vec![TxnOp::create(key("a"), &peer(1)).unwrap()];
        assert_eq!(txn::run(&backend, &cipher, ops).await.unwrap(), Cas::Ok);
        assert_eq!(read(&backend, &cipher, "a").await.0, peer(1));
    }
}

#[tokio::test]
async fn an_update_stores_what_a_put_would() {
    for engine in ENGINES {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = open(dir.path(), engine);
        assert_eq!(
            PEERS.put(&backend, &cipher, "a", &peer(1), None).await.unwrap(),
            Cas::Ok
        );
        let (_, etag) = read(&backend, &cipher, "a").await;
        let ops = vec![
            UpdateOp::update(key("a"), &peer(2), &etag).unwrap(),
            UpdateOp::create(key("b"), &peer(3)).unwrap(),
        ];
        assert!(run_update(&backend, &cipher, ops).await.unwrap().is_committed());
        assert_eq!(read(&backend, &cipher, "a").await.0, peer(2));
        assert_eq!(read(&backend, &cipher, "b").await.0, peer(3));
    }
}

/// JSON turns it into a null, and a null decodes back from it.
#[tokio::test]
async fn a_float_that_json_lacks_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = open(dir.path(), LocalEngine::Redb);
    let ops = vec![TxnOp::create("reading".into(), &f64::NAN).unwrap()];
    assert_eq!(txn::run(&backend, &cipher, ops).await.unwrap(), Cas::Ok);
    let (stored, _) = s3db::get_json::<f64>(&backend, "reading", &cipher).await.unwrap();
    assert!(stored.is_nan());
}

#[tokio::test]
async fn an_op_edited_after_it_was_built_writes_the_edit() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = open(dir.path(), LocalEngine::Redb);
    let mut op = TxnOp::create("a".into(), &Some(IpAddr::from([10, 0, 0, 1]))).unwrap();
    op.value = "edited".into();
    assert_eq!(txn::run(&backend, &cipher, vec![op]).await.unwrap(), Cas::Ok);
    let (stored, _) = s3db::get_json::<String>(&backend, "a", &cipher).await.unwrap();
    assert_eq!(stored, "edited");
}

/// An op may be queued as JSON by whoever builds it before it is run.
#[tokio::test]
async fn an_op_keeps_its_type_through_serialization() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = open(dir.path(), LocalEngine::Redb);
    let queued = serde_json::to_string(&UpdateOp::create(key("a"), &peer(1)).unwrap()).unwrap();
    let ops = vec![serde_json::from_str(&queued).unwrap()];
    assert!(run_update(&backend, &cipher, ops).await.unwrap().is_committed());
    assert_eq!(read(&backend, &cipher, "a").await.0, peer(1));
}

const LOCKS: &str = ".conf/txn-update/.locks/";

/// `run_update`'s record as v0.6.3 stores it.
#[derive(Serialize)]
struct OldRecord {
    txn_id: String,
    status: &'static str,
    started_at_ms: u64,
    ops: Vec<OldOp>,
}

#[derive(Serialize)]
struct OldOp {
    key: String,
    value: serde_json::Value,
    expected_etag: Option<String>,
}

#[derive(Serialize)]
struct Lock {
    txn_id: String,
    acquired_at_ms: u64,
}

/// Leaves behind what a process that died right after committing a write of 5 to
/// `a` does.
async fn commit_unapplied(backend: &dyn Backend, cipher: &Cipher) {
    use base64::Engine;
    let record = OldRecord {
        txn_id: "old".into(),
        status: "Committed",
        started_at_ms: 1,
        ops: vec![OldOp {
            key: "a".into(),
            value: 5.into(),
            expected_etag: None,
        }],
    };
    let lock = Lock {
        txn_id: "old".into(),
        acquired_at_ms: 1,
    };
    let lock_name = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("a");
    assert_eq!(
        put_json(backend, ".conf/txn-update/old.json", &record, None, cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    assert_eq!(
        put_json(backend, &format!("{LOCKS}{lock_name}.json"), &lock, None, cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
}

async fn assert_recovered(backend: &dyn Backend, cipher: &Cipher) {
    let recovered = recover_stale_updates(backend, cipher, Duration::ZERO).await.unwrap();
    assert_eq!(recovered.recovered, 1);
    assert_eq!(s3db::get_json::<u32>(backend, "a", cipher).await.unwrap().0, 5);
    assert_eq!(recovered.kept_copies, list_all_keys(backend, ".conf/").await.unwrap());
}

#[tokio::test]
#[allow(deprecated)]
async fn a_record_without_the_new_field_is_still_finished() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = open(dir.path(), LocalEngine::Files);
    commit_unapplied(&backend, &cipher).await;
    assert_recovered(&backend, &cipher).await;
}

/// Comparing it with the value to write must not overflow the stack, which
/// aborts the process.
#[tokio::test]
#[allow(deprecated)]
async fn a_record_is_finished_over_a_value_nested_too_deeply() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = open(dir.path(), LocalEngine::Files);
    let mut plain = vec![0x91; 1000];
    plain.push(0xc0);
    let sealed = cipher.seal("a", &plain, s3db::cipher::CompressionStrategy::None);
    assert_eq!(backend.put_cas("a", sealed.unwrap(), None).await.unwrap(), Cas::Ok);
    commit_unapplied(&backend, &cipher).await;
    assert_recovered(&backend, &cipher).await;
    // The copy adds no level to it, or nothing would read that either.
    let copies = list_all_keys(&backend, ".conf/").await.unwrap();
    let (copy, _) = s3db::get_json::<serde_json::Value>(&backend, &copies[0], &cipher)
        .await
        .unwrap();
    assert_eq!(copy["raw"], serde_json::json!(plain));
}
