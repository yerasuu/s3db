//! Rebalancing where the store can't delete conditionally, which moving an entry takes.

use crate::faulty::{Fault, Faulty, Op, Unconditional};
use s3db::{Backend, Cipher, ErrorKind, NoopMetrics, Segment, ShardedIndex, list_all_keys};

const NAMES: [&str; 8] = ["a", "b", "c", "d", "e", "f", "g", "h"];
const EPOCH: &str = "idx/name/.shard-epoch.json";

fn index() -> ShardedIndex {
    ShardedIndex::new("idx", "name", Segment::Raw)
}

async fn claim_all(backend: &dyn Backend, cipher: &Cipher) {
    for name in NAMES {
        assert!(index().claim_once(backend, cipher, name, &1u32).await.unwrap());
    }
}

async fn is_rebalancing(backend: &dyn Backend) -> bool {
    backend.get(EPOCH).await.unwrap().1.is_some()
}

/// It could never be completed, and every claim and miss would look in both layouts
/// from then on.
#[tokio::test]
async fn a_rebalance_does_not_start_without_conditional_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let (inner, cipher) = Faulty::new(dir.path());
    let backend = Unconditional(inner);
    claim_all(&backend, &cipher).await;
    let before = list_all_keys(&backend, "").await.unwrap();

    let idx = index();
    let begun = idx.begin_rebalance(&backend, &cipher).await;
    let triggered = idx.maybe_rebalance(&backend, &cipher, &NoopMetrics, 1).await;
    for error in [begun.unwrap_err(), triggered.unwrap_err()] {
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        assert!(
            format!("{error:#}").contains("idx/name can't be rebalanced"),
            "{error:#}"
        );
    }
    assert!(!idx.maybe_rebalance(&backend, &cipher, &NoopMetrics, 100).await.unwrap());

    assert_eq!(list_all_keys(&backend, "").await.unwrap(), before);
    assert!(!idx.claim_once(&backend, &cipher, "b", &2u32).await.unwrap());
}

/// It read the claim and then deleted it with no condition, whoever had it by then.
#[tokio::test]
async fn a_claim_is_not_released_without_conditional_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let (inner, cipher) = Faulty::new(dir.path());
    let backend = Unconditional(inner);
    claim_all(&backend, &cipher).await;
    let before = list_all_keys(&backend, "").await.unwrap();

    let refused = index().release(&backend, &cipher, "a").await.unwrap_err();

    assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
    assert_eq!(list_all_keys(&backend, "").await.unwrap(), before);
}

/// Not being able to ask isn't an answer: nothing starts, and the next call can.
#[tokio::test]
async fn a_rebalance_starts_once_the_store_answers() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = backend.as_ref();
    claim_all(backend, &cipher).await;

    backend.next(Op::DeleteCas, "idx/name/*", Fault::Fail);
    let error = index().begin_rebalance(backend, &cipher).await.unwrap_err();
    assert_ne!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(!is_rebalancing(backend).await);

    index().begin_rebalance(backend, &cipher).await.unwrap();
    assert!(is_rebalancing(backend).await);
    index().complete_rebalance(backend, &cipher).await.unwrap();
    for name in NAMES {
        let (held, _) = index().resolve::<u32>(backend, &cipher, name).await.unwrap();
        assert_eq!(held, Some(1), "{name}");
    }
    assert_eq!(
        list_all_keys(backend, "idx/name/").await.unwrap().len(),
        NAMES.len() + 1
    );
}
