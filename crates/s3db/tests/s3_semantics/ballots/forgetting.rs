//! `forget_key`: once it is done, nothing that was sealed with the key can come to be a value any more, whoever had sent it.

use super::deaths::{KEY, each, nth};
use super::*;
use s3db::{Cipher, get_json, put_json};

const OLD: u32 = 1;
const NEW: u32 = 2;

#[derive(Debug, Clone, Copy)]
enum Change {
    Create,
    Replace,
    /// Over the claim of somebody else that came to nothing.
    ReplaceClaimed,
}

struct Prepared {
    fake: Arc<Fake>,
    /// Of a process that hasn't heard of the rotation.
    old_cipher: Cipher,
    ring: KeyRing,
    old_id: String,
    before: Option<u32>,
}

/// A bucket whose key was replaced, and nothing in it needs the old one.
async fn rotated(change: Change) -> Prepared {
    let fake = start().await;
    let s3 = ready(&fake).await;
    let mut ring = get_or_create_keyring(&*s3, "p1", &HashMap::new()).await.unwrap();
    let old_cipher = ring.cipher().unwrap();
    let old_id = ring.active_key_id().to_string();
    rotate(&*s3, &mut ring, "p2").await.unwrap();
    let before = (!matches!(change, Change::Create)).then_some(OLD);
    if let Some(before) = before {
        let put = put_json(&*s3, KEY, &before, None, &ring.cipher().unwrap()).await;
        assert_eq!(put.unwrap(), Cas::Ok);
    }
    if matches!(change, Change::ReplaceClaimed) {
        fake.store(&name(KEY, &ballot(9, 9), ".p-"), b"");
    }
    fake.seen.lock().unwrap().clear();
    Prepared {
        fake,
        old_cipher,
        ring,
        old_id,
        before,
    }
}

async fn change(s3: &dyn Backend, prepared: (Cipher, Option<String>)) -> anyhow::Result<Cas> {
    let (cipher, etag) = prepared;
    put_json(s3, KEY, &NEW, etag.as_deref(), &cipher).await
}

/// The etag of what there is, and another process that is to write over it.
async fn writer(prepared: &Prepared) -> (Arc<dyn Backend>, Option<String>) {
    let s3 = ready(&prepared.fake).await;
    let etag = s3.get(KEY).await.unwrap().1;
    prepared.fake.seen.lock().unwrap().clear();
    (s3, etag)
}

#[tokio::test]
async fn what_a_dead_process_had_sent_does_not_come_back_sealed_with_the_old_key() {
    let mut cases = Vec::new();
    for kind in [Change::Create, Change::Replace, Change::ReplaceClaimed] {
        let prepared = rotated(kind).await;
        let (s3, etag) = writer(&prepared).await;
        let put = change(&*s3, (prepared.old_cipher.clone(), etag)).await;
        assert_eq!(put.unwrap(), Cas::Ok);
        cases.extend((0..prepared.fake.count("")).map(|at| (kind, at)));
    }
    each(cases, |(kind, at)| async move {
        let case = format!("{kind:?}, request {at}");
        let prepared = rotated(kind).await;
        let (s3, etag) = writer(&prepared).await;
        let Prepared {
            fake,
            old_cipher,
            ring,
            old_id,
            before,
        } = prepared;
        let (hold, mut held) = unruly_store::hold();
        nth(&fake, at, Mishap::Hold(hold));
        let dying = (Arc::clone(&s3), old_cipher.clone(), etag);
        let dying = tokio::spawn(async move { change(&*dying.0, (dying.1, dying.2)).await });
        held.arrived().await;
        dying.abort();
        assert!(dying.await.unwrap_err().is_cancelled());

        let other = connect(&fake);
        let ring_cipher = ring.cipher().unwrap();
        let (found, _) = get_json::<u32>(&*other, KEY, &ring_cipher).await.unwrap();
        let has_landed = found == NEW;
        let forgotten = forget_key(&*other, &ring, &old_id).await;
        if has_landed {
            // It is stored, and needs the key.
            assert_eq!(ErrorKind::of(&forgotten.unwrap_err()), ErrorKind::Conflict, "{case}");
            return;
        }
        forgotten.unwrap_or_else(|error| panic!("{case}: {error:#}"));
        held.release().await;
        let reader = connect(&fake);
        let (found, etag) = get_json::<u32>(&*reader, KEY, &ring_cipher).await.unwrap();
        assert_eq!(etag.map(|_| found), before, "{case}");
        // Nor does it come later, once the key has been written again or deleted.
        assert_eq!(reader.delete(KEY).await.unwrap().confirmed, 1, "{case}");
        assert_eq!(read(&*reader, KEY).await, None, "{case}");
        let usage = scan_key_usage(&*reader, &ring, &old_id, "").await.unwrap();
        assert!(usage.is_unused(), "{case}: {usage:?}");
    })
    .await;
}

/// Somebody who can't say what an object is can't say either that it doesn't need the key.
#[tokio::test]
async fn a_key_is_kept_if_what_is_on_its_way_can_not_be_stopped() {
    for damage in [true, false] {
        let Prepared { fake, ring, old_id, .. } = rotated(Change::Create).await;
        fake.store(&name("other", &ballot(1, 1), ".p-"), b"");
        let s3 = connect(&fake);
        if damage {
            fake.store(&format!("{ROOT}other!x"), b"");
        } else {
            fake.next(&format!("PUT {ROOT}*"), Mishap::Answer(403, "AccessDenied"));
        }
        let error = forget_key(&*s3, &ring, &old_id).await.unwrap_err();
        assert!(format!("{error:#}").contains("not forgetting"), "{error:#}");
        let (config, _) = connect(&fake).get(".conf/encryption.json").await.unwrap();
        assert!(String::from_utf8(config).unwrap().contains(&old_id), "{damage}");
    }
}
