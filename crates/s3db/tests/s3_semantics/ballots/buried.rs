//! Keys with so many claims of calls that came to nothing that the first page of a listing has no room for their value.

use super::deaths::{KEY, cut, each, is_sound, nth};
use super::*;

const OLD: &[u8] = b"old";
const NEW: &[u8] = b"new";
const PAGE: usize = 10;
/// Of the claims of dead processes: more than two pages.
const ABANDONED: u64 = 25;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Call {
    Get,
    Range,
    List,
    Replace,
    Create,
    DeleteCas,
    Delete,
    DeleteMany,
}

impl Call {
    const ALL: [Call; 8] = [
        Call::Get,
        Call::Range,
        Call::List,
        Call::Replace,
        Call::Create,
        Call::DeleteCas,
        Call::Delete,
        Call::DeleteMany,
    ];

    /// What there is after it, with `before` before it.
    fn after(self, before: Option<&'static [u8]>) -> Option<&'static [u8]> {
        match (self, before) {
            (Call::Get | Call::Range | Call::List, _) => before,
            (Call::Replace, Some(_)) | (Call::Create, None) => Some(NEW),
            (Call::Replace | Call::Create, _) => before,
            (Call::DeleteCas | Call::Delete | Call::DeleteMany, _) => None,
        }
    }

    /// Checks what it gives, if it gives anything.
    async fn run(self, backend: &dyn Backend, before: Option<&[u8]>) -> anyhow::Result<()> {
        let old = md5_of(OLD);
        let written = |is_met: bool| if is_met { Cas::Ok } else { Cas::Conflict };
        match self {
            Call::Get => assert_eq!(backend.get(KEY).await?.1.map(|_| OLD), before),
            Call::Range => match backend.get_range(KEY, 0, 3).await {
                Ok(bytes) => assert_eq!(Some(&bytes[..]), before),
                Err(error) if ErrorKind::of(&error) == ErrorKind::NotFound => assert_eq!(before, None),
                Err(error) => return Err(error),
            },
            Call::List => {
                let expected = before.map(|_| (KEY.to_string(), 3));
                assert_eq!(backend.list_prefix("").await?, Vec::from_iter(expected));
            }
            Call::Replace => {
                let put = backend.put_cas(KEY, NEW.to_vec(), Some(&old)).await?;
                assert_eq!(put, written(before.is_some()));
            }
            Call::Create => {
                let put = backend.put_cas(KEY, NEW.to_vec(), None).await?;
                assert_eq!(put, written(before.is_none()));
            }
            Call::DeleteCas => assert_eq!(backend.delete_cas(KEY, &old).await?, written(before.is_some())),
            Call::Delete => backend.delete(KEY).await?.ensure_complete()?,
            Call::DeleteMany => backend.delete_many(&[KEY.to_string()]).await?.ensure_complete()?,
        }
        Ok(())
    }
}

/// `before` under the first ballot, and above it the claims.
async fn buried(before: Option<&[u8]>) -> (Served, Arc<dyn Backend>) {
    let fake = start().await;
    fake.page.store(PAGE, Ordering::Relaxed);
    fake.store(MARK, MARKED);
    let first = ballot(1, 1);
    if let Some(body) = before {
        fake.store(&name(KEY, &first, ".p-"), b"");
        fake.store(&name(KEY, &first, &value_of(1, body)), body);
    }
    for counter in 2..2 + ABANDONED {
        fake.store(&name(KEY, &ballot(counter, 1), ".p-"), b"");
    }
    let s3 = ready(&fake).await;
    (fake, s3)
}

#[tokio::test]
async fn any_call_finds_the_value_and_takes_the_claims_away() {
    for before in [Some(OLD), None] {
        for call in Call::ALL {
            let (fake, s3) = buried(before).await;
            call.run(&*s3, before).await.unwrap();
            let after = call.after(before);
            let left = ballots(&fake);
            assert_eq!(
                left.len(),
                2 * usize::from(after.is_some()),
                "{call:?} {before:?}: {left:?}"
            );
            assert_eq!(read(&*connect(&fake), KEY).await.as_deref(), after, "{call:?}");
        }
    }
}

/// The last page that has claims ends between the value and its claim.
#[tokio::test]
async fn a_value_is_found_wherever_the_page_ends() {
    for page in 2..=30 {
        let (fake, s3) = buried(Some(OLD)).await;
        fake.page.store(page, Ordering::Relaxed);
        assert_eq!(read(&*s3, KEY).await.as_deref(), Some(OLD), "{page}");
        assert_eq!(read(&*s3, KEY).await.as_deref(), Some(OLD), "{page}");
    }
}

#[tokio::test]
async fn a_process_may_die_at_any_request_while_it_looks_for_the_value() {
    let mut cases = Vec::new();
    let of_a_value = [Call::Get, Call::List, Call::Replace, Call::Create, Call::Delete];
    for (before, calls) in [(Some(OLD), &of_a_value[..]), (None, &[Call::Get, Call::Create][..])] {
        for &call in calls {
            let (fake, s3) = buried(before).await;
            call.run(&*s3, before).await.unwrap();
            for at in 0..fake.count("") {
                cases.extend([(before, call, at, false), (before, call, at, true)]);
            }
        }
    }
    each(cases, |(before, call, at, lands)| async move {
        let case = format!("{call:?} of {before:?}, request {at}, lands: {lands}");
        let allowed = [before, call.after(before)];

        let (fake, s3) = buried(before).await;
        let (hold, mut held) = unruly_store::hold();
        nth(&fake, at, Mishap::Hold(hold));
        let dying = tokio::spawn(async move { call.run(&*s3, before).await });
        held.arrived().await;
        dying.abort();
        assert!(dying.await.unwrap_err().is_cancelled());
        let late = async {
            if lands {
                held.release().await;
            }
        };
        is_sound(&fake, &case, &allowed, late).await;

        // Or only one answer is missing.
        let (fake, s3) = buried(before).await;
        nth(&fake, at, cut(lands));
        call.run(&retrying(s3), before).await.unwrap();
        is_sound(&fake, &case, &allowed[1..], async {}).await;
    })
    .await;
}

/// Somebody replaces the value while another one goes over the pages.
#[tokio::test]
async fn a_value_replaced_between_two_pages_is_not_written_back() {
    // The listing, the claim and the listing that shows it come before the second page.
    for at in 0..=6 {
        let (fake, s3) = buried(Some(OLD)).await;
        let (hold, mut held) = unruly_store::hold();
        nth(&fake, at, Mishap::Hold(hold));
        let reader = tokio::spawn(async move { s3.get(KEY).await.unwrap().0 });
        held.arrived().await;
        let other = connect(&fake);
        let put = other.put_cas(KEY, NEW.to_vec(), Some(&md5_of(OLD))).await.unwrap();
        assert_eq!(put, Cas::Ok, "{at}");
        held.release().await;
        let found = reader.await.unwrap();
        assert!([OLD, NEW].contains(&&found[..]), "{at}: {found:?}");
        assert_eq!(read(&*connect(&fake), KEY).await.as_deref(), Some(NEW), "{at}");
    }
}

/// It can't put the value where others find it, nor say what it is.
#[tokio::test]
async fn a_reader_that_can_not_write_says_that_it_does_not_know() {
    let (fake, s3) = buried(Some(OLD)).await;
    fake.next(&format!("PUT {ROOT}*"), Mishap::Answer(403, "AccessDenied"));
    let before = fake.snapshot();
    let error = s3.get(KEY).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(fake.snapshot() == before);
}

/// A store may say that there is more and give nothing of it.
#[tokio::test]
async fn a_page_with_nothing_is_not_taken_for_an_absent_key() {
    let fake = start_as(Endpoint::EmptyFirstPage).await;
    fake.store(MARK, MARKED);
    fake.store(&name(KEY, &ballot(1, 1), ".p-"), b"");
    fake.store(&name(KEY, &ballot(1, 1), &value_of(1, OLD)), OLD);
    let before = fake.snapshot();
    let error = connect(&fake).get(KEY).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(fake.snapshot() == before);
}
