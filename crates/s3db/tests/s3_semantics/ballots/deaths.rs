//! What is left by a process that dies, or by a request without an answer, at each request of each call.
//!
//! What a call was to do has to have been done by the time it says so, and not be done if it says that; if it can't
//! tell, either way, but the same for everybody from then on.

use super::*;
use std::future::Future;
use tokio::sync::Semaphore;

pub(super) const KEY: &str = "k";
const OLD: &[u8] = b"old";
const NEW: &[u8] = b"new";

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Change {
    Create,
    Replace,
    DeleteCas,
    Delete,
    #[cfg(feature = "streaming")]
    CreateFromFile,
    #[cfg(feature = "streaming")]
    ReplaceFromFile,
}

/// What a call said.
#[derive(Debug, PartialEq)]
pub(super) enum Said {
    Done,
    /// That nothing was written, nor will be.
    NotDone,
    Unknown,
}

impl Change {
    pub(super) const ALL: &[Change] = &[
        Change::Create,
        Change::Replace,
        Change::DeleteCas,
        Change::Delete,
        #[cfg(feature = "streaming")]
        Change::CreateFromFile,
        #[cfg(feature = "streaming")]
        Change::ReplaceFromFile,
    ];

    pub(super) fn before(self) -> Option<&'static [u8]> {
        match self {
            Change::Create => None,
            #[cfg(feature = "streaming")]
            Change::CreateFromFile => None,
            _ => Some(OLD),
        }
    }

    pub(super) fn after(self) -> Option<&'static [u8]> {
        (!matches!(self, Change::DeleteCas | Change::Delete)).then_some(NEW)
    }

    /// The first of its requests that stores the value where others see it. Before it there are two listings and a claim,
    /// and of a file also its upload, and what checks it.
    fn sends_value_at(self) -> usize {
        match self {
            #[cfg(feature = "streaming")]
            Change::CreateFromFile | Change::ReplaceFromFile => 5,
            _ => 3,
        }
    }

    pub(super) async fn run(self, backend: &dyn Backend) -> Said {
        let old = md5_of(OLD);
        let changed = match self {
            Change::Create => backend.put_cas(KEY, NEW.to_vec(), None).await,
            Change::Replace => backend.put_cas(KEY, NEW.to_vec(), Some(&old)).await,
            Change::DeleteCas => backend.delete_cas(KEY, &old).await,
            Change::Delete => match backend.delete(KEY).await.unwrap().confirmed {
                1 => Ok(Cas::Ok),
                _ => return Said::Unknown,
            },
            #[cfg(feature = "streaming")]
            Change::CreateFromFile | Change::ReplaceFromFile => {
                let source = tempfile::NamedTempFile::new().unwrap();
                std::fs::write(source.path(), NEW).unwrap();
                let stored = backend.put_stream(KEY, source.path()).await;
                stored.map(|()| Cas::Ok)
            }
        };
        match changed {
            Ok(Cas::Ok) => Said::Done,
            Ok(Cas::Conflict) => panic!("{self:?}: nobody else writes the key"),
            Err(error) => said_of(&error),
        }
    }
}

/// Whether the change that ended in `error` may have been carried out.
pub(super) fn said_by(error: &anyhow::Error) -> bool {
    let text = format!("{error:#}");
    let is_in_doubt = text.contains("couldn't tell whether");
    assert!(!is_in_doubt || ErrorKind::of(error) == ErrorKind::Unconfirmed, "{text}");
    is_in_doubt
}

fn said_of(error: &anyhow::Error) -> Said {
    match said_by(error) {
        true => Said::Unknown,
        false => Said::NotDone,
    }
}

/// A key with what `change` begins with, and somebody who can change it.
pub(super) async fn prepared(change: Change) -> (Served, Arc<dyn Backend>) {
    let fake = start().await;
    let s3 = ready(&fake).await;
    if let Some(old) = change.before() {
        create(&*s3, KEY, old).await;
        fake.seen.lock().unwrap().clear();
    }
    (fake, s3)
}

async fn requests_of(change: Change) -> usize {
    let (fake, s3) = prepared(change).await;
    assert_eq!(change.run(&*s3).await, Said::Done);
    fake.count("")
}

/// Each request of each change, with each of `kinds`.
pub(super) async fn every_request<K: Copy>(kinds: &[K]) -> Vec<(Change, usize, K)> {
    let mut cases = Vec::new();
    for &change in Change::ALL {
        for at in 0..requests_of(change).await {
            cases.extend(kinds.iter().map(|kind| (change, at, *kind)));
        }
    }
    cases
}

/// That everybody reads one of `allowed` and the same one from now on, that the key can be written as any other, and that
/// all that is left of it in the end is its last value.
///
/// `allowed` has first what was there before the change. Until `late` lands that can be read, and its value after it.
pub(super) async fn is_sound(fake: &Fake, case: &str, allowed: &[Option<&[u8]>], late: impl Future<Output = ()>) {
    let other = connect(fake);
    let found = read(&*other, KEY).await;
    assert!(allowed.contains(&found.as_deref()), "{case}: {found:?}");
    late.await;
    let last = read(&*other, KEY).await;
    let is_finished = found.as_deref() == allowed[0] && allowed.contains(&last.as_deref());
    assert!(last == found || is_finished, "{case}: {last:?} after {found:?}");
    for reader in [other, connect(fake)] {
        assert_eq!(read(&*reader, KEY).await, last, "{case}: what was read has to stay");
    }
    let found = last;
    let writer = connect(fake);
    let etag = found.as_deref().map(md5_of);
    let written = writer.put_cas(KEY, b"next".to_vec(), etag.as_deref()).await.unwrap();
    assert_eq!(written, Cas::Ok, "{case}");
    assert_eq!(
        read(&*connect(fake), KEY).await.as_deref(),
        Some(&b"next"[..]),
        "{case}"
    );
    assert_eq!(ballots(fake).len(), 2, "{case}: {:?}", ballots(fake));
    assert_eq!(writer.delete(KEY).await.unwrap().confirmed, 1, "{case}");
    assert_eq!(ballots(fake), Vec::<String>::new(), "{case}");
    assert_eq!(read(&*connect(fake), KEY).await, None, "{case}");
}

/// The next request but `skipped` of them.
pub(super) fn nth(fake: &Fake, skipped: usize, mishap: Mishap) {
    for _ in 0..skipped {
        fake.next("*", Mishap::Nothing);
    }
    fake.next("*", mishap);
}

#[tokio::test]
async fn a_process_that_dies_at_any_request_leaves_a_key_that_can_be_used() {
    each(every_request(&[false, true]).await, |(change, at, lands)| async move {
        let (fake, s3) = prepared(change).await;
        let (hold, mut held) = unruly_store::hold();
        nth(&fake, at, Mishap::Hold(hold));
        let call = tokio::spawn(async move { change.run(&*s3).await });
        held.arrived().await;
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
        match lands {
            true => assert!(held.release().await < 300),
            false => drop(held),
        }
        let case = format!("{change:?}, request {at}, lands: {lands}");
        is_sound(&fake, &case, &[change.before(), change.after()], async {}).await;
    })
    .await;
}

/// And the request that was on its way lands after others have read the key: until then the change may not be done, but
/// it can't be undone.
#[tokio::test]
async fn a_request_that_a_dead_process_left_on_its_way_undoes_nothing() {
    each(every_request(&[()]).await, |(change, at, ())| async move {
        let (fake, s3) = prepared(change).await;
        let (hold, mut held) = unruly_store::hold();
        nth(&fake, at, Mishap::Hold(hold));
        let call = tokio::spawn(async move { change.run(&*s3).await });
        held.arrived().await;
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
        let case = format!("{change:?}, request {at}");
        let allowed = [change.before(), change.after()];
        is_sound(&fake, &case, &allowed, async { assert!(held.release().await < 300) }).await;
    })
    .await;
}

#[derive(Clone, Copy)]
enum Cut {
    NotCarriedOut,
    CarriedOut,
    CarriedOutLater,
}

/// Cases of [`each`] under way in the whole run. A case holds a dozen connections, with a descriptor at each end, and
/// with a limit for each test alone the descriptors in use would grow with the threads that run tests.
static AT_ONCE: Semaphore = Semaphore::const_new(16);

/// A `test` of each of `cases`, several at once: most of their time is waiting.
pub(super) async fn each<T, F: Future<Output = ()>>(cases: Vec<T>, test: impl Fn(T) -> F) {
    use futures::StreamExt;
    futures::stream::iter(cases)
        .map(|case| {
            let test = &test;
            async move {
                let _room = AT_ONCE.acquire().await.unwrap();
                test(case).await;
            }
        })
        .buffer_unordered(16)
        .collect::<()>()
        .await;
}

/// Runs `change` with the answer to its request `at` missing, and says whether it found out what came of it.
async fn without_an_answer(change: Change, at: usize, cut: Cut, is_retried: bool) -> Said {
    let (fake, s3) = prepared(change).await;
    let (hold, held) = unruly_store::hold();
    let (mishap, name) = match cut {
        Cut::NotCarriedOut => (Mishap::CutRequest, "not carried out"),
        Cut::CarriedOut => (Mishap::CutReply, "carried out"),
        Cut::CarriedOutLater => (Mishap::CutAndHold(hold), "carried out later"),
    };
    let is_late = matches!(cut, Cut::CarriedOutLater);
    nth(&fake, at, mishap);
    let said = match is_retried {
        true => change.run(&retrying(s3)).await,
        false => change.run(&*s3).await,
    };
    let case = format!("{change:?}, request {at} {name}, retried: {is_retried}, said {said:?}");
    let allowed = match said {
        Said::Done => vec![change.after()],
        Said::NotDone => vec![change.before()],
        Said::Unknown => vec![change.before(), change.after()],
    };
    // Only what lands once its caller has gone stays.
    assert_eq!(uploads(&fake), Vec::<String>::new(), "{case}");
    let late = async {
        if is_late {
            held.release().await;
        }
    };
    is_sound(&fake, &case, &allowed, late).await;
    said
}

/// One answer that is missing is found out from the listing that comes next, without another attempt at the change.
#[tokio::test]
async fn a_change_that_lacks_one_answer_ends_well() {
    let cuts = [Cut::NotCarriedOut, Cut::CarriedOut, Cut::CarriedOutLater];
    each(every_request(&cuts).await, |(change, at, cut)| async move {
        for is_retried in [false, true] {
            let said = without_an_answer(change, at, cut, is_retried).await;
            assert_eq!(said, Said::Done, "{change:?}, request {at}, retried: {is_retried}");
        }
    })
    .await;
}

/// From some request on the store doesn't answer any more, whether it goes on working or not.
#[tokio::test]
async fn a_change_whose_store_stops_answering_says_what_it_knows() {
    each(
        every_request(&[false, true]).await,
        |(change, at, is_working)| async move {
            let (fake, s3) = prepared(change).await;
            nth(&fake, at, cut(is_working));
            // Only while the call lasts.
            for _ in 0..200 {
                fake.next("*", cut(is_working));
            }
            let said = change.run(&*s3).await;
            fake.mishaps.lock().unwrap().clear();
            let case = format!("{change:?}, from request {at} on, working: {is_working}, said {said:?}");
            let allowed = match said {
                Said::Done => vec![change.after()],
                Said::NotDone => vec![change.before()],
                Said::Unknown => vec![change.before(), change.after()],
            };
            // Until the listing after it nobody can tell.
            let has_sent = at >= change.sends_value_at();
            match change {
                Change::Delete => assert_eq!(said == Said::Done, at >= 5, "{case}"),
                _ => assert_eq!(said == Said::NotDone, !has_sent, "{case}"),
            }
            is_sound(&fake, &case, &allowed, async {}).await;
        },
    )
    .await;
}

pub(super) fn cut(is_carried_out: bool) -> Mishap {
    match is_carried_out {
        true => Mishap::CutReply,
        false => Mishap::CutRequest,
    }
}

/// How what `change` writes is named by [`leave_halfway`].
fn halfway(change: Change) -> String {
    let end = match change.after() {
        Some(new) => value_of(2, new),
        None => deletion_of(2),
    };
    match change.before() {
        Some(_) => over(&end, 1),
        None => end,
    }
}

/// What `change` leaves if its process dies with the value stored, and somebody else had already taken the next turn:
/// nobody knows yet whether it counts.
fn leave_halfway(fake: &Fake, change: Change) {
    let first = ballot(1, 1);
    fake.store(MARK, MARKED);
    let firm = match change.before() {
        Some(old) => {
            fake.store(&name(KEY, &first, ".p-"), b"");
            fake.store(&name(KEY, &first, &value_of(1, old)), old);
            format!(".p{first}")
        }
        None => ".p-".to_string(),
    };
    fake.store(&name(KEY, &ballot(2, 2), &firm), b"");
    let written = change.after().unwrap_or_default();
    fake.store(&name(KEY, &ballot(2, 2), &halfway(change)), written);
    fake.store(&name(KEY, &ballot(3, 3), &firm), b"");
}

async fn reader_of_halfway(change: Change) -> (Served, Arc<dyn Backend>) {
    let fake = start().await;
    leave_halfway(&fake, change);
    let s3 = ready(&fake).await;
    (fake, s3)
}

/// A reader makes firm what somebody left halfway before it answers, or the next one could read something else.
#[tokio::test]
async fn a_read_finishes_what_was_left_halfway() {
    each(Change::ALL.to_vec(), |change| async move {
        let (fake, s3) = reader_of_halfway(change).await;
        assert_eq!(read(&*s3, KEY).await.as_deref(), change.after(), "{change:?}");
        // Whoever wrote it may still be looking for it, under the name of its first ballot, and whoever wrote what it
        // replaced too.
        let left = ballots(&fake);
        match change.after() {
            Some(_) => {
                assert_eq!(left.len(), 2, "{left:?}");
                assert!(left[0].ends_with(&halfway(change)), "{left:?}");
            }
            None => assert_eq!(left, Vec::<String>::new()),
        }
        let copies = fake.count(&format!("PUT {ROOT}"));
        assert_eq!(copies, 2, "a claim and the value");
        assert_eq!(read(&*s3, KEY).await.as_deref(), change.after());
        assert_eq!(fake.count(&format!("PUT {ROOT}")), copies, "it is firm now");
    })
    .await;
}

#[tokio::test]
async fn a_read_that_finishes_a_write_can_be_cut_anywhere() {
    let mut cases = Vec::new();
    for &change in Change::ALL {
        let (fake, s3) = reader_of_halfway(change).await;
        read(&*s3, KEY).await;
        for at in 0..fake.count("") {
            for lands in [false, true] {
                cases.push((change, at, lands));
            }
        }
    }
    each(cases, |(change, at, lands)| async move {
        // Its process dies.
        let case = format!("{change:?}, request {at}, lands: {lands}");
        let (fake, s3) = reader_of_halfway(change).await;
        let (hold, mut held) = unruly_store::hold();
        nth(&fake, at, Mishap::Hold(hold));
        let call = tokio::spawn(async move { s3.get(KEY).await.map(|_| ()) });
        held.arrived().await;
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
        let late = async {
            if lands {
                held.release().await;
            }
        };
        is_sound(&fake, &case, &[change.after()], late).await;

        // Or it lacks one answer.
        let (fake, s3) = reader_of_halfway(change).await;
        nth(&fake, at, cut(lands));
        let found = read(&retrying(s3), KEY).await;
        assert_eq!(found.as_deref(), change.after(), "{case}");
        is_sound(&fake, &case, &[change.after()], async {}).await;
    })
    .await;
}

/// Credentials that can only read can't finish anything, and may not say what nobody knows yet.
#[tokio::test]
async fn a_reader_that_can_not_write_does_not_guess() {
    let (fake, s3) = reader_of_halfway(Change::Replace).await;
    fake.next(&format!("PUT {ROOT}*"), Mishap::Answer(403, "AccessDenied"));
    let error = s3.get(KEY).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(format!("{error:#}").contains("AccessDenied"), "{error:#}");
}
