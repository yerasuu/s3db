//! `put_stream`, `get_stream` and `get_stream_to`. That they can be cut at any request is in `deaths`, and that several
//! at once can be explained in `concurrent`.

use super::*;

const KEY: &str = "k";

/// What was asked for since the last time, each with the first part of its key.
fn kinds(fake: &Fake) -> Vec<String> {
    let seen = std::mem::take(&mut *fake.seen.lock().unwrap());
    let kind = |request: &String| request.split('/').next().unwrap().to_string();
    seen.iter().map(kind).collect()
}

async fn upload(backend: &dyn Backend, key: &str, body: &[u8]) -> anyhow::Result<()> {
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), body).unwrap();
    backend.put_stream(key, source.path()).await
}

#[derive(Debug, Clone, Copy)]
enum To {
    File,
    Writer,
}

/// What a download ended in, and what it left: a file that had `before` already, or what a writer was given.
async fn download(backend: &dyn Backend, to: To) -> (anyhow::Result<()>, Vec<u8>) {
    match to {
        To::File => {
            let dir = tempfile::tempdir().unwrap();
            let dest = dir.path().join("dest");
            std::fs::write(&dest, b"before").unwrap();
            let done = backend.get_stream(KEY, &dest).await;
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1, "nothing next to it");
            (done, std::fs::read(&dest).unwrap())
        }
        To::Writer => {
            let mut dest = Vec::new();
            let done = backend.get_stream_to(KEY, &mut dest).await;
            (done, dest)
        }
    }
}

#[tokio::test]
async fn a_file_is_stored_and_comes_back_and_each_takes_what_it_says() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    let uploaded = format!("PUT {}", UPLOADS.trim_end_matches('/'));
    let checked = uploaded.replace("PUT", "HEAD");
    let (ballot, list, remove) = ("PUT .s3db-ballots", "GET ", "POST ");
    let create = [&uploaded, &checked, list, ballot, list, ballot, list, remove];
    let replace = [&uploaded, &checked, list, ballot, list, ballot, list, remove, remove];
    // Larger than what is read of a file at a time.
    let large: Vec<u8> = (0..600_000u32).map(|at| (at % 251) as u8).collect();
    for (requests, body) in [(&create[..], &large[..]), (&replace[..], b""), (&replace[..], b"v")] {
        upload(&*s3, KEY, body).await.unwrap();
        assert_eq!(kinds(&fake), requests);
        assert_eq!(uploads(&fake), Vec::<String>::new());
        assert_eq!(ballots(&fake).len(), 2);
        assert_eq!(s3.get(KEY).await.unwrap(), (body.to_vec(), Some(md5_of(body))));
        kinds(&fake);
        for to in [To::File, To::Writer] {
            let (done, found) = download(&*s3, to).await;
            done.unwrap();
            assert!(found == body, "{to:?}");
            assert_eq!(kinds(&fake), [list, "GET .s3db-ballots"]);
        }
    }

    // It is a value as any other.
    let etag = md5_of(b"v");
    assert_eq!(s3.put_cas(KEY, b"w".to_vec(), Some(&etag)).await.unwrap(), Cas::Ok);
    upload(&*s3, KEY, &large).await.unwrap();
    assert_eq!(s3.list_prefix("").await.unwrap(), [(KEY.to_string(), 600_000)]);
    assert_eq!(s3.delete(KEY).await.unwrap().confirmed, 1);
    assert_eq!(fake.keys(), [MARK]);
}

#[tokio::test]
async fn an_absent_key_is_not_found_and_leaves_no_file() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    for is_deleted in [false, true] {
        if is_deleted {
            upload(&*s3, KEY, b"v").await.unwrap();
            assert_eq!(s3.delete(KEY).await.unwrap().confirmed, 1);
        }
        for to in [To::File, To::Writer] {
            let (done, found) = download(&*s3, to).await;
            let error = done.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::NotFound, "{error:#}");
            assert!(found == b"before" || found.is_empty());
        }
    }
}

/// None of them may leave anything in the bucket, the mark of one written with ballots included.
#[tokio::test]
async fn what_can_not_be_stored_is_refused_before_anything_is_sent() {
    let fake = start().await;
    let s3 = connect(&fake);
    let dir = tempfile::tempdir().unwrap();
    let (small, huge) = (dir.path().join("small"), dir.path().join("huge"));
    std::fs::write(&small, b"v").unwrap();
    std::fs::File::create(&huge).unwrap().set_len((5 << 30) + 1).unwrap();
    let long = "k".repeat(1000);
    for (key, source, kind) in [
        (&*long, &*small, ErrorKind::Refused),
        ("k\u{ffff}", &*small, ErrorKind::Refused),
        (KEY, &*huge, ErrorKind::Refused),
        (KEY, dir.path(), ErrorKind::InvalidInput),
        (KEY, Path::new("/dev/null"), ErrorKind::InvalidInput),
        // It says that it is empty.
        (KEY, Path::new("/proc/self/status"), ErrorKind::Conflict),
    ] {
        let error = s3.put_stream(key, source).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), kind, "{error:#}");
    }
    assert_eq!(fake.count(""), 0);
    let error = s3.get_stream_to(&long, &mut Vec::new()).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert_eq!(fake.count(""), 0);

    fake.store("data/1", b"v");
    for error in [
        s3.put_stream(KEY, &small).await.unwrap_err(),
        s3.get_stream_to(KEY, &mut Vec::new()).await.unwrap_err(),
    ] {
        assert!(format!("{error:#}").contains("empty to begin with"), "{error:#}");
    }
    assert_eq!(fake.keys(), ["data/1"]);
}

/// The one that gets no answer may land at any time, also while the next is copied.
#[tokio::test]
async fn each_attempt_to_upload_has_a_name_of_its_own() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    for mishap in [Mishap::CutReply, Mishap::CutRequest, Mishap::StoreHalf] {
        fake.next(&format!("PUT {UPLOADS}*"), mishap);
    }
    upload(&*s3, KEY, b"value").await.unwrap();
    let seen = std::mem::take(&mut *fake.seen.lock().unwrap());
    let sent = seen
        .iter()
        .filter(|request| request.starts_with(&format!("PUT {UPLOADS}")));
    assert_eq!(sent.collect::<HashSet<_>>().len(), 4, "{seen:?}");
    assert_eq!(read(&*s3, KEY).await.as_deref(), Some(&b"value"[..]));
    assert_eq!(uploads(&fake), Vec::<String>::new());
}

#[tokio::test]
async fn an_upload_that_fails_leaves_the_value_that_there_was() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    create(&*s3, KEY, b"old").await;
    let before = fake.snapshot();
    let all = |mishap: fn() -> Mishap| (0..4).map(|_| mishap()).collect::<Vec<_>>();
    for (mishaps, attempts) in [
        (vec![Mishap::Answer(403, "AccessDenied")], 1),
        (all(|| Mishap::Answer(503, "SlowDown")), 4),
        (all(|| Mishap::CutReply), 4),
        (all(|| Mishap::StoreHalf), 4),
        (all(|| Mishap::Garble), 4),
    ] {
        for mishap in mishaps {
            fake.next(&format!("PUT {UPLOADS}*"), mishap);
        }
        fake.seen.lock().unwrap().clear();
        let error = upload(&*s3, KEY, b"new").await.unwrap_err();
        assert!(!deaths::said_by(&error), "{error:#}");
        assert_eq!(fake.count(&format!("PUT {UPLOADS}")), attempts, "{error:#}");
        assert_eq!(fake.count("PUT "), attempts, "no turn is taken");
        assert!(fake.snapshot() == before, "{error:#}");
    }
}

/// Its file changes, or its caller gives up, when the store has only the beginning.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_that_ends_halfway_stores_nothing() {
    for length in [None, Some(2 * ROOM), Some(4 * ROOM + 1)] {
        let fake = start().await;
        let s3 = ready(&fake).await;
        create(&*s3, KEY, b"old").await;
        let before = fake.snapshot();
        let source = tempfile::NamedTempFile::new().unwrap();
        source.as_file().set_len(4 * ROOM as u64).unwrap();
        let (hold, mut held) = unruly_store::hold();
        *fake.before_body.lock().unwrap() = Some(hold);
        let path = source.path().to_path_buf();
        let call = tokio::spawn(async move { s3.put_stream(KEY, &path).await });
        held.arrived().await;
        match length {
            None => {
                call.abort();
                assert!(call.await.unwrap_err().is_cancelled());
                drop(held);
            }
            Some(length) => {
                source.as_file().set_len(length as u64).unwrap();
                held.let_go();
                let error = call.await.unwrap().unwrap_err();
                assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
                assert_eq!(fake.count("PUT .s3db-ballots-data/"), 0, "no attempt arrived whole");
            }
        }
        assert!(fake.snapshot() == before, "{length:?}");
        assert_eq!(read(&*connect(&fake), KEY).await.as_deref(), Some(&b"old"[..]));
    }
}

/// Nothing tells it before it is there, and then it is copied again, for as long as there are ballots.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_that_is_cut_short_is_made_again() {
    for (times, is_stored) in [(1, true), (8, false)] {
        let fake = start().await;
        let s3 = ready(&fake).await;
        for _ in 0..times {
            fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
            fake.next(&format!("PUT {ROOT}*"), Mishap::StoreHalf);
        }
        let uploaded = upload(&*s3, KEY, b"value").await;
        assert_eq!(uploads(&fake), Vec::<String>::new());
        if is_stored {
            uploaded.unwrap();
            assert_eq!(read(&*s3, KEY).await.as_deref(), Some(&b"value"[..]));
        } else {
            let error = uploaded.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
            assert!(format!("{error:#}").contains("2 bytes of 5"), "{error:#}");
            assert_eq!(read(&*s3, KEY).await, None);
        }
    }
}

/// As many bytes as the file has, and others, which nobody could tell once it is the value of the key.
#[tokio::test]
async fn an_upload_that_the_store_did_not_keep_is_never_copied() {
    for times in 1..=3 {
        let fake = start().await;
        let s3 = ready(&fake).await;
        for _ in 0..times {
            fake.next(&format!("PUT {UPLOADS}*"), Mishap::Garble);
        }
        upload(&*s3, KEY, b"value").await.unwrap();
        let sent = fake.count(&format!("PUT {UPLOADS}"));
        assert_eq!((sent, fake.count(&format!("PUT {ROOT}"))), (times + 1, 2));
        assert_eq!(read(&*connect(&fake), KEY).await.as_deref(), Some(&b"value"[..]));
        assert_eq!(uploads(&fake), Vec::<String>::new());
    }
}

/// An ETag that is no MD5 says nothing of the upload, which is no reason to take it for a damaged one.
#[tokio::test]
async fn an_upload_whose_etag_is_no_md5_is_stored() {
    const IN_PARTS: &str = "\"0123456789abcdef0123456789abcdef-2\"";
    for etag in [None, Some(IN_PARTS), Some("\"some-version\""), Some("\"\"")] {
        let fake = start().await;
        let s3 = ready(&fake).await;
        fake.next(&format!("HEAD {UPLOADS}*"), Mishap::SayEtag(etag));
        upload(&*s3, KEY, b"value").await.unwrap();
        assert_eq!(fake.count(&format!("PUT {UPLOADS}")), 1, "{etag:?}");
        assert_eq!(read(&*s3, KEY).await.as_deref(), Some(&b"value"[..]));
    }
}

/// Nothing tells before it is copied then. The copy does, as it is compared with the file and not with what was uploaded.
#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_upload_without_an_etag_is_not_said_to_be_stored() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    fake.next(&format!("PUT {UPLOADS}*"), Mishap::Garble);
    fake.next(&format!("HEAD {UPLOADS}*"), Mishap::SayEtag(None));
    let error = upload(&*s3, KEY, b"value").await.unwrap_err();
    assert!(deaths::said_by(&error), "{error:#}");
    assert!(format!("{error:#}").contains("other bytes"), "{error:#}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_that_is_garbled_is_made_again() {
    for (times, is_stored) in [(1, true), (8, false)] {
        let fake = start().await;
        let s3 = ready(&fake).await;
        for _ in 0..times {
            fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
            fake.next(&format!("PUT {ROOT}*"), Mishap::Garble);
        }
        let uploaded = upload(&*s3, KEY, b"value").await;
        assert_eq!(uploads(&fake), Vec::<String>::new());
        if is_stored {
            uploaded.unwrap();
            assert_eq!(read(&*s3, KEY).await.as_deref(), Some(&b"value"[..]));
        } else {
            let error = uploaded.unwrap_err();
            assert!(deaths::said_by(&error), "{error:#}");
            assert!(format!("{error:#}").contains("other bytes"), "{error:#}");
        }
    }
}

/// As by a cleanup that takes it for one of a process that died. What there was stays.
#[tokio::test]
async fn an_upload_that_somebody_deletes_before_it_is_copied_is_an_error() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    create(&*s3, KEY, b"old").await;
    let (hold, mut held) = unruly_store::hold();
    fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
    fake.next(&format!("PUT {ROOT}*"), Mishap::Hold(hold));
    let writer = Arc::clone(&s3);
    let call = tokio::spawn(async move { upload(&*writer, KEY, b"new").await });
    held.arrived().await;
    fake.objects
        .lock()
        .unwrap()
        .retain(|name, _| !name.starts_with(UPLOADS));
    assert_eq!(held.release().await, 404);
    let error = call.await.unwrap().unwrap_err();
    assert!(!deaths::said_by(&error), "{error:#}");
    assert!(format!("{error:#}").contains("is gone"), "{error:#}");
    assert_eq!(read(&*s3, KEY).await.as_deref(), Some(&b"old"[..]));
}

/// A process that dies with its claim or its copy on the way, which lands after others have gone on. What it had uploaded
/// is still there then, so the copy can be made.
#[tokio::test]
async fn a_late_copy_does_not_bring_anything_back() {
    let meanwhile: [&[Option<&[u8]>]; 4] = [
        &[Some(b"two")],
        &[None],
        &[None, Some(b"three")],
        &[Some(b"two"), None, Some(b"one")],
    ];
    let cases = (0..2).flat_map(|put| meanwhile.map(|changes| (put, changes)));
    deaths::each(cases.collect(), |(put, changes)| async move {
        let fake = start().await;
        let (slow, other) = (ready(&fake).await, ready(&fake).await);
        upload(&*other, KEY, b"one").await.unwrap();
        for _ in 0..put {
            fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
        }
        let (hold, mut held) = unruly_store::hold();
        fake.next(&format!("PUT {ROOT}*"), Mishap::Hold(hold));
        let call = tokio::spawn(async move { upload(&*slow, KEY, b"late").await });
        held.arrived().await;
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
        for change in changes {
            match change {
                Some(body) => upload(&*other, KEY, body).await.unwrap(),
                None => assert_eq!(other.delete(KEY).await.unwrap().confirmed, 1),
            }
        }
        assert_eq!(held.release().await, 200);
        let last = changes.last().unwrap();
        for reader in [other, connect(&fake)] {
            assert_eq!(read(&*reader, KEY).await.as_deref(), *last, "PUT {put}, {changes:?}");
        }
        // Of no key, so no listing has it.
        assert_eq!(uploads(&fake).len(), 1);
        let listed = connect(&fake).list_prefix("").await.unwrap();
        assert_eq!(listed.len(), usize::from(last.is_some()), "{listed:?}");
    })
    .await;
}

/// Nothing of the answer has come then, so it is asked for again.
#[tokio::test]
async fn a_download_that_lacks_one_answer_ends_well() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    upload(&*s3, KEY, b"value").await.unwrap();
    for to in [To::File, To::Writer] {
        for request in ["GET ", "GET .s3db-ballots/*"] {
            for mishap in [Mishap::CutRequest, Mishap::CutReply, Mishap::Fail] {
                fake.next(request, mishap);
                let (done, found) = download(&*s3, to).await;
                done.unwrap();
                assert_eq!(found, b"value");
                assert!(fake.mishaps.lock().unwrap().is_empty());
            }
        }
    }
}

/// Replaced and cleaned up between the listing that names it and its `GET`.
#[tokio::test]
async fn a_download_of_what_was_just_replaced_begins_again() {
    for to in [To::File, To::Writer] {
        for is_deleted in [false, true] {
            let fake = start().await;
            let (reader, writer) = (ready(&fake).await, ready(&fake).await);
            upload(&*writer, KEY, b"old").await.unwrap();
            let (hold, mut held) = unruly_store::hold();
            fake.next(&format!("GET {ROOT}*"), Mishap::Hold(hold));
            let call = tokio::spawn(async move { download(&*reader, to).await });
            held.arrived().await;
            match is_deleted {
                true => assert_eq!(writer.delete(KEY).await.unwrap().confirmed, 1),
                false => upload(&*writer, KEY, b"new!").await.unwrap(),
            }
            assert_eq!(held.release().await, 404);
            let (done, found) = call.await.unwrap();
            match is_deleted {
                true => assert_eq!(ErrorKind::of(&done.unwrap_err()), ErrorKind::NotFound),
                false => {
                    done.unwrap();
                    assert_eq!(found, b"new!");
                }
            }
        }
    }
}

/// Whether the store goes on sending it or not, never the beginning of one version and the end of another.
#[tokio::test]
async fn a_download_of_what_is_replaced_meanwhile_has_one_version_or_fails() {
    let (old, new) = (vec![1; 300_000], vec![2; 300_000]);
    for to in [To::File, To::Writer] {
        for is_sent in [true, false] {
            let fake = start().await;
            let (reader, writer) = (ready(&fake).await, ready(&fake).await);
            upload(&*writer, KEY, &old).await.unwrap();
            let (hold, mut held) = unruly_store::hold();
            fake.next(&format!("GET {ROOT}*"), Mishap::PauseBody(hold));
            let call = tokio::spawn(async move { download(&*reader, to).await });
            held.arrived().await;
            upload(&*writer, KEY, &new).await.unwrap();
            match is_sent {
                true => assert_eq!(held.release().await, 200),
                false => drop(held),
            }
            let (done, found) = call.await.unwrap();
            let case = format!("{to:?}, sent: {is_sent}, {done:?}");
            assert_eq!(done.is_ok(), is_sent, "{case}");
            match (to, is_sent) {
                (_, true) => assert!(found == old, "{case}"),
                (To::File, false) => assert_eq!(found, b"before", "{case}"),
                (To::Writer, false) => assert!(old.starts_with(&found) && found.len() < old.len(), "{case}"),
            }
        }
    }
}

#[tokio::test]
async fn a_download_that_is_not_as_it_was_listed_is_an_error() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    for to in [To::File, To::Writer] {
        upload(&*s3, KEY, b"value").await.unwrap();
        fake.next(&format!("GET {ROOT}*"), Mishap::CutBody);
        let (done, found) = download(&*s3, to).await;
        done.unwrap_err();
        assert!(found == b"before" || b"value".starts_with(&found), "{found:?}");

        // As long, and with the etag that it had.
        let value = ballots(&fake).swap_remove(0);
        fake.objects.lock().unwrap().get_mut(&value).unwrap().0 = b"other".to_vec();
        let (done, _) = download(&*s3, to).await;
        let error = done.unwrap_err();
        assert!(format!("{error:#}").contains("damaged download"), "{error:#}");

        // Its name was used again, which nobody does.
        let (hold, mut held) = unruly_store::hold();
        fake.next(&format!("GET {ROOT}*"), Mishap::Hold(hold));
        let reader = Arc::clone(&s3);
        let call = tokio::spawn(async move { download(&*reader, to).await.0 });
        held.arrived().await;
        fake.store(&value, b"again");
        held.release().await;
        let error = call.await.unwrap().unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    }
}
