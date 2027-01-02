//! What the review of the changes since #845 found wrong (#900). Each is ignored until it is fixed.

use super::*;

const KEY: &str = "k";

/// A value that got no answer is sent again under another ballot, as the same write. That one is seen to be whole and
/// firm, and the call says so. Then the first lands, and the store has kept other bytes of it, as long (B10).
///
/// Whoever lists the key takes the one of the lowest ballot for what the other was copied from, so the good one isn't firm
/// to it: it copies the damaged one above it, and takes the good one away.
#[tokio::test]
#[ignore = "#900: a first send that lands late with other bytes replaces the confirmed value that was sent after it"]
async fn what_the_store_made_of_a_late_first_send_does_not_replace_the_value_sent_after_it() {
    let fake = start().await;
    let s3 = ready(&fake).await;
    create(&*s3, KEY, b"one").await;
    fake.next(&format!("PUT {ROOT}*"), Mishap::Nothing);
    let (hold, mut held) = unruly_store::hold();
    fake.next(&format!("PUT {ROOT}*"), Mishap::CutAndHold(hold));
    let writer = Arc::clone(&s3);
    let call = tokio::spawn(async move { writer.put_cas(KEY, b"good".to_vec(), Some(&md5_of(b"one"))).await });
    held.arrived().await;
    assert_eq!(call.await.unwrap().unwrap(), Cas::Ok);
    assert_eq!(read(&*connect(&fake), KEY).await.as_deref(), Some(&b"good"[..]));

    let before = ballots(&fake);
    assert_eq!(held.release().await, 200);
    let late: Vec<String> = ballots(&fake)
        .into_iter()
        .filter(|name| !before.contains(name))
        .collect();
    let [late] = &late[..] else { panic!("{late:?}") };
    fake.store(late, b"evil");

    for reader in [connect(&fake), s3] {
        assert_eq!(read(&*reader, KEY).await.as_deref(), Some(&b"good"[..]));
    }
}
