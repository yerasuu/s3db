//! The clock behind every stored timestamp, through its one public reading.

use std::time::{SystemTime, UNIX_EPOCH};

#[test]
fn now_ms_reads_the_wall_clock_in_milliseconds() {
    let millis = || SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis();
    let before = millis();
    let now = u128::from(s3db::ttl::now_ms());
    assert!((before..=millis()).contains(&now));
}
