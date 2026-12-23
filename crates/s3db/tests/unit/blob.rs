use super::*;

#[test]
fn generation_age_comes_from_the_id_itself() {
    assert_eq!(Blob::generation_age_ms("0000000001000-abc", 1_500), Some(500));
    assert_eq!(
        Blob::generation_age_ms("0000000002000-abc", 1_500),
        Some(0),
        "a clock that went backwards saturates rather than underflowing"
    );
    assert_eq!(Blob::generation_age_ms("not-a-generation", 1_500), None);
    assert_eq!(Blob::generation_age_ms("nodash", 1_500), None);
}
