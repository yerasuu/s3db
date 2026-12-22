//! `account_id` becomes part of the host signed requests are sent to.

use s3db::{R2Params, S3Backend};

fn params(account_id: &str) -> R2Params {
    R2Params {
        bucket: "bucket".into(),
        account_id: account_id.into(),
        access_key_id: "key".into(),
        secret_access_key: "secret".to_string().into(),
    }
}

#[test]
fn an_account_id_cannot_redirect_the_endpoint() {
    for bad in [
        "",
        "evil.example/#",
        "evil.example?",
        "user@evil.example",
        "evil.example:443",
        "a b",
    ] {
        assert!(S3Backend::new_r2(&params(bad)).is_err(), "{bad:?} should be refused");
    }
}

#[test]
fn hex_and_jurisdiction_account_ids_are_accepted() {
    for good in ["0123456789abcdef0123456789abcdef", "0123456789abcdef.eu"] {
        assert!(S3Backend::new_r2(&params(good)).is_ok(), "{good:?} should be accepted");
    }
}
