//! `account_id` becomes part of the host signed requests are sent to.

use s3db::ErrorKind;
use s3db::{R2Params, S3Backend};

fn params(account_id: &str) -> R2Params {
    R2Params::new("bucket", account_id, "key", "secret".to_string().into())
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
        let error = S3Backend::new_r2(&params(bad))
            .err()
            .unwrap_or_else(|| panic!("{bad:?} should be refused"));
        assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{:#}", error);
    }
}

#[test]
fn hex_and_jurisdiction_account_ids_are_accepted() {
    for good in ["0123456789abcdef0123456789abcdef", "0123456789abcdef.eu"] {
        assert!(S3Backend::new_r2(&params(good)).is_ok(), "{good:?} should be accepted");
    }
}

/// The SDK's default is to checksum every upload, in an encoding R2 doesn't
/// list as supported. Its endpoint is fixed to Cloudflare's, so what the client
/// was configured with is all that can be checked without a live account.
#[test]
fn r2_sends_checksums_only_where_an_operation_requires_them() {
    let r2 = format!("{:?}", S3Backend::new_r2(&params("0123456789abcdef")).unwrap());
    assert!(r2.contains("request_checksum_calculation: Some(WhenRequired)"), "{r2}");
    assert!(r2.contains("response_checksum_validation: Some(WhenRequired)"), "{r2}");
}
