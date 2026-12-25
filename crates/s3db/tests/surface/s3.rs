//! The one thing in this driver that can be checked without a live
//! endpoint: whether it refuses to carry credentials over cleartext.

use s3db::ErrorKind;
use s3db::config::S3Params;
use s3db::*;

fn params(endpoint: Option<&str>, allow_insecure_http: bool) -> S3Params {
    {
        let mut built = S3Params::new("b", "AKIA", "s3cret".to_string().into());
        built.region = Some("us-east-1".to_string());
        built.endpoint_url = endpoint.map(str::to_string);
        built.path_style = true;
        built.allow_insecure_http = allow_insecure_http;
        built
    }
}

#[test]
fn a_plain_http_endpoint_is_refused_whatever_case_its_scheme_is_in() {
    for endpoint in ["http://minio:9000", "HTTP://minio:9000", "HtTp://minio:9000"] {
        let err = S3Backend::new(&params(Some(endpoint), false))
            .err()
            .unwrap_or_else(|| panic!("{endpoint} should have been refused"));
        assert_eq!(ErrorKind::of(&err), ErrorKind::Config, "{:#}", err);
        assert!(err.to_string().contains("cleartext"), "{err}");
    }
}

#[test]
fn https_and_an_explicit_opt_in_are_both_accepted() {
    assert!(S3Backend::new(&params(Some("https://minio:9000"), false)).is_ok());
    assert!(S3Backend::new(&params(Some("HTTPS://minio:9000"), false)).is_ok());
    // The escape hatch still works -- a dev MinIO with no TLS in front.
    assert!(S3Backend::new(&params(Some("http://minio:9000"), true)).is_ok());
    // No endpoint at all is real S3, always TLS.
    assert!(S3Backend::new(&params(None, false)).is_ok());
}

/// Refused before any request is made: the call is at fault, not the store.
#[tokio::test]
async fn an_empty_range_is_invalid_input() {
    let backend = S3Backend::new(&params(Some("https://minio.invalid:9000"), false)).unwrap();
    let error = backend.get_range("k", 7, 0).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
}
