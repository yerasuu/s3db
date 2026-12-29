//! Which server the tests that need a real one talk to, in one place so that no
//! binary of them can fall back on configuration pointing at data that matters.

use s3db::S3Params;

/// A variable that is missing fails the test rather than passing it: whoever
/// asked for ignored tests must not believe a server was checked.
fn required(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| {
            panic!(
                "{name} is not set. These tests need S3DB_REAL_S3_ENDPOINT, S3DB_REAL_S3_BUCKET, \
                 S3DB_REAL_S3_ACCESS_KEY_ID and S3DB_REAL_S3_SECRET_ACCESS_KEY"
            )
        })
}

pub fn params() -> S3Params {
    let mut params = S3Params::new(
        required("S3DB_REAL_S3_BUCKET"),
        required("S3DB_REAL_S3_ACCESS_KEY_ID"),
        required("S3DB_REAL_S3_SECRET_ACCESS_KEY").into(),
    );
    params.endpoint_url = Some(required("S3DB_REAL_S3_ENDPOINT"));
    params.region = std::env::var("S3DB_REAL_S3_REGION").ok();
    // Local servers have no name per bucket to resolve.
    params.path_style = true;
    params.allow_insecure_http = std::env::var("S3DB_REAL_S3_ALLOW_HTTP").is_ok_and(|value| value == "1");
    params
}
