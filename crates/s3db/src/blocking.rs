//! Work that blocks. It is with `s3db_crypto`, which reads and writes files too, so that both share the threads for it.

#[cfg(feature = "streaming")]
mod stream;

pub(crate) use s3db_crypto::blocking::*;
#[cfg(feature = "streaming")]
pub(crate) use stream::{PassedOn, copy_to, fold_file, upload_body};
