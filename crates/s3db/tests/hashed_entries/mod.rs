//! Hashed index entries as they were before they had their value.

use s3db::index_hash::HashedEntry;
use s3db::{Backend, Cas, Cipher, CompressionStrategy, list_all_keys};

/// Writes again every entry under `prefix` without its value, which is all that a
/// build of v0.8.0 from before that stored. Returns how many had it.
pub async fn drop_values(backend: &dyn Backend, cipher: &Cipher, prefix: &str) -> usize {
    let mut dropped = 0;
    for key in list_all_keys(backend, prefix).await.unwrap() {
        let (sealed, etag) = backend.get(&key).await.unwrap();
        let plain = cipher.open(&key, &sealed).unwrap();
        let entry = HashedEntry::parse(&plain).unwrap();
        if entry.indexed.is_none() {
            continue;
        }
        let old = cipher.seal(&key, entry.stored, CompressionStrategy::None).unwrap();
        assert_eq!(backend.put_cas(&key, old, etag.as_deref()).await.unwrap(), Cas::Ok);
        dropped += 1;
    }
    dropped
}
