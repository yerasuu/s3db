//! LSM logs as versions before the marks wrote them, which no public call does
//! any more: rows only, without numbers, and keys of any length. The format is in
//! `lsm::wal`'s module doc.

use s3db::{Cipher, CompressionStrategy};

/// The log of the table at `root`, holding a put of each of `rows`.
pub fn log_of(cipher: &Cipher, root: &str, rows: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    let mut log = Vec::new();
    for (key, value) in rows {
        let mut record = vec![0]; // a put
        for part in [key, value] {
            record.extend_from_slice(&u32::try_from(part.len()).unwrap().to_le_bytes());
            record.extend_from_slice(part);
        }
        let sealed = cipher
            .seal(&format!("{root}\0lsm-wal"), &record, CompressionStrategy::None)
            .unwrap();
        log.extend_from_slice(&u32::try_from(sealed.len()).unwrap().to_le_bytes());
        log.extend_from_slice(&sealed);
    }
    log
}
