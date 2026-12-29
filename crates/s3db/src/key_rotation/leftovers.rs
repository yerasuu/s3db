//! What this crate writes in the clear to find out how a store behaves, and removes right
//! after. A process that dies, or credentials that can't delete there, leave it for good.

use crate::encryption_conf::is_probe;
use crate::nesting::{PROBE_BODY, WITNESS_BODY, is_witness};
use crate::s3::{is_delete_probe_body, is_put_probe_body};

/// Whether the object at `key` is one of those, so that it needs no key and there is
/// nothing to seal.
///
/// `body` has to be all of what one holds. An entry of a collection that adds nothing to its
/// names can be called as they are, and passed over by its name it would be lost with its key.
pub(crate) fn is_leftover(key: &str, body: &[u8]) -> bool {
    if is_probe(key) {
        return body == PROBE_BODY || is_delete_probe_body(body) || is_put_probe_body(body);
    }
    is_witness(key) && body == WITNESS_BODY
}
