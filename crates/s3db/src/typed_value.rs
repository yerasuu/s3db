//! A transaction's value in the form it has to be stored in.
//!
//! A batch mixes values of different types, so its ops hold them as JSON. That
//! isn't what the reader of the key expects for every type: many serialize one
//! way for JSON and another for MessagePack (an `IpAddr` or a `Uuid` is text in
//! one and binary in the other), and JSON has no NaN. Such a value goes along in
//! MessagePack as well.

use crate::index_hash::HashedEntry;
use crate::payload::{MAX_DEPTH, encode};
use crate::txn::sealed_hash;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Packed {
    bytes: Vec<u8>,
    /// Hash of the JSON form this belongs to. That one is a public field: once
    /// a caller edits it, these bytes are no longer what was asked for.
    json_hash: String,
}

/// The JSON form of `value`, plus its MessagePack one if the first alone would
/// not be read back as the same value.
pub(crate) fn split<T: Serialize>(value: &T) -> Result<(Value, Option<Packed>)> {
    let json = serde_json::to_value(value)?;
    let packed = match rmp_serde::to_vec_named(value) {
        Ok(bytes) if !survives_as_json(&bytes, &json) => Some(Packed {
            json_hash: sealed_hash(&rmp_serde::to_vec_named(&json)?),
            bytes,
        }),
        // An error leaves the type the only form it ever had here.
        Ok(_) | Err(_) => None,
    };
    Ok((json, packed))
}

/// [`split`] for the entry of a hashed index, whose value `indexed` always takes
/// the packed form: JSON has no place for it.
pub(crate) fn split_entry<T: Serialize>(key: &str, indexed: &[u8], value: &T) -> Result<(Value, Option<Packed>)> {
    let json = serde_json::to_value(value)?;
    // As in `split`, for a type that only JSON takes.
    let stored = encode(key, value).or_else(|_| encode(key, &json))?;
    let packed = Packed {
        json_hash: sealed_hash(&rmp_serde::to_vec_named(&json)?),
        bytes: HashedEntry::seal_form(indexed, &stored)?,
    };
    Ok((json, Some(packed)))
}

/// The plaintext to seal, the same that [`crate::put_json`] would have sealed
/// for the original value.
pub(crate) fn plaintext(json: &Value, packed: Option<&Packed>) -> Result<Vec<u8>> {
    let from_json = rmp_serde::to_vec_named(json)?;
    Ok(match packed {
        Some(packed) if packed.json_hash == sealed_hash(&from_json) => packed.bytes.clone(),
        _ => from_json,
    })
}

/// Whether a key holding `plain` already has the value [`plaintext`] gives.
pub(crate) fn is_stored(plain: &[u8], json: &Value, packed: Option<&Packed>) -> bool {
    match (packed, plaintext(json, packed)) {
        (Some(_), Ok(expected)) => plain == expected,
        // By value: a map may have been written with its keys in another order.
        // One that nests deeper isn't ours: the record it came from can't hold it.
        _ => crate::msgpack::from_slice_up_to::<Value>(MAX_DEPTH, plain).is_ok_and(|stored| stored == *json),
    }
}

/// Storing both forms always would double the record of a transaction, which
/// has a size limit, for the many types that don't need it.
fn survives_as_json(bytes: &[u8], json: &Value) -> bool {
    // A null may stand for a NaN, which decodes into one as well.
    !has_null(json) && crate::msgpack::from_slice::<Value>(bytes).is_ok_and(|decoded| decoded == *json)
}

fn has_null(json: &Value) -> bool {
    match json {
        Value::Null => true,
        Value::Array(items) => items.iter().any(has_null),
        Value::Object(fields) => fields.values().any(has_null),
        Value::Bool(_) | Value::Number(_) | Value::String(_) => false,
    }
}
