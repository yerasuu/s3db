//! Errors of the decoders without the value that didn't decode.
//!
//! What is stored is encrypted because it may be personal data or a secret, and
//! serde's errors quote it (`invalid type: string "hunter2", expected struct User`). An
//! error ends up in logs and answers (CWE-209, CWE-532), so none leaves this
//! crate like that. The types stay, because callers downcast to them.
//!
//! The message is made again from fixed words instead of cut: the type being
//! decoded may be the caller's, with errors of its own that quote what they
//! please, so nothing in it can be told to be safe by how it looks.

use serde::de::Error as _;

/// How serde calls what it found, before the value itself.
const KINDS: [&str; 17] = [
    "boolean",
    "integer",
    "floating point",
    "character",
    "string",
    "byte array",
    "unit value",
    "Option value",
    "newtype struct",
    "sequence",
    "map",
    "enum",
    "unit variant",
    "newtype variant",
    "tuple variant",
    "struct variant",
    "null",
];

/// `error`, of decoding `stored`.
pub(crate) fn msgpack(error: rmp_serde::decode::Error, stored: &[u8]) -> rmp_serde::decode::Error {
    use rmp_serde::decode::Error;
    match error {
        Error::Syntax(message) => Error::Syntax(without_value(&message, stored)),
        // Small integers and booleans are their own marker.
        Error::TypeMismatch(marker) => match marker.to_u8() {
            0x00..=0x7f | 0xe0..=0xff => Error::custom("invalid type: integer"),
            0xc2 | 0xc3 => Error::custom("invalid type: boolean"),
            _ => Error::TypeMismatch(marker),
        },
        // Positions, lengths and failures to read.
        other => other,
    }
}

/// `error`, of decoding one of this crate's own types.
pub(crate) fn json(error: serde_json::Error) -> serde_json::Error {
    // The others are the parser's, which only says what it expected and where.
    if !error.is_data() {
        return error;
    }
    let message = without_value(&error.to_string(), &[]);
    // `serde_json` takes the position back from the end of the text. There is
    // none when a `Value` was decoded.
    match error.line() {
        0 => serde_json::Error::custom(message),
        line => serde_json::Error::custom(format_args!("{message} at line {line} column {}", error.column())),
    }
}

fn without_value(message: &str, stored: &[u8]) -> String {
    for problem in ["invalid type", "invalid value"] {
        let Some(found) = message.strip_prefix(problem).and_then(|rest| rest.strip_prefix(": ")) else {
            continue;
        };
        return match KINDS.iter().find(|kind| found.starts_with(**kind)) {
            Some(kind) => format!("{problem}: {kind}"),
            None => problem.to_string(),
        };
    }
    // The name is the type's, and tells which release wrote the value. But the
    // same words can come from a type that found the name in the data.
    let missing = message
        .strip_prefix("missing field `")
        .and_then(|rest| rest.split_once('`'));
    if let Some((name, _)) = missing {
        let is_stored = stored
            .windows(name.len().max(1))
            .any(|window| window == name.as_bytes());
        return if is_stored {
            "missing field".to_string()
        } else {
            format!("missing field `{name}`")
        };
    }
    ["unknown field", "unknown variant", "duplicate field", "invalid length"]
        .into_iter()
        .find(|problem| message.starts_with(problem))
        .unwrap_or("the value isn't one its type accepts")
        .to_string()
}
