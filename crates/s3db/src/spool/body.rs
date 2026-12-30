//! How the body of a queued write is stored: as MessagePack binary, so that it takes its own size.
//!
//! Up to 0.8.x it was a list of numbers, where each byte from 128 on takes two. Those entries are read
//! as well, since what is queued is owed also after an upgrade. Those versions take one of today for damaged,
//! and leave it where it is.

use serde::de::value::SeqAccessDeserializer;
use serde::de::{Deserialize, Deserializer, Error, SeqAccess, Visitor};
use serde::ser::Serializer;
use std::fmt;

pub(super) fn serialize<S: Serializer>(body: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_bytes(body)
}

pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    struct Body;

    impl<'de> Visitor<'de> for Body {
        type Value = Vec<u8>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("the body of a write")
        }

        fn visit_bytes<E: Error>(self, body: &[u8]) -> Result<Vec<u8>, E> {
            Ok(body.to_vec())
        }

        fn visit_byte_buf<E: Error>(self, body: Vec<u8>) -> Result<Vec<u8>, E> {
            Ok(body)
        }

        fn visit_seq<A: SeqAccess<'de>>(self, body: A) -> Result<Vec<u8>, A::Error> {
            Vec::deserialize(SeqAccessDeserializer::new(body))
        }
    }

    deserializer.deserialize_byte_buf(Body)
}
