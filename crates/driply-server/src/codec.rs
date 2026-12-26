//! The binary encoding of the Raft log and of Raft messages.
//!
//! The pilot wrote both as JSON, which cost about four bytes per byte of a value (bytes
//! become lists of numbers) and has no NaN or infinity. Now each is a two-byte header,
//! [`MAGIC`] then [`VERSION`], followed by bincode 1 with variable-length integers: a
//! byte of a value costs one byte, and every `f32` four.
//!
//! [`decode`] still reads JSON (it starts with `{` or `[`, never with [`MAGIC`]), so a
//! log written by an earlier build, and messages from a peer not yet upgraded, are read
//! as before. Everything is written in the new format.
//!
//! Bincode is not self-describing: a type's fields are read in order, and a field added
//! later cannot be skipped by an older reader. Changing a logged type therefore needs a
//! new [`VERSION`] (or a new command version), never a silently added field.

use bincode::Options;
use serde::de::DeserializeOwned;
use serde::Serialize;

/// First byte of the binary format. JSON never starts with it.
pub const MAGIC: u8 = 0xB1;
/// The format's version, the second byte.
pub const VERSION: u8 = 1;
/// The most bytes one decoded value may take (a corrupt length cannot allocate more).
const LIMIT: u64 = 64 * 1024 * 1024;

fn options() -> impl Options {
    bincode::DefaultOptions::new().with_varint_encoding().with_little_endian().with_limit(LIMIT)
}

/// `value` in the binary format.
pub fn encode<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, String> {
    let mut out = vec![MAGIC, VERSION];
    options().serialize_into(&mut out, value).map_err(|e| e.to_string())?;
    Ok(out)
}

/// A value in the binary format, or in the JSON of earlier builds.
pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, String> {
    match bytes {
        [MAGIC, VERSION, rest @ ..] => {
            let mut de = rest;
            let value = options().deserialize_from(&mut de).map_err(|e| e.to_string())?;
            if !de.is_empty() {
                return Err(format!("{} bytes after the value", de.len()));
            }
            Ok(value)
        }
        [MAGIC, v, ..] => Err(format!("binary format version {v} is not known to this build")),
        _ => serde_json::from_slice(bytes).map_err(|e| e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, Op};

    fn command() -> Command {
        Command::batch(
            7,
            "cmd-1",
            42,
            vec![
                Op::Put { collection: "docs".into(), id: "é\"x".into(), value: vec![0, 255, 7] },
                Op::Remember {
                    memory_id: "m".into(),
                    owner: "a".into(),
                    scope: "s".into(),
                    kind: "semantic".into(),
                    content: "line\nbreak".into(),
                    model: "m".into(),
                    embedding: vec![f32::NAN, -1.5e-12, f32::INFINITY],
                    source_refs: vec!["r".into()],
                    confidence: 0.5,
                    expires_at_ms: u64::MAX,
                },
            ],
        )
    }

    #[test]
    fn values_round_trip_even_numbers_json_cannot_hold() {
        let cmd = command();
        let back: Command = decode(&encode(&cmd).unwrap()).unwrap();
        // NaN != NaN: compare the encodings.
        assert_eq!(encode(&back).unwrap(), encode(&cmd).unwrap());
        let Op::Remember { embedding, .. } = &back.ops[1] else { panic!() };
        assert!(embedding[0].is_nan() && embedding[2].is_infinite());
    }

    #[test]
    fn json_from_earlier_builds_is_still_read() {
        let mut cmd = command();
        cmd.ops.truncate(1);
        let json = serde_json::to_vec(&cmd).unwrap();
        let back: Command = decode(&json).unwrap();
        assert_eq!(encode(&back).unwrap(), encode(&cmd).unwrap());
    }

    #[test]
    fn bytes_cost_one_byte_each() {
        let cmd = Command::batch(
            1,
            "c",
            1,
            vec![Op::Put { collection: "c".into(), id: "i".into(), value: vec![200; 100_000] }],
        );
        let n = encode(&cmd).unwrap().len();
        assert!((100_000..100_200).contains(&n), "{n}");
        assert!(serde_json::to_vec(&cmd).unwrap().len() > 350_000);
    }

    #[test]
    fn bad_input_is_an_error_not_a_panic_or_a_huge_allocation() {
        assert!(decode::<Command>(&[MAGIC, 9, 1, 2]).unwrap_err().contains("version 9"));
        assert!(decode::<Command>(&[MAGIC, VERSION]).is_err());
        // A length prefix claiming 2^60 bytes.
        let mut huge = vec![MAGIC, VERSION, 1, 7, 252];
        huge.extend_from_slice(&(1u64 << 60).to_le_bytes());
        assert!(decode::<Command>(&huge).is_err());
        let mut extra = encode(&command()).unwrap();
        extra.push(0);
        assert!(decode::<Command>(&extra).unwrap_err().contains("after the value"));
    }
}
