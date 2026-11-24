// SPDX-License-Identifier: BUSL-1.1

//! Public document event images prepared before source commit.
//!
//! Both images encode as MessagePack `bin`, the old image as `nil` when the
//! row had none, so each costs its length plus a 5-byte header at most in a
//! write-set part. The valid interval adds two `int 64` values.

use zerompk::{Read, Write};

/// The MessagePack `nil` marker.
const NIL: u8 = 0xc0;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DocumentPutEvent {
    pub new_value: Vec<u8>,
    pub old_value: Option<Vec<u8>>,
    /// The stored valid interval `(valid_from_ms, valid_until_ms)` of the
    /// version the put wrote. A document body holds no interval, so the
    /// event carries it beside the image.
    pub valid_interval: (i64, i64),
}

impl zerompk::ToMessagePack for DocumentPutEvent {
    fn write<W: Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        writer.write_array_len(4)?;
        writer.write_binary(&self.new_value)?;
        match &self.old_value {
            Some(old) => writer.write_binary(old)?,
            None => writer.write_nil()?,
        }
        writer.write_i64(self.valid_interval.0)?;
        writer.write_i64(self.valid_interval.1)
    }
}

impl<'a> zerompk::FromMessagePack<'a> for DocumentPutEvent {
    fn read<R: Read<'a>>(reader: &mut R) -> zerompk::Result<Self> {
        reader.check_array_len(4)?;
        let new_value = reader.read_binary()?.into_owned();
        let old_value = if reader.peek_marker()? == NIL {
            reader.read_nil()?;
            None
        } else {
            Some(reader.read_binary()?.into_owned())
        };
        let valid_from_ms = reader.read_i64()?;
        let valid_until_ms = reader.read_i64()?;
        Ok(Self {
            new_value,
            old_value,
            valid_interval: (valid_from_ms, valid_until_ms),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_images_round_trip_as_bin() {
        for old_value in [None, Some(vec![0xff; 300])] {
            let event = DocumentPutEvent {
                new_value: vec![0x80; 300],
                old_value,
                valid_interval: (100, 200),
            };
            let bytes = zerompk::to_msgpack_vec(&event).expect("encode");
            // An array header, two `bin 16` headers or one and a `nil`, one
            // byte per image byte, and two `int 64` bounds.
            let images = 300 + event.old_value.as_ref().map_or(0, Vec::len);
            assert!(
                bytes.len() <= 1 + 2 * 3 + images + 2 * 9,
                "{} bytes",
                bytes.len()
            );
            let decoded: DocumentPutEvent = zerompk::from_msgpack(&bytes).expect("decode");
            assert_eq!(decoded, event);
        }
    }
}
