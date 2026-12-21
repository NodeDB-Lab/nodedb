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
#[path = "document_event_tests.rs"]
mod tests;
