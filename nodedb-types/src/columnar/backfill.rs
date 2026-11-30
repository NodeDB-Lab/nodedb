// SPDX-License-Identifier: Apache-2.0

//! [`ColumnBackfill`]: the value a row written before its column existed
//! reads for the column.

use serde::{Deserialize, Serialize};

use crate::json_msgpack::MsgpackResult;
use crate::value::Value;
use crate::{value_from_msgpack, value_to_msgpack};

/// The value every row stored before `ALTER ... ADD COLUMN` reads for the
/// added column.
///
/// The ALTER evaluates the column DEFAULT once and stores the result here.
/// Every reader decodes the same bytes, so every old row reads one value on
/// every node and on every read path. The value is held as MessagePack, the
/// lossless encoding of [`Value`].
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct ColumnBackfill {
    msgpack: Vec<u8>,
}

impl ColumnBackfill {
    /// Encode `value` as the backfill of a column.
    pub fn from_value(value: &Value) -> zerompk::Result<Self> {
        Ok(Self {
            msgpack: value_to_msgpack(value)?,
        })
    }

    /// The value an old row reads for the column.
    pub fn value(&self) -> MsgpackResult<Value> {
        value_from_msgpack(&self.msgpack)
    }

    /// Bytes of the value's MessagePack: what it adds to a rendered row
    /// image beyond its key.
    pub fn encoded_len(&self) -> usize {
        self.msgpack.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_backfill_reads_back_the_value_it_encodes() {
        for value in [
            Value::Integer(7),
            Value::String("north".into()),
            Value::Float(1.5),
            Value::Bool(true),
            Value::Null,
        ] {
            let backfill = ColumnBackfill::from_value(&value).expect("encodes");
            assert_eq!(backfill.value().expect("decodes"), value);
        }
    }
}
