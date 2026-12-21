// SPDX-License-Identifier: BUSL-1.1

//! MessagePack encoding for persisted deferred-action records.
//!
//! Kept apart from the record definition so the durable shape has one place to
//! change, and apart from the store so the encoding is testable without redb.

use super::record::{ActionKey, FailedAction};

/// Encode an action for storage.
pub fn encode_action(action: &FailedAction) -> crate::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(action).map_err(|e| serialization_error(format!("encode action: {e}")))
}

/// Decode a stored action.
pub fn decode_action(bytes: &[u8]) -> crate::Result<FailedAction> {
    zerompk::from_msgpack::<FailedAction>(bytes)
        .map_err(|e| serialization_error(format!("decode action: {e}")))
}

/// Encode an action key for use as a storage key.
pub fn encode_key(key: &ActionKey) -> crate::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(key).map_err(|e| serialization_error(format!("encode action key: {e}")))
}

fn serialization_error(detail: String) -> crate::Error {
    crate::Error::Serialization {
        format: "msgpack".into(),
        detail,
    }
}

#[cfg(test)]
#[path = "codec_tests.rs"]
mod tests;
