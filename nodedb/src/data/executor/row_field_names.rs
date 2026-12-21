// SPDX-License-Identifier: BUSL-1.1

//! The refusal of a stored body whose field name is not text.
//!
//! A document field name is a string. A plain MessagePack body can carry a
//! map key of any kind, at any depth, and such a key has no field name to
//! read back. Every stored document row and edge passes
//! [`check_field_names`] before it installs, so no stored body holds one.

use nodedb_types::{NonStringKey, find_body_non_string_key};

use crate::bridge::envelope::ErrorCode;

use super::row_image_limit::shown_id;

/// The refusal of a body of row `row_id` in `collection` that holds `key`.
pub(crate) fn non_string_key_refusal(
    collection: &str,
    row_id: &str,
    key: &NonStringKey,
) -> ErrorCode {
    ErrorCode::DataException {
        detail: format!(
            "row '{}' of '{collection}': {key}; send every map key as a string",
            shown_id(row_id)
        ),
    }
}

/// Refuse a body of row `row_id` in `collection` that is a plain map with
/// a key that is not a string at any depth.
pub(crate) fn check_field_names(collection: &str, row_id: &str, body: &[u8]) -> crate::Result<()> {
    match find_body_non_string_key(body) {
        Some(key) => Err(crate::Error::DataPlane(non_string_key_refusal(
            collection, row_id, &key,
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
#[path = "row_field_names_tests.rs"]
mod tests;
