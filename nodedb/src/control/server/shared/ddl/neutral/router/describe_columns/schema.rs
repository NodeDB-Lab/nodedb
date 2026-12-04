// SPDX-License-Identifier: BUSL-1.1

//! Describe arms of `string_schema.rs`, in its order.

use crate::control::server::response_shape::types::ColumnSpec;

use super::super::super::{constraint, function, procedure, typeguard};

pub(super) fn describe(upper: &str) -> Option<&'static [ColumnSpec]> {
    if upper.starts_with("SHOW PROCEDURES") {
        return Some(procedure::SHOW_PROCEDURES_COLUMNS);
    }
    if upper.starts_with("SHOW FUNCTIONS") {
        return Some(function::SHOW_FUNCTIONS_COLUMNS);
    }
    if upper.starts_with("SHOW CONSTRAINTS ON ") {
        return Some(constraint::SHOW_CONSTRAINTS_COLUMNS);
    }
    if upper.starts_with("VALIDATE TYPEGUARD ON ") {
        return Some(typeguard::VALIDATE_TYPEGUARD_COLUMNS);
    }
    if upper.starts_with("SHOW TYPEGUARD ON ") {
        return Some(typeguard::SHOW_TYPEGUARD_COLUMNS);
    }
    if upper.starts_with("SHOW TYPEGUARDS") {
        return Some(typeguard::SHOW_TYPEGUARDS_COLUMNS);
    }
    None
}
