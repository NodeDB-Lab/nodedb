// SPDX-License-Identifier: BUSL-1.1

//! Error constructor for the index DDL paths.

use super::super::super::super::result::DdlError;

pub(super) fn err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}
