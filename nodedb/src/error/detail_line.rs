// SPDX-License-Identifier: BUSL-1.1

//! The secondary line an error shows beside its message.

use super::types::Error;

impl Error {
    /// The line PostgreSQL sends as DETAIL beside this error's message, when
    /// the error carries one. Every protocol that renders the error sends it.
    pub fn detail_line(&self) -> Option<&str> {
        if let Error::InvalidColumnReference {
            secondary: Some(secondary),
            ..
        } = self
        {
            return Some(secondary.as_str());
        }
        None
    }

    /// The line PostgreSQL sends as HINT beside this error's message, when
    /// the error carries one.
    pub fn hint_line(&self) -> Option<String> {
        match self {
            Error::VectorIndexNotFound { collection, column }
            | Error::DataPlane(crate::bridge::envelope::ErrorCode::VectorIndexNotFound {
                collection,
                column,
            }) => Some(format!("CREATE VECTOR INDEX ON {collection} ({column})")),
            _ => None,
        }
    }
}
