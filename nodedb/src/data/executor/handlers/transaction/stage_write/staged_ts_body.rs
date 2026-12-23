// SPDX-License-Identifier: BUSL-1.1

//! The body a staged timeseries row stores in the transaction overlay.
//!
//! A read inside the transaction returns the staged row, so the row must
//! carry the types a committed row reads with. Each declared DECIMAL, UUID
//! and BOOLEAN cell is typed once, here, by the reader the committed ingest
//! uses ([`declared_value`]): a DECIMAL fitted to its typmod, a UUID in
//! canonical text. A decimal in a TEXT or SYMBOL column is its text. The
//! body is a native object, so those types survive to the overlay merge and
//! the staged aggregate fold.

use nodedb_types::Value;

use crate::data::executor::core_loop::CoreLoop;
use crate::engine::timeseries::declared_cell::declared_value;
use crate::types::{DatabaseId, TenantId};

impl CoreLoop {
    /// The overlay body of the staged row `row` of `collection`.
    ///
    /// `Err` when a declared cell does not read as its type (SQLSTATE
    /// `22P02`, `42804` or `22003`, as a committed ingest refuses it), or
    /// when the row does not encode.
    pub(in crate::data::executor) fn staged_ts_body(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
        row: Value,
    ) -> crate::Result<Vec<u8>> {
        let exact = self.declared_ts_exact_columns(database_id, tid, collection);
        let Value::Object(mut fields) = row else {
            return Err(crate::Error::BadRequest {
                detail: format!("a staged row of timeseries '{collection}' is not an object"),
            });
        };
        for (name, value) in fields.iter_mut() {
            let Some((column, ty)) = exact
                .iter()
                .find(|(column, _)| column.eq_ignore_ascii_case(name))
            else {
                continue;
            };
            if let Some(typed) = declared_value(column, *ty, value)? {
                *value = typed;
            }
        }
        zerompk::to_msgpack_vec(&Value::Object(fields)).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("staged row of timeseries '{collection}': {e}"),
        })
    }
}

#[cfg(test)]
#[path = "staged_ts_body_tests.rs"]
mod tests;
