// SPDX-License-Identifier: BUSL-1.1

//! Shaping of one source row into the row an orchestrated write consumes.

use nodedb_query::working_field::is_working_field;

use crate::bridge::expr_eval::ComputedColumn;

/// The column map of a source relation, decoded once per statement.
pub(crate) struct RowShaper {
    /// One entry per target column: its `alias` is the target column and its
    /// `expr` reads the source row. Empty passes each row through.
    columns: Vec<ComputedColumn>,
}

impl RowShaper {
    /// Decode a serialized `Vec<ComputedColumn>`. Empty bytes pass every row
    /// through unchanged.
    pub(crate) fn decode(column_map: &[u8]) -> crate::Result<Self> {
        let columns = if column_map.is_empty() {
            Vec::new()
        } else {
            zerompk::from_msgpack(column_map).map_err(|e| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("source column map: {e}"),
            })?
        };
        Ok(Self { columns })
    }

    /// Shape one msgpack source row. The row is a document body, a plain map
    /// or a native object, and its fields keep their native types. A source
    /// column absent from the row yields SQL NULL, as on every other
    /// projection path. A division by zero in a bound expression fails the
    /// statement instead of writing NULL.
    pub(crate) fn shape(
        &self,
        row: Vec<u8>,
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> crate::Result<Vec<u8>> {
        if self.columns.is_empty() {
            return Ok(row);
        }
        let row = nodedb_types::decode_object(&row).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("source row of {} bytes does not decode: {e}", row.len()),
        })?;
        self.shape_value(&row, crs)
    }

    /// Shape one decoded source row.
    ///
    /// A row passed through whole leaves out every working key a query tail
    /// keeps, so the write never stores one.
    pub(crate) fn shape_value(
        &self,
        row: &nodedb_types::Value,
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> crate::Result<Vec<u8>> {
        if self.columns.is_empty() {
            return match row {
                nodedb_types::Value::Object(fields)
                    if fields.keys().any(|key| is_working_field(key)) =>
                {
                    let mut fields = fields.clone();
                    fields.retain(|key, _| !is_working_field(key));
                    encode_row(&nodedb_types::Value::Object(fields))
                }
                _ => encode_row(row),
            };
        }
        let mut shaped = std::collections::HashMap::with_capacity(self.columns.len());
        for column in &self.columns {
            shaped.insert(column.alias.clone(), column.expr.eval(row, crs)?);
        }
        encode_row(&nodedb_types::Value::Object(shaped))
    }
}

/// Encode a shaped row as a native object, so the write keeps each value's
/// type: a Decimal stays a Decimal, never its text.
fn encode_row(row: &nodedb_types::Value) -> crate::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(row).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("shaped source row: {e}"),
    })
}

#[cfg(test)]
#[path = "shape_tests.rs"]
mod tests;
