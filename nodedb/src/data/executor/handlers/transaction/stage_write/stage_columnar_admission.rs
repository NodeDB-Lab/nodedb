// SPDX-License-Identifier: BUSL-1.1

//! What a staged columnar row meets before it enters the overlay.
//!
//! The commit install appends every staged row after the transaction
//! committed. No client is left to answer there, and a refused append stops
//! the vShard. So the stage holds each post-image to every rule of the append:
//! a session statement fails here, and a Calvin participant votes abort here.

use nodedb_columnar::RowAdmission;
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::value::Value;

use crate::data::executor::row_image_native::check_columnar_row;

/// Refuse the first of `rows`, post-images in `schema` column order, that is
/// over the row image limit or holds a value its column cannot store. A
/// caller checks every row of a statement before it stages the first.
pub(super) fn check_installable_rows<'a>(
    collection: &str,
    schema: &ColumnarSchema,
    rows: impl IntoIterator<Item = &'a [Value]>,
) -> crate::Result<()> {
    let mut admission = RowAdmission::new(schema);
    for row in rows {
        check_columnar_row(collection, schema, row)?;
        admission.check(row)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "stage_columnar_admission_tests.rs"]
mod tests;
