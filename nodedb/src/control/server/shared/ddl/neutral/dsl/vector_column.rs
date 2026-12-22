// SPDX-License-Identifier: BUSL-1.1

//! The `document_strict` column checks of `CREATE VECTOR INDEX`: the target
//! column exists, is a `VECTOR` column, and matches the index `DIM`.

use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::DdlError;
use super::support::ddl_err;
use super::vector_index::CONTEXT;

fn check_vector_dim(
    collection: &str,
    col_name: &str,
    col_dim: u32,
    params_dim: usize,
) -> Result<(), DdlError> {
    if params_dim != 0 && col_dim != 0 && params_dim != col_dim as usize {
        return Err(ddl_err(
            "22023",
            format!(
                "{CONTEXT}: vector dimension mismatch on '{collection}.{col_name}': \
                 index DIM {params_dim} does not match column VECTOR({col_dim})"
            ),
        ));
    }
    Ok(())
}

/// On a `document_strict` collection, validate that the target column exists
/// and is a `VECTOR` column (when named), or that the schema has exactly one
/// `VECTOR` column (when omitted, returning its resolved name), and validate
/// that `params_dim` matches the column's declared dimension when both are non-zero.
pub(super) fn validate_strict_vector_column(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: nodedb_types::TenantId,
    collection: &str,
    field_name: &str,
    params_dim: usize,
) -> Result<Option<String>, DdlError> {
    let Some(coll) = state
        .credentials
        .catalog()
        .get_collection(database_id, tenant_id.as_u64(), collection)
        .map_err(|e| DdlError::from_error_in_context(CONTEXT, &e))?
    else {
        return Ok(None);
    };
    let nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Strict(schema)) =
        &coll.collection_type
    else {
        return Ok(None);
    };

    if field_name.is_empty() {
        let vector_cols: Vec<(&str, u32)> = schema
            .columns
            .iter()
            .filter_map(|c| match c.column_type {
                nodedb_types::columnar::ColumnType::Vector(dim) => Some((c.name.as_str(), dim)),
                _ => None,
            })
            .collect();
        return match vector_cols.as_slice() {
            [] => Err(ddl_err(
                "42703",
                format!("{CONTEXT}: collection '{collection}' has no VECTOR column"),
            )),
            [(col_name, col_dim)] => {
                check_vector_dim(collection, col_name, *col_dim, params_dim)?;
                Ok(Some((*col_name).to_string()))
            }
            _ => {
                let names: Vec<&str> = vector_cols.iter().map(|(n, _)| *n).collect();
                Err(ddl_err(
                    "42702",
                    format!(
                        "{CONTEXT}: collection '{collection}' has multiple VECTOR columns ({}); \
                         specify the column name",
                        names.join(", ")
                    ),
                ))
            }
        };
    }

    match schema.columns.iter().find(|c| c.name == field_name) {
        None => Err(ddl_err(
            "42703",
            format!("{CONTEXT}: column '{field_name}' does not exist on collection '{collection}'"),
        )),
        Some(col) => match col.column_type {
            nodedb_types::columnar::ColumnType::Vector(col_dim) => {
                check_vector_dim(collection, &col.name, col_dim, params_dim)?;
                Ok(None)
            }
            _ => Err(ddl_err(
                "42804",
                format!(
                    "{CONTEXT}: column '{field_name}' on collection '{collection}' is not a VECTOR column"
                ),
            )),
        },
    }
}
