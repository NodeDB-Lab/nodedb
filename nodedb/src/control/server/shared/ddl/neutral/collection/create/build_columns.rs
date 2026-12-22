// SPDX-License-Identifier: BUSL-1.1

//! Column checks and derived column definitions for [`build`](super::build):
//! the generated fields of a schemaless collection, and the composite
//! PRIMARY KEY refusal.

use super::super::super::super::result::DdlError;
use super::build_flags::err;

/// The generated fields stored in `StoredCollection::field_defs`: one field
/// definition per `GENERATED ALWAYS AS (expr)` column on schemaless and
/// columnar-family collections (`columnar`, `spatial`, `timeseries`). Strict
/// and key-value collections keep generated columns on their `StrictSchema`.
pub(in crate::control::server::shared::ddl::neutral::collection) fn schemaless_generated_fields(
    collection_type: &nodedb_types::CollectionType,
    columns: &[(String, String)],
) -> Result<Vec<crate::control::security::catalog::FieldDefinition>, DdlError> {
    if !matches!(
        collection_type,
        nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Schemaless)
            | nodedb_types::CollectionType::Columnar(_)
    ) {
        return Ok(Vec::new());
    }
    let mut defs = Vec::new();
    for (name, type_str) in columns {
        let clause = nodedb_sql::ddl_ast::collection_type::parse_generated_clause(type_str)
            .map_err(|e| err("42601", e.to_string()))?;
        if let Some(clause) = clause {
            defs.push(crate::control::security::catalog::FieldDefinition {
                name: name.clone(),
                field_type: String::new(),
                default_expr: String::new(),
                value_expr: clause.expr_json,
                assert_expr: String::new(),
                readonly: false,
                sequence_name: None,
                is_generated: true,
                generated_deps: clause.deps,
            });
        }
    }
    Ok(defs)
}

/// Refuse a composite PRIMARY KEY on an engine that keys a row by one value.
///
/// Only a plain columnar or spatial collection keys its rows by every key
/// column. A document, key-value, or timeseries collection would key by one
/// column and silently merge rows that share it.
pub(super) fn refuse_unsupported_composite_key(
    collection_type: &nodedb_types::CollectionType,
    declared_primary_key: &[String],
) -> Result<(), DdlError> {
    if declared_primary_key.len() < 2
        || collection_type.is_plain_columnar()
        || collection_type.is_spatial()
    {
        return Ok(());
    }
    Err(err(
        "0A000",
        format!(
            "a composite PRIMARY KEY ({}) is supported only on columnar and spatial \
             collections; declare one PRIMARY KEY column on this engine",
            declared_primary_key.join(", ")
        ),
    ))
}
