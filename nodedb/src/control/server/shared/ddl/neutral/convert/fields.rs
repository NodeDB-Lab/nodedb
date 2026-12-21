// SPDX-License-Identifier: BUSL-1.1

//! The catalog's declared-field record for a converted schema.
//!
//! `DESCRIBE`, enum-label validation and auto-index derivation read
//! `StoredCollection::fields`. A conversion rewrites it from the converted
//! columns, in the spelling `CREATE COLLECTION` stores.

use nodedb_types::columnar::ColumnDef;

/// The declared text each converted column records in `coll.fields`.
///
/// `generated_sources` pairs a generated column with the expression text it
/// was declared with.
pub(super) fn converted_fields(
    columns: &[ColumnDef],
    generated_sources: &[(String, String)],
) -> Vec<(String, String)> {
    columns
        .iter()
        .map(|column| {
            let mut text = column.declared_type_name();
            if !column.nullable {
                text.push_str(" NOT NULL");
            }
            if column.primary_key {
                text.push_str(" PRIMARY KEY");
            }
            if let Some(default) = &column.default {
                text.push_str(" DEFAULT ");
                text.push_str(default);
            }
            if let Some((_, source)) = generated_sources
                .iter()
                .find(|(name, _)| *name == column.name)
            {
                text.push_str(" GENERATED ALWAYS AS (");
                text.push_str(source);
                text.push(')');
            }
            (column.name.clone(), text)
        })
        .collect()
}

#[cfg(test)]
#[path = "fields_tests.rs"]
mod tests;
