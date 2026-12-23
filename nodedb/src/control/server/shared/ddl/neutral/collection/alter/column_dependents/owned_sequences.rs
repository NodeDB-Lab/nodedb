// SPDX-License-Identifier: BUSL-1.1

//! The sequences a dropped `SERIAL` column takes with it.

use sqlparser::dialect::GenericDialect;
use sqlparser::tokenizer::{Token, Tokenizer};

use crate::control::catalog_entry::CatalogEntry;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

use super::guard::ColumnChange;

/// One `DeleteSequence` entry per sequence the collection owns that the
/// column's DEFAULT names and no other column DEFAULT names.
pub(in super::super) fn owned_sequence_drop_entries(
    state: &SharedState,
    change: &ColumnChange<'_>,
) -> Result<Vec<CatalogEntry>, DdlError> {
    let ColumnChange {
        database_id,
        tenant_id,
        coll,
        schema,
        column,
        ..
    } = *change;
    let Some(default) = schema
        .columns
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(column))
        .and_then(|c| c.default.as_deref())
    else {
        return Ok(Vec::new());
    };

    let catalog = state.credentials.catalog();
    let database = database_id.as_u64();
    let committed = catalog
        .load_sequences_for_tenant(database, tenant_id)
        .map_err(|e| DdlError::from_error_in_context("failed to list sequences", &e))?;
    let sequences =
        crate::control::catalog_overlay::resolve_tenant_sequences(database, tenant_id, committed);
    let owned: Vec<String> = crate::control::cascade::sequences::owned_by(sequences, &coll.name)
        .into_iter()
        .filter(|name| default_names_sequence(default, name))
        .collect();
    if owned.is_empty() {
        return Ok(Vec::new());
    }

    let collections = catalog
        .load_collections_for_tenant(database_id, tenant_id)
        .map_err(|e| DdlError::from_error(&e))?;
    let named_elsewhere = |sequence: &str| {
        collections.iter().filter(|c| c.is_active).any(|other| {
            let columns = match &other.collection_type {
                nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Strict(s)) => {
                    &s.columns[..]
                }
                nodedb_types::CollectionType::KeyValue(config) => &config.schema.columns[..],
                _ => &[],
            };
            columns
                .iter()
                .filter(|c| other.name != coll.name || !c.name.eq_ignore_ascii_case(column))
                .filter_map(|c| c.default.as_deref())
                .any(|text| default_names_sequence(text, sequence))
        })
    };

    Ok(owned
        .into_iter()
        .filter(|name| !named_elsewhere(name))
        .map(|name| CatalogEntry::DeleteSequence {
            database_id: database,
            tenant_id,
            name,
            // Frozen by the proposer's stamp.
            target_descriptor_version: 0,
            target_hlc: nodedb_types::Hlc::ZERO,
        })
        .collect())
}

/// Whether DEFAULT text names `sequence` in a string literal, as
/// `nextval('<sequence>')` does.
fn default_names_sequence(default: &str, sequence: &str) -> bool {
    let dialect = GenericDialect {};
    Tokenizer::new(&dialect, default)
        .tokenize()
        .is_ok_and(|tokens| {
            tokens.iter().any(|token| {
                matches!(
                    token,
                    Token::SingleQuotedString(name) if name.eq_ignore_ascii_case(sequence)
                )
            })
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_default_names_its_sequence_by_literal() {
        assert!(default_names_sequence("nextval('t_id_seq')", "t_id_seq"));
        assert!(!default_names_sequence("nextval('t_id_seq_2')", "t_id_seq"));
        assert!(!default_names_sequence("t_id_seq", "t_id_seq"));
    }
}
