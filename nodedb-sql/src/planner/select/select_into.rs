// SPDX-License-Identifier: Apache-2.0

//! Refusal for standalone `SELECT ... INTO` clauses.
//!
//! Procedural blocks strip `SELECT ... INTO <var>` before planning the inner
//! query, so any remaining `select.into` clause is an unsupported SQL
//! `SELECT ... INTO <table>` statement.

use sqlparser::ast::Select;

use crate::error::{Result, SqlError};

/// Refuse `SELECT ... INTO` with a feature-not-supported error.
pub(super) fn refuse_select_into(select: &Select) -> Result<()> {
    if select.into.is_some() {
        return Err(SqlError::FeatureNotSupported {
            detail: "SELECT INTO is not supported; create the collection, then use INSERT INTO ... SELECT".into(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use nodedb_types::DatabaseId;

    use crate::error::SqlError;
    use crate::types::{CollectionInfo, EngineType, SqlCatalog, SqlCatalogError};

    struct OneTableCatalog;

    impl SqlCatalog for OneTableCatalog {
        fn get_collection(
            &self,
            _database_id: DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            if name != "src" {
                return Ok(None);
            }
            Ok(Some(CollectionInfo {
                name: "src".into(),
                engine: EngineType::DocumentSchemaless,
                columns: Vec::new(),
                primary_key: Some("id".into()),
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: false,
                text_indexes: None,
                vector_indexes: None,
            }))
        }
    }

    #[test]
    fn select_into_forms_are_refused() {
        for sql in [
            "SELECT 1 INTO dst",
            "SELECT * INTO dst FROM src",
            "SELECT * INTO TEMP dst FROM src",
            "SELECT id INTO dst FROM (SELECT id FROM src) AS s",
            "SELECT id INTO dst FROM src UNION SELECT id FROM src",
        ] {
            let err =
                crate::plan_sql(sql, &OneTableCatalog).expect_err(&format!("must refuse: {sql}"));
            assert!(
                matches!(err, SqlError::FeatureNotSupported { .. }),
                "expected FeatureNotSupported for `{sql}`, got {err:?}"
            );
        }
    }
}
