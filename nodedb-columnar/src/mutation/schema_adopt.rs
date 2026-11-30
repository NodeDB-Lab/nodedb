// SPDX-License-Identifier: Apache-2.0

//! A live engine adopts the schema `ALTER ... ADD COLUMN` produced.

use nodedb_types::columnar::ColumnarSchema;

use crate::error::ColumnarError;

use super::engine::MutationEngine;

impl MutationEngine {
    /// Adopt `schema`, the collection's schema after `ALTER ... ADD COLUMN`.
    ///
    /// `schema` must start with every column of the engine's schema, in
    /// order, with the same name, type and key role. Each column after them
    /// is appended to the memtable, and every buffered row takes the
    /// column's backfill, or NULL. Those rows read the same value after they
    /// flush. A flushed segment keeps the columns it was written with, and a
    /// read fills each later column with its backfill.
    ///
    /// Each held column takes its `added_at_version` and backfill from
    /// `schema`. A `schema` equal to the engine's changes nothing.
    ///
    /// `SchemaNotExtended` when `schema` drops, reorders, or retypes a held
    /// column. The engine is left unchanged then.
    pub fn adopt_schema(&mut self, schema: &ColumnarSchema) -> Result<(), ColumnarError> {
        let held = self.schema.columns.len();
        let refuse = |reason: String| ColumnarError::SchemaNotExtended {
            collection: self.collection.clone(),
            reason,
        };
        if schema.columns.len() < held {
            return Err(refuse(format!(
                "it holds {} columns, the engine holds {held}",
                schema.columns.len()
            )));
        }
        for (idx, (current, next)) in self.schema.columns.iter().zip(&schema.columns).enumerate() {
            if current.name != next.name
                || current.column_type != next.column_type
                || current.primary_key != next.primary_key
            {
                return Err(refuse(format!(
                    "column {idx} is '{}' {} in the engine and '{}' {} in the schema",
                    current.name, current.column_type, next.name, next.column_type
                )));
            }
        }
        if let Some(key) = schema.columns[held..].iter().find(|c| c.primary_key) {
            return Err(refuse(format!(
                "added column '{}' is a key column",
                key.name
            )));
        }

        // Every check passed, so the memtable widens column by column with no
        // partial state left on an error the checks rule out.
        for def in &schema.columns[held..] {
            self.memtable.add_backfilled_column(def.clone())?;
        }
        self.memtable.adopt_column_metadata(schema);
        self.schema = schema.clone();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::columnar::{ColumnBackfill, ColumnDef, ColumnType, ColumnarSchema};
    use nodedb_types::value::Value;

    use crate::error::ColumnarError;
    use crate::mutation::MutationEngine;

    fn base() -> ColumnarSchema {
        ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Int64),
        ])
        .expect("valid")
    }

    fn with_region(backfill: Option<&str>) -> ColumnarSchema {
        let mut region = ColumnDef::nullable("region", ColumnType::String);
        region.added_at_version = 2;
        region.backfill = backfill
            .map(|s| ColumnBackfill::from_value(&Value::String(s.into())).expect("encodes"));
        base().with_added_columns(&[region]).expect("widens")
    }

    /// Rows buffered before the adopt read the backfill, and rows written
    /// after it carry their own value.
    #[test]
    fn buffered_rows_take_the_backfill_and_later_rows_their_value() {
        let mut engine = MutationEngine::new("t".into(), base());
        engine
            .insert(&[Value::Integer(1), Value::Integer(10)], 1)
            .expect("insert");

        engine
            .adopt_schema(&with_region(Some("north")))
            .expect("adopts");
        assert_eq!(engine.schema().columns.len(), 3);
        assert_eq!(engine.schema().version, 2);
        engine
            .insert(
                &[
                    Value::Integer(2),
                    Value::Integer(20),
                    Value::String("south".into()),
                ],
                2,
            )
            .expect("insert");

        let first = engine.get_memtable_row(0).expect("read").expect("row 0");
        assert_eq!(first[2], Value::String("north".into()));
        let second = engine.get_memtable_row(1).expect("read").expect("row 1");
        assert_eq!(second[2], Value::String("south".into()));
    }

    #[test]
    fn adopting_the_same_schema_changes_nothing() {
        let mut engine = MutationEngine::new("t".into(), with_region(None));
        engine
            .insert(&[Value::Integer(1), Value::Integer(10), Value::Null], 1)
            .expect("insert");
        engine.adopt_schema(&with_region(None)).expect("adopts");
        assert_eq!(engine.schema().columns.len(), 3);
        assert_eq!(engine.memtable().row_count(), 1);
    }

    #[test]
    fn a_schema_that_drops_or_retypes_a_column_is_refused() {
        let mut engine = MutationEngine::new("t".into(), with_region(None));
        assert!(matches!(
            engine.adopt_schema(&base()),
            Err(ColumnarError::SchemaNotExtended { .. })
        ));
        let retyped = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::String),
            ColumnDef::nullable("region", ColumnType::String),
        ])
        .expect("valid");
        assert!(matches!(
            engine.adopt_schema(&retyped),
            Err(ColumnarError::SchemaNotExtended { .. })
        ));
        assert_eq!(engine.schema(), &with_region(None));
    }
}
