// SPDX-License-Identifier: Apache-2.0

//! A `VALUES` row must carry as many values as the named column list, on every
//! engine and for both `INSERT` and `UPSERT`. A row with extra values would drop
//! them, and a row with fewer would leave a named column unbound.

use nodedb_sql::types::{CollectionInfo, ColumnInfo, EngineType, SqlDataType};
use nodedb_sql::{SqlCatalog, SqlCatalogError, SqlError, plan_sql};
use nodedb_types::DatabaseId;

fn column(name: &str, data_type: SqlDataType, is_primary_key: bool) -> ColumnInfo {
    ColumnInfo {
        name: name.into(),
        data_type,
        nullable: !is_primary_key,
        is_primary_key,
        default: None,
        raw_type: None,
        int_width: None,
        float_width: None,
    }
}

fn collection(name: &str, engine: EngineType, key: &str) -> CollectionInfo {
    CollectionInfo {
        name: name.into(),
        engine,
        columns: vec![
            column(key, SqlDataType::String, true),
            column("v", SqlDataType::Int64, false),
        ],
        primary_key: Some(key.into()),
        has_auto_tier: false,
        indexes: Vec::new(),
        bitemporal: false,
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema: CollectionInfo::open_schema_for(engine),
        text_indexes: None,
        vector_indexes: None,
    }
}

struct Catalog;

impl SqlCatalog for Catalog {
    fn get_collection(
        &self,
        _: DatabaseId,
        name: &str,
    ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
        Ok(match name {
            "t_strict" => Some(collection("t_strict", EngineType::DocumentStrict, "id")),
            "t_schemaless" => Some(collection(
                "t_schemaless",
                EngineType::DocumentSchemaless,
                "id",
            )),
            "t_columnar" => Some(collection("t_columnar", EngineType::Columnar, "id")),
            "t_kv" => Some(collection("t_kv", EngineType::KeyValue, "key")),
            _ => None,
        })
    }

    fn lookup_array(&self, _name: &str) -> Option<nodedb_sql::types::ArrayCatalogView> {
        None
    }

    fn array_exists(&self, _name: &str) -> bool {
        false
    }
}

const TABLES: [(&str, &str); 4] = [
    ("t_strict", "id"),
    ("t_schemaless", "id"),
    ("t_columnar", "id"),
    ("t_kv", "key"),
];

#[test]
fn a_row_with_extra_or_missing_values_is_refused_on_every_engine() {
    for (table, key) in TABLES {
        for verb in ["INSERT", "UPSERT"] {
            for values in ["('a', 1, 2)", "('a')"] {
                let sql = format!("{verb} INTO {table} ({key}, v) VALUES {values}");
                match plan_sql(&sql, &Catalog) {
                    Err(SqlError::Arity { .. }) => {}
                    other => panic!("{sql}: expected Arity, got {other:?}"),
                }
            }
        }
    }
}

#[test]
fn a_row_that_matches_its_column_list_plans_on_every_engine() {
    for (table, key) in TABLES {
        for verb in ["INSERT", "UPSERT"] {
            let sql = format!("{verb} INTO {table} ({key}, v) VALUES ('a', 1), ('b', 2)");
            plan_sql(&sql, &Catalog).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    }
}

#[test]
fn a_later_row_with_the_wrong_width_refuses_the_whole_statement() {
    for (table, key) in TABLES {
        let sql = format!("INSERT INTO {table} ({key}, v) VALUES ('a', 1), ('b')");
        assert!(
            matches!(plan_sql(&sql, &Catalog), Err(SqlError::Arity { .. })),
            "{sql}"
        );
    }
}
