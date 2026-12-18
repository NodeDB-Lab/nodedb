// SPDX-License-Identifier: Apache-2.0

//! A catalog and planning helpers for the valid-time write tests.

use crate::catalog::{SqlCatalog, SqlCatalogError};
use crate::error::{Result, SqlError};
use crate::types::*;
use crate::valid_time::ValidTimeWriteError;

fn column(name: &str, data_type: SqlDataType, is_primary_key: bool) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        data_type,
        nullable: !is_primary_key,
        is_primary_key,
        default: None,
        raw_type: None,
        int_width: None,
        float_width: None,
    }
}

/// A collection named `name` on `engine` with an `id` key and a `v` value,
/// or a `ts` time key and a `v` value on timeseries.
pub(crate) fn collection(name: &str, engine: EngineType, bitemporal: bool) -> CollectionInfo {
    let columns = match engine {
        EngineType::Timeseries => vec![
            column("ts", SqlDataType::Timestamp, false),
            column("v", SqlDataType::Int64, false),
        ],
        EngineType::DocumentSchemaless
        | EngineType::DocumentStrict
        | EngineType::KeyValue
        | EngineType::Columnar
        | EngineType::Spatial
        | EngineType::Array
        | EngineType::ContinuousAggregate
        | EngineType::StreamingMaterializedView => vec![
            column("id", SqlDataType::Int64, true),
            column("v", SqlDataType::Int64, false),
        ],
    };
    let primary_key = columns
        .iter()
        .find(|c| c.is_primary_key)
        .map(|c| c.name.clone());
    CollectionInfo {
        name: name.to_string(),
        engine,
        columns,
        primary_key,
        has_auto_tier: false,
        indexes: Vec::new(),
        bitemporal,
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema: CollectionInfo::open_schema_for(engine),
        text_indexes: None,
        vector_indexes: None,
    }
}

/// A catalog holding the given collections, looked up by name.
pub(crate) struct Catalog(pub Vec<CollectionInfo>);

impl SqlCatalog for Catalog {
    fn get_collection(
        &self,
        _: nodedb_types::DatabaseId,
        name: &str,
    ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
        Ok(self.0.iter().find(|c| c.name == name).cloned())
    }
}

/// A catalog with one collection `t` on `engine`.
pub(crate) fn one(engine: EngineType, bitemporal: bool) -> Catalog {
    Catalog(vec![collection("t", engine, bitemporal)])
}

/// The one plan `sql` plans to.
pub(crate) fn plan(sql: &str, catalog: &Catalog) -> Result<SqlPlan> {
    let mut plans = crate::plan_sql(sql, catalog)?;
    assert_eq!(plans.len(), 1, "{sql} plans to one plan: {plans:?}");
    Ok(plans.remove(0))
}

/// The valid-time refusal `sql` gets.
pub(crate) fn refusal(sql: &str, catalog: &Catalog) -> ValidTimeWriteError {
    match plan(sql, catalog) {
        Err(SqlError::ValidTimeWrite(fault)) => fault,
        other => panic!("{sql}: expected a valid-time refusal, got {other:?}"),
    }
}
