// SPDX-License-Identifier: BUSL-1.1

//! A streaming materialized view as a read-only relation.
//!
//! The relation's columns are the `GROUP BY` columns, one column per aggregate
//! output, and a trailing `finalized` boolean column.

use nodedb_sql::SqlCatalogError;
use nodedb_sql::types::{CollectionInfo, ColumnInfo, EngineType, SqlDataType};
use nodedb_types::DatabaseId;

use crate::control::security::catalog::SystemCatalog;
use crate::event::streaming_mv::StreamingMvDef;
use crate::event::streaming_mv::types::{AggDef, AggFunction};

use super::type_convert::convert_collection_type;

/// The relation of streaming materialized view `name`, or `None` when `name`
/// is not one of `tenant_id`'s streaming MVs in `database_id`.
pub(super) fn streaming_mv_relation(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
) -> Result<Option<CollectionInfo>, SqlCatalogError> {
    let Some(def) = catalog
        .get_streaming_mv(database_id, tenant_id, name)
        .map_err(|e| catalog_error(name, &e))?
    else {
        return Ok(None);
    };

    let source_columns = match catalog.get_change_stream(database_id, tenant_id, &def.source_stream)
    {
        Ok(Some(stream)) => {
            match catalog.get_collection(database_id, tenant_id, &stream.collection) {
                Ok(Some(stored)) => {
                    let (_, columns, _) = convert_collection_type(&stored);
                    columns
                }
                _ => Vec::new(),
            }
        }
        _ => Vec::new(),
    };

    Ok(Some(CollectionInfo {
        name: name.to_string(),
        engine: EngineType::StreamingMaterializedView,
        columns: relation_columns(&def, &source_columns),
        primary_key: None,
        has_auto_tier: false,
        indexes: Vec::new(),
        bitemporal: false,
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema: false,
        text_indexes: Some(nodedb_sql::types::TextIndexFields::default()),
        vector_indexes: Some(Vec::new()),
    }))
}

fn derived_col(name: impl Into<String>, data_type: SqlDataType, nullable: bool) -> ColumnInfo {
    ColumnInfo {
        name: name.into(),
        data_type,
        nullable,
        is_primary_key: false,
        default: None,
        raw_type: None,
        int_width: None,
        float_width: None,
    }
}

fn relation_columns(def: &StreamingMvDef, source: &[ColumnInfo]) -> Vec<ColumnInfo> {
    let mut columns = Vec::with_capacity(def.group_by_columns.len() + def.aggregates.len() + 1);
    for col in &def.group_by_columns {
        columns.push(derived_col(col.clone(), SqlDataType::String, true));
    }
    for agg in &def.aggregates {
        columns.push(derived_col(
            agg.output_name.clone(),
            aggregate_output_type(agg, source),
            true,
        ));
    }
    columns.push(derived_col("finalized", SqlDataType::Bool, false));
    columns
}

fn aggregate_output_type(agg: &AggDef, source: &[ColumnInfo]) -> SqlDataType {
    let source_col_type = agg
        .source_field()
        .and_then(|field| source.iter().find(|c| c.name == field))
        .map(|c| &c.data_type);

    match agg.function {
        AggFunction::Count => SqlDataType::Int64,
        AggFunction::Avg => SqlDataType::Float64,
        AggFunction::Sum => match source_col_type {
            Some(SqlDataType::Int64) => SqlDataType::Int64,
            Some(SqlDataType::Decimal(_)) => SqlDataType::Decimal(None),
            _ => SqlDataType::Float64,
        },
        AggFunction::Min | AggFunction::Max => {
            source_col_type.cloned().unwrap_or(SqlDataType::Unknown)
        }
    }
}

fn catalog_error(relation: &str, err: &dyn std::fmt::Display) -> SqlCatalogError {
    SqlCatalogError::Unreadable {
        relation: relation.to_string(),
        detail: err.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relation_columns_include_group_by_aggs_and_finalized() {
        let def = StreamingMvDef {
            database_id: DatabaseId::new(1),
            tenant_id: 0,
            name: "mv_orders".to_string(),
            source_stream: "orders_stream".to_string(),
            group_by_columns: vec!["region".to_string()],
            aggregates: vec![
                AggDef {
                    output_name: "cnt".to_string(),
                    function: AggFunction::Count,
                    input_expr: String::new(),
                },
                AggDef {
                    output_name: "total_amount".to_string(),
                    function: AggFunction::Sum,
                    input_expr: "amount".to_string(),
                },
                AggDef {
                    output_name: "avg_amount".to_string(),
                    function: AggFunction::Avg,
                    input_expr: "amount".to_string(),
                },
                AggDef {
                    output_name: "min_amount".to_string(),
                    function: AggFunction::Min,
                    input_expr: "amount".to_string(),
                },
            ],
            filter_expr: None,
            owner: "admin".to_string(),
            created_at: 0,
        };
        let source = vec![derived_col("amount", SqlDataType::Int64, false)];
        let cols = relation_columns(&def, &source);
        assert_eq!(cols.len(), 6);
        assert_eq!(cols[0].name, "region");
        assert_eq!(cols[0].data_type, SqlDataType::String);
        assert!(cols[0].nullable);

        assert_eq!(cols[1].name, "cnt");
        assert_eq!(cols[1].data_type, SqlDataType::Int64);

        assert_eq!(cols[2].name, "total_amount");
        assert_eq!(cols[2].data_type, SqlDataType::Int64);

        assert_eq!(cols[3].name, "avg_amount");
        assert_eq!(cols[3].data_type, SqlDataType::Float64);

        assert_eq!(cols[4].name, "min_amount");
        assert_eq!(cols[4].data_type, SqlDataType::Int64);

        assert_eq!(cols[5].name, "finalized");
        assert_eq!(cols[5].data_type, SqlDataType::Bool);
        assert!(!cols[5].nullable);
    }
}
