// SPDX-License-Identifier: Apache-2.0

//! A raw timeseries scan with an OFFSET, DISTINCT or window function.
//!
//! `SqlPlan::TimeseriesScan` has no slot for any of the three. The scan
//! reads every row that passes its filters, and a `SqlPlan::Subquery` tail
//! applies the clause over those rows. The scan never takes the LIMIT or
//! the sort: a cut before the skip, the dedup or the window drops rows the
//! query needs.

use nodedb_sql::types::{CollectionInfo, ColumnInfo, EngineType, SqlDataType};
use nodedb_sql::{SqlCatalog, SqlCatalogError, SqlPlan, plan_sql};
use nodedb_types::DatabaseId;

struct Catalog;

fn column(name: &str, data_type: SqlDataType, raw: &str) -> ColumnInfo {
    ColumnInfo {
        name: name.into(),
        data_type,
        nullable: true,
        is_primary_key: false,
        default: None,
        raw_type: Some(raw.into()),
        int_width: None,
        float_width: None,
    }
}

impl SqlCatalog for Catalog {
    fn get_collection(
        &self,
        _: DatabaseId,
        name: &str,
    ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
        if name != "m" {
            return Ok(None);
        }
        Ok(Some(CollectionInfo {
            name: name.into(),
            engine: EngineType::Timeseries,
            columns: vec![
                column("ts", SqlDataType::Int64, "BIGINT TIME_KEY"),
                column("g", SqlDataType::Int64, "INT"),
                column("v", SqlDataType::Int64, "INT"),
            ],
            primary_key: None,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(EngineType::Timeseries),
            text_indexes: None,
            vector_indexes: None,
        }))
    }

    fn lookup_array(&self, _name: &str) -> Option<nodedb_sql::types::ArrayCatalogView> {
        None
    }

    fn array_exists(&self, _name: &str) -> bool {
        false
    }
}

fn plan_one(sql: &str) -> SqlPlan {
    let mut plans = plan_sql(sql, &Catalog).unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(plans.len(), 1, "expected exactly one plan for: {sql}");
    plans.pop().expect("one plan")
}

/// The timeseries scan under every `Subquery` tail. It must read every row
/// that passes its filters, in no order.
fn assert_unbounded_leaf(plan: &SqlPlan, sql: &str) {
    match plan {
        SqlPlan::Subquery { input, .. } => assert_unbounded_leaf(input, sql),
        SqlPlan::TimeseriesScan(scan) => {
            assert_eq!(scan.limit, usize::MAX, "{sql}: the scan must not cut");
            assert!(scan.sort_keys.is_empty(), "{sql}: the scan must not sort");
        }
        other => panic!("{sql}: expected a timeseries scan body, got {other:?}"),
    }
}

#[test]
fn order_by_limit_offset_cuts_in_the_tail() {
    let sql = "SELECT v FROM m ORDER BY v LIMIT 3 OFFSET 2";
    let plan = plan_one(sql);
    let SqlPlan::Subquery {
        sort_keys,
        limit,
        offset,
        ..
    } = &plan
    else {
        panic!("{sql}: expected a subquery tail, got {plan:?}");
    };
    assert_eq!(sort_keys.len(), 1, "{sql}: the tail sorts");
    assert_eq!((*limit, *offset), (Some(3), 2), "{sql}: the tail cuts");
    assert_unbounded_leaf(&plan, sql);
}

#[test]
fn limit_offset_without_order_cuts_in_the_tail() {
    let sql = "SELECT v FROM m LIMIT 3 OFFSET 2";
    let plan = plan_one(sql);
    let SqlPlan::Subquery { limit, offset, .. } = &plan else {
        panic!("{sql}: expected a subquery tail, got {plan:?}");
    };
    assert_eq!((*limit, *offset), (Some(3), 2), "{sql}: the tail cuts");
    assert_unbounded_leaf(&plan, sql);
}

#[test]
fn distinct_dedupes_in_the_tail() {
    let sql = "SELECT DISTINCT g FROM m ORDER BY g";
    let plan = plan_one(sql);
    let SqlPlan::Subquery {
        input, sort_keys, ..
    } = &plan
    else {
        panic!("{sql}: expected a subquery tail, got {plan:?}");
    };
    assert_eq!(sort_keys.len(), 1, "{sql}: the outer tail sorts");
    assert!(
        matches!(input.as_ref(), SqlPlan::Subquery { distinct: true, .. }),
        "{sql}: the inner tail dedupes before the sort, got {input:?}"
    );
    assert_unbounded_leaf(&plan, sql);
}

#[test]
fn window_function_evaluates_in_the_tail() {
    let sql = "SELECT v, row_number() OVER (ORDER BY v) AS rn FROM m";
    let plan = plan_one(sql);
    let SqlPlan::Subquery {
        window_functions, ..
    } = &plan
    else {
        panic!("{sql}: expected a subquery tail, got {plan:?}");
    };
    assert_eq!(
        window_functions.len(),
        1,
        "{sql}: the tail holds the window"
    );
    assert_unbounded_leaf(&plan, sql);
}
