// SPDX-License-Identifier: Apache-2.0

//! The columns a `*` over one relation lists, in the order its rows return
//! them.
//!
//! A stored relation lists its stored columns in storage order. A
//! bitemporal columnar-family relation stores `_ts_system`,
//! `_ts_valid_from` and `_ts_valid_until` ahead of its declared columns. The
//! reserved `__*_ms` slots stay hidden, as every read hides them.
//!
//! A CTE lists its body's SELECT-list columns, which the catalog reports.

use nodedb_types::columnar::schema::{TS_AUDIT_COLUMNS, is_reserved_bitemporal_column};

use crate::resolver::columns::{ResolvedTable, TableScope};
use crate::types::{CollectionInfo, ColumnInfo, SqlCatalog, SqlDataType};

/// The columns a star over `table` lists.
pub fn relation_star(catalog: &dyn SqlCatalog, table: &ResolvedTable) -> Vec<ColumnInfo> {
    match catalog.statement_relation_star(&table.name) {
        Some(columns) => columns,
        None => stored_star(&table.info),
    }
}

/// The columns a star over `table`, a relation of `scope`, lists.
pub fn scope_star(
    catalog: &dyn SqlCatalog,
    scope: &TableScope,
    table: &ResolvedTable,
) -> Vec<ColumnInfo> {
    match scope.derived_star(table) {
        Some(columns) => columns.to_vec(),
        None => relation_star(catalog, table),
    }
}

/// The columns a star over the stored relation `info` lists.
pub fn stored_star(info: &CollectionInfo) -> Vec<ColumnInfo> {
    let audit = info.stores_bitemporal_columns();
    let mut columns: Vec<ColumnInfo> =
        Vec::with_capacity(info.columns.len() + TS_AUDIT_COLUMNS.len());
    if audit {
        columns.extend(TS_AUDIT_COLUMNS.iter().map(|name| audit_column(name)));
    }
    for column in &info.columns {
        let audit_name = audit && TS_AUDIT_COLUMNS.contains(&column.name.as_str());
        if is_reserved_bitemporal_column(&column.name) || audit_name {
            continue;
        }
        columns.push(column.clone());
    }
    columns
}

/// One of the system-time and valid-time columns a bitemporal row stores.
fn audit_column(name: &str) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        data_type: SqlDataType::Int64,
        nullable: true,
        is_primary_key: false,
        default: None,
        raw_type: None,
        int_width: None,
        float_width: None,
    }
}
